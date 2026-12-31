// Package store is the SQLite adapter: the single authoritative persistence
// layer for proxy-pool. It implements app.Store for the application layer.
//
// Concurrency model:
//   - one write pool with a single connection (SetMaxOpenConns(1)) and
//     _txlock=immediate so every transaction takes the write lock up front;
//   - one read pool opened with query_only(1), safe for concurrent readers in
//     WAL mode.
//
// Store also exposes Tx for callers that need several operations to be atomic;
// the Tx callback receives a transaction-bound *Store whose reads see its own
// uncommitted writes.
package store

import (
	"context"
	"database/sql"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"net/url"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	_ "modernc.org/sqlite"
)

const (
	// DBFileName is the database file stored inside the data directory.
	DBFileName = "pool.db"

	defaultReadMaxConns = 4
	writeParam          = "?_pragma=busy_timeout(5000)&_pragma=journal_mode(WAL)&_pragma=synchronous(NORMAL)&_pragma=foreign_keys(1)&_txlock=immediate"
	readParam           = "?_pragma=busy_timeout(5000)&_pragma=query_only(1)&_pragma=foreign_keys(1)"
)

//go:embed migrations/*.sql
var migrationFS embed.FS

// Option customizes Open.
type Option func(*openConfig)

type openConfig struct {
	readMaxConns int
}

// WithReadMaxConns sets the maximum number of connections in the read pool.
func WithReadMaxConns(n int) Option {
	return func(c *openConfig) {
		if n > 0 {
			c.readMaxConns = n
		}
	}
}

type dbtx interface {
	ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error)
	QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error)
	QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row
}

// Store owns the database pools plus the data directory and implements
// app.Store. A Store obtained from Tx is bound to that transaction.
type Store struct {
	dir     string
	path    string
	writeDB *sql.DB
	readDB  *sql.DB
	w       dbtx
	r       dbtx
	inTx    bool

	closeOnce sync.Once
	closeErr  error
}

var _ interface {
	Close() error
} = (*Store)(nil)

// Open prepares dataDir (0700), opens the SQLite database (0600), applies
// connection pragmas, runs embedded migrations and seeds default settings.
func Open(dataDir string, opts ...Option) (*Store, error) {
	if strings.TrimSpace(dataDir) == "" {
		return nil, fmt.Errorf("%w: data dir is required", domain.ErrInvalid)
	}
	cfg := openConfig{readMaxConns: defaultReadMaxConns}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}
	absDir, err := filepath.Abs(dataDir)
	if err != nil {
		return nil, fmt.Errorf("store: resolve data dir: %w", err)
	}
	if err := os.MkdirAll(absDir, 0o700); err != nil {
		return nil, fmt.Errorf("store: create data dir: %w", err)
	}
	if err := os.Chmod(absDir, 0o700); err != nil {
		return nil, fmt.Errorf("store: chmod data dir: %w", err)
	}
	dbPath := filepath.Join(absDir, DBFileName)

	writeDB, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		return nil, fmt.Errorf("store: open write db: %w", err)
	}
	writeDB.SetMaxOpenConns(1)
	writeDB.SetMaxIdleConns(1)
	writeDB.SetConnMaxLifetime(0)
	if err := writeDB.PingContext(context.Background()); err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("store: ping write db: %w", err)
	}
	fixFilePerms(dbPath)
	// Migrations up to 0008 run before ensureColumns. The legacy account
	// target migration needs chains.mode/landing_node_key (added by
	// ensureColumns), and 0009 deletes the manual chains those targets were
	// converted from, so 0009 must run after the Go migration below.
	if err := migrate(context.Background(), writeDB, legacyChainRemovalCutoff); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	if err := ensureColumns(context.Background(), writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	if err := migrateLegacyChainAccountTargets(context.Background(), writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	if err := migrate(context.Background(), writeDB, 0); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	if err := migrateSourcesKindSchema(context.Background(), writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	// One-time legacy chain -> node-access tables copy. Runs after 0010 and
	// before ensureIndexes / opening the read pool, while writeDB is still a
	// single connection. Guarded by a settings marker committed in the same
	// transaction as the copied rows so restarts never resurrect deleted data.
	if err := migrateNodeAccessTables(context.Background(), writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	if err := ensureIndexes(context.Background(), writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	fixFilePerms(dbPath)

	readDB, err := sql.Open("sqlite", sqliteDSN(dbPath, readParam))
	if err != nil {
		_ = writeDB.Close()
		return nil, fmt.Errorf("store: open read db: %w", err)
	}
	readDB.SetMaxOpenConns(cfg.readMaxConns)
	readDB.SetMaxIdleConns(cfg.readMaxConns)
	readDB.SetConnMaxLifetime(0)
	if err := readDB.PingContext(context.Background()); err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, fmt.Errorf("store: ping read db: %w", err)
	}

	st := &Store{dir: absDir, path: dbPath, writeDB: writeDB, readDB: readDB, w: writeDB, r: readDB}
	if err := st.ensureSettings(context.Background()); err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, err
	}
	if err := st.ensureSystemCategory(context.Background()); err != nil {
		_ = readDB.Close()
		_ = writeDB.Close()
		return nil, err
	}
	return st, nil
}

func sqliteDSN(path, params string) string {
	u := url.URL{Scheme: "file", Path: filepath.ToSlash(path)}
	return u.String() + params
}

func fixFilePerms(dbPath string) {
	for _, p := range []string{dbPath, dbPath + "-wal", dbPath + "-shm"} {
		if _, err := os.Stat(p); err == nil {
			_ = os.Chmod(p, 0o600)
		}
	}
}

// Close closes the read and write pools. Calling it on a transaction-bound
// Store is a no-op.
func (s *Store) Close() error {
	if s == nil || s.writeDB == nil {
		return nil
	}
	s.closeOnce.Do(func() {
		var errs []error
		if s.readDB != nil {
			if err := s.readDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		if s.writeDB != nil {
			if err := s.writeDB.Close(); err != nil {
				errs = append(errs, err)
			}
		}
		s.closeErr = errors.Join(errs...)
	})
	return s.closeErr
}

// Dir is the absolute data directory.
func (s *Store) Dir() string { return s.dir }

// Path is the absolute database file path.
func (s *Store) Path() string { return s.path }

// Tx runs fn inside a write transaction (BEGIN IMMEDIATE via _txlock). The
// transaction commits when fn returns nil and rolls back on error or panic.
func (s *Store) Tx(ctx context.Context, fn func(tx *Store) error) (err error) {
	if s.inTx {
		return errors.New("store: nested transaction is not supported")
	}
	if s.writeDB == nil {
		return errors.New("store: transaction store cannot start a transaction")
	}
	tx, err := s.writeDB.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin tx: %w", err)
	}
	child := &Store{dir: s.dir, path: s.path, w: tx, r: tx, inTx: true}
	defer func() {
		if p := recover(); p != nil {
			_ = tx.Rollback()
			panic(p)
		}
		if err != nil {
			_ = tx.Rollback()
		}
	}()
	if err = fn(child); err != nil {
		return err
	}
	if err = tx.Commit(); err != nil {
		return fmt.Errorf("store: commit tx: %w", err)
	}
	return nil
}

// inTxOrSelf returns the receiver when it already is a transaction, otherwise
// runs fn in a new transaction.
func (s *Store) inTxOrSelf(ctx context.Context, fn func(tx *Store) error) error {
	if s.inTx {
		return fn(s)
	}
	return s.Tx(ctx, fn)
}

// Time and error helpers -----------------------------------------------------

const timeLayout = "2006-01-02T15:04:05.000000000Z"

func nowUTC() time.Time { return time.Now().UTC() }

func fmtTime(t time.Time) string {
	return t.UTC().Format(timeLayout)
}

func fmtTimePtr(t *time.Time) any {
	if t == nil {
		return nil
	}
	return fmtTime(*t)
}

func parseTime(s string) time.Time {
	if s == "" {
		return time.Time{}
	}
	if t, err := time.Parse(timeLayout, s); err == nil {
		return t.UTC()
	}
	if t, err := time.Parse(time.RFC3339Nano, s); err == nil {
		return t.UTC()
	}
	return time.Time{}
}

func parseTimePtr(ns sql.NullString) *time.Time {
	if !ns.Valid || strings.TrimSpace(ns.String) == "" {
		return nil
	}
	t := parseTime(ns.String)
	return &t
}

func boolInt(b bool) int {
	if b {
		return 1
	}
	return 0
}

func mapDBErr(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, sql.ErrNoRows) {
		return domain.ErrNotFound
	}
	msg := err.Error()
	switch {
	case strings.Contains(msg, "UNIQUE constraint failed"),
		strings.Contains(msg, "PRIMARY KEY constraint failed"):
		return fmt.Errorf("%w: %v", domain.ErrConflict, err)
	case strings.Contains(msg, "FOREIGN KEY constraint failed"),
		strings.Contains(msg, "CHECK constraint failed"),
		strings.Contains(msg, "NOT NULL constraint failed"):
		return fmt.Errorf("%w: %v", domain.ErrInvalid, err)
	}
	return err
}

func precondition(current string) error {
	return &domain.PreconditionError{Revision: current}
}

func checkRevision(current, expect string) error {
	if current != expect {
		return precondition(current)
	}
	return nil
}

func revisionString(n int64) string {
	return strconv.FormatInt(n, 10)
}

func placeholders(n int) string {
	if n <= 0 {
		return ""
	}
	b := make([]byte, 0, n*2)
	for i := 0; i < n; i++ {
		if i > 0 {
			b = append(b, ',')
		}
		b = append(b, '?')
	}
	return string(b)
}

// Migrations -----------------------------------------------------------------

type migrationFile struct {
	version int
	name    string
	body    string
}

func loadMigrations() ([]migrationFile, error) {
	entries, err := fs.ReadDir(migrationFS, "migrations")
	if err != nil {
		return nil, fmt.Errorf("store: read migrations: %w", err)
	}
	var files []migrationFile
	for _, e := range entries {
		if e.IsDir() || !strings.HasSuffix(e.Name(), ".sql") {
			continue
		}
		raw, err := fs.ReadFile(migrationFS, "migrations/"+e.Name())
		if err != nil {
			return nil, fmt.Errorf("store: read migration %s: %w", e.Name(), err)
		}
		prefix, _, ok := strings.Cut(e.Name(), "_")
		if !ok {
			return nil, fmt.Errorf("store: migration %s has no numeric prefix", e.Name())
		}
		ver, err := strconv.Atoi(prefix)
		if err != nil {
			return nil, fmt.Errorf("store: migration %s has invalid prefix: %w", e.Name(), err)
		}
		files = append(files, migrationFile{version: ver, name: e.Name(), body: string(raw)})
	}
	sort.Slice(files, func(i, j int) bool { return files[i].version < files[j].version })
	return files, nil
}

// legacyChainRemovalCutoff is the last SQL migration applied before
// ensureColumns and migrateLegacyChainAccountTargets. Migration 0009 deletes
// the manual chains (managed=0) whose exit/landing nodes the account-target
// migration must read first, so it is applied by the second migrate call.
const legacyChainRemovalCutoff = 8

// migrate applies pending embedded migrations with version <= upTo (0 applies
// all). Each file and its schema_migrations row commit atomically, and
// PRAGMA user_version records the highest version seen.
func migrate(ctx context.Context, db *sql.DB, upTo int) error {
	files, err := loadMigrations()
	if err != nil {
		return err
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    INTEGER PRIMARY KEY,
		name       TEXT NOT NULL,
		applied_at TEXT NOT NULL
	)`); err != nil {
		return fmt.Errorf("store: create schema_migrations: %w", err)
	}
	applied := map[int]bool{}
	maxVersion := 0
	rows, err := db.QueryContext(ctx, `SELECT version FROM schema_migrations`)
	if err != nil {
		return fmt.Errorf("store: list schema_migrations: %w", err)
	}
	for rows.Next() {
		var v int
		if err := rows.Scan(&v); err != nil {
			_ = rows.Close()
			return fmt.Errorf("store: scan schema_migrations: %w", err)
		}
		applied[v] = true
		if v > maxVersion {
			maxVersion = v
		}
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		return fmt.Errorf("store: iterate schema_migrations: %w", err)
	}
	_ = rows.Close()

	for _, f := range files {
		if upTo > 0 && f.version > upTo {
			continue
		}
		if f.version > maxVersion {
			maxVersion = f.version
		}
		if applied[f.version] {
			continue
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			return fmt.Errorf("store: begin migration %s: %w", f.name, err)
		}
		if _, err := tx.ExecContext(ctx, f.body); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("store: apply migration %s: %w", f.name, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			f.version, f.name, fmtTime(nowUTC())); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("store: record migration %s: %w", f.name, err)
		}
		if err := tx.Commit(); err != nil {
			return fmt.Errorf("store: commit migration %s: %w", f.name, err)
		}
	}
	if _, err := db.ExecContext(ctx, fmt.Sprintf("PRAGMA user_version = %d", maxVersion)); err != nil {
		return fmt.Errorf("store: set user_version: %w", err)
	}
	return nil
}

// columnMigration describes one idempotently added column. SQLite cannot add
// a column with IF NOT EXISTS, so ensureColumns checks PRAGMA table_info and
// runs ALTER TABLE only for missing columns. That makes opening an old
// database (or one that partially gained the columns) safe and repeatable.
type columnMigration struct {
	table  string
	column string
	ddl    string
}

var columnMigrations = []columnMigration{
	{"nodes", "dns_servers", "ALTER TABLE nodes ADD COLUMN dns_servers TEXT NOT NULL DEFAULT '[]'"},
	{"entries", "category_id", "ALTER TABLE entries ADD COLUMN category_id INTEGER REFERENCES entry_categories(id) ON DELETE SET NULL"},
	{"entries", "system_slot", "ALTER TABLE entries ADD COLUMN system_slot TEXT NOT NULL DEFAULT ''"},
	{"chains", "mode", "ALTER TABLE chains ADD COLUMN mode TEXT NOT NULL DEFAULT 'fixed'"},
	{"chains", "filter", "ALTER TABLE chains ADD COLUMN filter TEXT NOT NULL DEFAULT '{}'"},
	{"chains", "min_hops", "ALTER TABLE chains ADD COLUMN min_hops INTEGER NOT NULL DEFAULT 1"},
	{"chains", "max_hops", "ALTER TABLE chains ADD COLUMN max_hops INTEGER NOT NULL DEFAULT 2"},
	{"chains", "candidate_limit", "ALTER TABLE chains ADD COLUMN candidate_limit INTEGER NOT NULL DEFAULT 8"},
	{"chains", "probe_url", "ALTER TABLE chains ADD COLUMN probe_url TEXT NOT NULL DEFAULT ''"},
	{"chains", "landing_node_key", "ALTER TABLE chains ADD COLUMN landing_node_key TEXT NOT NULL DEFAULT ''"},
	{"chains", "candidates_updated_at", "ALTER TABLE chains ADD COLUMN candidates_updated_at TEXT"},
	{"chains", "managed", "ALTER TABLE chains ADD COLUMN managed INTEGER NOT NULL DEFAULT 0"},
	{"chain_candidate_health", "recent_samples", "ALTER TABLE chain_candidate_health ADD COLUMN recent_samples TEXT NOT NULL DEFAULT '[]'"},
	{"node_profiles", "latitude", "ALTER TABLE node_profiles ADD COLUMN latitude REAL"},
	{"node_profiles", "longitude", "ALTER TABLE node_profiles ADD COLUMN longitude REAL"},
	{"node_profiles", "network_type", "ALTER TABLE node_profiles ADD COLUMN network_type TEXT NOT NULL DEFAULT ''"},
	{"node_profiles", "geo_source", "ALTER TABLE node_profiles ADD COLUMN geo_source TEXT NOT NULL DEFAULT ''"},
	{"node_profiles", "hosting", "ALTER TABLE node_profiles ADD COLUMN hosting INTEGER NOT NULL DEFAULT 0"},
	{"node_profiles", "proxy", "ALTER TABLE node_profiles ADD COLUMN proxy INTEGER NOT NULL DEFAULT 0"},
	{"sources", "content", "ALTER TABLE sources ADD COLUMN content TEXT NOT NULL DEFAULT ''"},
}

// indexMigrations are indexes that depend on a column added by
// columnMigrations, so they cannot live in an embedded migration file: that
// migration runs before the column exists on an old database.
var indexMigrations = []string{
	"CREATE INDEX IF NOT EXISTS idx_entries_category ON entries (category_id)",
	"CREATE UNIQUE INDEX IF NOT EXISTS idx_entries_system_slot ON entries (system_slot) WHERE system_slot <> ''",
	// At most one managed node-access chain per landing node. Explicit node
	// chains (managed=0) may share a landing and are outside this index.
	"CREATE UNIQUE INDEX IF NOT EXISTS idx_chains_managed_landing ON chains (landing_node_key) WHERE managed = 1",
}

func ensureIndexes(ctx context.Context, db *sql.DB) error {
	for _, ddl := range indexMigrations {
		if _, err := db.ExecContext(ctx, ddl); err != nil {
			return fmt.Errorf("store: create index: %w", err)
		}
	}
	return nil
}

func ensureColumns(ctx context.Context, db *sql.DB) error {
	for _, m := range columnMigrations {
		has, err := tableHasColumn(ctx, db, m.table, m.column)
		if err != nil {
			return err
		}
		if has {
			continue
		}
		if _, err := db.ExecContext(ctx, m.ddl); err != nil {
			return fmt.Errorf("store: add column %s.%s: %w", m.table, m.column, err)
		}
	}
	return nil
}

func tableHasColumn(ctx context.Context, db *sql.DB, table, column string) (bool, error) {
	rows, err := db.QueryContext(ctx, fmt.Sprintf("PRAGMA table_info(%s)", table))
	if err != nil {
		return false, fmt.Errorf("store: inspect table %s: %w", table, err)
	}
	defer func() { _ = rows.Close() }()
	for rows.Next() {
		var cid int
		var name, ctype string
		var notNull, pk int
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			return false, fmt.Errorf("store: scan table %s: %w", table, err)
		}
		if name == column {
			return true, nil
		}
	}
	return false, rows.Err()
}

// migrateLegacyChainAccountTargets is the account-target half of migration
// 0008: fixed-chain targets move to the chain's exit node (the last stored
// hop), node-chain targets move to the chain's fixed landing node (not the
// read-only selected hops view), and auto-chain or dangling chain targets are
// cleared. It runs after ensureColumns because chains.mode and
// chains.landing_node_key are added there rather than by the SQL migrations,
// so a fresh database does not have those columns while 0008 runs. The
// statements are idempotent: after the first run no account has
// target_kind='chain' or a non-null target_chain_id, so every later open is a
// no-op.
func migrateLegacyChainAccountTargets(ctx context.Context, db *sql.DB) error {
	stmts := []string{
		`UPDATE accounts
		 SET target_kind = 'node',
		     target_node_key = (
		         SELECT json_extract(c.hops, '$[' || (json_array_length(c.hops) - 1) || ']')
		         FROM chains c
		         WHERE c.id = accounts.target_chain_id
		     ),
		     target_chain_id = NULL
		 WHERE target_kind = 'chain'
		   AND EXISTS (
		       SELECT 1 FROM chains c
		       WHERE c.id = accounts.target_chain_id
		         AND c.mode = 'fixed'
		         AND json_valid(c.hops)
		         AND json_type(c.hops) = 'array'
		         AND json_array_length(c.hops) > 0
		         AND COALESCE(json_extract(c.hops, '$[' || (json_array_length(c.hops) - 1) || ']'), '') <> ''
		   )`,
		`UPDATE accounts
		 SET target_kind = 'node',
		     target_node_key = (
		         SELECT TRIM(c.landing_node_key)
		         FROM chains c
		         WHERE c.id = accounts.target_chain_id
		     ),
		     target_chain_id = NULL
		 WHERE target_kind = 'chain'
		   AND EXISTS (
		       SELECT 1 FROM chains c
		       WHERE c.id = accounts.target_chain_id
		         AND c.mode = 'node'
		         AND TRIM(COALESCE(c.landing_node_key, '')) <> ''
		   )`,
		`UPDATE accounts
		 SET target_kind = '',
		     target_node_key = '',
		     target_chain_id = NULL
		 WHERE target_kind = 'chain' OR target_chain_id IS NOT NULL`,
	}
	tx, err := db.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin legacy account target migration: %w", err)
	}
	for _, stmt := range stmts {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			_ = tx.Rollback()
			return fmt.Errorf("store: migrate legacy account targets: %w", err)
		}
	}
	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit legacy account target migration: %w", err)
	}
	return nil
}
