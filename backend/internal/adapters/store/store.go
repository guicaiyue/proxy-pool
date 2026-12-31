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
	// Fresh databases build the single baseline schema in migrate; databases
	// that already applied version 1 skip it and are converged once by
	// upgradeLegacySchema. Both run before the read pool is opened.
	if err := migrate(context.Background(), writeDB); err != nil {
		_ = writeDB.Close()
		return nil, err
	}
	if err := upgradeLegacySchema(context.Background(), writeDB); err != nil {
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

// migrate applies pending embedded migrations (only the single baseline file
// remains). Each file and its schema_migrations row commit atomically, and
// PRAGMA user_version records the highest version seen.
func migrate(ctx context.Context, db *sql.DB) error {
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

// tableHasColumn reports whether table currently has the named column.
func tableHasColumn(ctx context.Context, db dbtx, table, column string) (bool, error) {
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
