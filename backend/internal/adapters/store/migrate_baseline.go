package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
)

const legacyNodeAccessMigrationMarkerKey = "migration.node_access_tables"

// Required baseline tables checked before a legacy cleanup commits so an
// unsupported pre-v10 database fails cleanly (rolled back) instead of ending up
// half-converted.
var baselineRequiredTables = []string{
	"entries", "accounts", "node_access_landings", "node_access_paths",
	"node_access_path_health", "target_health", "settings", "nodes",
	"sources", "events", "logs",
}

const legacyEntriesFinalDDL = `CREATE TABLE entries_new (
	id             INTEGER PRIMARY KEY AUTOINCREMENT,
	name           TEXT NOT NULL,
	listen_host    TEXT NOT NULL,
	port           INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
	enabled        INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
	strategy       TEXT NOT NULL DEFAULT '',
	filter         TEXT NOT NULL DEFAULT '{}',
	category_id    INTEGER REFERENCES entry_categories(id) ON DELETE SET NULL,
	system_slot    TEXT NOT NULL DEFAULT '',
	failover       TEXT NOT NULL DEFAULT '',
	listener_state TEXT NOT NULL DEFAULT '',
	listener_error TEXT NOT NULL DEFAULT '',
	listener_since TEXT,
	created_at     TEXT NOT NULL,
	updated_at     TEXT NOT NULL,
	revision       INTEGER NOT NULL DEFAULT 1
)`

const legacyAccountsFinalDDL = `CREATE TABLE accounts_new (
	id              INTEGER PRIMARY KEY AUTOINCREMENT,
	entry_id        INTEGER NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
	username        TEXT NOT NULL,
	password        TEXT NOT NULL,
	enabled         INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
	target_kind     TEXT NOT NULL DEFAULT '' CHECK (target_kind IN ('', 'node')),
	target_node_key TEXT NOT NULL DEFAULT '',
	created_at      TEXT NOT NULL,
	updated_at      TEXT NOT NULL,
	revision        INTEGER NOT NULL DEFAULT 1,
	UNIQUE (entry_id, username)
)`

const legacyTargetHealthFinalDDL = `CREATE TABLE target_health_new (
	target_kind    TEXT NOT NULL CHECK (target_kind IN ('node', 'landing')),
	target_id      TEXT NOT NULL,
	state          TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
	latency_ms     INTEGER,
	checked_at     TEXT,
	success_streak INTEGER NOT NULL DEFAULT 0,
	fail_streak    INTEGER NOT NULL DEFAULT 0,
	last_error     TEXT NOT NULL DEFAULT '',
	stale          INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
	source         TEXT NOT NULL DEFAULT '',
	cooldown_until TEXT,
	updated_at     TEXT NOT NULL,
	PRIMARY KEY (target_kind, target_id)
)`

// upgradeLegacySchema converges a deployed v10 database (or any database still
// carrying legacy chain schema remnants or unranked access paths) to the
// single baseline shape once.
// It is a no-op on databases already in the baseline shape and runs its schema
// changes inside one transaction on a pinned connection with foreign_keys
// temporarily disabled, followed by foreign_key_check and VACUUM.
func upgradeLegacySchema(ctx context.Context, db *sql.DB) error {
	need, err := needsLegacyBaselineUpgrade(ctx, db)
	if err != nil || !need {
		return err
	}

	conn, err := db.Conn(ctx)
	if err != nil {
		return fmt.Errorf("store: pin connection for baseline upgrade: %w", err)
	}
	defer func() { _ = conn.Close() }()

	if _, err := conn.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		return fmt.Errorf("store: disable foreign keys for baseline upgrade: %w", err)
	}
	fkOn := func() error {
		_, err := conn.ExecContext(context.Background(), `PRAGMA foreign_keys = ON`)
		return err
	}
	defer func() { _ = fkOn() }()

	needEntries, err := tableHasAnyColumn(ctx, conn, "entries", "mode", "chain_id")
	if err != nil {
		return err
	}
	accountsDDL, err := tableDDL(ctx, conn, "accounts")
	if err != nil {
		return err
	}
	hasTargetChainID, err := tableHasColumn(ctx, conn, "accounts", "target_chain_id")
	if err != nil {
		return err
	}
	needAccounts := hasTargetChainID || ddlHasChainKind(accountsDDL)

	targetHealthDDL, err := tableDDL(ctx, conn, "target_health")
	if err != nil {
		return err
	}
	needTargetHealth := ddlHasChainKind(targetHealthDDL)

	tx, err := conn.BeginTx(ctx, nil)
	if err != nil {
		return fmt.Errorf("store: begin baseline upgrade: %w", err)
	}
	rollback := func(err error) error {
		_ = tx.Rollback()
		return err
	}

	// Refuse databases older than v10 before mutating anything, so rollback
	// leaves the original file untouched rather than half-converted.
	if err := checkBaselineRequiredTables(ctx, tx); err != nil {
		return rollback(err)
	}
	if err := resetUnrankedAccessPaths(ctx, tx); err != nil {
		return rollback(err)
	}

	if needEntries {
		const cols = `id, name, listen_host, port, enabled, strategy, filter, listener_state, listener_error, listener_since, created_at, updated_at, revision, category_id, system_slot, failover`
		stmts := []string{
			legacyEntriesFinalDDL,
			`INSERT INTO entries_new (` + cols + `) SELECT ` + cols + ` FROM entries`,
			`DROP TABLE entries`,
			`ALTER TABLE entries_new RENAME TO entries`,
			`CREATE INDEX idx_entries_port ON entries (port)`,
			`CREATE INDEX idx_entries_category ON entries (category_id)`,
			`CREATE UNIQUE INDEX idx_entries_system_slot ON entries (system_slot) WHERE system_slot <> ''`,
		}
		for _, stmt := range stmts {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return rollback(fmt.Errorf("store: rebuild entries for baseline: %w", err))
			}
		}
	}

	if needAccounts {
		const cols = `id, entry_id, username, password, enabled, target_kind, target_node_key, created_at, updated_at, revision`
		stmts := []string{
			legacyAccountsFinalDDL,
			`INSERT INTO accounts_new (` + cols + `) SELECT id, entry_id, username, password, enabled,
				CASE WHEN target_kind = 'chain' THEN '' ELSE target_kind END,
				CASE WHEN target_kind = 'chain' THEN '' ELSE target_node_key END,
				created_at, updated_at, revision FROM accounts`,
			`DROP TABLE accounts`,
			`ALTER TABLE accounts_new RENAME TO accounts`,
			`CREATE INDEX idx_accounts_entry ON accounts (entry_id)`,
			`CREATE INDEX idx_accounts_target_node ON accounts (target_node_key)`,
		}
		for _, stmt := range stmts {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return rollback(fmt.Errorf("store: rebuild accounts for baseline: %w", err))
			}
		}
	}

	for _, tbl := range []string{"chain_candidate_health", "chain_candidates", "chains"} {
		if _, err := tx.ExecContext(ctx, `DROP TABLE IF EXISTS `+tbl); err != nil {
			return rollback(fmt.Errorf("store: drop legacy table %s: %w", tbl, err))
		}
	}

	if needTargetHealth {
		const cols = `target_kind, target_id, state, latency_ms, checked_at, success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at`
		stmts := []string{
			legacyTargetHealthFinalDDL,
			`INSERT INTO target_health_new (` + cols + `) SELECT ` + cols + ` FROM target_health WHERE target_kind IN ('node', 'landing')`,
			`DROP TABLE target_health`,
			`ALTER TABLE target_health_new RENAME TO target_health`,
		}
		for _, stmt := range stmts {
			if _, err := tx.ExecContext(ctx, stmt); err != nil {
				return rollback(fmt.Errorf("store: rebuild target_health for baseline: %w", err))
			}
		}
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM settings WHERE key = ?`, legacyNodeAccessMigrationMarkerKey); err != nil {
		return rollback(fmt.Errorf("store: delete node access migration marker: %w", err))
	}
	if err := stripRetiredAccessSettingsKeys(ctx, tx); err != nil {
		return rollback(err)
	}

	if _, err := tx.ExecContext(ctx, `DELETE FROM schema_migrations WHERE version <> 1`); err != nil {
		return rollback(fmt.Errorf("store: collapse schema_migrations: %w", err))
	}
	if _, err := tx.ExecContext(ctx, `
		INSERT INTO schema_migrations (version, name, applied_at) VALUES (1, '0001_init.sql', ?)
		ON CONFLICT(version) DO UPDATE SET name = excluded.name`, fmtTime(nowUTC())); err != nil {
		return rollback(fmt.Errorf("store: ensure baseline schema_migrations row: %w", err))
	}

	if err := tx.Commit(); err != nil {
		return fmt.Errorf("store: commit baseline upgrade: %w", err)
	}
	if err := fkOn(); err != nil {
		return fmt.Errorf("store: re-enable foreign keys after baseline upgrade: %w", err)
	}
	if _, err := conn.ExecContext(ctx, `PRAGMA user_version = 1`); err != nil {
		return fmt.Errorf("store: set user_version after baseline upgrade: %w", err)
	}
	if err := checkForeignKeyClean(ctx, conn); err != nil {
		return err
	}
	if _, err := conn.ExecContext(ctx, `VACUUM`); err != nil {
		return fmt.Errorf("store: vacuum after baseline upgrade: %w", err)
	}
	return nil
}

func needsLegacyBaselineUpgrade(ctx context.Context, db *sql.DB) (bool, error) {
	var hasChains int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = 'chains'`).Scan(&hasChains); err != nil {
		return false, fmt.Errorf("store: check legacy chains table: %w", err)
	}
	if hasChains > 0 {
		return true, nil
	}
	needEntries, err := tableHasAnyColumn(ctx, db, "entries", "mode", "chain_id")
	if err != nil || needEntries {
		return needEntries, err
	}
	accountsDDL, err := tableDDL(ctx, db, "accounts")
	if err != nil {
		return false, err
	}
	hasTargetChainID, err := tableHasColumn(ctx, db, "accounts", "target_chain_id")
	if err != nil {
		return false, err
	}
	if hasTargetChainID || ddlHasChainKind(accountsDDL) {
		return true, nil
	}
	targetHealthDDL, err := tableDDL(ctx, db, "target_health")
	if err != nil {
		return false, err
	}
	if ddlHasChainKind(targetHealthDDL) {
		return true, nil
	}
	var chainHealthRows int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM target_health WHERE target_kind = 'chain'`).Scan(&chainHealthRows); err != nil {
		return false, fmt.Errorf("store: check legacy target_health rows: %w", err)
	}
	if chainHealthRows > 0 {
		return true, nil
	}
	var markerRows int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM settings WHERE key = ?`, legacyNodeAccessMigrationMarkerKey).Scan(&markerRows); err != nil {
		return false, fmt.Errorf("store: check legacy migration marker: %w", err)
	}
	if markerRows > 0 {
		return true, nil
	}
	var extraVersions int
	if err := db.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version <> 1`).Scan(&extraVersions); err != nil {
		return false, fmt.Errorf("store: check non-baseline schema_migrations: %w", err)
	}
	if extraVersions > 0 {
		return true, nil
	}
	hasScanRank, err := tableHasColumn(ctx, db, "node_access_paths", "scan_rank")
	return !hasScanRank, err
}

// The old paths and samples were derived by a different selection algorithm.
// Discard them rather than giving them a synthetic scan ranking. The schema
// change is the marker, committed together with the cache reset.
func resetUnrankedAccessPaths(ctx context.Context, tx *sql.Tx) error {
	hasScanRank, err := tableHasColumn(ctx, tx, "node_access_paths", "scan_rank")
	if err != nil || hasScanRank {
		return err
	}
	for _, stmt := range []string{
		`ALTER TABLE node_access_paths ADD COLUMN scan_rank INTEGER NOT NULL DEFAULT 0 CHECK (scan_rank BETWEEN 0 AND 4)`,
		`DELETE FROM node_access_paths`,
		`DELETE FROM node_access_path_health`,
		`DELETE FROM target_health WHERE target_kind = 'landing'`,
		`UPDATE node_access_landings SET paths_updated_at = NULL WHERE paths_updated_at IS NOT NULL`,
	} {
		if _, err := tx.ExecContext(ctx, stmt); err != nil {
			return fmt.Errorf("store: reset unranked node access paths: %w", err)
		}
	}
	return nil
}

func tableHasAnyColumn(ctx context.Context, db dbtx, table string, cols ...string) (bool, error) {
	for _, col := range cols {
		has, err := tableHasColumn(ctx, db, table, col)
		if err != nil {
			return false, err
		}
		if has {
			return true, nil
		}
	}
	return false, nil
}

func tableDDL(ctx context.Context, db dbtx, table string) (string, error) {
	var ddl string
	if err := db.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?`, table).Scan(&ddl); err != nil {
		return "", fmt.Errorf("store: read %s DDL: %w", table, err)
	}
	return ddl, nil
}

func ddlHasChainKind(ddl string) bool {
	return strings.Contains(strings.ToLower(ddl), "'chain'")
}

func checkBaselineRequiredTables(ctx context.Context, tx *sql.Tx) error {
	var missing []string
	for _, name := range baselineRequiredTables {
		var n int
		if err := tx.QueryRowContext(ctx,
			`SELECT COUNT(*) FROM sqlite_master WHERE type = 'table' AND name = ?`, name).Scan(&n); err != nil {
			return fmt.Errorf("store: check baseline table %s: %w", name, err)
		}
		if n == 0 {
			missing = append(missing, name)
		}
	}
	if len(missing) > 0 {
		return fmt.Errorf("store: unsupported pre-baseline database (missing tables: %s); open it once with v2026.12.31 before upgrading",
			strings.Join(missing, ", "))
	}
	return nil
}

func stripRetiredAccessSettingsKeys(ctx context.Context, tx *sql.Tx) error {
	var raw string
	err := tx.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = 'control'`).Scan(&raw)
	if errors.Is(err, sql.ErrNoRows) {
		return nil
	}
	if err != nil {
		return fmt.Errorf("store: read control settings: %w", err)
	}
	var doc map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		return fmt.Errorf("store: decode control settings for cleanup: %w", err)
	}
	changed := false
	for _, key := range []string{
		"auto_chain_tolerance_ms", "auto_chain_probe_interval_s",
		"node_access_tolerance_ms", "node_access_probe_interval_s",
	} {
		if _, ok := doc[key]; ok {
			delete(doc, key)
			changed = true
		}
	}
	if !changed {
		return nil
	}
	out, err := json.Marshal(doc)
	if err != nil {
		return fmt.Errorf("store: encode cleaned control settings: %w", err)
	}
	if _, err := tx.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = 'control'`, string(out)); err != nil {
		return fmt.Errorf("store: update cleaned control settings: %w", err)
	}
	return nil
}

func checkForeignKeyClean(ctx context.Context, conn *sql.Conn) error {
	rows, err := conn.QueryContext(ctx, `PRAGMA foreign_key_check`)
	if err != nil {
		return fmt.Errorf("store: foreign_key_check after baseline upgrade: %w", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		var table string
		var rowid any
		var parent string
		var fkid int
		if err := rows.Scan(&table, &rowid, &parent, &fkid); err != nil {
			return fmt.Errorf("store: scan foreign_key_check row: %w", err)
		}
		return fmt.Errorf("store: foreign_key_check violation after baseline upgrade: table=%s parent=%s fk=%d", table, parent, fkid)
	}
	return rows.Err()
}
