package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func tableColumnsList(t *testing.T, db *sql.DB, table string) []string {
	t.Helper()
	rows, err := db.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		t.Fatalf("table_info %s: %v", table, err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var cid, notNull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		out = append(out, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func tableNamesList(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type = 'table' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		out = append(out, name)
	}
	return out
}

func indexNamesList(t *testing.T, db *sql.DB) []string {
	t.Helper()
	rows, err := db.Query(`SELECT name FROM sqlite_master WHERE type = 'index' AND name NOT LIKE 'sqlite_%' ORDER BY name`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var out []string
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		out = append(out, name)
	}
	return out
}

func assertForeignKeyCheckZero(t *testing.T, db *sql.DB) {
	t.Helper()
	rows, err := db.Query(`PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatalf("foreign_key_check: %v", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		var tbl, parent string
		var rowid, fkid sql.NullInt64
		_ = rows.Scan(&tbl, &rowid, &parent, &fkid)
		t.Fatalf("foreign_key_check violation: table=%s parent=%s fk=%v", tbl, parent, fkid.Int64)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
}

func TestBaselineFreshSchema(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()

	wantTables := []string{
		"account_failover_switches", "accounts", "entries", "entry_categories",
		"events", "logs", "node_access_landings",
		"node_access_paths", "node_profiles", "node_quality_state", "node_reachability",
		"nodes", "operations", "schema_migrations", "settings", "source_nodes",
		"source_runs", "sources", "target_health", "zones",
	}
	if got := tableNamesList(t, st.writeDB); !reflect.DeepEqual(got, wantTables) {
		t.Fatalf("tables = %v, want %v", got, wantTables)
	}

	wantIndexes := []string{
		"idx_account_failover_switches_account", "idx_account_failover_switches_entry",
		"idx_accounts_entry", "idx_accounts_target_node", "idx_entries_category",
		"idx_entries_port", "idx_entries_system_slot", "idx_entry_categories_system",
		"idx_events_type_seq", "idx_logs_level_seq", "idx_node_access_paths_landing_active",
		"idx_node_access_paths_one_active", "idx_node_access_paths_relay", "idx_node_quality_state_tier", "idx_nodes_country",
		"idx_nodes_disabled", "idx_nodes_protocol", "idx_operations_idempotency",
		"idx_operations_state_kind", "idx_source_nodes_node", "idx_source_runs_source",
		"idx_sources_priority",
	}
	if got := indexNamesList(t, st.writeDB); !reflect.DeepEqual(got, wantIndexes) {
		t.Fatalf("indexes = %v, want %v", got, wantIndexes)
	}

	wantEntryCols := []string{
		"id", "name", "listen_host", "port", "enabled", "strategy", "filter",
		"category_id", "system_slot", "failover", "listener_state", "listener_error",
		"listener_since", "created_at", "updated_at", "revision",
	}
	if got := tableColumnsList(t, st.writeDB, "entries"); !reflect.DeepEqual(got, wantEntryCols) {
		t.Fatalf("entries columns = %v, want %v", got, wantEntryCols)
	}
	wantAccountCols := []string{
		"id", "entry_id", "username", "password", "enabled", "target_kind",
		"target_node_key", "created_at", "updated_at", "revision",
	}
	if got := tableColumnsList(t, st.writeDB, "accounts"); !reflect.DeepEqual(got, wantAccountCols) {
		t.Fatalf("accounts columns = %v, want %v", got, wantAccountCols)
	}

	accountsDDL, err := tableDDL(ctx, st.writeDB, "accounts")
	if err != nil {
		t.Fatal(err)
	}
	compactAccounts := strings.ToLower(strings.Join(strings.Fields(accountsDDL), ""))
	if !strings.Contains(compactAccounts, "check(target_kindin('','node'))") || strings.Contains(compactAccounts, "'chain'") {
		t.Fatalf("accounts target_kind CHECK wrong: %s", accountsDDL)
	}
	thDDL, err := tableDDL(ctx, st.writeDB, "target_health")
	if err != nil {
		t.Fatal(err)
	}
	compactTH := strings.ToLower(strings.Join(strings.Fields(thDDL), ""))
	if !strings.Contains(compactTH, "check(target_kind='node')") || strings.Contains(compactTH, "'chain'") || strings.Contains(compactTH, "'landing'") {
		t.Fatalf("target_health CHECK wrong: %s", thDDL)
	}
	wantTargetHealthCols := []string{
		"target_kind", "target_id", "latency_ms", "checked_at", "fail_streak",
		"last_error", "disabled_until", "updated_at",
	}
	if got := tableColumnsList(t, st.writeDB, "target_health"); !reflect.DeepEqual(got, wantTargetHealthCols) {
		t.Fatalf("target_health columns = %v, want %v", got, wantTargetHealthCols)
	}
	srcDDL, err := tableDDL(ctx, st.writeDB, "sources")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(strings.ToLower(strings.Join(strings.Fields(srcDDL), "")), "check(kindin(") {
		t.Fatalf("sources has kind CHECK: %s", srcDDL)
	}

	// Foreign keys: entries only references entry_categories; accounts only entries.
	var entryFKs []string
	fkRows, err := st.writeDB.Query(`PRAGMA foreign_key_list(entries)`)
	if err != nil {
		t.Fatal(err)
	}
	for fkRows.Next() {
		var id, seq int
		var tbl, from, to, onUpdate, onDelete, match string
		if err := fkRows.Scan(&id, &seq, &tbl, &from, &to, &onUpdate, &onDelete, &match); err != nil {
			t.Fatal(err)
		}
		entryFKs = append(entryFKs, tbl)
	}
	_ = fkRows.Close()
	if !reflect.DeepEqual(entryFKs, []string{"entry_categories"}) {
		t.Fatalf("entries FKs = %v, want [entry_categories]", entryFKs)
	}

	if cols := tableColumnsList(t, st.writeDB, "node_reachability"); !containsString(cols, "exit_country") || !containsString(cols, "items") {
		t.Fatalf("node_reachability missing expected columns: %v", cols)
	}
	var nrCount int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_reachability`).Scan(&nrCount); err != nil || nrCount != 0 {
		t.Fatalf("node_reachability backfill rows on fresh DB = %d, %v", nrCount, err)
	}
	// The retired path-health table is absent from the fresh baseline.
	if has, err := tableExists(ctx, st.writeDB, "node_access_path_health"); err != nil || has {
		t.Fatalf("node_access_path_health present on fresh baseline = %v, %v", has, err)
	}
	// The retired scan rank column is absent from node_access_paths.
	if has, err := tableHasColumn(ctx, st.writeDB, "node_access_paths", legacyPathRankColumn); err != nil || has {
		t.Fatalf("node_access_paths scan rank present on fresh baseline = %v, %v", has, err)
	}

	var smCount int
	var smVer int
	var smName string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*), MIN(version), MIN(name) FROM schema_migrations`).Scan(&smCount, &smVer, &smName); err != nil {
		t.Fatal(err)
	}
	if smCount != 1 || smVer != 1 || smName != "0001_init.sql" {
		t.Fatalf("schema_migrations = count %d version %d name %q", smCount, smVer, smName)
	}
	var uv int
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&uv); err != nil || uv != 1 {
		t.Fatalf("user_version = %d, %v", uv, err)
	}
	assertForeignKeyCheckZero(t, st.writeDB)
}

// buildV10LegacyDB builds a database in the exact v10 on-disk shape (post
// 0010 + ensureColumns + ensureIndexes + migrateSourcesKindSchema +
// migrateNodeAccessTables): legacy chain tables frozen, entries.mode/chain_id,
// accounts.target_chain_id and CHECKs, target_health with 'chain', marker row
// and schema_migrations 1..10 / user_version=10.
func buildV10LegacyDB(t *testing.T, dir string) string {
	t.Helper()
	ctx := context.Background()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dir, DBFileName)
	db, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = db.Close() }()
	db.SetMaxOpenConns(1)

	body, err := migrationFS.ReadFile("migrations/0001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, string(body)); err != nil {
		t.Fatalf("apply baseline tables for v10 fixture: %v", err)
	}
	if _, err := db.ExecContext(ctx, `PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	now := "2026-12-31T00:00:00.000000000Z"
	stmts := []string{
		`DROP INDEX IF EXISTS idx_node_access_paths_one_active`,
		`DROP TABLE node_access_paths`,
		`CREATE TABLE node_access_paths (
			landing_node_key TEXT NOT NULL REFERENCES node_access_landings(landing_node_key) ON DELETE CASCADE,
			relay_node_key TEXT NOT NULL DEFAULT '', hops TEXT NOT NULL DEFAULT '[]', tag TEXT NOT NULL,
			active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
			` + legacyPathRankColumn + ` INTEGER NOT NULL DEFAULT 0 CHECK (` + legacyPathRankColumn + ` BETWEEN 0 AND 4),
			PRIMARY KEY (landing_node_key, tag))`,
		`CREATE TABLE node_access_path_health (
			landing_node_key TEXT NOT NULL, tag TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
			latency_ms INTEGER, ewma_ms REAL NOT NULL DEFAULT 0, p95_ms REAL NOT NULL DEFAULT 0,
			jitter_ms REAL NOT NULL DEFAULT 0, success_count INTEGER NOT NULL DEFAULT 0,
			failure_count INTEGER NOT NULL DEFAULT 0, consecutive_failures INTEGER NOT NULL DEFAULT 0,
			sample_count INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
			checked_at TEXT, stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
			source TEXT NOT NULL DEFAULT '', cooldown_until TEXT, updated_at TEXT NOT NULL,
			recent_samples TEXT NOT NULL DEFAULT '[]', PRIMARY KEY (landing_node_key, tag))`,
		`DROP TABLE accounts`,
		`DROP TABLE entries`,
		`DROP TABLE target_health`,
		`CREATE TABLE chains (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL UNIQUE,
			enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
			hops TEXT NOT NULL DEFAULT '[]',
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL, revision INTEGER NOT NULL DEFAULT 1,
			mode TEXT NOT NULL DEFAULT 'fixed', filter TEXT NOT NULL DEFAULT '{}',
			min_hops INTEGER NOT NULL DEFAULT 1, max_hops INTEGER NOT NULL DEFAULT 2,
			candidate_limit INTEGER NOT NULL DEFAULT 8, probe_url TEXT NOT NULL DEFAULT '',
			landing_node_key TEXT NOT NULL DEFAULT '', candidates_updated_at TEXT,
			managed INTEGER NOT NULL DEFAULT 0)`,
		`CREATE UNIQUE INDEX idx_chains_managed_landing ON chains (landing_node_key) WHERE managed = 1`,
		`CREATE TABLE chain_candidates (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			chain_id INTEGER NOT NULL REFERENCES chains(id) ON DELETE CASCADE,
			slot INTEGER NOT NULL, hops TEXT NOT NULL DEFAULT '[]', path_key TEXT NOT NULL,
			active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
			UNIQUE (chain_id, path_key), UNIQUE (chain_id, slot))`,
		`CREATE TABLE chain_candidate_health (
			chain_id INTEGER NOT NULL REFERENCES chains(id) ON DELETE CASCADE,
			path_key TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
			latency_ms INTEGER, ewma_ms REAL NOT NULL DEFAULT 0, p95_ms REAL NOT NULL DEFAULT 0,
			jitter_ms REAL NOT NULL DEFAULT 0, success_count INTEGER NOT NULL DEFAULT 0,
			failure_count INTEGER NOT NULL DEFAULT 0, consecutive_failures INTEGER NOT NULL DEFAULT 0,
			sample_count INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
			checked_at TEXT, stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
			source TEXT NOT NULL DEFAULT '', cooldown_until TEXT, updated_at TEXT NOT NULL,
			recent_samples TEXT NOT NULL DEFAULT '[]', PRIMARY KEY (chain_id, path_key))`,
		`CREATE TABLE entries (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			name TEXT NOT NULL, listen_host TEXT NOT NULL,
			port INTEGER NOT NULL CHECK (port BETWEEN 1 AND 65535),
			enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
			mode TEXT NOT NULL CHECK (mode IN ('random', 'sticky', 'specify', 'chain')),
			strategy TEXT NOT NULL DEFAULT '', filter TEXT NOT NULL DEFAULT '{}',
			chain_id INTEGER REFERENCES chains(id) ON DELETE SET NULL,
			listener_state TEXT NOT NULL DEFAULT '', listener_error TEXT NOT NULL DEFAULT '',
			listener_since TEXT, created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
			revision INTEGER NOT NULL DEFAULT 1,
			failover TEXT NOT NULL DEFAULT '',
			category_id INTEGER REFERENCES entry_categories(id) ON DELETE SET NULL,
			system_slot TEXT NOT NULL DEFAULT '')`,
		`CREATE INDEX idx_entries_port ON entries (port)`,
		`CREATE INDEX idx_entries_chain ON entries (chain_id)`,
		`CREATE INDEX idx_entries_category ON entries (category_id)`,
		`CREATE UNIQUE INDEX idx_entries_system_slot ON entries (system_slot) WHERE system_slot <> ''`,
		`CREATE TABLE accounts (
			id INTEGER PRIMARY KEY AUTOINCREMENT,
			entry_id INTEGER NOT NULL REFERENCES entries(id) ON DELETE CASCADE,
			username TEXT NOT NULL, password TEXT NOT NULL,
			enabled INTEGER NOT NULL DEFAULT 1 CHECK (enabled IN (0, 1)),
			target_kind TEXT NOT NULL DEFAULT '' CHECK (target_kind IN ('', 'node', 'chain')),
			target_node_key TEXT NOT NULL DEFAULT '',
			target_chain_id INTEGER REFERENCES chains(id) ON DELETE SET NULL,
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
			revision INTEGER NOT NULL DEFAULT 1, UNIQUE (entry_id, username))`,
		`CREATE INDEX idx_accounts_entry ON accounts (entry_id)`,
		`CREATE INDEX idx_accounts_target_node ON accounts (target_node_key)`,
		`CREATE INDEX idx_accounts_target_chain ON accounts (target_chain_id)`,
		`CREATE TABLE target_health (
			target_kind TEXT NOT NULL CHECK (target_kind IN ('node', 'chain', 'landing')),
			target_id TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
			latency_ms INTEGER, checked_at TEXT, success_streak INTEGER NOT NULL DEFAULT 0,
			fail_streak INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
			stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
			source TEXT NOT NULL DEFAULT '', cooldown_until TEXT, updated_at TEXT NOT NULL,
			PRIMARY KEY (target_kind, target_id))`,
		`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)`,
	}
	for _, stmt := range stmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("v10 fixture DDL failed: %v\n%s", err, stmt)
		}
	}
	for v := 1; v <= 10; v++ {
		if _, err := db.ExecContext(ctx,
			`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			v, "0001_init.sql", now); err != nil {
			t.Fatal(err)
		}
	}
	// Give version 1 its historical name; other versions distinct names.
	if _, err := db.ExecContext(ctx, `UPDATE schema_migrations SET name = printf('mig_%d.sql', version) WHERE version <> 1`); err != nil {
		t.Fatal(err)
	}

	dataStmts := []string{
		`INSERT INTO nodes (node_key, name, protocol, server, port, first_seen_at, last_seen_at, updated_at) VALUES ('nk_target', 'n-target', 'vless', 't.example', 443, '` + now + `', '` + now + `', '` + now + `')`,
		`INSERT INTO entry_categories (id, name, system, sort_order, created_at, updated_at, revision)
		 VALUES (5, 'custom-cat', 0, 2, '` + now + `', '` + now + `', 1)`,
		`INSERT INTO chains (id, name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key, managed)
		 VALUES (101, 'chain-101', 1, '["nk_land"]', '` + now + `', '` + now + `', 1, 'node', 'nk_land', 1)`,
		`INSERT INTO chains (id, name, enabled, hops, created_at, updated_at, revision, mode)
		 VALUES (102, 'chain-102', 1, '["nk_a","nk_b"]', '` + now + `', '` + now + `', 1, 'fixed')`,
		`INSERT INTO chain_candidates (id, chain_id, slot, hops, path_key, active, created_at, updated_at)
		 VALUES (1, 101, 0, '["nk_land"]', 'pk1', 1, '` + now + `', '` + now + `')`,
		`INSERT INTO chain_candidate_health (chain_id, path_key, state, updated_at, recent_samples)
		 VALUES (101, 'pk1', 'healthy', '` + now + `', '[{"at":"x"}]')`,
		`INSERT INTO entries (id, name, listen_host, port, enabled, mode, strategy, filter, chain_id, listener_state, listener_error, listener_since, created_at, updated_at, revision, failover, category_id, system_slot)
		 VALUES (1, 'e1', '0.0.0.0', 1081, 1, 'random', 'rotate', '{"countries":["us"]}', NULL, 'running', '', '` + now + `', '` + now + `', '` + now + `', 3, '', 5, '')`,
		`INSERT INTO entries (id, name, listen_host, port, enabled, mode, strategy, filter, chain_id, listener_state, listener_error, listener_since, created_at, updated_at, revision, failover, category_id, system_slot)
		 VALUES (2, 'e2', '127.0.0.1', 1082, 1, 'specify', 'random', '{}', 101, 'stopped', 'err', NULL, '` + now + `', '` + now + `', 1, '{"rank_by":"country"}', NULL, 'low_latency')`,
		`INSERT INTO accounts (id, entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		 VALUES (1, 1, 'u_node', 'p1', 1, 'node', 'nk_target', NULL, '` + now + `', '` + now + `', 2)`,
		`INSERT INTO accounts (id, entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		 VALUES (2, 1, 'u_none', 'p2', 1, '', '', NULL, '` + now + `', '` + now + `', 1)`,
		`INSERT INTO accounts (id, entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		 VALUES (3, 2, 'u_chain', 'p3', 0, 'chain', 'nk_stale', 102, '` + now + `', '` + now + `', 4)`,
		`INSERT INTO target_health (target_kind, target_id, state, latency_ms, checked_at, fail_streak, last_error, cooldown_until, updated_at)
		 VALUES ('node', 'nk_land', 'healthy', 42, '` + now + `', 1, 'probe failed', '` + now + `', '` + now + `')`,
		`INSERT INTO target_health (target_kind, target_id, state, latency_ms, updated_at) VALUES ('landing', 'nk_land', 'healthy', 45, '` + now + `')`,
		`INSERT INTO target_health (target_kind, target_id, state, latency_ms, updated_at) VALUES ('chain', '101', 'down', 999, '` + now + `')`,
		`INSERT INTO node_access_landings (landing_node_key, hops, paths_updated_at, revision, created_at, updated_at)
		 VALUES ('nk_land', '["nk_land"]', '` + now + `', 2, '` + now + `', '` + now + `')`,
		`INSERT INTO node_access_paths (landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at, ` + legacyPathRankColumn + `)
		 VALUES ('nk_land', '', '["nk_land"]', 'n:nk_land', 1, '` + now + `', '` + now + `', 2)`,
		`INSERT INTO node_access_paths (landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at, ` + legacyPathRankColumn + `)
		 VALUES ('nk_land', 'nk_old', '["nk_old","nk_land"]', 'p:nk_old/nk_land', 1, '` + now + `', '` + now + `', 1)`,
		`INSERT INTO node_access_paths (landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at, ` + legacyPathRankColumn + `)
		 VALUES ('nk_land', 'nk_down', '["nk_down","nk_land"]', 'p:nk_down/nk_land', 0, '` + now + `', '` + now + `', 0)`,
		`INSERT INTO node_access_path_health (landing_node_key, tag, state, latency_ms, ewma_ms, checked_at, updated_at, recent_samples)
		 VALUES ('nk_land', 'n:nk_land', 'healthy', 41, 41.5, '` + now + `', '` + now + `', '[{"at":"` + now + `","latency_ms":41,"ok":true}]')`,
		`INSERT INTO node_access_path_health (landing_node_key, tag, state, latency_ms, ewma_ms, checked_at, updated_at)
		 VALUES ('nk_land', 'p:nk_old/nk_land', 'healthy', 120, 120, '` + now + `', '` + now + `')`,
		`INSERT INTO node_access_path_health (landing_node_key, tag, state, latency_ms, ewma_ms, checked_at, updated_at)
		 VALUES ('nk_land', 'p:nk_down/nk_land', 'down', 999, 999, '` + now + `', '` + now + `')`,
		`INSERT INTO sources (id, name, url, kind, content, created_at, updated_at)
		 VALUES (7, 'manual-src', '', 'manual', 'vless://u@h:1', '` + now + `', '` + now + `')`,
		`INSERT INTO settings (key, value, updated_at) VALUES ('migration.node_access_tables', '{"landings":1}', '` + now + `')`,
		`INSERT INTO settings (key, value, updated_at) VALUES ('other_kv', 'keep-me', '` + now + `')`,
		`INSERT INTO settings (key, value, updated_at) VALUES ('control',
		 '{"pepper":"AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=","relay_pool_size":8,"relay_max_latency_ms":350,"node_access_tolerance_ms":88,"node_access_probe_interval_s":17,"auto_chain_tolerance_ms":12,"auto_chain_probe_interval_s":33,"revision":"set_keep","custom_keep":"yes"}', '` + now + `')`,
	}
	for _, stmt := range dataStmts {
		if _, err := db.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("v10 fixture data failed: %v\n%s", err, stmt)
		}
	}
	if _, err := db.ExecContext(ctx, `PRAGMA user_version = 10`); err != nil {
		t.Fatal(err)
	}
	if _, err := db.ExecContext(ctx, `PRAGMA foreign_keys = ON`); err != nil {
		t.Fatal(err)
	}
	assertForeignKeyCheckZero(t, db)
	return dbPath
}

func TestUpgradeLegacySchemaConvergesV10Database(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	buildV10LegacyDB(t, dir)
	// Fixture timestamp shared by the legacy schema and data rows.
	now := "2026-12-31T00:00:00.000000000Z"

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open v10 database: %v", err)
	}
	defer func() { _ = st.Close() }()

	if got := tableNamesList(t, st.writeDB); len(got) != 20 {
		t.Fatalf("tables after upgrade = %v", got)
	}
	for _, tbl := range []string{"chains", "chain_candidates", "chain_candidate_health", "node_access_path_health"} {
		var n int
		if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE name = ?`, tbl).Scan(&n); err != nil || n != 0 {
			t.Fatalf("legacy object %s still present: %d, %v", tbl, n, err)
		}
	}
	for _, col := range []string{"mode", "chain_id"} {
		has, err := tableHasColumn(ctx, st.writeDB, "entries", col)
		if err != nil || has {
			t.Fatalf("entries.%s present = %v, %v", col, has, err)
		}
	}
	if has, err := tableHasColumn(ctx, st.writeDB, "accounts", "target_chain_id"); err != nil || has {
		t.Fatalf("accounts.target_chain_id present = %v, %v", has, err)
	}
	wantEntryCols := []string{
		"id", "name", "listen_host", "port", "enabled", "strategy", "filter",
		"category_id", "system_slot", "failover", "listener_state", "listener_error",
		"listener_since", "created_at", "updated_at", "revision",
	}
	if got := tableColumnsList(t, st.writeDB, "entries"); !reflect.DeepEqual(got, wantEntryCols) {
		t.Fatalf("upgraded entries columns = %v, want %v", got, wantEntryCols)
	}
	accountsDDL, _ := tableDDL(ctx, st.writeDB, "accounts")
	compactAccounts := strings.ToLower(strings.Join(strings.Fields(accountsDDL), ""))
	if !strings.Contains(compactAccounts, "check(target_kindin('','node'))") || strings.Contains(compactAccounts, "'chain'") {
		t.Fatalf("upgraded accounts CHECK wrong: %s", accountsDDL)
	}
	thDDL, _ := tableDDL(ctx, st.writeDB, "target_health")
	compactTH := strings.ToLower(strings.Join(strings.Fields(thDDL), ""))
	if !strings.Contains(compactTH, "check(target_kind='node')") || strings.Contains(compactTH, "'chain'") || strings.Contains(compactTH, "'landing'") {
		t.Fatalf("upgraded target_health CHECK wrong: %s", thDDL)
	}
	wantTargetHealthCols := []string{
		"target_kind", "target_id", "latency_ms", "checked_at", "fail_streak",
		"last_error", "disabled_until", "updated_at",
	}
	if got := tableColumnsList(t, st.writeDB, "target_health"); !reflect.DeepEqual(got, wantTargetHealthCols) {
		t.Fatalf("upgraded target_health columns = %v, want %v", got, wantTargetHealthCols)
	}

	// Entry data preserved (fields, category_id, system_slot, failover, revision).
	type entrySnap struct {
		id         int64
		name, host string
		port       int64
		strategy   string
		catID      sql.NullInt64
		slot, fail string
		rev        int64
	}
	var e1, e2 entrySnap
	if err := st.writeDB.QueryRowContext(ctx, `SELECT id, name, listen_host, port, strategy, category_id, system_slot, failover, revision FROM entries WHERE id = 1`).
		Scan(&e1.id, &e1.name, &e1.host, &e1.port, &e1.strategy, &e1.catID, &e1.slot, &e1.fail, &e1.rev); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT id, name, listen_host, port, strategy, category_id, system_slot, failover, revision FROM entries WHERE id = 2`).
		Scan(&e2.id, &e2.name, &e2.host, &e2.port, &e2.strategy, &e2.catID, &e2.slot, &e2.fail, &e2.rev); err != nil {
		t.Fatal(err)
	}
	if e1.name != "e1" || e1.port != 1081 || e1.strategy != "rotate" || !e1.catID.Valid || e1.catID.Int64 != 5 || e1.rev != 3 {
		t.Fatalf("entry 1 fields changed: %+v", e1)
	}
	if e2.name != "e2" || e2.slot != "low_latency" || e2.fail != `{"rank_by":"country"}` || e2.rev != 1 {
		t.Fatalf("entry 2 fields changed: %+v", e2)
	}

	// Accounts: node/empty targets unchanged, chain target normalized to ''.
	rows, err := st.writeDB.QueryContext(ctx, `SELECT id, username, password, enabled, target_kind, target_node_key, revision FROM accounts ORDER BY id`)
	if err != nil {
		t.Fatal(err)
	}
	type accRow struct {
		id         int64
		user, pass string
		en         int64
		kind, nkey string
		rev        int64
	}
	var accs []accRow
	for rows.Next() {
		var a accRow
		if err := rows.Scan(&a.id, &a.user, &a.pass, &a.en, &a.kind, &a.nkey, &a.rev); err != nil {
			t.Fatal(err)
		}
		accs = append(accs, a)
	}
	_ = rows.Close()
	wantAccs := []accRow{
		{1, "u_node", "p1", 1, "node", "nk_target", 2},
		{2, "u_none", "p2", 1, "", "", 1},
		{3, "u_chain", "p3", 0, "", "", 4},
	}
	if !reflect.DeepEqual(accs, wantAccs) {
		t.Fatalf("accounts after upgrade = %+v, want %+v", accs, wantAccs)
	}

	// target_health keeps only the node row with its values; cooldown_until is
	// renamed disabled_until and the derived state/stale/source columns are gone.
	thRows, err := st.writeDB.QueryContext(ctx,
		`SELECT target_kind, target_id, latency_ms, checked_at, fail_streak, last_error, disabled_until FROM target_health ORDER BY target_id`)
	if err != nil {
		t.Fatal(err)
	}
	type thRow struct {
		kind, id, lastErr   string
		latency             int64
		checkedAt, disabled sql.NullString
		failStreak          int64
	}
	var ths []thRow
	for thRows.Next() {
		var r thRow
		if err := thRows.Scan(&r.kind, &r.id, &r.latency, &r.checkedAt, &r.failStreak, &r.lastErr, &r.disabled); err != nil {
			t.Fatal(err)
		}
		ths = append(ths, r)
	}
	_ = thRows.Close()
	if len(ths) != 1 {
		t.Fatalf("target_health rows after upgrade = %+v, want only the node row", ths)
	}
	gotTH := ths[0]
	if gotTH.kind != "node" || gotTH.id != "nk_land" || gotTH.latency != 42 || !gotTH.checkedAt.Valid || gotTH.checkedAt.String != now ||
		gotTH.failStreak != 1 || gotTH.lastErr != "probe failed" || !gotTH.disabled.Valid || gotTH.disabled.String != now {
		t.Fatalf("node target_health row after upgrade = %+v", gotTH)
	}

	// Marker and retired keys gone; unrelated KV and current control settings preserved.
	var markerCount int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE key = 'migration.node_access_tables'`).Scan(&markerCount); err != nil || markerCount != 0 {
		t.Fatalf("marker row still present: %d, %v", markerCount, err)
	}
	var otherKV string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = 'other_kv'`).Scan(&otherKV); err != nil || otherKV != "keep-me" {
		t.Fatalf("other_kv = %q, %v", otherKV, err)
	}
	var controlRaw string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = 'control'`).Scan(&controlRaw); err != nil {
		t.Fatal(err)
	}
	var ctrl map[string]any
	if err := json.Unmarshal([]byte(controlRaw), &ctrl); err != nil {
		t.Fatal(err)
	}
	for _, key := range []string{"auto_chain_tolerance_ms", "auto_chain_probe_interval_s", "node_access_tolerance_ms", "node_access_probe_interval_s"} {
		if _, ok := ctrl[key]; ok {
			t.Fatalf("%s still in control: %v", key, ctrl)
		}
	}
	if ctrl["relay_pool_size"] != float64(8) || ctrl["relay_max_latency_ms"] != float64(350) ||
		ctrl["custom_keep"] != "yes" || ctrl["revision"] != "set_keep" {
		t.Fatalf("other control settings not preserved: %v", ctrl)
	}
	s, err := st.GetSettings(ctx)
	if err != nil || s.RelayPoolSize != 8 || s.RelayMaxLatencyMS != 350 || s.RelayLandingMinLatencyMS != 700 || s.RelayScanIntervalS != 14400 {
		t.Fatalf("GetSettings after cleanup = %+v, %v", s, err)
	}

	// node_access_paths converges to one active path per landing: the fastest
	// active path (direct, 41ms) keeps its migrated latency/checked_at, other
	// active and inactive rows are dropped with the retired health table.
	var activePaths, inactivePaths int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE active = 1`).Scan(&activePaths); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE active = 0`).Scan(&inactivePaths); err != nil {
		t.Fatal(err)
	}
	if activePaths != 1 || inactivePaths != 0 {
		t.Fatalf("node_access_paths counts = active %d inactive %d, want 1/0", activePaths, inactivePaths)
	}
	var gotTag, gotChecked string
	var gotLatency int64
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT tag, latency_ms, checked_at FROM node_access_paths WHERE landing_node_key = 'nk_land' AND active = 1`).
		Scan(&gotTag, &gotLatency, &gotChecked); err != nil {
		t.Fatal(err)
	}
	if gotTag != "n:nk_land" || gotLatency != 41 || gotChecked != now {
		t.Fatalf("migrated active path = %s/%d/%s, want n:nk_land/41/%s", gotTag, gotLatency, gotChecked, now)
	}
	if has, err := tableExists(ctx, st.writeDB, "node_access_path_health"); err != nil || has {
		t.Fatalf("node_access_path_health still present = %v, %v", has, err)
	}
	var oneActiveIdx int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = 'idx_node_access_paths_one_active'`).Scan(&oneActiveIdx); err != nil || oneActiveIdx != 1 {
		t.Fatalf("one-active-path index missing: %d, %v", oneActiveIdx, err)
	}

	// schema_migrations collapsed to baseline, user_version = 1, FK clean and ON.
	var smCount, uv, fkOnWrite, fkOnRead int
	var smName string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT version, name FROM schema_migrations`).Scan(&uv, &smName); err != nil || uv != 1 || smName != "0001_init.sql" {
		t.Fatalf("schema_migrations row = %d %q, %v", uv, smName, err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations`).Scan(&smCount); err != nil || smCount != 1 {
		t.Fatalf("schema_migrations count = %d, %v", smCount, err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&uv); err != nil || uv != 1 {
		t.Fatalf("user_version = %d, %v", uv, err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fkOnWrite); err != nil || fkOnWrite != 1 {
		t.Fatalf("write pool foreign_keys = %d, %v; want 1", fkOnWrite, err)
	}
	if err := st.readDB.QueryRowContext(ctx, `PRAGMA foreign_keys`).Scan(&fkOnRead); err != nil || fkOnRead != 1 {
		t.Fatalf("read pool foreign_keys = %d, %v; want 1", fkOnRead, err)
	}
	assertForeignKeyCheckZero(t, st.writeDB)

	// Snapshot schema + settings before a second Open to prove idempotence.
	schemaDump := func() []string {
		srows, err := st.writeDB.QueryContext(ctx, `SELECT type || ':' || name || '=' || COALESCE(sql, '') FROM sqlite_master ORDER BY 1`)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = srows.Close() }()
		var out []string
		for srows.Next() {
			var s string
			if err := srows.Scan(&s); err != nil {
				t.Fatal(err)
			}
			out = append(out, s)
		}
		return out
	}
	beforeSchema := schemaDump()
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer func() { _ = st2.Close() }()
	need, err := needsLegacyBaselineUpgrade(ctx, st2.writeDB)
	if err != nil || need {
		t.Fatalf("needsLegacyBaselineUpgrade after first upgrade = %v, %v; want false", need, err)
	}
	rows2, err := st2.writeDB.QueryContext(ctx, `SELECT type || ':' || name || '=' || COALESCE(sql, '') FROM sqlite_master ORDER BY 1`)
	if err != nil {
		t.Fatal(err)
	}
	var afterSchema []string
	for rows2.Next() {
		var s string
		if err := rows2.Scan(&s); err != nil {
			t.Fatal(err)
		}
		afterSchema = append(afterSchema, s)
	}
	_ = rows2.Close()
	if !reflect.DeepEqual(beforeSchema, afterSchema) {
		t.Fatalf("schema changed on second Open")
	}
	// Clean a fresh temporary write via store API on the reopened store.
	e3, err := st2.CreateEntry(ctx, domain.Entry{
		Name: "post-clean", ListenHost: "127.0.0.1", Port: 2080, Enabled: true, Strategy: domain.StrategyRotate,
	})
	if err != nil {
		t.Fatalf("CreateEntry after upgrade: %v", err)
	}
	aNew, err := st2.CreateAccount(ctx, domain.Account{
		EntryID: e3.ID, Username: "bob", Enabled: true,
	}, "pw")
	if err != nil {
		t.Fatalf("CreateAccount after upgrade: %v", err)
	}
	if _, err := st2.UpdateAccount(ctx, e3.ID, aNew.ID, aNew.Revision, func(a *domain.Account) error {
		a.Username = "bob2"
		return nil
	}); err != nil {
		t.Fatalf("UpdateAccount after upgrade: %v", err)
	}
	// Cascade from entries -> accounts still works after rebuild.
	if err := st2.DeleteEntry(ctx, e3.ID, "1"); err != nil {
		t.Fatalf("DeleteEntry after upgrade: %v", err)
	}
	if _, err := st2.GetAccount(ctx, e3.ID, aNew.ID); err == nil {
		t.Fatalf("account not cascaded on entry delete")
	}
	// Landing + paths + health writable after upgrade.
	land, err := st2.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_post_land"})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding after upgrade: %v", err)
	}
	nowT := time.Now().UTC()
	if _, err := st2.ReplaceNodeAccessPaths(ctx, "nk_post_land", land.Revision, []domain.NodeAccessPath{naTestPath("nk_post_land")}, &nowT); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths after upgrade: %v", err)
	}
	postLatency := int64(55)
	if ok, err := st2.SetNodeAccessPathSample(ctx, "nk_post_land", "n:nk_post_land", &postLatency, nowT); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample after upgrade = %v, %v", ok, err)
	}
	if _, err := st2.UpdateNodeHealth(ctx, "nk_target", func(h *domain.Health) error {
		h.FailStreak = 0
		h.DisabledUntil = nil
		return nil
	}); err != nil {
		t.Fatalf("UpdateNodeHealth after upgrade: %v", err)
	}
}

func TestUpgradeLegacySchemaRejectsPreBaselineDatabase(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	dbPath := buildV10LegacyDB(t, dir)

	// Drop the 0010 tables (with FK off) to simulate an unsupported pre-v10 DB.
	raw, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := raw.Exec(`PRAGMA foreign_keys = OFF`); err != nil {
		t.Fatal(err)
	}
	for _, tbl := range []string{"node_access_path_health", "node_access_paths", "node_access_landings"} {
		if _, err := raw.Exec(`DROP TABLE ` + tbl); err != nil {
			t.Fatalf("drop %s: %v", tbl, err)
		}
	}
	_ = raw.Close()

	st, err := Open(dir)
	if err == nil {
		_ = st.Close()
		t.Fatal("Open on pre-v10 database without node_access tables unexpectedly succeeded")
	}
	if !strings.Contains(err.Error(), "v2026.12.31") || !strings.Contains(err.Error(), "unsupported") {
		t.Fatalf("error = %v, want clear unsupported pre-v10 message mentioning v2026.12.31", err)
	}

	// Verify the failed cleanup rolled back completely: chains, legacy entries
	// columns, schema_migrations 2..10 and user_version=10 are all untouched.
	chk, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = chk.Close() }()
	var chainsN, migN, uv int
	if err := chk.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name = 'chains'`).Scan(&chainsN); err != nil || chainsN != 1 {
		t.Fatalf("chains table missing after failed upgrade: %d, %v", chainsN, err)
	}
	if err := chk.QueryRow(`SELECT COUNT(*) FROM schema_migrations WHERE version <> 1`).Scan(&migN); err != nil || migN != 9 {
		t.Fatalf("schema_migrations changed on failed upgrade: %d, %v", migN, err)
	}
	if err := chk.QueryRow(`PRAGMA user_version`).Scan(&uv); err != nil || uv != 10 {
		t.Fatalf("user_version changed on failed upgrade: %d, %v", uv, err)
	}
	hasMode, err := tableHasColumn(context.Background(), chk, "entries", "mode")
	if err != nil || !hasMode {
		t.Fatalf("entries.mode removed on failed upgrade: %v, %v", hasMode, err)
	}
}

func TestUpgradeLegacyForeignKeyIntegrity(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	buildV10LegacyDB(t, dir)

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()

	assertForeignKeyCheckZero(t, st.writeDB)
	assertForeignKeyCheckZero(t, st.readDB)

	// FK enforcement is active on the rebuilt tables: an orphan account and a
	// forbidden target_kind='chain' row are both rejected.
	if _, err := st.writeDB.ExecContext(ctx,
		`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, created_at, updated_at, revision)
		 VALUES (999999, 'orphan', 'x', 1, '', '', 't', 't', 1)`); err == nil {
		t.Fatal("orphan account entry_id accepted: FK not enforced")
	}
	if _, err := st.writeDB.ExecContext(ctx,
		`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, created_at, updated_at, revision)
		 VALUES (1, 'badkind', 'x', 1, 'chain', '', 't', 't', 1)`); err == nil {
		t.Fatal("target_kind='chain' accepted: CHECK not enforced")
	}
	for _, kind := range []string{"chain", "landing"} {
		if _, err := st.writeDB.ExecContext(ctx,
			`INSERT INTO target_health (target_kind, target_id, latency_ms, checked_at, fail_streak, last_error, disabled_until, updated_at)
			 VALUES (?, 'x', NULL, NULL, 0, '', NULL, 't')`, kind); err == nil {
			t.Fatalf("target_health target_kind=%q accepted: CHECK not enforced", kind)
		}
	}
	assertForeignKeyCheckZero(t, st.writeDB)
}

func containsString(list []string, want string) bool {
	for _, s := range list {
		if s == want {
			return true
		}
	}
	return false
}

// TestUpgradeDropsLegacyPathRankColumnPreservingRows verifies that a baseline
// database still carrying the retired rank column and the retired path-health
// table is rebuilt: the chosen active path keeps its migrated latency/checked_at
// and paths_updated_at, extra active/inactive rows are dropped, indexes are
// recreated and the retired health table is removed.
func TestUpgradeDropsLegacyPathRankColumnPreservingRows(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 12, 31, 0, 0, 0, 0, time.UTC)
	checked := at.Add(time.Minute)
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE node_access_landings SET paths_updated_at = ? WHERE landing_node_key = 'nk_l'`, fmtTime(at)); err != nil {
		t.Fatal(err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	dbPath := filepath.Join(dir, DBFileName)
	raw, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatal(err)
	}
	raw.SetMaxOpenConns(1)
	stmts := []string{
		`PRAGMA foreign_keys = OFF`,
		`DROP INDEX IF EXISTS idx_node_access_paths_one_active`,
		`DROP TABLE node_access_paths`,
		`CREATE TABLE node_access_paths (
			landing_node_key TEXT NOT NULL REFERENCES node_access_landings(landing_node_key) ON DELETE CASCADE,
			relay_node_key TEXT NOT NULL DEFAULT '', hops TEXT NOT NULL DEFAULT '[]', tag TEXT NOT NULL,
			active INTEGER NOT NULL DEFAULT 1 CHECK (active IN (0, 1)),
			created_at TEXT NOT NULL, updated_at TEXT NOT NULL,
			` + legacyPathRankColumn + ` INTEGER NOT NULL DEFAULT 0 CHECK (` + legacyPathRankColumn + ` BETWEEN 0 AND 4),
			PRIMARY KEY (landing_node_key, tag))`,
		`CREATE TABLE node_access_path_health (
			landing_node_key TEXT NOT NULL, tag TEXT NOT NULL,
			state TEXT NOT NULL DEFAULT 'unknown' CHECK (state IN ('unknown', 'healthy', 'degraded', 'down')),
			latency_ms INTEGER, ewma_ms REAL NOT NULL DEFAULT 0, p95_ms REAL NOT NULL DEFAULT 0,
			jitter_ms REAL NOT NULL DEFAULT 0, success_count INTEGER NOT NULL DEFAULT 0,
			failure_count INTEGER NOT NULL DEFAULT 0, consecutive_failures INTEGER NOT NULL DEFAULT 0,
			sample_count INTEGER NOT NULL DEFAULT 0, last_error TEXT NOT NULL DEFAULT '',
			checked_at TEXT, stale INTEGER NOT NULL DEFAULT 0 CHECK (stale IN (0, 1)),
			source TEXT NOT NULL DEFAULT '', cooldown_until TEXT, updated_at TEXT NOT NULL,
			recent_samples TEXT NOT NULL DEFAULT '[]', PRIMARY KEY (landing_node_key, tag))`,
		`INSERT INTO node_access_paths (landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at, ` + legacyPathRankColumn + `)
		 VALUES ('nk_l', '', '["nk_l"]', 'n:nk_l', 1, '` + fmtTime(at) + `', '` + fmtTime(at) + `', 2)`,
		`INSERT INTO node_access_paths (landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at, ` + legacyPathRankColumn + `)
		 VALUES ('nk_l', 'nk_r', '["nk_r","nk_l"]', 'p:nk_r/nk_l', 1, '` + fmtTime(at) + `', '` + fmtTime(at) + `', 1)`,
		`INSERT INTO node_access_paths (landing_node_key, relay_node_key, hops, tag, active, created_at, updated_at, ` + legacyPathRankColumn + `)
		 VALUES ('nk_l', 'nk_old', '["nk_old","nk_l"]', 'p:nk_old/nk_l', 0, '` + fmtTime(at) + `', '` + fmtTime(at) + `', 0)`,
		`INSERT INTO node_access_path_health (landing_node_key, tag, state, latency_ms, ewma_ms, checked_at, updated_at, recent_samples)
		 VALUES ('nk_l', 'n:nk_l', 'healthy', 41, 41.5, '` + fmtTime(checked) + `', '` + fmtTime(checked) + `', '[{"at":"` + fmtTime(checked) + `","latency_ms":41,"ok":true}]')`,
		`INSERT INTO node_access_path_health (landing_node_key, tag, state, latency_ms, ewma_ms, checked_at, updated_at)
		 VALUES ('nk_l', 'p:nk_r/nk_l', 'healthy', 120, 120, '` + fmtTime(checked) + `', '` + fmtTime(checked) + `')`,
		`INSERT INTO node_access_path_health (landing_node_key, tag, state, latency_ms, ewma_ms, checked_at, updated_at)
		 VALUES ('nk_l', 'p:nk_old/nk_l', 'down', 999, 999, '` + fmtTime(checked) + `', '` + fmtTime(checked) + `')`,
		`PRAGMA foreign_keys = ON`,
	}
	for _, stmt := range stmts {
		if _, err := raw.ExecContext(ctx, stmt); err != nil {
			t.Fatalf("build legacy paths fixture: %v\n%s", err, stmt)
		}
	}
	if err := raw.Close(); err != nil {
		t.Fatal(err)
	}

	upgraded, err := Open(dir)
	if err != nil {
		t.Fatalf("Open legacy database with rank column: %v", err)
	}
	defer func() { _ = upgraded.Close() }()

	if has, err := tableHasColumn(ctx, upgraded.writeDB, "node_access_paths", legacyPathRankColumn); err != nil || has {
		t.Fatalf("retired column still present = %v, %v", has, err)
	}
	if has, err := tableHasColumn(ctx, upgraded.writeDB, "node_access_paths", "latency_ms"); err != nil || !has {
		t.Fatalf("latency_ms column missing = %v, %v", has, err)
	}
	if has, err := tableHasColumn(ctx, upgraded.writeDB, "node_access_paths", "checked_at"); err != nil || !has {
		t.Fatalf("checked_at column missing = %v, %v", has, err)
	}
	if has, err := tableExists(ctx, upgraded.writeDB, "node_access_path_health"); err != nil || has {
		t.Fatalf("retired path-health table still present = %v, %v", has, err)
	}
	paths, err := upgraded.ListNodeAccessPaths(ctx, "nk_l")
	if err != nil || len(paths) != 1 || paths[0].Tag != "n:nk_l" || !paths[0].Active {
		t.Fatalf("active paths after rebuild = %+v, %v", paths, err)
	}
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 41 || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(checked) {
		t.Fatalf("migrated active path sample = %+v, want 41ms at %v", paths[0], checked)
	}
	var inactive int
	if err := upgraded.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE active = 0`).Scan(&inactive); err != nil || inactive != 0 {
		t.Fatalf("inactive paths after rebuild = %d, %v; want 0 (migration keeps only the chosen active path)", inactive, err)
	}
	gotLanding, err := upgraded.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil || gotLanding.PathsUpdatedAt == nil || !gotLanding.PathsUpdatedAt.Equal(at) {
		t.Fatalf("paths_updated_at after rebuild = %+v, %v", gotLanding, err)
	}
	for _, idx := range []string{"idx_node_access_paths_landing_active", "idx_node_access_paths_relay", "idx_node_access_paths_one_active"} {
		var n int
		if err := upgraded.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type = 'index' AND name = ?`, idx).Scan(&n); err != nil || n != 1 {
			t.Fatalf("index %s missing after rebuild: n=%d err=%v", idx, n, err)
		}
	}
	assertForeignKeyCheckZero(t, upgraded.writeDB)
	if need, err := needsLegacyBaselineUpgrade(ctx, upgraded.writeDB); err != nil || need {
		t.Fatalf("needsLegacyBaselineUpgrade after rebuild = %v, %v", need, err)
	}
}
