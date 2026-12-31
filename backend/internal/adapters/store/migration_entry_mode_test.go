package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestMigration0008EntryModeRemoval builds a real pre-0008 database (migrations
// 0001..0007 plus the columns ensureColumns added for the previous build),
// inserts legacy rows with the old shape (entries.mode/chain_id and chain
// account targets are written with raw SQL because the new domain types no
// longer carry them), then opens the store so migration 0008 and
// migrateLegacyChainAccountTargets run, and verifies the migrated data:
//
//   - empty/blank entry strategies become rotate, the others stay unchanged;
//   - every entry is mode='random' with chain_id=NULL (deprecated columns kept);
//   - fixed-chain account targets move to the last stored hop;
//   - node-chain account targets move to chains.landing_node_key, not hops;
//   - auto-chain, dangling-chain and untargeted accounts end with no target;
//   - the entries table is not rebuilt and every account survives;
//   - migration 0009 then deletes every legacy user-managed chain row.
func TestMigration0008EntryModeRemoval(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatalf("mkdir data dir: %v", err)
	}
	dbPath := filepath.Join(dir, DBFileName)

	db, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatalf("open legacy db: %v", err)
	}
	db.SetMaxOpenConns(1)
	if err := db.PingContext(ctx); err != nil {
		t.Fatalf("ping legacy db: %v", err)
	}

	// Apply only migrations 0001..0007 and record them, exactly like a store
	// that was last opened before 0008 existed.
	files, err := loadMigrations()
	if err != nil {
		t.Fatalf("load migrations: %v", err)
	}
	if _, err := db.ExecContext(ctx, `CREATE TABLE IF NOT EXISTS schema_migrations (
		version    INTEGER PRIMARY KEY,
		name       TEXT NOT NULL,
		applied_at TEXT NOT NULL
	)`); err != nil {
		t.Fatalf("create schema_migrations: %v", err)
	}
	applied := 0
	for _, f := range files {
		if f.version >= 8 {
			continue
		}
		tx, err := db.BeginTx(ctx, nil)
		if err != nil {
			t.Fatalf("begin migration %s: %v", f.name, err)
		}
		if _, err := tx.ExecContext(ctx, f.body); err != nil {
			_ = tx.Rollback()
			t.Fatalf("apply migration %s: %v", f.name, err)
		}
		if _, err := tx.ExecContext(ctx,
			`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`,
			f.version, f.name, fmtTime(nowUTC())); err != nil {
			_ = tx.Rollback()
			t.Fatalf("record migration %s: %v", f.name, err)
		}
		if err := tx.Commit(); err != nil {
			t.Fatalf("commit migration %s: %v", f.name, err)
		}
		applied++
	}
	if applied != 7 {
		t.Fatalf("pre-0008 migrations applied = %d, want 7", applied)
	}
	// The previous build ran ensureColumns on every open; that is where
	// chains.mode / chains.landing_node_key (and the other added columns) come
	// from before migration 0008 exists.
	if err := ensureColumns(ctx, db); err != nil {
		t.Fatalf("ensureColumns on legacy db: %v", err)
	}

	ts := fmtTime(nowUTC())
	insert := func(query string, args ...any) int64 {
		t.Helper()
		res, err := db.ExecContext(ctx, query, args...)
		if err != nil {
			t.Fatalf("insert legacy row: %v\nquery: %s", err, query)
		}
		id, err := res.LastInsertId()
		if err != nil {
			t.Fatalf("last insert id: %v", err)
		}
		return id
	}

	// Legacy chains: fixed (two hops, the last is the exit node), node (fixed
	// landing node different from its hops view), auto (no fixed exit), and a
	// chain that is deleted below to leave a dangling account target.
	fixedID := insert(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key)
		VALUES ('legacy-fixed', 1, ?, ?, ?, 1, 'fixed', '')`,
		`["nk_fix_hop","nk_fixed_exit"]`, ts, ts)
	nodeID := insert(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key)
		VALUES ('legacy-node', 1, ?, ?, ?, 1, 'node', ?)`,
		`["nk_node_hop"]`, ts, ts, "nk_land")
	autoID := insert(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key)
		VALUES ('legacy-auto', 1, ?, ?, ?, 1, 'auto', '')`,
		`["nk_auto_hop"]`, ts, ts)
	goneID := insert(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key)
		VALUES ('legacy-gone', 1, ?, ?, ?, 1, 'fixed', '')`,
		`["nk_gone"]`, ts, ts)

	// Legacy entries: empty and blank strategies become rotate; explicit
	// strategies stay as stored. Modes cover the previously allowed values and
	// every entry references a chain through the foreign key.
	idDefault := insert(`INSERT INTO entries (name, listen_host, port, enabled, mode, strategy, chain_id, created_at, updated_at, revision)
		VALUES ('e-default', '127.0.0.1', 30001, 1, 'specify', '', NULL, ?, ?, 1)`, ts, ts)
	idLeast := insert(`INSERT INTO entries (name, listen_host, port, enabled, mode, strategy, chain_id, created_at, updated_at, revision)
		VALUES ('e-least', '127.0.0.1', 30002, 1, 'sticky', 'least_conn', ?, ?, ?, 1)`, fixedID, ts, ts)
	idRandom := insert(`INSERT INTO entries (name, listen_host, port, enabled, mode, strategy, chain_id, created_at, updated_at, revision)
		VALUES ('e-random', '127.0.0.1', 30003, 1, 'chain', 'random', ?, ?, ?, 1)`, nodeID, ts, ts)
	idRotate := insert(`INSERT INTO entries (name, listen_host, port, enabled, mode, strategy, chain_id, created_at, updated_at, revision)
		VALUES ('e-rotate', '127.0.0.1', 30004, 1, 'chain', 'rotate', ?, ?, ?, 1)`, autoID, ts, ts)
	idBlank := insert(`INSERT INTO entries (name, listen_host, port, enabled, mode, strategy, chain_id, created_at, updated_at, revision)
		VALUES ('e-blank', '127.0.0.1', 30005, 1, 'random', '   ', NULL, ?, ?, 1)`, ts, ts)

	// Legacy accounts: fixed chain, node chain, auto chain, dangling chain,
	// an already node-bound target and an account without any target.
	accFixed := insert(`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, 'alice', 'pw', 1, 'chain', '', ?, ?, ?, 1)`, idDefault, fixedID, ts, ts)
	accNode := insert(`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, 'bob', 'pw', 1, 'chain', '', ?, ?, ?, 1)`, idDefault, nodeID, ts, ts)
	accAuto := insert(`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, 'carol', 'pw', 1, 'chain', '', ?, ?, ?, 1)`, idDefault, autoID, ts, ts)
	accMissing := insert(`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, 'dave', 'pw', 1, 'chain', '', ?, ?, ?, 1)`, idDefault, goneID, ts, ts)
	accNodeTarget := insert(`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, 'erin', 'pw', 1, 'node', 'nk_existing', NULL, ?, ?, 1)`, idDefault, ts, ts)
	accUntargeted := insert(`INSERT INTO accounts (entry_id, username, password, enabled, target_kind, target_node_key, target_chain_id, created_at, updated_at, revision)
		VALUES (?, 'frank', 'pw', 1, '', '', NULL, ?, ?, 1)`, idDefault, ts, ts)

	if _, err := db.ExecContext(ctx, `DELETE FROM chains WHERE id = ?`, goneID); err != nil {
		t.Fatalf("delete dangling chain: %v", err)
	}
	// ON DELETE SET NULL leaves target_kind='chain' with a NULL chain reference.
	var danglingKind string
	var danglingChain sql.NullInt64
	if err := db.QueryRowContext(ctx,
		`SELECT target_kind, target_chain_id FROM accounts WHERE id = ?`, accMissing).
		Scan(&danglingKind, &danglingChain); err != nil {
		t.Fatalf("read dangling legacy account: %v", err)
	}
	if danglingKind != "chain" || danglingChain.Valid {
		t.Fatalf("dangling legacy account = kind %q chain %v, want chain/NULL", danglingKind, danglingChain)
	}

	var entriesSQLBefore string
	if err := db.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'entries'`).
		Scan(&entriesSQLBefore); err != nil {
		t.Fatalf("read entries schema before migration: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatalf("close legacy db: %v", err)
	}

	// Opening the store runs migration 0008, ensureColumns and the legacy
	// account-target pass (which needs chains.mode/landing_node_key).
	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open after pre-0008 fixture: %v", err)
	}

	var entriesSQLAfter string
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT sql FROM sqlite_master WHERE type = 'table' AND name = 'entries'`).
		Scan(&entriesSQLAfter); err != nil {
		t.Fatalf("read entries schema after migration: %v", err)
	}
	if entriesSQLAfter != entriesSQLBefore {
		t.Fatalf("entries table was rebuilt by migration 0008:\nbefore: %s\nafter:  %s", entriesSQLBefore, entriesSQLAfter)
	}
	for _, col := range []string{"mode", "chain_id"} {
		has, err := tableHasColumn(ctx, st.writeDB, "entries", col)
		if err != nil || !has {
			t.Fatalf("deprecated entries.%s column dropped (has=%v, err=%v)", col, has, err)
		}
	}
	var version8 int
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT COUNT(*) FROM schema_migrations WHERE version = 8`).Scan(&version8); err != nil || version8 != 1 {
		t.Fatalf("schema_migrations version 8 count = %d, %v; want 1", version8, err)
	}

	// Entries: strategies normalised, mode='random', chain_id=NULL, ids kept.
	wantEntries := []struct {
		id       int64
		name     string
		strategy string
	}{
		{idDefault, "e-default", "rotate"},
		{idLeast, "e-least", "least_conn"},
		{idRandom, "e-random", "random"},
		{idRotate, "e-rotate", "rotate"},
		{idBlank, "e-blank", "rotate"},
	}
	rows, err := st.readDB.QueryContext(ctx,
		`SELECT id, name, strategy, mode, chain_id FROM entries ORDER BY id`)
	if err != nil {
		t.Fatalf("read migrated entries: %v", err)
	}
	gotEntries := 0
	for rows.Next() {
		var id int64
		var name, strategy, mode string
		var chainID sql.NullInt64
		if err := rows.Scan(&id, &name, &strategy, &mode, &chainID); err != nil {
			_ = rows.Close()
			t.Fatalf("scan migrated entry: %v", err)
		}
		if gotEntries >= len(wantEntries) {
			_ = rows.Close()
			t.Fatalf("migrated entries has more rows than the %d inserted", len(wantEntries))
		}
		want := wantEntries[gotEntries]
		if id != want.id || name != want.name || strategy != want.strategy {
			_ = rows.Close()
			t.Fatalf("entry %d = id %d name %q strategy %q, want id %d name %q strategy %q",
				gotEntries, id, name, strategy, want.id, want.name, want.strategy)
		}
		if mode != "random" || chainID.Valid {
			_ = rows.Close()
			t.Fatalf("entry %q deprecated columns = mode %q chain_id %v, want random/NULL", name, mode, chainID)
		}
		gotEntries++
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatalf("iterate migrated entries: %v", err)
	}
	_ = rows.Close()
	if gotEntries != len(wantEntries) {
		t.Fatalf("migrated entries = %d, want %d", gotEntries, len(wantEntries))
	}
	listed, err := st.ListEntries(ctx)
	if err != nil || len(listed) != len(wantEntries) {
		t.Fatalf("ListEntries after migration = %d, %v; want %d", len(listed), err, len(wantEntries))
	}
	for i, e := range listed {
		if e.ID != wantEntries[i].id || e.Strategy != domain.Strategy(wantEntries[i].strategy) {
			t.Fatalf("ListEntries[%d] = id %d strategy %q, want id %d strategy %q",
				i, e.ID, e.Strategy, wantEntries[i].id, wantEntries[i].strategy)
		}
	}

	// Accounts: converted targets, same ids, same entry, no chain reference.
	wantAccounts := []struct {
		id       int64
		username string
		kind     string
		nodeKey  string
	}{
		{accFixed, "alice", "node", "nk_fixed_exit"},
		{accNode, "bob", "node", "nk_land"},
		{accAuto, "carol", "", ""},
		{accMissing, "dave", "", ""},
		{accNodeTarget, "erin", "node", "nk_existing"},
		{accUntargeted, "frank", "", ""},
	}
	rows, err = st.readDB.QueryContext(ctx,
		`SELECT id, entry_id, username, target_kind, target_node_key, target_chain_id FROM accounts ORDER BY id`)
	if err != nil {
		t.Fatalf("read migrated accounts: %v", err)
	}
	gotAccounts := 0
	for rows.Next() {
		var id, entryID int64
		var username, kind, nodeKey string
		var chainID sql.NullInt64
		if err := rows.Scan(&id, &entryID, &username, &kind, &nodeKey, &chainID); err != nil {
			_ = rows.Close()
			t.Fatalf("scan migrated account: %v", err)
		}
		if gotAccounts >= len(wantAccounts) {
			_ = rows.Close()
			t.Fatalf("migrated accounts has more rows than the %d inserted", len(wantAccounts))
		}
		want := wantAccounts[gotAccounts]
		if id != want.id || entryID != idDefault || username != want.username {
			_ = rows.Close()
			t.Fatalf("account %d = id %d entry %d username %q, want id %d entry %d username %q",
				gotAccounts, id, entryID, username, want.id, idDefault, want.username)
		}
		if kind != want.kind || nodeKey != want.nodeKey || chainID.Valid {
			_ = rows.Close()
			t.Fatalf("account %q target = kind %q node %q chain %v, want kind %q node %q chain NULL",
				username, kind, nodeKey, chainID, want.kind, want.nodeKey)
		}
		gotAccounts++
	}
	if err := rows.Err(); err != nil {
		_ = rows.Close()
		t.Fatalf("iterate migrated accounts: %v", err)
	}
	_ = rows.Close()
	if gotAccounts != len(wantAccounts) {
		t.Fatalf("migrated accounts = %d, want %d", gotAccounts, len(wantAccounts))
	}
	accounts, err := st.ListAccounts(ctx, idDefault)
	if err != nil || len(accounts) != len(wantAccounts) {
		t.Fatalf("ListAccounts after migration = %d, %v; want %d", len(accounts), err, len(wantAccounts))
	}
	wantTargets := map[string]domain.NodeKey{
		"alice": "nk_fixed_exit",
		"bob":   "nk_land",
		"erin":  "nk_existing",
	}
	for _, a := range accounts {
		want, bound := wantTargets[a.Username]
		switch {
		case bound && (a.Target == nil || a.Target.NodeKey != want):
			t.Errorf("ListAccounts %s target = %+v, want %q", a.Username, a.Target, want)
		case !bound && a.Target != nil:
			t.Errorf("ListAccounts %s target = %+v, want cleared", a.Username, a.Target)
		}
	}

	// Every legacy chain is user-managed (managed defaults to 0), so migration
	// 0009 removed all of them after the account targets were converted.
	var chainCount int
	if err := st.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains`).Scan(&chainCount); err != nil || chainCount != 0 {
		t.Fatalf("chains after migration = %d, %v; want 0", chainCount, err)
	}
	for _, id := range []int64{fixedID, nodeID, autoID} {
		var rows int
		if err := st.readDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = ?`, id).Scan(&rows); err != nil || rows != 0 {
			t.Fatalf("legacy chain %d rows = %d, %v; want 0", id, rows, err)
		}
	}
	var version int
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil || version != schemaVersion(t) {
		t.Fatalf("user_version = %d, %v; want %d", version, err, schemaVersion(t))
	}

	if err := st.Close(); err != nil {
		t.Fatalf("close migrated store: %v", err)
	}
	// Reopening reruns the idempotent account-target pass; nothing may change.
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen migrated store: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	var count int
	if err := reopened.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM accounts`).Scan(&count); err != nil || count != len(wantAccounts) {
		t.Fatalf("accounts after reopen = %d, %v; want %d", count, err, len(wantAccounts))
	}
	var kind, nodeKey string
	if err := reopened.writeDB.QueryRowContext(ctx,
		`SELECT target_kind, target_node_key FROM accounts WHERE id = ?`, accFixed).Scan(&kind, &nodeKey); err != nil {
		t.Fatalf("read alice after reopen: %v", err)
	}
	if kind != "node" || nodeKey != "nk_fixed_exit" {
		t.Fatalf("alice after reopen = kind %q node %q, want node/nk_fixed_exit", kind, nodeKey)
	}
}
