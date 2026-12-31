package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"strconv"
	"testing"
)

// TestMigration0009RemovesManualChainsKeepsManagedData builds a database at
// schema version 8 with the Go-added chain columns already present (the state
// immediately before migration 0009), seeds one manual chain and one managed
// chain with candidates, candidate health and target health, then opens it and
// checks that only the manual chain's data is removed. The legacy managed rows
// stay intact and are copied once into the node-access tables by migration
// 0010's Go pass.
func TestMigration0009RemovesManualChainsKeepsManagedData(t *testing.T) {
	ctx := context.Background()
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqliteDSN(filepath.Join(dir, DBFileName), writeParam))
	if err != nil {
		t.Fatal(err)
	}
	now := "2026-12-18T00:00:00.000000000Z"
	for _, name := range []string{
		"migrations/0001_init.sql", "migrations/0002_dns_geo.sql", "migrations/0003_auto_chain.sql",
		"migrations/0004_node_quality.sql", "migrations/0005_entry_categories.sql",
		"migrations/0006_node_reachability.sql", "migrations/0007_port_pool_failover.sql",
		"migrations/0008_entry_mode_removal.sql",
	} {
		body, err := migrationFS.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(body)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
	if _, err := db.Exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	for i := 1; i <= 8; i++ {
		if _, err := db.Exec(`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`, i, "legacy", now); err != nil {
			t.Fatal(err)
		}
	}
	// ensureColumns is the Go step that adds chains.managed / landing_node_key
	// and the other chain columns; a real pre-0009 database has already run it.
	if err := ensureColumns(ctx, db); err != nil {
		t.Fatalf("ensureColumns: %v", err)
	}
	manualID, err := db.Exec(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key, managed)
		VALUES ('legacy-fixed', 1, '["nk_a"]', ?, ?, 1, 'fixed', '', 0)`, now, now)
	if err != nil {
		t.Fatalf("insert manual chain: %v", err)
	}
	manualChainID, _ := manualID.LastInsertId()
	managedID, err := db.Exec(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision, mode, landing_node_key, managed)
		VALUES ('node-access:nk_l', 1, '[]', ?, ?, 1, 'node', 'nk_l', 1)`, now, now)
	if err != nil {
		t.Fatalf("insert managed chain: %v", err)
	}
	managedChainID, _ := managedID.LastInsertId()
	for _, c := range []struct {
		id   int64
		hops string
		path string
	}{
		{manualChainID, `["nk_a"]`, "manual-path"},
		{managedChainID, `["nk_a","nk_l"]`, "managed-path"},
	} {
		if _, err := db.Exec(`INSERT INTO chain_candidates (chain_id, slot, hops, path_key, active, created_at, updated_at)
			VALUES (?, 0, ?, ?, 1, ?, ?)`, c.id, c.hops, c.path, now, now); err != nil {
			t.Fatalf("insert candidate %d: %v", c.id, err)
		}
		if _, err := db.Exec(`INSERT INTO chain_candidate_health (chain_id, path_key, state, updated_at)
			VALUES (?, ?, 'healthy', ?)`, c.id, c.path, now); err != nil {
			t.Fatalf("insert candidate health %d: %v", c.id, err)
		}
		if _, err := db.Exec(`INSERT INTO target_health (target_kind, target_id, state, updated_at)
			VALUES ('chain', ?, 'healthy', ?)`, strconv.FormatInt(c.id, 10), now); err != nil {
			t.Fatalf("insert target health %d: %v", c.id, err)
		}
	}
	if _, err := db.Exec(`INSERT INTO target_health (target_kind, target_id, state, updated_at)
		VALUES ('node', 'nk_a', 'healthy', ?)`, now); err != nil {
		t.Fatalf("insert node target health: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	defer func() { _ = st.Close() }()
	var version int
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil || version != schemaVersion(t) {
		t.Fatalf("user_version = %d, %v; want %d", version, err, schemaVersion(t))
	}
	var migrations int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = 9`).Scan(&migrations); err != nil || migrations != 1 {
		t.Fatalf("schema_migrations 9 = %d, %v; want 1", migrations, err)
	}
	var manualChains int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = ?`, manualChainID).Scan(&manualChains); err != nil || manualChains != 0 {
		t.Fatalf("manual chain rows = %d, %v; want 0", manualChains, err)
	}
	var managedFlag int
	var managedLanding string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT managed, landing_node_key FROM chains WHERE id = ?`, managedChainID).Scan(&managedFlag, &managedLanding); err != nil || managedFlag != 1 || managedLanding != "nk_l" {
		t.Fatalf("managed chain row = managed %d landing %q, %v; want 1/nk_l", managedFlag, managedLanding, err)
	}
	var managedCands, managedHealth int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates WHERE chain_id = ?`, managedChainID).Scan(&managedCands); err != nil || managedCands != 1 {
		t.Fatalf("managed candidate rows = %d, %v; want 1", managedCands, err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidate_health WHERE chain_id = ?`, managedChainID).Scan(&managedHealth); err != nil || managedHealth != 1 {
		t.Fatalf("managed candidate health rows = %d, %v; want 1", managedHealth, err)
	}
	// Migration 0010 copies the surviving node chain into the node-access
	// tables once; legacy rows are only read, never modified or deleted.
	var version10 int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = 10`).Scan(&version10); err != nil || version10 != 1 {
		t.Fatalf("schema_migrations 10 = %d, %v; want 1", version10, err)
	}
	var migratedLandings int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = 'nk_l'`).Scan(&migratedLandings); err != nil || migratedLandings != 1 {
		t.Fatalf("migrated landings = %d, %v; want 1", migratedLandings, err)
	}
	var manualCands, manualHealth, manualTarget, managedTarget, nodeTarget int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates WHERE chain_id = ?`, manualChainID).Scan(&manualCands); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidate_health WHERE chain_id = ?`, manualChainID).Scan(&manualHealth); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM target_health WHERE target_kind = 'chain' AND target_id = ?`, strconv.FormatInt(manualChainID, 10)).Scan(&manualTarget); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM target_health WHERE target_kind = 'chain' AND target_id = ?`, strconv.FormatInt(managedChainID, 10)).Scan(&managedTarget); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM target_health WHERE target_kind = 'node' AND target_id = 'nk_a'`).Scan(&nodeTarget); err != nil {
		t.Fatal(err)
	}
	if manualCands != 0 || manualHealth != 0 || manualTarget != 0 {
		t.Fatalf("manual data left: candidates=%d health=%d target_health=%d", manualCands, manualHealth, manualTarget)
	}
	if managedTarget != 1 || nodeTarget != 1 {
		t.Fatalf("unrelated target_health removed: managed=%d node=%d", managedTarget, nodeTarget)
	}

	// Reopening is idempotent and preserves the managed rows.
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	reopened, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = reopened.Close() }()
	var reopenedChains, reopenedCands, reopenedLandings int
	if err := reopened.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = ?`, managedChainID).Scan(&reopenedChains); err != nil || reopenedChains != 1 {
		t.Fatalf("managed chain rows after reopen = %d, %v; want 1", reopenedChains, err)
	}
	if err := reopened.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates WHERE chain_id = ?`, managedChainID).Scan(&reopenedCands); err != nil || reopenedCands != 1 {
		t.Fatalf("managed candidate rows after reopen = %d, %v; want 1", reopenedCands, err)
	}
	if err := reopened.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_landings WHERE landing_node_key = 'nk_l'`).Scan(&reopenedLandings); err != nil || reopenedLandings != 1 {
		t.Fatalf("migrated landings after reopen = %d, %v; want 1", reopenedLandings, err)
	}
}
