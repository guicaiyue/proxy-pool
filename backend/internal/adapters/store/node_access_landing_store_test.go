package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestOpenOldDatabaseAddsManagedChainColumn proves the managed flag is an
// additive, idempotent column migration and that migration 0009 removes the
// legacy user chain (managed=0) after ensureColumns adds the flag.
func TestOpenOldDatabaseAddsManagedChainColumn(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqliteDSN(filepath.Join(dir, DBFileName), writeParam))
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"migrations/0001_init.sql", "migrations/0002_dns_geo.sql", "migrations/0003_auto_chain.sql"}
	for _, name := range names {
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
	now := "2026-12-18T00:00:00.000000000Z"
	for i, name := range names {
		if _, err := db.Exec(`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`, i+1, filepath.Base(name), now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO chains (id, name, enabled, hops, created_at, updated_at, revision) VALUES (1, 'old', 1, '["nk_a"]', ?, ?, 1)`, now, now); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}
	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open old DB: %v", err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()
	var legacyRows int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains WHERE id = 1`).Scan(&legacyRows); err != nil || legacyRows != 0 {
		t.Fatalf("legacy manual chain rows = %d, %v; want 0", legacyRows, err)
	}
	has, err := tableHasColumn(ctx, st.writeDB, "chains", "managed")
	if err != nil || !has {
		t.Fatalf("chains.managed column present = %v, %v", has, err)
	}
	if err := ensureColumns(ctx, st.writeDB); err != nil {
		t.Fatalf("ensureColumns not idempotent: %v", err)
	}
}

// TestNodeAccessLandingUniqueAndNoSourceProtection covers the two store
// invariants of node-access landings: the landing key is the primary key (at
// most one landing per landing node, a duplicate create conflicts), and
// landings never protect their landing/hops nodes from source-refresh
// deletion.
func TestNodeAccessLandingUniqueAndNoSourceProtection(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()

	landing, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"})
	if err != nil {
		t.Fatalf("create landing: %v", err)
	}
	if landing.LandingNodeKey != "nk_l" || landing.Revision != "1" {
		t.Fatalf("created landing = %+v", landing)
	}
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("second landing for the same landing node err = %v, want ErrConflict", err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "nk_l", landing.Revision, []domain.NodeAccessPath{naTestPath("nk_l", "nk_a")}, nil); err != nil {
		t.Fatalf("add relay path: %v", err)
	}
	// Landings never pin nodes: neither the landing nor any path hop is a
	// hard node reference, so a source refresh can drop the node and the next
	// reconcile cleans up the landing.
	refs, err := st.nodeReferences(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if refs.any() {
		t.Fatalf("landing protected node: %+v", refs)
	}
	refsHop, err := st.nodeReferences(ctx, "nk_a")
	if err != nil {
		t.Fatal(err)
	}
	if refsHop.any() {
		t.Fatalf("landing path hop protected node: %+v", refsHop)
	}
}
