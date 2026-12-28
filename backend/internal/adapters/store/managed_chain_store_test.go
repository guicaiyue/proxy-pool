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
	if _, err := st.GetChain(ctx, 1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("legacy manual chain not removed: %v", err)
	}
	has, err := tableHasColumn(ctx, st.writeDB, "chains", "managed")
	if err != nil || !has {
		t.Fatalf("chains.managed column present = %v, %v", has, err)
	}
	if err := ensureColumns(ctx, st.writeDB); err != nil {
		t.Fatalf("ensureColumns not idempotent: %v", err)
	}
}

// TestManagedChainUniqueLandingAndNoSourceProtection covers the two store
// invariants of managed node-access chains: at most one managed chain per
// landing node, and managed chains never protect their landing/hops from
// source-refresh deletion.
func TestManagedChainUniqueLandingAndNoSourceProtection(t *testing.T) {
	st, err := Open(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()

	managed, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_l", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: true,
	})
	if err != nil {
		t.Fatalf("create managed chain: %v", err)
	}
	if !managed.Managed {
		t.Fatalf("managed flag not persisted: %+v", managed)
	}
	if _, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_l-dup", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: true,
	}); err == nil {
		t.Fatal("second managed chain for the same landing accepted")
	}
	// Managed chains never pin nodes: neither the landing nor any hop is a
	// hard node reference, so a source refresh can drop the node and the next
	// reconcile cleans up the managed chain.
	refs, err := st.nodeReferences(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if refs.any() {
		t.Fatalf("managed landing protected node: %+v", refs)
	}
	refsHop, err := st.nodeReferences(ctx, "nk_a")
	if err != nil {
		t.Fatal(err)
	}
	if refsHop.any() {
		t.Fatalf("managed hop protected node: %+v", refsHop)
	}
}
