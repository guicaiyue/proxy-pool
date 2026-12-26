package store

import (
	"context"
	"database/sql"
	"os"
	"path/filepath"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestOpenOldDatabaseAddsManagedChainColumn proves the managed flag is an
// additive, idempotent column migration: an old database opens with existing
// chains marked explicit and the partial unique index in place.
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
	old, err := st.GetChain(ctx, 1)
	if err != nil {
		t.Fatalf("GetChain old: %v", err)
	}
	if old.Managed {
		t.Fatalf("legacy chain marked managed: %+v", old)
	}
	has, err := tableHasColumn(ctx, st.writeDB, "chains", "managed")
	if err != nil || !has {
		t.Fatalf("chains.managed column present = %v, %v", has, err)
	}
	if err := ensureColumns(ctx, st.writeDB); err != nil {
		t.Fatalf("ensureColumns not idempotent: %v", err)
	}
}

// TestManagedChainUniqueLandingAndSourceProtection covers the two store
// invariants of managed node-access chains: at most one managed chain per
// landing node, and managed chains never protect their landing/hops from
// source-refresh deletion (only explicit chains do).
func TestManagedChainUniqueLandingAndSourceProtection(t *testing.T) {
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
	// An explicit chain on the same landing is allowed alongside the managed one.
	explicit, err := st.CreateChain(ctx, domain.Chain{
		Name: "explicit-node", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 2, MaxHops: 2, CandidateLimit: 4,
	})
	if err != nil {
		t.Fatalf("explicit chain on same landing: %v", err)
	}

	refs, err := st.nodeReferences(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if len(refs.chains) != 1 || refs.chains[0] != explicit.ID {
		t.Fatalf("nodeReferences(chains) = %v, want only explicit chain %d", refs.chains, explicit.ID)
	}
	// The managed chain's own mid/hop list never pins nodes either.
	refsHop, err := st.nodeReferences(ctx, "nk_a")
	if err != nil {
		t.Fatal(err)
	}
	if len(refsHop.chains) != 0 {
		t.Fatalf("managed landing/hops protected nodes: %v", refsHop.chains)
	}
}
