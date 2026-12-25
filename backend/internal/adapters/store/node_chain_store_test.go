package store

import (
	"context"
	"database/sql"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeChainColumnsAndQualityMigration(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	for _, col := range []string{"landing_node_key", "candidates_updated_at"} {
		has, err := tableHasColumn(ctx, st.writeDB, "chains", col)
		if err != nil || !has {
			t.Fatalf("chains.%s present = %v, %v", col, has, err)
		}
	}
	has, err := tableHasColumn(ctx, st.writeDB, "nodes", "quality_score")
	if err != nil {
		t.Fatal(err)
	}
	if has {
		t.Fatal("quality state must live in node_quality_state, not nodes")
	}
	var table string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT name FROM sqlite_master WHERE type='table' AND name='node_quality_state'`).Scan(&table); err != nil {
		t.Fatalf("node_quality_state missing: %v", err)
	}
	if err := ensureColumns(ctx, st.writeDB); err != nil {
		t.Fatalf("ensureColumns not idempotent: %v", err)
	}
}

func TestOpenOldChainDatabaseAddsNodeChainColumns(t *testing.T) {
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
	if old.LandingNodeKey != "" || old.CandidatesUpdatedAt != nil {
		t.Fatalf("old chain node fields = %q, %v", old.LandingNodeKey, old.CandidatesUpdatedAt)
	}
	for _, col := range []string{"landing_node_key", "candidates_updated_at"} {
		has, err := tableHasColumn(ctx, st.writeDB, "chains", col)
		if err != nil || !has {
			t.Fatalf("old DB upgraded chains.%s present = %v, %v", col, has, err)
		}
	}
	var version int
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil || version != schemaVersion(t) {
		t.Fatalf("user_version = %d, %v", version, err)
	}
}

func TestNodeChainCreateReadUpdateAndCandidatesTimestamp(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_land",
	})
	if err != nil {
		t.Fatalf("CreateChain node: %v", err)
	}
	if chain.LandingNodeKey != "nk_land" || chain.Mode != domain.ChainModeNode || chain.MinHops != 1 || chain.MaxHops != 2 || chain.CandidateLimit != 8 {
		t.Fatalf("node chain = %+v", chain)
	}
	if chain.CandidatesUpdatedAt != nil {
		t.Fatalf("new chain candidates_updated_at = %v", chain.CandidatesUpdatedAt)
	}
	at := time.Date(2026, 12, 19, 3, 4, 5, 0, time.UTC)
	hops := []domain.NodeKey{"nk_a", "nk_land"}
	cand := domain.ChainCandidate{
		ChainID: chain.ID, Slot: 0, Hops: hops,
		PathKey: domain.NodeChainPathKey(chain.ID, "nk_land", hops), Active: true,
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{cand}, &at); err != nil {
		t.Fatalf("ReplaceChainCandidates with time: %v", err)
	}
	got, err := st.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Revision != chain.Revision {
		t.Fatalf("candidates timestamp bumped revision: %q -> %q", chain.Revision, got.Revision)
	}
	if got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(at) {
		t.Fatalf("candidates_updated_at = %v, want %v", got.CandidatesUpdatedAt, at)
	}
	// A nil refreshedAt leaves the stored refresh time untouched (auto refreshes
	// and candidate clears).
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{cand}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates without time: %v", err)
	}
	got, _ = st.GetChain(ctx, chain.ID)
	if got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(at) {
		t.Fatalf("nil refreshedAt changed candidates_updated_at: %v, want %v", got.CandidatesUpdatedAt, at)
	}
	// A non-nil zero time is rejected instead of falling back to the store
	// clock, and it must not write anything.
	zero := time.Time{}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{cand}, &zero); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("zero refreshedAt err = %v, want ErrInvalid", err)
	}
	if got, _ = st.GetChain(ctx, chain.ID); got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(at) {
		t.Fatalf("zero refreshedAt changed candidates_updated_at: %v", got.CandidatesUpdatedAt)
	}
	if err := st.ReplaceChainCandidates(ctx, 999, nil, &at); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing chain err = %v", err)
	}

	updated, err := st.UpdateChain(ctx, chain.ID, chain.Revision, func(c *domain.Chain) error {
		c.MaxHops = 3
		c.CandidateLimit = 16
		c.Enabled = false
		return nil
	})
	if err != nil {
		t.Fatalf("UpdateChain: %v", err)
	}
	if updated.LandingNodeKey != "nk_land" || updated.MaxHops != 3 || updated.CandidateLimit != 16 || updated.Enabled {
		t.Fatalf("updated node chain = %+v", updated)
	}
	list, err := st.ListChains(ctx)
	if err != nil || len(list) != 1 || list[0].LandingNodeKey != "nk_land" {
		t.Fatalf("ListChains = %+v, %v", list, err)
	}
}

func TestReplaceChainCandidatesNodeValidation(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_land",
	})
	if err != nil {
		t.Fatal(err)
	}
	hops := []domain.NodeKey{"nk_a", "nk_land"}
	valid := domain.ChainCandidate{
		ChainID: chain.ID, Slot: 0, Hops: hops, PathKey: domain.NodeChainPathKey(chain.ID, "nk_land", hops), Active: true,
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{valid}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates valid node: %v", err)
	}
	list, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(list) != 1 || list[0].PathKey != valid.PathKey || list[0].Hops[0] != "nk_a" {
		t.Fatalf("node candidates = %+v, %v", list, err)
	}

	bad := []struct {
		name string
		cand domain.ChainCandidate
	}{
		{"tail not landing", domain.ChainCandidate{Slot: 0, Hops: []domain.NodeKey{"nk_a"}, PathKey: domain.NodeChainPathKey(chain.ID, "nk_land", []domain.NodeKey{"nk_a"})}},
		{"landing repeated in prefix", domain.ChainCandidate{Slot: 0, Hops: []domain.NodeKey{"nk_land", "nk_a", "nk_land"}, PathKey: domain.NodeChainPathKey(chain.ID, "nk_land", []domain.NodeKey{"nk_land", "nk_a", "nk_land"})}},
		{"wrong path key", domain.ChainCandidate{Slot: 0, Hops: hops, PathKey: "deadbeef"}},
	}
	for _, tc := range bad {
		err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{tc.cand}, nil)
		if !errors.Is(err, domain.ErrInvalid) {
			t.Errorf("%s: err = %v, want ErrInvalid", tc.name, err)
		}
	}
	// Failed replacements must leave the existing candidate set untouched.
	list, err = st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(list) != 1 || list[0].PathKey != valid.PathKey {
		t.Fatalf("candidates after rejected replace = %+v, %v", list, err)
	}

	// Direct [landing] candidate is valid.
	direct := domain.ChainCandidate{
		Slot: 1, Hops: []domain.NodeKey{"nk_land"},
		PathKey: domain.NodeChainPathKey(chain.ID, "nk_land", []domain.NodeKey{"nk_land"}),
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{valid, direct}, nil); err != nil {
		t.Fatalf("direct landing candidate: %v", err)
	}

	// Auto chain generation keeps its existing lenient path_key/hops rules.
	auto, err := st.CreateChain(ctx, domain.Chain{Name: "auto", Enabled: true, Mode: domain.ChainModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.ReplaceChainCandidates(ctx, auto.ID, []domain.ChainCandidate{
		storeAutoCandidate(auto.ID, 0, "pa", "nk_a"),
		storeAutoCandidate(auto.ID, 1, "pb", "nk_a", "nk_b"),
	}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates auto: %v", err)
	}
}

func TestNodeChainLandingSourceReferenceProtection(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("main", 10))
	nodes := []domain.NodeRecord{
		trec("nk_land", "Land", "land.example", 443, "pl"),
		trec("nk_a", "A", "a.example", 443, "pa"),
	}
	_, res := applySnapshot(t, st, src.ID, nodes, domain.SourceRunApplied)
	if len(res.Protected) != 0 {
		t.Fatalf("unexpected protected = %+v", res.Protected)
	}
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_land",
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(chain.Hops) != 0 {
		t.Fatalf("chain hops = %v, want empty", chain.Hops)
	}

	// The source drops nk_land (referenced only as landing_node_key, with an
	// empty hops view); it must be protected and kept.
	_, res2 := applySnapshot(t, st, src.ID, []domain.NodeRecord{trec("nk_a", "A", "a.example", 443, "pa")}, domain.SourceRunApplied)
	if len(res2.Protected) != 1 || res2.Protected[0] != "nk_land" {
		t.Fatalf("protected = %+v, want [nk_land]", res2.Protected)
	}
	land, err := st.GetNode(ctx, "nk_land")
	if err != nil {
		t.Fatalf("protected landing node missing: %v", err)
	}
	if len(land.Sources) != 1 || land.Sources[0].Present {
		t.Fatalf("landing node sources = %+v, want absent source preserved", land.Sources)
	}
}

func TestNodeQualityStateCRUD(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	src := mustCreateSource(t, st, tsrc("main", 10))
	applySnapshot(t, st, src.ID, []domain.NodeRecord{
		trec("nk_a", "A", "a.example", 443, "pa"),
		trec("nk_b", "B", "b.example", 443, "pb"),
	}, domain.SourceRunApplied)

	if _, ok, err := st.GetNodeQualityState(ctx, "nk_a"); err != nil || ok {
		t.Fatalf("missing quality state = ok:%v err:%v", ok, err)
	}
	now := time.Date(2026, 12, 19, 5, 6, 7, 0, time.UTC)
	changed := now.Add(-time.Hour)
	probed := now.Add(-2 * time.Minute)
	bw := 120.5
	state := domain.NodeQualityState{
		NodeKey: "nk_a", Tier: domain.NodeTierHigh, QualityScore: 0.87,
		PurityNorm: 0.9, StabilityNorm: 0.8, BandwidthMbps: &bw,
		LastProbeAt: &probed, LastTierChangeAt: &changed, Reason: "stable high quality",
		UpdatedAt: now,
	}
	if err := st.SetNodeQualityState(ctx, state); err != nil {
		t.Fatalf("SetNodeQualityState: %v", err)
	}
	got, ok, err := st.GetNodeQualityState(ctx, "nk_a")
	if err != nil || !ok {
		t.Fatalf("GetNodeQualityState = ok:%v err:%v", ok, err)
	}
	if !reflect.DeepEqual(got, state) {
		t.Fatalf("quality state = %+v, want %+v", got, state)
	}
	// Zero tier defaults to T2 and zero updated_at uses the store clock.
	if err := st.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: "nk_b", QualityScore: 0.1, Reason: "trial"}); err != nil {
		t.Fatalf("SetNodeQualityState default: %v", err)
	}
	b, ok, err := st.GetNodeQualityState(ctx, "nk_b")
	if err != nil || !ok || b.Tier != domain.NodeTierNormal || b.UpdatedAt.IsZero() {
		t.Fatalf("default quality state = %+v ok=%v err=%v", b, ok, err)
	}
	// Upsert updates tier/score.
	state.QualityScore = 0.4
	state.Tier = domain.NodeTierNormal
	if err := st.SetNodeQualityState(ctx, state); err != nil {
		t.Fatalf("update quality state: %v", err)
	}
	list, err := st.ListNodeQualityStates(ctx)
	if err != nil || len(list) != 2 || list[0].NodeKey != "nk_a" || list[1].NodeKey != "nk_b" {
		t.Fatalf("ListNodeQualityStates = %+v, %v", list, err)
	}
	if list[0].QualityScore != 0.4 || list[0].Tier != domain.NodeTierNormal {
		t.Fatalf("updated quality state = %+v", list[0])
	}
	// Invalid tier is rejected; missing node violates the FK.
	bad := state
	bad.Tier = domain.NodeTier(9)
	if err := st.SetNodeQualityState(ctx, bad); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid tier err = %v", err)
	}
	if err := st.SetNodeQualityState(ctx, domain.NodeQualityState{NodeKey: "nk_missing"}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("missing node FK err = %v", err)
	}
	// Delete is idempotent; node deletion cascades quality state.
	if err := st.DeleteNodeQualityState(ctx, "nk_b"); err != nil {
		t.Fatalf("DeleteNodeQualityState: %v", err)
	}
	if err := st.DeleteNodeQualityState(ctx, "nk_b"); err != nil {
		t.Fatalf("DeleteNodeQualityState missing: %v", err)
	}
	if _, ok, _ := st.GetNodeQualityState(ctx, "nk_b"); ok {
		t.Fatal("quality state still present after delete")
	}
	if _, err := st.writeDB.ExecContext(ctx, `DELETE FROM nodes WHERE node_key = 'nk_a'`); err != nil {
		t.Fatalf("delete node: %v", err)
	}
	if _, ok, _ := st.GetNodeQualityState(ctx, "nk_a"); ok {
		t.Fatal("quality state not cascaded on node delete")
	}
}
