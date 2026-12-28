package store

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestReplaceNodeChainCandidatesRejectsStaleRevision: candidate replacement is
// guarded by the chain revision the candidates were built from. A stale
// snapshot must get a precondition conflict, leaving the newer candidates and
// refresh time untouched; the current revision can still write.
func TestReplaceNodeChainCandidatesRejectsStaleRevision(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_land")
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	chain, err := st.CreateChainWithCandidates(ctx, domain.Chain{
		Name: "node-access:nk_land", Mode: domain.ChainModeNode, Enabled: true,
		LandingNodeKey: landing, MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: true,
	}, now, func(c domain.Chain) []domain.ChainCandidate {
		return []domain.ChainCandidate{storeNodeCandidate(c.ID, 0, landing, landing)}
	})
	if err != nil {
		t.Fatal(err)
	}
	before, err := st.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	oldCands, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldCands) != 1 {
		t.Fatalf("seed candidates = %d, want 1", len(oldCands))
	}
	committedStamp := *before.CandidatesUpdatedAt
	staleStamp := committedStamp.Add(time.Minute)
	newCands := []domain.ChainCandidate{storeNodeCandidate(chain.ID, 0, landing, "nk_a", landing)}
	err = st.ReplaceNodeChainCandidates(ctx, chain.ID, "stale-revision", oldCands, &staleStamp)
	if err == nil {
		t.Fatal("stale candidate replacement succeeded")
	}
	var pe *domain.PreconditionError
	if !errors.As(err, &pe) {
		t.Fatalf("stale candidate replacement err = %v, want precondition conflict", err)
	}
	gotCands, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotCands) != 1 || gotCands[0].PathKey != oldCands[0].PathKey {
		t.Fatalf("stale replacement overwrote candidates: got %+v", gotCands)
	}
	gotChain, err := st.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotChain.CandidatesUpdatedAt == nil || !gotChain.CandidatesUpdatedAt.Equal(committedStamp) {
		t.Fatalf("stale replacement changed refresh time: got %v, want %v", gotChain.CandidatesUpdatedAt, committedStamp)
	}
	// The current revision can write (the retry path after a conflict).
	if err := st.ReplaceNodeChainCandidates(ctx, chain.ID, before.Revision, newCands, &staleStamp); err != nil {
		t.Fatalf("current-revision candidate replacement: %v", err)
	}
}

// staleCatalogEngine is a minimal app.EngineRuntime so Catalog.Refresh runs
// its node-candidate refresh and policy publish without importing the real
// runtime into this adapter test (archtest keeps adapters store below runtime).
type staleCatalogEngine struct {
	mu     sync.Mutex
	status app.EngineStatus
}

func (e *staleCatalogEngine) BuildSpec(in app.EngineInput) (domain.EngineSpec, error) {
	spec := domain.EngineSpec{BuilderVersion: "test", SingBoxVersion: "1.14.9", Outbounds: []domain.OutboundSpec{}}
	for _, n := range in.Nodes {
		if n.Disabled {
			continue
		}
		spec.Outbounds = append(spec.Outbounds, domain.OutboundSpec{
			Tag: "n:" + string(n.Key), Type: n.Protocol, Server: n.Server, ServerPort: uint16(n.Port),
		})
	}
	return spec, nil
}

func (e *staleCatalogEngine) Apply(_ context.Context, spec domain.EngineSpec) (app.EngineStatus, error) {
	hash, err := domain.EngineHash(spec)
	if err != nil {
		return app.EngineStatus{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.status = app.EngineStatus{Hash: hash, State: app.EngineStateReady, Generation: e.status.Generation + 1, Outbounds: len(spec.Outbounds)}
	return e.status, nil
}

func (e *staleCatalogEngine) SetPolicy(domain.PolicySnapshot) {}
func (e *staleCatalogEngine) SetHealth(domain.HealthIndex)    {}
func (e *staleCatalogEngine) Status() app.EngineStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.status
}
func (e *staleCatalogEngine) Close() error { return nil }

// TestCatalogRefreshStaleCandidatesDoNotOverwriteShrink: a catalog refresh
// built from an older chain snapshot conflicts with the committed shrink
// instead of restoring 16 candidates. The failed refresh must not record the
// new node fingerprint, so the next Refresh retries and converges with limit
// and candidates both 2.
// TestNodeChainCreateFailureRollsBackAndRetrySucceeds: a managed chain create
// commits configuration, initial candidates and the refresh time in one
// transaction. A failed candidate insert leaves no candidate-less chain row
// behind (so a same-name retry is not blocked by a unique conflict).
func TestNodeChainCreateFailureRollsBackAndRetrySucceeds(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	chain := domain.Chain{
		Name: "node-access:nk_land", Mode: domain.ChainModeNode, Enabled: true, LandingNodeKey: "nk_land",
		MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: true,
	}
	build := func(c domain.Chain) []domain.ChainCandidate {
		return []domain.ChainCandidate{storeNodeCandidate(c.ID, 0, c.LandingNodeKey, c.LandingNodeKey)}
	}
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_insert BEFORE INSERT ON chain_candidates BEGIN SELECT RAISE(ABORT,'forced insert failure'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateChainWithCandidates(ctx, chain, now, build); err == nil {
		t.Fatal("fault did not fire")
	}
	rows, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rows {
		if c.Name == chain.Name {
			t.Fatalf("failed create left chain row behind: %+v", c)
		}
	}
	if _, err := st.writeDB.ExecContext(ctx, "DROP TRIGGER fail_insert"); err != nil {
		t.Fatal(err)
	}
	created, err := st.CreateChainWithCandidates(ctx, chain, now, build)
	if err != nil {
		t.Fatalf("same-name retry after failed create: %v", err)
	}
	if created.ID == 0 || created.CandidatesUpdatedAt == nil {
		t.Fatalf("retried chain = %+v, want id and candidates_updated_at", created)
	}
	cands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) == 0 {
		t.Fatalf("retried chain has %d candidates, want initial candidates", len(cands))
	}
}
