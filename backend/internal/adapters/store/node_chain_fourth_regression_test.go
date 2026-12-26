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
	a, st := recheckApp(t, "land", "a", "b", "c", "d")
	created, err := a.Chains.Create(ctx, app.ChainInput{
		Name: "stale", Mode: domain.ChainModeNode, Enabled: true, LandingNodeKey: "nk_land",
		MinHops: 4, MaxHops: 4, CandidateLimit: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	before, err := st.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	oldCands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldCands) != 16 {
		t.Fatalf("seed candidates = %d, want 16", len(oldCands))
	}
	limit := 2
	updated, err := a.Chains.Update(ctx, created.ID, before.Revision, app.ChainPatch{CandidateLimit: &limit})
	if err != nil {
		t.Fatal(err)
	}
	newCands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(newCands) != 2 || updated.CandidateLimit != 2 {
		t.Fatalf("after shrink = limit %d candidates %d, want 2/2", updated.CandidateLimit, len(newCands))
	}
	afterUpdate, err := st.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterUpdate.CandidatesUpdatedAt == nil {
		t.Fatal("updated chain has no candidates_updated_at")
	}
	committedStamp := *afterUpdate.CandidatesUpdatedAt
	staleStamp := committedStamp.Add(time.Minute)
	err = st.ReplaceNodeChainCandidates(ctx, created.ID, before.Revision, oldCands, &staleStamp)
	if err == nil {
		t.Fatal("stale candidate replacement succeeded")
	}
	var pe *domain.PreconditionError
	if !errors.As(err, &pe) {
		t.Fatalf("stale candidate replacement err = %v, want precondition conflict", err)
	}
	gotCands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(gotCands) != 2 || gotCands[0].PathKey != newCands[0].PathKey || gotCands[1].PathKey != newCands[1].PathKey {
		t.Fatalf("stale replacement overwrote candidates: got %d, want the committed 2", len(gotCands))
	}
	gotChain, err := st.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if gotChain.CandidatesUpdatedAt == nil || !gotChain.CandidatesUpdatedAt.Equal(committedStamp) || !gotChain.CandidatesUpdatedAt.Equal(*updated.CandidatesUpdatedAt) {
		t.Fatalf("stale replacement changed refresh time: got %v, want %v", gotChain.CandidatesUpdatedAt, committedStamp)
	}
	// The current revision can write (the retry path after a conflict).
	if err := st.ReplaceNodeChainCandidates(ctx, created.ID, updated.Revision, newCands, &staleStamp); err != nil {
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

type staleCatalogKey struct{}

type staleCatalogClock struct{ now time.Time }

func (c *staleCatalogClock) Now() time.Time { return c.now }

type staleCatalogStore struct {
	*Store
	once      sync.Once
	id        int64
	ready     chan struct{}
	committed chan struct{}
}

// ListChainCandidates delays the catalog refresh after it has read the old
// candidate rows but before it returns them, so the chain can be shrunk in
// between (the stale-snapshot race).
func (s *staleCatalogStore) ListChainCandidates(ctx context.Context, id int64) ([]domain.ChainCandidate, error) {
	c, err := s.Store.ListChainCandidates(ctx, id)
	if ctx.Value(staleCatalogKey{}) == true && id == s.id {
		s.once.Do(func() {
			close(s.ready)
			select {
			case <-s.committed:
			case <-time.After(5 * time.Second):
			}
		})
	}
	return c, err
}

func (s *staleCatalogStore) UpdateChainWithCandidates(ctx context.Context, id int64, rev string, mutate func(*domain.Chain) error, at *time.Time, build func(domain.Chain, []domain.ChainCandidate) []domain.ChainCandidate) (domain.Chain, error) {
	c, err := s.Store.UpdateChainWithCandidates(ctx, id, rev, mutate, at, build)
	close(s.committed)
	return c, err
}

// TestCatalogRefreshStaleCandidatesDoNotOverwriteShrink: a catalog refresh
// built from an older chain snapshot conflicts with the committed shrink
// instead of restoring 16 candidates. The failed refresh must not record the
// new node fingerprint, so the next Refresh retries and converges with limit
// and candidates both 2.
func TestCatalogRefreshStaleCandidatesDoNotOverwriteShrink(t *testing.T) {
	ctx := context.Background()
	a0, st := recheckApp(t, "land", "a", "b", "c", "d")
	created, err := a0.Chains.Create(ctx, app.ChainInput{
		Name: "catalog-stale", Mode: domain.ChainModeNode, Enabled: true, LandingNodeKey: "nk_land",
		MinHops: 4, MaxHops: 4, CandidateLimit: 16,
	})
	if err != nil {
		t.Fatal(err)
	}
	clock := &staleCatalogClock{now: time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)}
	slow := &staleCatalogStore{Store: st, id: created.ID, ready: make(chan struct{}), committed: make(chan struct{})}
	a, err := app.New(app.Deps{Store: slow, Clock: clock, Engine: &staleCatalogEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	before, err := st.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	oldCands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldCands) != 16 || before.CandidateLimit != 16 {
		t.Fatalf("seed chain = limit %d candidates %d, want 16/16", before.CandidateLimit, len(oldCands))
	}

	src := mustCreateSource(t, st, tsrc("extra", 2))
	applySnapshot(t, st, src.ID, []domain.NodeRecord{trec("nk_e", "E", "e.example", 443, "pass")}, domain.SourceRunApplied)
	done := make(chan error, 1)
	go func() { done <- a.Catalog.Refresh(context.WithValue(ctx, staleCatalogKey{}, true)) }()
	select {
	case <-slow.ready:
	case <-time.After(10 * time.Second):
		t.Fatal("no catalog refresh")
	}
	clock.now = clock.now.Add(time.Second)
	limit := 2
	if _, err := slow.UpdateChainWithCandidates(ctx, created.ID, before.Revision, func(c *domain.Chain) error {
		c.CandidateLimit = limit
		return nil
	}, &clock.now, func(_ domain.Chain, old []domain.ChainCandidate) []domain.ChainCandidate {
		return append([]domain.ChainCandidate(nil), old[:2]...)
	}); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	persisted, err := st.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	cands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if persisted.CandidateLimit != 2 || len(cands) != 2 {
		t.Fatalf("stale catalog refresh overwrote shrink: limit=%d candidates=%d, want 2/2", persisted.CandidateLimit, len(cands))
	}
	if persisted.CandidatesUpdatedAt == nil || !persisted.CandidatesUpdatedAt.Equal(clock.now) {
		t.Fatalf("candidates_updated_at = %v, want update clock time %v", persisted.CandidatesUpdatedAt, clock.now)
	}

	// The conflicted refresh did not mark the new node fingerprint, so the
	// next Refresh retries and advances the refresh time without changing the
	// candidate count.
	clock.now = clock.now.Add(time.Second)
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("retry refresh: %v", err)
	}
	retried, err := st.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	retriedCands, err := st.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if retried.CandidateLimit != 2 || len(retriedCands) != 2 {
		t.Fatalf("retry refresh changed limit/candidates: limit=%d candidates=%d", retried.CandidateLimit, len(retriedCands))
	}
	if retried.CandidatesUpdatedAt == nil || !retried.CandidatesUpdatedAt.Equal(clock.now) {
		t.Fatalf("retry refresh did not run: candidates_updated_at=%v, want %v", retried.CandidatesUpdatedAt, clock.now)
	}
}

// TestNodeChainCreateFailureRollsBackAndRetrySucceeds: an explicit node chain
// create commits configuration, initial candidates and the refresh time in one
// transaction. A failed candidate insert leaves no candidate-less chain row
// behind (so a same-name retry is not blocked by a unique conflict).
func TestNodeChainCreateFailureRollsBackAndRetrySucceeds(t *testing.T) {
	ctx := context.Background()
	a, st := recheckApp(t, "land", "a", "b", "c", "d")
	in := app.ChainInput{
		Name: "create-atomic", Mode: domain.ChainModeNode, Enabled: true, LandingNodeKey: "nk_land",
		MinHops: 4, MaxHops: 4, CandidateLimit: 16,
	}
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_insert BEFORE INSERT ON chain_candidates BEGIN SELECT RAISE(ABORT,'forced insert failure'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Chains.Create(ctx, in); err == nil {
		t.Fatal("fault did not fire")
	}
	rows, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range rows {
		if c.Name == in.Name {
			t.Fatalf("failed create left chain row behind: %+v", c)
		}
	}
	if _, err := st.writeDB.ExecContext(ctx, "DROP TRIGGER fail_insert"); err != nil {
		t.Fatal(err)
	}
	created, err := a.Chains.Create(ctx, in)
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
