package app

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type batchCandidateCountStore struct {
	*memStore
	listOne atomic.Int64
	listAll atomic.Int64
}

func (s *batchCandidateCountStore) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	s.listOne.Add(1)
	return s.memStore.ListNodeAccessPaths(ctx, landing)
}

func (s *batchCandidateCountStore) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	s.listAll.Add(1)
	return s.memStore.ListAllNodeAccessPaths(ctx)
}

func newBatchCandidateFixture(t *testing.T) (*batchCandidateCountStore, *App, domain.NodeAccessLanding) {
	t.Helper()
	ctx := context.Background()
	base := newMemStore()
	clock := &fixedClock{now: time.Date(2026, 12, 30, 2, 0, 0, 0, time.UTC)}
	base.settings.ProbeConcurrency = 1
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{LatencyMS: int64Ptr(80)}
	// One unmeasured landing with only a direct path and four already compared.
	unmeasured, err := base.CreateRelayLanding(ctx, "nk_l", testPath("nk_l", "nk_l"))
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"} {
		if _, err := base.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: key}, clock.now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{memSamplePath(testPath(l.LandingNodeKey, l.LandingNodeKey), 80, clock.now)}
		}); err != nil {
			t.Fatal(err)
		}
	}

	store := &batchCandidateCountStore{memStore: base}
	engine := &fakeEngine{}
	a, err := New(Deps{Clock: clock, Store: store, Prober: newNodeFakeProber(), Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	return store, a, unmeasured
}

// TestEngineReconcileReadsCandidatesInOneBatch verifies a Reconcile that builds
// and publishes policy loads node-access paths through one ListAllNodeAccessPaths
// call instead of one ListNodeAccessPaths per landing.
func TestEngineReconcileReadsCandidatesInOneBatch(t *testing.T) {
	ctx := context.Background()
	store, a, _ := newBatchCandidateFixture(t)

	store.listOne.Store(0)
	store.listAll.Store(0)
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	allCalls := store.listAll.Load()
	oneCalls := store.listOne.Load()
	t.Logf("Reconcile path reads: ListAllNodeAccessPaths=%d, ListNodeAccessPaths=%d", allCalls, oneCalls)
	if allCalls != 1 || oneCalls != 0 {
		t.Fatalf("Reconcile path reads: ListAllNodeAccessPaths=%d, ListNodeAccessPaths=%d, want 1 and 0", allCalls, oneCalls)
	}
}

func TestManagedCandidatesBatchReadKeepsDirectOnlyLandings(t *testing.T) {
	ctx := context.Background()
	store, a, unmeasured := newBatchCandidateFixture(t)
	landings, err := store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}

	store.listOne.Store(0)
	store.listAll.Store(0)
	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if store.listAll.Load() != 1 || store.listOne.Load() != 0 {
		t.Fatalf("BuildPolicy calls: all=%d one=%d, want 1 and 0", store.listAll.Load(), store.listOne.Load())
	}
	if len(policy.NodeAccessLandings) != len(landings) {
		t.Fatalf("published %d of %d landings", len(policy.NodeAccessLandings), len(landings))
	}
	foundUnmeasured := false
	for _, l := range policy.NodeAccessLandings {
		if l.Paths == nil {
			t.Fatalf("policy landing %s has nil Paths", l.LandingNodeKey)
		}
		if l.LandingNodeKey == unmeasured.LandingNodeKey {
			foundUnmeasured = true
			if len(l.Paths) != 1 || l.Paths[0].Tag != "n:nk_l" {
				t.Fatalf("unmeasured policy landing paths = %+v, want only unranked direct", l.Paths)
			}
		}
	}
	if !foundUnmeasured {
		t.Fatalf("policy snapshot missing unmeasured landing %s", unmeasured.LandingNodeKey)
	}
}

// Empty catalogs do not require any path reads.
func TestNoChainsSkipsBatchCandidateReads(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	clock := &fixedClock{now: time.Date(2026, 12, 30, 3, 0, 0, 0, time.UTC)}
	store := &batchCandidateCountStore{memStore: base}
	a, err := New(Deps{Clock: clock, Store: store, Prober: newNodeFakeProber(), Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatalf("EngineService.Reconcile: %v", err)
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatalf("NodeAccess.Reconcile: %v", err)
	}
	if got := store.listAll.Load(); got != 0 {
		t.Fatalf("ListAllNodeAccessPaths calls without landings = %d, want 0", got)
	}

}
