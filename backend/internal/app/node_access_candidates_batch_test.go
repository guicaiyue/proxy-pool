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
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	relays := rankNodeChainRelays(base.configs, base.health)
	// One landing with no materialized paths and four with the product path
	// shape: a managed landing with no paths must still get a non-nil slice.
	emptyLanding, err := base.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_l"})
	if err != nil {
		t.Fatal(err)
	}
	for _, key := range []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"} {
		if _, err := base.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: key}, clock.now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return nodeAccessPathsFromRelays(l.LandingNodeKey, relays)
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
	return store, a, emptyLanding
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

func TestManagedCandidatesBatchReadKeepsEmptySlices(t *testing.T) {
	ctx := context.Background()
	store, a, emptyLanding := newBatchCandidateFixture(t)
	landings, err := store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}

	store.listOne.Store(0)
	store.listAll.Store(0)
	got, err := a.NodeAccess.loadNodeAccessPaths(ctx, landings)
	if err != nil {
		t.Fatal(err)
	}
	if store.listAll.Load() != 1 || store.listOne.Load() != 0 {
		t.Fatalf("loadNodeAccessPaths calls: all=%d one=%d, want 1 and 0", store.listAll.Load(), store.listOne.Load())
	}
	if len(got) != len(landings) {
		t.Fatalf("loadNodeAccessPaths map size = %d, want %d landings", len(got), len(landings))
	}

	for _, l := range landings {
		if cands, ok := got[l.LandingNodeKey]; !ok || cands == nil {
			t.Fatalf("landing %s missing or nil slice in loadNodeAccessPaths: %#v", l.LandingNodeKey, cands)
		}
	}
	if cands, ok := got[emptyLanding.LandingNodeKey]; !ok || cands == nil || len(cands) != 0 {
		t.Fatalf("empty landing %s paths = %#v (ok=%v), want non-nil empty slice", emptyLanding.LandingNodeKey, cands, ok)
	}

	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	foundEmptyLanding := false
	for _, l := range policy.NodeAccessLandings {
		if l.Paths == nil {
			t.Fatalf("policy landing %s has nil Paths", l.LandingNodeKey)
		}
		if l.LandingNodeKey == emptyLanding.LandingNodeKey {
			foundEmptyLanding = true
			if len(l.Paths) != 0 {
				t.Fatalf("policy landing %s Paths = %#v, want non-nil empty slice", l.LandingNodeKey, l.Paths)
			}
		}
	}
	if !foundEmptyLanding {
		t.Fatalf("policy snapshot missing empty landing %s", emptyLanding.LandingNodeKey)
	}
}

// TestNoChainsSkipsBatchCandidateReads verifies Refresh, Reconcile and
// loadNodeAccessPaths do not read paths when there are no landings, so partial
// store doubles never see a new unconditional read.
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

	got, err := a.NodeAccess.loadNodeAccessPaths(ctx, nil)
	if err != nil || got == nil || len(got) != 0 {
		t.Fatalf("loadNodeAccessPaths(nil) = %#v, %v, want non-nil empty map", got, err)
	}
	if got := store.listAll.Load(); got != 0 {
		t.Fatalf("ListAllNodeAccessPaths calls after nil-input loadNodeAccessPaths = %d, want 0", got)
	}
}
