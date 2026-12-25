package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// The app layer owns two facts about the paired read of plan §5 4A: how many
// times one round reads the node table, and how an unreadable catalog
// propagates out of Refresh and a standalone Reconcile. The runtime file
// (internal/runtime/catalog_pairing_test.go) owns the cross-layer pairing of
// that read (policy + engine spec from one build), DNS/EngineHash and quality
// degradation; it does not re-inject the two catalog-read failures pinned here.
//
// pairingCountStore wraps the in-memory store to count ListNodeConfigs reads
// and to fail the catalog reads on demand.
type pairingCountStore struct {
	*memStore
	mu          sync.Mutex
	configReads int
	configErr   error
	policyErr   error
}

func (s *pairingCountStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.mu.Lock()
	s.configReads++
	err := s.configErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.memStore.ListNodeConfigs(ctx)
}

func (s *pairingCountStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	err := s.policyErr
	s.mu.Unlock()
	if err != nil {
		return nil, err
	}
	return s.memStore.ListEntries(ctx)
}

func (s *pairingCountStore) configReadCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.configReads
}

func (s *pairingCountStore) setConfigErr(err error) {
	s.mu.Lock()
	s.configErr = err
	s.mu.Unlock()
}

func (s *pairingCountStore) setPolicyErr(err error) {
	s.mu.Lock()
	s.policyErr = err
	s.mu.Unlock()
}

func newPairingCountApp(t *testing.T) (*App, *pairingCountStore, *fakeEngine) {
	t.Helper()
	base := newMemStore()
	base.configs = []domain.NodeConfig{{Key: "nk_a", Name: "A", Protocol: "vless", Server: "a.example", Port: 443}}
	store := &pairingCountStore{memStore: base}
	engine := &fakeEngine{}
	clock := &fixedClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a, store, engine
}

// TestReconcileReadsNodeConfigsOncePerRound pins the removed duplicate read: the
// coordination round builds the policy and the engine spec from one catalog
// build, so one refresh reads the node table twice in total (once for the first
// policy publish, once for the coordination round). Three reads was the
// duplicate (a separate ListNodeConfigs right after the coordination build);
// one read would be the excluded design that hands the first refresh snapshot
// to applySpec and breaks the refresh/reconcile interleavings. A standalone
// reconcile reads the table once.
func TestReconcileReadsNodeConfigsOncePerRound(t *testing.T) {
	a, store, engine := newPairingCountApp(t)
	ctx := context.Background()

	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Refresh: %v", err)
	}
	// The first publish needs the routes; the coordination round re-reads the
	// catalog and reuses the configs of that same build for the engine spec.
	if got := store.configReadCount(); got != 2 {
		t.Fatalf("ListNodeConfigs reads during one refresh = %d, want 2 (one per policy build; 3 was the duplicate read, 1 would reuse the first snapshot)", got)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("engine applies during one refresh = %d, want 1", engine.applyCalls)
	}
	if len(engine.lastPolicy.Nodes) != 1 || engine.lastPolicy.Nodes[0].Key != "nk_a" {
		t.Fatalf("published routes = %+v, want nk_a", engine.lastPolicy.Nodes)
	}

	before := store.configReadCount()
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if got := store.configReadCount() - before; got != 1 {
		t.Fatalf("ListNodeConfigs reads during one standalone reconcile = %d, want 1", got)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("same-hash reconcile rebuilt the engine: applies=%d", engine.applyCalls)
	}
}

// TestRefreshReportsNodeConfigReadFailure pins the error path of the paired
// read: an unreadable node table fails the refresh with the store error and
// leaves the last published snapshot in place; the standalone reconcile reports
// the same failure.
func TestRefreshReportsNodeConfigReadFailure(t *testing.T) {
	a, store, engine := newPairingCountApp(t)
	ctx := context.Background()
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("baseline refresh: %v", err)
	}
	published := engine.lastPolicy.Revision
	applies := engine.applyCalls
	setPolicies := engine.setPolicy
	reads := store.configReadCount()

	errConfig := errors.New("node config table unavailable")
	store.setConfigErr(errConfig)
	err := a.Catalog.Refresh(ctx)
	if !errors.Is(err, errConfig) {
		t.Fatalf("refresh error = %v, want the node-config read failure", err)
	}
	// The failed paired read stops at the node table: one read, and no policy
	// build reached the runtime.
	if got := store.configReadCount(); got != reads+1 {
		t.Fatalf("ListNodeConfigs reads during the failed refresh = %d, want 1", got-reads)
	}
	if engine.lastPolicy.Revision != published {
		t.Fatalf("failed refresh replaced the published snapshot: %s -> %s", published, engine.lastPolicy.Revision)
	}
	if engine.setPolicy != setPolicies || engine.applyCalls != applies {
		t.Fatalf("failed refresh reached the runtime: setPolicy=%d applyCalls=%d", engine.setPolicy, engine.applyCalls)
	}
	if _, err := a.EngineService.Reconcile(ctx); !errors.Is(err, errConfig) {
		t.Fatalf("reconcile error = %v, want the node-config read failure", err)
	}
	if got := store.configReadCount(); got != reads+2 {
		t.Fatalf("ListNodeConfigs reads during the failed standalone reconcile = %d, want 1", got-reads-1)
	}
	if engine.applyCalls != applies {
		t.Fatalf("failed reconcile reached the runtime: applyCalls=%d", engine.applyCalls)
	}
}

// TestRefreshReportsPolicyBuildFailure pins the failure of the build itself: it
// fails the refresh with the store error and keeps the last snapshot. The build
// fails before the node table is read, so neither entry point reads configs.
func TestRefreshReportsPolicyBuildFailure(t *testing.T) {
	a, store, engine := newPairingCountApp(t)
	ctx := context.Background()
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("baseline refresh: %v", err)
	}
	published := engine.lastPolicy.Revision
	applies := engine.applyCalls
	reads := store.configReadCount()

	errPolicy := errors.New("entries table unavailable")
	store.setPolicyErr(errPolicy)
	if err := a.Catalog.Refresh(ctx); !errors.Is(err, errPolicy) {
		t.Fatalf("refresh error = %v, want the policy-build failure", err)
	}
	if got := store.configReadCount(); got != reads {
		t.Fatalf("ListNodeConfigs reads during a failed policy build = %d, want 0 (the build fails before the node table)", got-reads)
	}
	if engine.lastPolicy.Revision != published {
		t.Fatalf("failed refresh replaced the published snapshot: %s -> %s", published, engine.lastPolicy.Revision)
	}
	if engine.applyCalls != applies {
		t.Fatalf("failed refresh reached the engine: applyCalls=%d", engine.applyCalls)
	}
	if _, err := a.EngineService.Reconcile(ctx); !errors.Is(err, errPolicy) {
		t.Fatalf("reconcile error = %v, want the policy-build failure", err)
	}
	if got := store.configReadCount(); got != reads {
		t.Fatalf("ListNodeConfigs reads during a failed standalone policy build = %d, want 0", got-reads)
	}
}

// Quality degradation is deliberately not re-injected here. A failed
// quality-table read is read-only state: the refresh must not fail, the health
// push of that same refresh must still happen, and the last published tiers
// must stay usable. That fault is injected once, against the real Manager, in
// internal/runtime/catalog_pairing_test.go
// (TestCatalogRefreshKeepsQualityOnReadFailure), which can observe the
// published tier, the active routing and the build count together. The
// app-side "every step still runs" contract for the same failure is already
// pinned by quality_push_test.go (TestRefreshRunsEveryStepWhenQualityFails,
// TestQualitySnapshotSurvivesReadFailure), so repeating it in this file would
// only duplicate the same fault semantics.
