package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// lockedMemStore serializes every store call made through the Store interface.
// memStore is intentionally minimal and has some unlocked reads; concurrent
// probe/update tests need a race-free wrapper around it.
type lockedMemStore struct {
	*memStore
	lmu sync.Mutex
}

func (s *lockedMemStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetSettings(ctx)
}
func (s *lockedMemStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListNodeAccessLandings(ctx)
}
func (s *lockedMemStore) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetNodeAccessLanding(ctx, landing)
}
func (s *lockedMemStore) CreateNodeAccessLandingWithPaths(ctx context.Context, landing domain.NodeAccessLanding, now time.Time, build func(domain.NodeAccessLanding) []domain.NodeAccessPath) (domain.NodeAccessLanding, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.CreateNodeAccessLandingWithPaths(ctx, landing, now, build)
}
func (s *lockedMemStore) ReplaceNodeAccessPaths(ctx context.Context, landing domain.NodeKey, expectRevision string, paths []domain.NodeAccessPath, refreshedAt *time.Time) (bool, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ReplaceNodeAccessPaths(ctx, landing, expectRevision, paths, refreshedAt)
}
func (s *lockedMemStore) DeleteNodeAccessLanding(ctx context.Context, landing domain.NodeKey, expectRevision string) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.DeleteNodeAccessLanding(ctx, landing, expectRevision)
}
func (s *lockedMemStore) SetNodeAccessLandingHealth(ctx context.Context, landing domain.NodeKey, health domain.Health) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetNodeAccessLandingHealth(ctx, landing, health)
}
func (s *lockedMemStore) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListNodeAccessPaths(ctx, landing)
}
func (s *lockedMemStore) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListAllNodeAccessPaths(ctx)
}
func (s *lockedMemStore) GetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey) (domain.PathHealthIndex, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetNodeAccessPathHealth(ctx, landing)
}
func (s *lockedMemStore) SetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetNodeAccessPathHealth(ctx, landing, tag, health)
}
func (s *lockedMemStore) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetNodeAccessPathHealthBatch(ctx, landing, health)
}
func (s *lockedMemStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListNodeConfigs(ctx)
}
func (s *lockedMemStore) GetNodeConfig(ctx context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetNodeConfig(ctx, key)
}
func (s *lockedMemStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetHealthIndex(ctx)
}
func (s *lockedMemStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListEntries(ctx)
}
func (s *lockedMemStore) ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListAccounts(ctx, entryID)
}
func (s *lockedMemStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListNodeQualityStates(ctx)
}
func (s *lockedMemStore) GetNodeQualityState(ctx context.Context, key domain.NodeKey) (domain.NodeQualityState, bool, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetNodeQualityState(ctx, key)
}
func (s *lockedMemStore) SetNodeQualityState(ctx context.Context, state domain.NodeQualityState) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetNodeQualityState(ctx, state)
}
func (s *lockedMemStore) DeleteNodeQualityState(ctx context.Context, key domain.NodeKey) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.DeleteNodeQualityState(ctx, key)
}

// TestNodeAccessLockDifferentLandingsIndependent pins that the package-level
// landing lock is per landing key: holding one landing never blocks another.
func TestNodeAccessLockDifferentLandingsIndependent(t *testing.T) {
	unlockA := lockNodeAccessLanding("nk_lock_a")
	defer unlockA()
	acquired := make(chan func(), 1)
	go func() { acquired <- lockNodeAccessLanding("nk_lock_b") }()
	select {
	case unlockB := <-acquired:
		unlockB()
	case <-time.After(time.Second):
		t.Fatal("locking a different landing blocked on another landing's lock")
	}
}

// TestNodeAccessLockSameLandingMutualExclusion pins that the landing lock is a
// real non-reentrant mutex: a second goroutine waits for the same landing key
// until the holder unlocks, and then acquires it.
func TestNodeAccessLockSameLandingMutualExclusion(t *testing.T) {
	landing := domain.NodeKey("nk_lock_same")
	unlockA := lockNodeAccessLanding(landing)
	acquired := make(chan func(), 1)
	go func() { acquired <- lockNodeAccessLanding(landing) }()
	select {
	case unlockB := <-acquired:
		unlockB()
		unlockA()
		t.Fatal("same-landing lock was acquired while another goroutine held it")
	case <-time.After(50 * time.Millisecond):
	}
	unlockA()
	select {
	case unlockB := <-acquired:
		unlockB()
	case <-time.After(time.Second):
		t.Fatal("same-landing lock was not released after the holder unlocked")
	}
}

// newNodeAccessLockStore builds the minimal shared fixture for the landing-lock
// tests: four node configs with nk_l healthy and a pinned account that demands
// nk_l so NodeAccessService keeps its landing row.
func newNodeAccessLockStore() *memStore {
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store.entries = []domain.Entry{{
		ID: 1, Name: "lock-pool", ListenHost: "127.0.0.1", Port: 21000,
		Enabled: true, Strategy: domain.StrategyRotate, Revision: "1",
	}}
	store.accounts[1] = []domain.Account{{
		ID: 1, EntryID: 1, Username: "u1", Enabled: true, Revision: "1",
		Target: &domain.AccountTarget{NodeKey: "nk_l"},
	}}
	return store
}

// TestProbeAndNodeAccessShareLandingLock is the R7 lock-sharing check: the
// probe path (ProbeService.executeNodeAccessFlight) and the NodeAccessService
// comparison publication (commitRelayMeasurement) must take the
// SAME package-level per-landing lock, so holding it blocks both, and a
// different landing key stays independent. It never calls
// lockNodeAccessLanding twice on one goroutine.
func TestProbeAndNodeAccessShareLandingLock(t *testing.T) {
	ctx := context.Background()
	store := newNodeAccessLockStore()
	landing := domain.NodeKey("nk_l")
	// Seed a fresh landing with its 4 active paths so the probe path has
	// candidates to measure after it acquires the lock.
	createNodeAccessTestLanding(t, store, landing, time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC))
	prober := newNodeFakeProber()
	a, _ := newNodeProbeApp(t, store, prober, &fakeEngine{})

	// Hold the shared landing lock; both entry points must block on it.
	unlock := lockNodeAccessLanding(landing)
	probeDone := make(chan error, 1)
	go func() {
		_, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing)
		probeDone <- err
	}()
	refreshDone := make(chan error, 1)
	go func() {
		l, err := store.GetNodeAccessLanding(ctx, landing)
		if err != nil {
			refreshDone <- err
			return
		}
		now := a.NodeAccess.clock.Now()
		measurement := relayMeasurement{
			job:   relayScanJob{key: landing, created: l.CreatedAt, updated: *l.PathsUpdatedAt},
			paths: measuredTestPaths(landing, "nk_a", "nk_b", "nk_c"),
			results: []ProbeOutcome{
				{OK: true, LatencyMS: 40, At: now}, {OK: true, LatencyMS: 45, At: now},
				{OK: true, LatencyMS: 50, At: now}, {OK: true, LatencyMS: 55, At: now},
			},
		}
		_, err = a.NodeAccess.commitRelayMeasurement(ctx, measurement, store.settings, nodeRoutesFromConfigs(store.configs), store.health)
		refreshDone <- err
	}()
	select {
	case err := <-probeDone:
		unlock()
		t.Fatalf("ProbeNodeAccessLanding finished while the shared landing lock was held: %v", err)
	case err := <-refreshDone:
		unlock()
		t.Fatalf("comparison commit finished while the shared landing lock was held: %v", err)
	case <-time.After(150 * time.Millisecond):
	}
	// A different landing key is not blocked by the held one.
	otherAcquired := make(chan func(), 1)
	go func() { otherAcquired <- lockNodeAccessLanding("nk_b") }()
	select {
	case unlockOther := <-otherAcquired:
		unlockOther()
	case <-time.After(time.Second):
		unlock()
		t.Fatal("locking a different landing blocked while the shared lock was held")
	}
	unlock()
	for name, ch := range map[string]chan error{"probe": probeDone, "comparison": refreshDone} {
		select {
		case err := <-ch:
			if err != nil {
				t.Fatalf("%s after unlock: %v", name, err)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("%s did not finish after the shared landing lock was released", name)
		}
	}
	if prober.callCount() == 0 {
		t.Fatal("probe path did not run after the lock was released")
	}
	paths, err := store.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(paths) != 4 {
		t.Fatalf("paths after comparison = %d, %v, want 4", len(paths), err)
	}
}

// isToleratedLandingChurnError reports errors that are expected when a test
// deletes and recreates a landing row while probe and reconcile run.
func isToleratedLandingChurnError(err error) bool {
	if err == nil {
		return true
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return true
	}
	code, _ := CodeOf(err)
	switch code {
	case CodeNotFound, CodeConflict, CodePreconditionFailed:
		return true
	}
	return false
}

// TestConcurrentLandingProbeAndReconcileNoDeadlock is the R7 concurrency
// regression: several goroutines repeatedly probe one landing, run full
// NodeAccessService.Reconcile passes, and delete/recreate the SAME landing key
// for about a second. Probe and Reconcile both take the package-level landing
// lock (via different entry points), so any lock-order inversion or
// double-acquisition would deadlock; this test is meant to run under
// `go test -race -timeout 30s`. Errors caused by the deliberate landing churn
// (not found / conflict / precondition) are tolerated; any other error fails.
func TestConcurrentLandingProbeAndReconcileNoDeadlock(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	store := newNodeAccessLockStore()
	landing := domain.NodeKey("nk_l")
	relays := []domain.NodeKey{"nk_a", "nk_b", "nk_c"}
	// Seed measured paths so discovery can repair them during landing churn.
	createNodeAccessTestLanding(t, store, landing, time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC))
	prober := newNodeFakeProber()
	a, _ := newNodeProbeApp(t, store, prober, &fakeEngine{})

	stop := make(chan struct{})
	errCh := make(chan error, 1024)
	recordErr := func(err error) {
		select {
		case errCh <- err:
		default:
		}
	}
	var wg sync.WaitGroup

	// Probe path: repeated manual probes of the same landing.
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing); !isToleratedLandingChurnError(err) {
					recordErr(err)
				}
			}
		}()
	}
	// NodeAccessService path: full reconcile passes over the same landing.
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				if _, err := a.NodeAccess.Reconcile(ctx); !isToleratedLandingChurnError(err) {
					recordErr(err)
				}
			}
		}()
	}
	// Churn: delete and recreate the same landing key (the row is recreated
	// with fresh paths, mirroring discovery re-creating a landing row).
	for i := 0; i < 2; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				case <-ctx.Done():
					return
				default:
				}
				if l, err := store.GetNodeAccessLanding(ctx, landing); err == nil {
					_ = store.DeleteNodeAccessLanding(ctx, landing, l.Revision)
				}
				_, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, a.NodeAccess.clock.Now(), func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
					return measuredTestPaths(l.LandingNodeKey, relays...)
				})
				if !isToleratedLandingChurnError(err) {
					recordErr(err)
				}
				time.Sleep(2 * time.Millisecond)
			}
		}()
	}

	time.Sleep(time.Second)
	close(stop)
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(8 * time.Second):
		t.Fatal("concurrent probe/reconcile deadlocked: workers did not stop within 8s")
	}
	close(errCh)
	for err := range errCh {
		t.Fatalf("unexpected concurrent probe/reconcile error: %v", err)
	}
	if prober.callCount() == 0 {
		t.Fatal("no probe calls executed during the concurrent run")
	}
}
