package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// These tests pin the publication-order lock at the app boundary with a
// deterministic observation instead of a race: the store (or the engine) pauses
// one step of a publisher and the test calls publishMu.TryLock right there. A
// step that must run under the lock fails TryLock; a step that must run outside
// it succeeds TryLock. Removing the lock from any publisher, or holding it
// across a step that is meant to be outside it, makes the matching assertion
// fail on the first run.

// orderLockStore pauses one read of the publisher under test so the test can
// check whether the publication lock is held at that read. pauseAt selects the
// read; pauseChainCall selects the 1-based ListNodeAccessLandings call (0 =
// never), which lets a test stop after a policy publish has finished and inside
// a state push.
type orderLockStore struct {
	*memStore

	pauseAt        string
	pauseChainCall int
	chainCalls     int

	blocked     chan struct{}
	release     chan struct{}
	blockOnce   sync.Once
	releaseOnce sync.Once
}

// newOrderLockApp wires the paused store behind a test app.
func newOrderLockApp(t *testing.T, store *orderLockStore, engine EngineRuntime) *App {
	t.Helper()
	clock := &fixedClock{now: time.Date(2026, 12, 24, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return a
}

func newOrderLockStore() *orderLockStore {
	base := newMemStore()
	base.configs = []domain.NodeConfig{
		{Key: "nk_a", Name: "A", Protocol: "vless", Server: "a.example", Port: 443, ExitIP: "203.0.113.7"},
	}
	return &orderLockStore{
		memStore: base,
		blocked:  make(chan struct{}),
		release:  make(chan struct{}),
	}
}

// holdUntilReleased signals arrival once and waits for the test to release it.
func (s *orderLockStore) holdUntilReleased() {
	s.blockOnce.Do(func() { close(s.blocked) })
	<-s.release
}

func (s *orderLockStore) releasePaused() {
	s.releaseOnce.Do(func() { close(s.release) })
}

func (s *orderLockStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	entries, err := s.memStore.ListEntries(ctx)
	if err != nil {
		return nil, err
	}
	if s.pauseAt == "entries" {
		s.holdUntilReleased()
	}
	return entries, nil
}

func (s *orderLockStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	configs, err := s.memStore.ListNodeConfigs(ctx)
	if err != nil {
		return nil, err
	}
	if s.pauseAt == "config" {
		s.holdUntilReleased()
	}
	return configs, nil
}

func (s *orderLockStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	health, err := s.memStore.GetHealthIndex(ctx)
	if err != nil {
		return nil, err
	}
	if s.pauseAt == "health" {
		s.holdUntilReleased()
	}
	return health, nil
}

func (s *orderLockStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	s.chainCalls++
	call := s.chainCalls
	landings, err := s.memStore.ListNodeAccessLandings(ctx)
	if err != nil {
		return nil, err
	}
	if s.pauseChainCall > 0 && call == s.pauseChainCall {
		s.holdUntilReleased()
	}
	return landings, nil
}

// lockFree reports whether the publication lock is free right now. When it is,
// the lock is returned free, so the probe leaves no trace.
func lockFree(c *CatalogService) bool {
	if !c.publishMu.TryLock() {
		return false
	}
	c.publishMu.Unlock()
	return true
}

// waitOrderBlocked waits for the paused step's arrival. The timeout is only a
// failure guard for a missing arrival; ordering is decided by the channel.
func waitOrderBlocked(t *testing.T, s *orderLockStore, what string) {
	t.Helper()
	select {
	case <-s.blocked:
	case <-time.After(5 * time.Second):
		s.releasePaused()
		t.Fatalf("%s never reached its paused read", what)
	}
}

// waitOrderCall waits for a call to return. The timeout is only a failure guard.
func waitOrderCall(t *testing.T, done <-chan error, what string) {
	t.Helper()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("%s: %v", what, err)
		}
	case <-time.After(5 * time.Second):
		t.Fatalf("%s never returned", what)
	}
}

// TestPublishOrderLockHeldDuringPolicyRead covers every publisher: Refresh's
// first publish, PublishPolicy, PublishPolicyForExitChange (which publishes
// through PublishPolicy) and the standalone reconcile all hold the same lock
// while they read the policy they are about to publish. A publisher that read
// outside the lock could publish an older read after a newer one.
func TestPublishOrderLockHeldDuringPolicyRead(t *testing.T) {
	cases := []struct {
		name    string
		pauseAt string
		call    func(*App) error
	}{
		{"refresh-first-publish", "config", func(a *App) error {
			return a.Catalog.Refresh(context.Background())
		}},
		{"publish-policy", "config", func(a *App) error {
			return a.Catalog.PublishPolicy(context.Background())
		}},
		{"publish-policy-for-exit-change", "config", func(a *App) error {
			return a.Catalog.PublishPolicyForExitChange(context.Background(), "nk_a")
		}},
		{"standalone-reconcile", "entries", func(a *App) error {
			_, err := a.EngineService.Reconcile(context.Background())
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newOrderLockStore()
			store.pauseAt = tc.pauseAt
			a := newOrderLockApp(t, store, &fakeEngine{})

			done := make(chan error, 1)
			go func() { done <- tc.call(a) }()
			waitOrderBlocked(t, store, tc.name)
			if lockFree(a.Catalog) {
				t.Fatalf("publishMu was free while %s was paused in its policy read; the read and the publication built from it must share the lock", tc.name)
			}
			store.releasePaused()
			waitOrderCall(t, done, tc.name)
			if !lockFree(a.Catalog) {
				t.Fatalf("publishMu was still held after %s returned", tc.name)
			}
		})
	}
}

// TestPublishOrderLockReleasedOutsidePublication pins the two unlock points the
// design keeps: Refresh releases the lock between its first publish and its
// state pushes/reconcile, and PublishPolicy releases it before pushing path
// health. A refresh that held the lock across its whole body would serialize
// every state push and reconcile behind a health read; both are checked with
// TryLock while the call is paused in that outside step.
func TestPublishOrderLockReleasedOutsidePublication(t *testing.T) {
	t.Run("refresh-between-publish-and-state-push", func(t *testing.T) {
		store := newOrderLockStore()
		store.pauseAt = "health"
		a := newOrderLockApp(t, store, &fakeEngine{})

		done := make(chan error, 1)
		go func() { done <- a.Catalog.Refresh(context.Background()) }()
		waitOrderBlocked(t, store, "refresh")
		if !lockFree(a.Catalog) {
			t.Fatal("publishMu was still held while Refresh pushed health between its first publish and its reconcile")
		}
		store.releasePaused()
		waitOrderCall(t, done, "refresh")
		if !lockFree(a.Catalog) {
			t.Fatal("publishMu was still held after Refresh returned")
		}
	})

	t.Run("publish-policy-before-state-evaluation", func(t *testing.T) {
		store := newOrderLockStore()
		// ListNodeAccessLandings call 1 is buildPolicyRound inside the
		// publish; call 2 is evaluateNodeAccessSelectionsForStore in the
		// state push/evaluation that runs after the publish returned. The
		// engine implements NodeAccessSelectionEvaluator so that call happens.
		store.pauseChainCall = 2
		a := newOrderLockApp(t, store, &basePushEngine{})

		done := make(chan error, 1)
		go func() { done <- a.Catalog.PublishPolicy(context.Background()) }()
		waitOrderBlocked(t, store, "publish policy")
		if !lockFree(a.Catalog) {
			t.Fatal("publishMu was still held while PublishPolicy pushed state after its publish")
		}
		store.releasePaused()
		waitOrderCall(t, done, "publish policy")
		if !lockFree(a.Catalog) {
			t.Fatal("publishMu was still held after PublishPolicy returned")
		}
	})
}

// TestPublishOrderLockHeldThroughSetPolicy pins that the lock is still held when
// the snapshot reaches SetPolicy, not only while the store is read: releasing
// it between the read and SetPolicy would let a newer publisher publish in
// between and then have this older snapshot overwrite it.
func TestPublishOrderLockHeldThroughSetPolicy(t *testing.T) {
	cases := []struct {
		name string
		call func(*App) error
	}{
		{"publish-policy", func(a *App) error {
			return a.Catalog.PublishPolicy(context.Background())
		}},
		{"refresh-first-publish", func(a *App) error {
			return a.Catalog.Refresh(context.Background())
		}},
		{"standalone-reconcile", func(a *App) error {
			_, err := a.EngineService.Reconcile(context.Background())
			return err
		}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			engine := newOrderSetPolicyEngine()
			store := newOrderLockStore()
			a := newOrderLockApp(t, store, engine)

			done := make(chan error, 1)
			go func() { done <- tc.call(a) }()
			select {
			case <-engine.blocked:
			case <-time.After(5 * time.Second):
				close(engine.release)
				t.Fatalf("%s never reached SetPolicy", tc.name)
			}
			if lockFree(a.Catalog) {
				t.Fatalf("publishMu was free while %s was in SetPolicy; the read and the SetPolicy built from it must share the lock", tc.name)
			}
			close(engine.release)
			waitOrderCall(t, done, tc.name)
			if !lockFree(a.Catalog) {
				t.Fatalf("publishMu was still held after %s returned", tc.name)
			}
		})
	}
}

// orderSetPolicyEngine pauses the first SetPolicy call so the test can check the
// publication lock while the snapshot is being handed to the runtime.
type orderSetPolicyEngine struct {
	*fakeEngine

	blocked   chan struct{}
	release   chan struct{}
	blockOnce sync.Once
}

func newOrderSetPolicyEngine() *orderSetPolicyEngine {
	return &orderSetPolicyEngine{
		fakeEngine: &fakeEngine{},
		blocked:    make(chan struct{}),
		release:    make(chan struct{}),
	}
}

func (e *orderSetPolicyEngine) SetPolicy(snapshot domain.PolicySnapshot) {
	e.blockOnce.Do(func() { close(e.blocked) })
	<-e.release
	e.fakeEngine.SetPolicy(snapshot)
}

// orderHandoffEngine blocks the spec hand-off of a reconcile so the test can
// check that the publication lock is still held there. async selects the
// debounced RequestReconcile hand-off; otherwise Apply is the hand-off.
type orderHandoffEngine struct {
	*fakeEngine

	async     bool
	blocked   chan struct{}
	release   chan struct{}
	blockOnce sync.Once

	reqMu     sync.Mutex
	requested int
}

func newOrderHandoffEngine(async bool) *orderHandoffEngine {
	return &orderHandoffEngine{
		fakeEngine: &fakeEngine{},
		async:      async,
		blocked:    make(chan struct{}),
		release:    make(chan struct{}),
	}
}

func (e *orderHandoffEngine) holdHandoff() {
	e.blockOnce.Do(func() { close(e.blocked) })
	<-e.release
}

func (e *orderHandoffEngine) Apply(ctx context.Context, spec domain.EngineSpec) (EngineStatus, error) {
	if !e.async {
		e.holdHandoff()
	}
	return e.fakeEngine.Apply(ctx, spec)
}

func (e *orderHandoffEngine) RequestReconcile(spec domain.EngineSpec) {
	e.reqMu.Lock()
	e.requested++
	e.reqMu.Unlock()
	if e.async {
		e.holdHandoff()
	}
}

// TestPublishOrderLockHeldThroughSpecHandoff pins that a standalone reconcile
// holds the lock through the spec hand-off, not only through the policy read:
// releasing it before applySpec would let a newer policy be published between
// the policy this round read and the spec built from it. The hand-off is paused
// for both the synchronous Apply and the asynchronous RequestReconcile.
func TestPublishOrderLockHeldThroughSpecHandoff(t *testing.T) {
	for _, mode := range []string{"sync", "async"} {
		t.Run(mode, func(t *testing.T) {
			engine := newOrderHandoffEngine(mode == "async")
			var runtime EngineRuntime = engine
			if mode == "sync" {
				// Hide RequestReconcile so the app takes the synchronous Apply
				// path, as a runtime without the optional capability does.
				runtime = struct{ EngineRuntime }{engine}
			}
			store := newOrderLockStore()
			a := newOrderLockApp(t, store, runtime)

			done := make(chan error, 1)
			go func() {
				_, err := a.EngineService.Reconcile(context.Background())
				done <- err
			}()
			select {
			case <-engine.blocked:
			case <-time.After(5 * time.Second):
				t.Fatal("reconcile never reached the spec hand-off")
			}
			if lockFree(a.Catalog) {
				t.Fatalf("publishMu was free at the %s spec hand-off; the lock must cover the hand-off", mode)
			}
			close(engine.release)
			waitOrderCall(t, done, "reconcile")
			if !lockFree(a.Catalog) {
				t.Fatal("publishMu was still held after reconcile returned")
			}
			if mode == "async" {
				engine.reqMu.Lock()
				requested := engine.requested
				engine.reqMu.Unlock()
				if requested != 1 {
					t.Fatalf("RequestReconcile calls = %d, want 1", requested)
				}
			}
		})
	}
}
