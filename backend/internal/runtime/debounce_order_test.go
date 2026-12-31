package runtime

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// These tests pin plan §P1-B: the active engine generation and the reconcile
// target are two different things. A request for the active hash must still
// reach the debounced worker while another target is queued, building or
// waiting to retry, and the status must tell the app that a target is pending.
//
// They run inside testing/synctest bubbles: time.Sleep advances the fake clock
// and synctest.Wait blocks until the worker has settled, so ordering is decided
// by the fake timer and the channels, never by wall-clock sleeps. The app is
// wired to the real Manager through the same Catalog.Refresh path the server
// uses, so the app's applySpec short-circuit is part of what is asserted.

const (
	debounceTestDebounce  = 100 * time.Millisecond
	debounceTestRetryBase = time.Second
)

func debounceTestOptions() Options {
	return Options{
		Debounce:  debounceTestDebounce,
		RetryBase: debounceTestRetryBase,
		RetryMax:  30 * time.Second,
	}
}

// debounceClock is the minimal app.Clock; inside a synctest bubble time.Now is
// the bubble's fake clock.
type debounceClock struct{}

func (debounceClock) Now() time.Time { return time.Now() }

// debounceBus discards published events and logs. The embedded interface is nil
// on purpose: an unexpected call panics instead of silently passing.
type debounceBus struct{ app.EventBus }

func (debounceBus) Publish(context.Context, domain.Event) error { return nil }
func (debounceBus) PublishLog(context.Context, domain.LogEntry) {}

// debounceStore is the catalog store double: exactly one node whose key the
// test can swap. The embedded app.Store stays nil so an unexpected read panics.
type debounceStore struct {
	app.Store

	mu   sync.Mutex
	node domain.NodeKey
}

func (s *debounceStore) setNode(key domain.NodeKey) {
	s.mu.Lock()
	s.node = key
	s.mu.Unlock()
}

func (s *debounceStore) ListEntries(context.Context) ([]domain.Entry, error) { return nil, nil }
func (s *debounceStore) ListZones(context.Context) ([]domain.Zone, error)    { return nil, nil }

func (s *debounceStore) ListNodeAccessLandings(context.Context) ([]domain.NodeAccessLanding, error) {
	return nil, nil
}

func (s *debounceStore) ListAllNodeAccessPaths(context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	return map[domain.NodeKey][]domain.NodeAccessPath{}, nil
}

func (s *debounceStore) ListNodeConfigs(context.Context) ([]domain.NodeConfig, error) {
	s.mu.Lock()
	node := s.node
	s.mu.Unlock()
	return []domain.NodeConfig{testNode(node, "socks", string(node)+".example", 1080)}, nil
}

func (s *debounceStore) GetSettings(context.Context) (domain.Settings, error) {
	return domain.DefaultSettings(), nil
}

func (s *debounceStore) GetHealthIndex(context.Context) (domain.HealthIndex, error) {
	return domain.HealthIndex{}, nil
}

func (s *debounceStore) ListNodeQualityStates(context.Context) ([]domain.NodeQualityState, error) {
	return nil, nil
}

// debounceEvents counts the runtime events emitted by the worker so a test can
// tell a silent no-op from a rebuilt generation.
type debounceEvents struct {
	mu      sync.Mutex
	rebuilt int
	failed  int
}

func (c *debounceEvents) record(ev EngineEvent) {
	c.mu.Lock()
	defer c.mu.Unlock()
	switch ev.Type {
	case EventEngineRebuilt:
		c.rebuilt++
	case EventEngineBuildFailed:
		c.failed++
	}
}

func (c *debounceEvents) counts() (rebuilt, failed int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.rebuilt, c.failed
}

// newDebounceFixture wires the real Manager behind the app for the debounced
// RequestReconcile path. Cleanup closes the manager inside the bubble so the
// worker exits before synctest.Test returns.
func newDebounceFixture(t *testing.T, opts Options) (*app.App, *debounceStore, *Manager, *fakeBuilder, *debounceEvents) {
	t.Helper()
	return newDebounceFixtureWithBuilder(t, opts, newFakeBuilder())
}

func newDebounceFixtureWithBuilder(t *testing.T, opts Options, builder *fakeBuilder) (*app.App, *debounceStore, *Manager, *fakeBuilder, *debounceEvents) {
	t.Helper()
	store := &debounceStore{node: "nk_a"}
	events := &debounceEvents{}
	opts.OnEvent = events.record
	m := NewManager(builder, opts)
	t.Cleanup(func() { _ = m.Close() })
	a, err := app.New(app.Deps{Clock: debounceClock{}, Store: store, Engine: m, Bus: debounceBus{}})
	if err != nil {
		t.Fatalf("app.New: %v", err)
	}
	return a, store, m, builder, events
}

// newDebounceManagerFixture builds only the Manager, for the white-box worker
// tests that do not need the app layer.
func newDebounceManagerFixture(t *testing.T, opts Options) (*Manager, *fakeBuilder) {
	t.Helper()
	builder := newFakeBuilder()
	m := NewManager(builder, opts)
	t.Cleanup(func() { _ = m.Close() })
	return m, builder
}

// debounceRefresh runs one Catalog.Refresh for node and waits for the worker to
// consume the wake it caused.
func debounceRefresh(t *testing.T, a *app.App, store *debounceStore, node domain.NodeKey) {
	t.Helper()
	store.setNode(node)
	if err := a.Catalog.Refresh(context.Background()); err != nil {
		t.Fatalf("Refresh(%s): %v", node, err)
	}
	synctest.Wait()
}

// debounceAdvance advances the fake clock by d and waits for the worker to
// settle on whatever fired.
func debounceAdvance(d time.Duration) {
	time.Sleep(d)
	synctest.Wait()
}

// failNextBuild arms one build failure on the fake builder.
func (b *fakeBuilder) failNextBuild(err error) {
	b.mu.Lock()
	b.failNext = true
	b.buildErr = err
	b.mu.Unlock()
}

func debounceTags(spec domain.EngineSpec) []string {
	tags := make([]string, 0, len(spec.Outbounds))
	for _, ob := range spec.Outbounds {
		tags = append(tags, ob.Tag)
	}
	return tags
}

func debounceRouteKeys(routes []domain.NodeRoute) []domain.NodeKey {
	keys := make([]domain.NodeKey, 0, len(routes))
	for _, route := range routes {
		keys = append(keys, route.Key)
	}
	return keys
}

// debounceAssertRoute checks the final observable state for want: no pending
// target, ready generation, and policy + active outbound + NodeOutbounds agree.
func debounceAssertRoute(t *testing.T, m *Manager, want domain.NodeKey) {
	t.Helper()
	st := m.Status()
	if st.Pending {
		t.Errorf("Status().Pending = true, want false")
	}
	if st.State != EngineStateReady {
		t.Errorf("State = %q, want ready", st.State)
	}
	if st.LastError != "" {
		t.Errorf("LastError = %q, want empty", st.LastError)
	}
	h := m.ActiveHandle()
	if h == nil {
		t.Fatal("no active engine generation")
	}
	if got := debounceTags(h.Spec()); len(got) != 1 || got[0] != NodeTag(want) {
		t.Errorf("active outbounds = %v, want [%s]", got, NodeTag(want))
	}
	outbounds, err := m.NodeOutbounds()
	if err != nil {
		t.Fatalf("NodeOutbounds: %v", err)
	}
	if !outbounds[want] {
		t.Errorf("NodeOutbounds[%s] = false, want true (map=%v)", want, outbounds)
	}
	policy := m.Policy()
	if len(policy.Nodes) != 1 || policy.Nodes[0].Key != want {
		t.Errorf("policy routes = %v, want [%s]", debounceRouteKeys(policy.Nodes), want)
	}
}

// TestDebounceIdleSameTargetSkipsQueueAndBuild covers the first row: with a
// ready engine on hash A and nothing pending, a request for A is a no-op. The
// app short-circuits before RequestReconcile, so it neither builds nor forms a
// pending flag (which would stall node-access selection).
func TestDebounceIdleSameTargetSkipsQueueAndBuild(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, store, m, builder, events := newDebounceFixture(t, debounceTestOptions())

		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)
		if builder.buildCount() != 1 {
			t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
		}
		handle := m.ActiveHandle()
		if st := m.Status(); st.Pending || st.Generation != 1 {
			t.Fatalf("baseline status: pending=%v gen=%d", st.Pending, st.Generation)
		}

		// Same target while idle: must return before the runtime queue.
		debounceRefresh(t, a, store, "nk_a")
		if m.Status().Pending {
			t.Error("idle same-target request formed a pending reconcile")
		}
		debounceAdvance(5 * debounceTestDebounce)

		if builder.buildCount() != 1 {
			t.Errorf("idle same-target request rebuilt: builds = %d, want 1", builder.buildCount())
		}
		if m.ActiveHandle() != handle {
			t.Error("idle same-target request replaced the live generation")
		}
		if st := m.Status(); st.Generation != 1 || st.Pending {
			t.Errorf("after idle request: gen=%d pending=%v, want gen 1 not pending", st.Generation, st.Pending)
		}
		if rebuilt, failed := events.counts(); rebuilt != 1 || failed != 0 {
			t.Errorf("events rebuilt=%d failed=%d, want 1/0", rebuilt, failed)
		}
		debounceAssertRoute(t, m, "nk_a")
	})
}

// TestDebounceRevertWhileBQueued covers the second row: A is active, B is
// queued inside its debounce, then A is requested again. The app must not skip
// the A request just because the active hash is A; the worker must replace the
// queued B with A and reuse the live A generation without a rebuild.
func TestDebounceRevertWhileBQueued(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, store, m, builder, events := newDebounceFixture(t, debounceTestOptions())

		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)
		if builder.buildCount() != 1 {
			t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
		}
		handleA := m.ActiveHandle()

		debounceRefresh(t, a, store, "nk_b")
		if !m.Status().Pending {
			t.Fatal("B is queued in its debounce but pending is false")
		}
		if builder.buildCount() != 1 {
			t.Fatalf("B built inside its debounce: builds = %d", builder.buildCount())
		}

		// A comes back before B's debounce fires; the last target must win.
		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)

		if builder.buildCount() != 1 {
			t.Errorf("queued B was built after reverting to A: builds = %d, want 1", builder.buildCount())
		}
		if m.ActiveHandle() != handleA {
			t.Error("revert replaced the live A generation instead of reusing it")
		}
		if st := m.Status(); st.Generation != 1 || st.Pending {
			t.Errorf("after revert: gen=%d pending=%v, want gen 1 not pending", st.Generation, st.Pending)
		}
		if rebuilt, failed := events.counts(); rebuilt != 1 || failed != 0 {
			t.Errorf("events rebuilt=%d failed=%d, want 1/0", rebuilt, failed)
		}
		debounceAssertRoute(t, m, "nk_a")
	})
}

// TestDebounceFailedBuildRevertsToLiveGeneration covers the third row: B's
// build fails while A keeps serving, so the status is failed and B's retry is
// armed. Reverting to A cancels the retry and restores ready without a build,
// without touching the generation and without leaving LastError behind.
func TestDebounceFailedBuildRevertsToLiveGeneration(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, store, m, builder, events := newDebounceFixture(t, debounceTestOptions())

		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)
		if builder.buildCount() != 1 {
			t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
		}
		handleA := m.ActiveHandle()

		builder.failNextBuild(errors.New("B build failure"))
		debounceRefresh(t, a, store, "nk_b")
		debounceAdvance(2 * debounceTestDebounce)
		st := m.Status()
		if st.State != EngineStateFailed || st.LastError == "" || st.Generation != 1 || !st.Pending {
			t.Fatalf("after B failed: state=%q last_error=%q gen=%d pending=%v", st.State, st.LastError, st.Generation, st.Pending)
		}
		if builder.buildCount() != 2 {
			t.Fatalf("builds after B failed = %d, want 2", builder.buildCount())
		}

		// Revert to A while B's retry timer is armed.
		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)

		st = m.Status()
		if st.State != EngineStateReady {
			t.Errorf("state after revert = %q, want ready", st.State)
		}
		if st.LastError != "" {
			t.Errorf("last_error after revert = %q, want empty", st.LastError)
		}
		if st.Generation != 1 {
			t.Errorf("generation after revert = %d, want 1", st.Generation)
		}
		if st.Pending {
			t.Error("pending after revert = true, want false")
		}
		if m.ActiveHandle() != handleA {
			t.Error("revert replaced the live A generation")
		}
		if builder.buildCount() != 2 {
			t.Errorf("builds after revert = %d, want 2 (no restore build)", builder.buildCount())
		}
		if rebuilt, failed := events.counts(); rebuilt != 1 || failed != 1 {
			t.Errorf("events rebuilt=%d failed=%d, want 1/1", rebuilt, failed)
		}

		// Long enough for the canceled B retry (RetryBase) and several
		// backoff steps: nothing more may build.
		debounceAdvance(5 * time.Second)
		if builder.buildCount() != 2 {
			t.Errorf("canceled B retry still built: builds = %d, want 2", builder.buildCount())
		}
		if st := m.Status(); st.State != EngineStateReady || st.LastError != "" || st.Generation != 1 || st.Pending {
			t.Errorf("after settling: state=%q last_error=%q gen=%d pending=%v", st.State, st.LastError, st.Generation, st.Pending)
		}
		debounceAssertRoute(t, m, "nk_a")
	})
}

// TestDebounceRepeatTargetKeepsTimerAndBackoff covers the fourth row: while B's
// retry is waiting, another request for the same B must keep the armed timer
// and the backoff state. The test pins both: the retry fires exactly at the
// original RetryBase deadline (not after a fresh debounce), and the following
// retry waits 2x RetryBase (not RetryBase again).
func TestDebounceRepeatTargetKeepsTimerAndBackoff(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, store, m, builder, events := newDebounceFixture(t, debounceTestOptions())

		debounceRefresh(t, a, store, "nk_a")      // t=0
		debounceAdvance(2 * debounceTestDebounce) // t=200ms; A builds at 100ms
		if builder.buildCount() != 1 {
			t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
		}

		builder.failNextBuild(errors.New("first B failure"))
		debounceRefresh(t, a, store, "nk_b")      // t=200ms
		debounceAdvance(2 * debounceTestDebounce) // t=400ms; B fails at 300ms, retry armed for 1300ms
		if builder.buildCount() != 2 {
			t.Fatalf("builds after first B failure = %d, want 2", builder.buildCount())
		}
		if st := m.Status(); st.State != EngineStateFailed || !st.Pending {
			t.Fatalf("after B failed: state=%q pending=%v", st.State, st.Pending)
		}

		// Repeat B while the retry timer is waiting. Arm the retry itself to
		// fail too, so the next interval exposes a reset backoff.
		builder.failNextBuild(errors.New("second B failure"))
		debounceRefresh(t, a, store, "nk_b") // t=400ms
		if st := m.Status(); st.State != EngineStateFailed || !st.Pending {
			t.Fatalf("after repeat B: state=%q pending=%v", st.State, st.Pending)
		}
		if builder.buildCount() != 2 {
			t.Fatalf("repeat B built immediately: builds = %d, want 2", builder.buildCount())
		}

		// Before the original RetryBase deadline (1300ms) there must be no
		// build. A reset debounce timer would have fired at 500ms.
		debounceAdvance(850 * time.Millisecond) // t=1250ms
		if builder.buildCount() != 2 {
			t.Errorf("repeat B reset the retry timer: builds = %d at t=1250ms, want 2", builder.buildCount())
		}

		// The original retry fires at 1300ms and fails again; the next retry
		// is armed for 1300+2s = 3300ms, not 1300+1s.
		debounceAdvance(100 * time.Millisecond) // t=1350ms
		if builder.buildCount() != 3 {
			t.Fatalf("original retry did not fire at RetryBase: builds = %d, want 3", builder.buildCount())
		}
		if st := m.Status(); st.State != EngineStateFailed || !st.Pending {
			t.Fatalf("after second B failure: state=%q pending=%v", st.State, st.Pending)
		}

		// If the repeat had reset the backoff, the next retry would fire at
		// 2300ms (1300 + RetryBase). It must not.
		debounceAdvance(1500 * time.Millisecond) // t=2850ms
		if builder.buildCount() != 3 {
			t.Errorf("repeat B reset the backoff: builds = %d at t=2850ms, want 3", builder.buildCount())
		}

		// At 3300ms the retry succeeds and the target settles on B.
		debounceAdvance(500 * time.Millisecond) // t=3350ms
		if builder.buildCount() != 4 {
			t.Errorf("backed-off retry did not fire at 2x RetryBase: builds = %d, want 4", builder.buildCount())
		}
		if st := m.Status(); st.Generation != 2 || st.Pending {
			t.Errorf("after retry success: gen=%d pending=%v, want gen 2 not pending", st.Generation, st.Pending)
		}
		if rebuilt, failed := events.counts(); rebuilt != 2 || failed != 2 {
			t.Errorf("events rebuilt=%d failed=%d, want 2/2", rebuilt, failed)
		}
		debounceAssertRoute(t, m, "nk_b")
	})
}

// TestEmptyWakeDoesNotClearPending covers the fifth row: a wake with no queued
// target must leave the pending flag alone, both while a debounce timer owns a
// target and while a retry timer does. The worker reads the empty want queue and
// leaves clearing to clearReconcilePendingIfIdle, which only clears together
// with observing the empty queue under wantMu.
func TestEmptyWakeDoesNotClearPending(t *testing.T) {
	t.Run("debounce", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, builder := newDebounceManagerFixture(t, debounceTestOptions())

			m.RequestReconcile(testSpec("nk_a"))
			synctest.Wait()
			if !m.reconcilePending.Load() || !m.Status().Pending {
				t.Fatal("queued request did not mark pending")
			}
			if builder.buildCount() != 0 {
				t.Fatalf("built inside the debounce: %d", builder.buildCount())
			}

			// Inject an empty wake directly (white box): the worker takes no
			// target but a debounce timer is still armed for A.
			m.wake <- struct{}{}
			synctest.Wait()
			if !m.reconcilePending.Load() {
				t.Error("empty wake cleared reconcilePending while a debounce target was armed")
			}
			if !m.Status().Pending {
				t.Error("Status().Pending = false after an empty wake")
			}
			if builder.buildCount() != 0 {
				t.Fatalf("empty wake built something: %d", builder.buildCount())
			}

			debounceAdvance(2 * debounceTestDebounce)
			if builder.buildCount() != 1 {
				t.Fatalf("the armed target was lost after the empty wake: builds = %d", builder.buildCount())
			}
			if m.reconcilePending.Load() {
				t.Error("reconcilePending stayed set after the target completed")
			}
			if got := m.ActiveHandle().Spec().Outbounds[0].Tag; got != NodeTag("nk_a") {
				t.Errorf("active outbound = %q, want %q", got, NodeTag("nk_a"))
			}
		})
	})

	t.Run("retry", func(t *testing.T) {
		synctest.Test(t, func(t *testing.T) {
			m, builder := newDebounceManagerFixture(t, debounceTestOptions())

			m.RequestReconcile(testSpec("nk_a"))
			debounceAdvance(2 * debounceTestDebounce)
			if builder.buildCount() != 1 {
				t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
			}

			builder.failNextBuild(errors.New("transient"))
			m.RequestReconcile(testSpec("nk_b"))
			debounceAdvance(2 * debounceTestDebounce)
			if builder.buildCount() != 2 {
				t.Fatalf("builds after failure = %d, want 2", builder.buildCount())
			}
			if st := m.Status(); st.State != EngineStateFailed || !st.Pending {
				t.Fatalf("after failure: state=%q pending=%v", st.State, st.Pending)
			}

			m.wake <- struct{}{}
			synctest.Wait()
			if !m.reconcilePending.Load() || !m.Status().Pending {
				t.Error("empty wake cleared pending while a retry timer was armed")
			}

			debounceAdvance(debounceTestRetryBase + 2*debounceTestDebounce)
			if builder.buildCount() != 3 {
				t.Fatalf("retry did not run after the empty wake: builds = %d, want 3", builder.buildCount())
			}
			if m.reconcilePending.Load() {
				t.Error("reconcilePending stayed set after the retry completed")
			}
			if st := m.Status(); st.State != EngineStateReady || st.Generation != 2 {
				t.Errorf("after retry: state=%q gen=%d, want ready gen 2", st.State, st.Generation)
			}
			if got := m.ActiveHandle().Spec().Outbounds[0].Tag; got != NodeTag("nk_b") {
				t.Errorf("active outbound = %q, want %q", got, NodeTag("nk_b"))
			}
		})
	})
}

// TestClearReconcilePendingRequiresEmptyWant pins the helper's rule directly:
// with a target still queued the flag stays; once the queue is empty it clears.
func TestClearReconcilePendingRequiresEmptyWant(t *testing.T) {
	m, _ := newDebounceManagerFixture(t, Options{Debounce: time.Hour})

	spec := testSpec("nk_a")
	m.wantMu.Lock()
	m.want = &spec
	m.reconcilePending.Store(true)
	m.wantMu.Unlock()

	m.clearReconcilePendingIfIdle()
	if !m.reconcilePending.Load() {
		t.Error("cleared pending while a target was still queued")
	}

	m.wantMu.Lock()
	m.want = nil
	m.wantMu.Unlock()
	m.clearReconcilePendingIfIdle()
	if m.reconcilePending.Load() {
		t.Error("pending stayed set with an empty queue")
	}
}

// TestDebounceRevertWhileBuildInFlight covers the sixth row: B is already
// building (frozen in a blocking builder), then A is requested. The in-flight
// build is allowed to finish, but the queued A must not be dropped as "same as
// the active hash" and the engine must return to A.
func TestDebounceRevertWhileBuildInFlight(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		builder := newFakeBuilder()
		started := make(chan struct{})
		release := make(chan struct{})
		var releaseOnce sync.Once
		unblock := func() { releaseOnce.Do(func() { close(release) }) }
		// Always unblock the builder before the manager is closed, so a failed
		// assertion cannot leave the worker parked inside Build and hang the
		// synctest bubble cleanup.
		defer unblock()
		builder.mu.Lock()
		builder.hook = func(ctx context.Context, spec domain.EngineSpec) error {
			if len(spec.Outbounds) == 1 && spec.Outbounds[0].Tag == NodeTag("nk_b") {
				close(started)
				<-release
			}
			return nil
		}
		builder.mu.Unlock()

		a, store, m, _, events := newDebounceFixtureWithBuilder(t, debounceTestOptions(), builder)

		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)
		if builder.buildCount() != 1 {
			t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
		}
		handleA := m.ActiveHandle()

		debounceRefresh(t, a, store, "nk_b")
		// Let B's debounce fire; the worker is frozen inside Build.
		debounceAdvance(2 * debounceTestDebounce)
		select {
		case <-started:
		default:
			t.Fatal("B build never started")
		}
		if !m.building.Load() {
			t.Fatal("building = false while Build is blocked")
		}
		if builder.buildCount() != 2 {
			t.Fatalf("builds while B is building = %d, want 2", builder.buildCount())
		}
		if m.ActiveHandle() != handleA {
			t.Fatal("active generation changed while B is still building")
		}
		if st := m.Status(); st.State != EngineStateBuilding || !st.Pending {
			t.Fatalf("status during the B build: state=%q pending=%v", st.State, st.Pending)
		}

		// Request A while B is still building. A matches the active hash, but a
		// different target is in flight, so the request must be recorded.
		debounceRefresh(t, a, store, "nk_a")
		if !m.Status().Pending {
			t.Error("pending cleared while A was queued behind the in-flight build")
		}
		if m.ActiveHandle() != handleA {
			t.Error("A request replaced the active generation before B finished")
		}

		unblock()
		debounceAdvance(4 * debounceTestDebounce)

		if builder.buildCount() != 3 {
			t.Errorf("builds = %d, want 3 (A, B, back to A)", builder.buildCount())
		}
		if rebuilt, failed := events.counts(); rebuilt != 3 || failed != 0 {
			t.Errorf("events rebuilt=%d failed=%d, want 3/0", rebuilt, failed)
		}
		if st := m.Status(); st.Generation != 3 || st.Pending || st.State != EngineStateReady || st.LastError != "" {
			t.Errorf("after returning to A: gen=%d pending=%v state=%q last_error=%q", st.Generation, st.Pending, st.State, st.LastError)
		}
		debounceAssertRoute(t, m, "nk_a")
	})
}

// TestEngineStatusPendingNotSerialized pins that Pending is internal state and
// never part of the status payload.
func TestEngineStatusPendingNotSerialized(t *testing.T) {
	raw, err := json.Marshal(app.EngineStatus{
		Pending: true,
		Hash:    "h",
		State:   EngineStateReady,
	})
	if err != nil {
		t.Fatalf("marshal: %v", err)
	}
	if strings.Contains(string(raw), "ending") {
		t.Errorf("EngineStatus JSON leaked the pending flag: %s", raw)
	}
}

// TestDirectSameHashRequestClearsPending pins the timer == nil half of the wake
// branch. After a successful build no timer is armed (desired/desiredHash
// outlive the build), so a request that reaches the runtime directly for the
// already active hash must still be recorded and run through applyOnce: that
// pass is what clears Status().Pending (and would restore a failed state). With
// the wake check keyed on desiredHash alone the worker would skip the request
// and leave Pending stuck true. Production reaches RequestReconcile only
// through app.applySpec, which already skips this case; this guards a direct
// caller.
func TestDirectSameHashRequestClearsPending(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		a, store, m, builder, events := newDebounceFixture(t, debounceTestOptions())
		debounceRefresh(t, a, store, "nk_a")
		debounceAdvance(2 * debounceTestDebounce)
		if builder.buildCount() != 1 {
			t.Fatalf("baseline builds = %d, want 1", builder.buildCount())
		}
		h := m.ActiveHandle()
		if h == nil {
			t.Fatal("no active engine generation")
		}
		m.RequestReconcile(h.Spec())
		if st := m.Status(); !st.Pending {
			t.Fatal("a direct request must mark a pending target")
		}
		debounceAdvance(2 * debounceTestDebounce)
		if st := m.Status(); st.Pending {
			t.Fatal("Status().Pending stayed true after the recorded same-hash request settled")
		}
		if st := m.Status(); st.Generation != 1 || st.State != EngineStateReady {
			t.Fatalf("status = gen %d state %q, want the unchanged ready generation", st.Generation, st.State)
		}
		if builder.buildCount() != 1 {
			t.Fatalf("builds = %d, want 1 (same active hash)", builder.buildCount())
		}
		if rebuilt, _ := events.counts(); rebuilt != 1 {
			t.Fatalf("rebuilt events = %d, want only the baseline 1", rebuilt)
		}
		debounceAssertRoute(t, m, "nk_a")
	})
}
