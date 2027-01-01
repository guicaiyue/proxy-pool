package scheduler

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type fakeClock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *fakeClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.now
}

func (c *fakeClock) Advance(d time.Duration) {
	c.mu.Lock()
	c.now = c.now.Add(d)
	c.mu.Unlock()
}

type fakeStore struct {
	app.Store
	mu       sync.Mutex
	sources  []domain.Source
	settings domain.Settings
}

func (f *fakeStore) ListSources(context.Context) ([]domain.Source, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	out := make([]domain.Source, len(f.sources))
	copy(out, f.sources)
	return out, nil
}

func (f *fakeStore) GetSettings(context.Context) (domain.Settings, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.settings, nil
}

func (f *fakeStore) setSource(src domain.Source) {
	f.mu.Lock()
	defer f.mu.Unlock()
	for i := range f.sources {
		if f.sources[i].ID == src.ID {
			f.sources[i] = src
			return
		}
	}
	f.sources = append(f.sources, src)
}

type refreshCall struct {
	sourceID int64
	trigger  string
}

type fakeRefresher struct {
	mu      sync.Mutex
	calls   []refreshCall
	started chan refreshCall
	// block, when non-nil, holds each refresh until closed or ctx is done.
	block chan struct{}
	err   error
	run   domain.SourceRun
}

func newFakeRefresher() *fakeRefresher {
	return &fakeRefresher{started: make(chan refreshCall, 16), run: domain.SourceRun{ID: 1}}
}

func (f *fakeRefresher) Refresh(ctx context.Context, sourceID int64, trigger string) (domain.SourceRun, error) {
	call := refreshCall{sourceID: sourceID, trigger: trigger}
	f.mu.Lock()
	f.calls = append(f.calls, call)
	block := f.block
	f.mu.Unlock()
	select {
	case f.started <- call:
	default:
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return domain.SourceRun{}, ctx.Err()
		}
	}
	return f.run, f.err
}

func (f *fakeRefresher) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return len(f.calls)
}

type fakeSweeper struct {
	mu      sync.Mutex
	calls   int
	started chan struct{}
	block   chan struct{}
	err     error
}

func (f *fakeSweeper) Sweep(ctx context.Context, keys ...domain.NodeKey) (app.SweepResult, error) {
	f.mu.Lock()
	f.calls++
	block := f.block
	f.mu.Unlock()
	if f.started != nil {
		select {
		case f.started <- struct{}{}:
		default:
		}
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return app.SweepResult{}, ctx.Err()
		}
	}
	return app.SweepResult{Total: 3, Succeeded: 2, Failed: 1, Applied: true}, f.err
}

func (f *fakeSweeper) count() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls
}

func waitFor(t *testing.T, what string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(2 * time.Millisecond)
	}
	t.Fatalf("timed out waiting for %s", what)
}

func newTestScheduler(t *testing.T, store app.Store, clock app.Clock, tick time.Duration) *Scheduler {
	t.Helper()
	s, err := New(Options{Store: store, Clock: clock, TickInterval: tick})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	return s
}

func TestEnsureSourceTriggersDueRefresh(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	store.setSource(domain.Source{ID: 7, Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 60}})
	s := newTestScheduler(t, store, clock, 5*time.Millisecond)
	ref := newFakeRefresher()
	s.Bind(ref, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	select {
	case call := <-ref.started:
		if call.sourceID != 7 || call.trigger != "schedule" {
			t.Fatalf("unexpected refresh call: %+v", call)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("scheduled refresh was not triggered")
	}
	// NextAttemptAt is nil, so the source stays due every tick; stop before
	// it piles up many refreshes.
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if s.IsRunning() {
		t.Fatal("scheduler still running after Stop")
	}
}

func TestSourceRespectsNextAttemptAtBackoff(t *testing.T) {
	now := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)
	clock := &fakeClock{now: now}
	due := now.Add(time.Minute)
	store := &fakeStore{}
	store.setSource(domain.Source{
		ID:       3,
		Enabled:  true,
		Schedule: domain.SourceSchedule{IntervalSeconds: 60},
		State:    domain.SourceState{NextAttemptAt: &due},
	})
	s := newTestScheduler(t, store, clock, 5*time.Millisecond)
	ref := newFakeRefresher()
	s.Bind(ref, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Let several ticks pass while next_attempt_at is in the future.
	waitFor(t, "scan ticks", func() bool { return s.IsRunning() })
	time.Sleep(40 * time.Millisecond)
	if got := ref.count(); got != 0 {
		t.Fatalf("refresh ran before next_attempt_at: %d calls", got)
	}
	clock.Advance(2 * time.Minute)
	waitFor(t, "refresh after backoff", func() bool { return ref.count() > 0 })
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestDisabledAndUnscheduledSourcesAreSkipped(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	store.setSource(domain.Source{ID: 1, Enabled: false, Schedule: domain.SourceSchedule{IntervalSeconds: 60}})
	store.setSource(domain.Source{ID: 2, Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 0}})
	s := newTestScheduler(t, store, clock, 5*time.Millisecond)
	ref := newFakeRefresher()
	s.Bind(ref, nil)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	time.Sleep(40 * time.Millisecond)
	if got := ref.count(); got != 0 {
		t.Fatalf("disabled/unscheduled sources must not refresh, got %d", got)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestTriggerSourceSingleFlight(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	ref := newFakeRefresher()
	ref.block = make(chan struct{})
	s.Bind(ref, nil)
	if !s.TriggerSource(11) {
		t.Fatal("first TriggerSource should start")
	}
	select {
	case <-ref.started:
	case <-time.After(2 * time.Second):
		t.Fatal("refresh did not start")
	}
	if s.TriggerSource(11) {
		t.Fatal("second TriggerSource must be rejected while in flight")
	}
	if !s.TriggerSource(12) {
		t.Fatal("a different source must run concurrently")
	}
	select {
	case <-ref.started:
	case <-time.After(2 * time.Second):
		t.Fatal("second source refresh did not start")
	}
	if s.Trigger("bogus", 0) {
		t.Fatal("unknown trigger kind must return false")
	}
	close(ref.block)
	waitFor(t, "refresh completion", func() bool { return !s.singleBusy("source:11") })
	if !s.TriggerSource(11) {
		t.Fatal("source should be triggerable again after completion")
	}
	select {
	case <-ref.started:
	case <-time.After(2 * time.Second):
		t.Fatal("re-trigger did not start")
	}
	if got := ref.count(); got != 3 {
		t.Fatalf("expected 3 refreshes, got %d", got)
	}
}

func TestTriggerProbeSingleFlight(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	sw := &fakeSweeper{started: make(chan struct{}, 4), block: make(chan struct{})}
	s.Bind(nil, sw)
	if !s.TriggerProbe() {
		t.Fatal("first TriggerProbe should start")
	}
	select {
	case <-sw.started:
	case <-time.After(2 * time.Second):
		t.Fatal("probe sweep did not start")
	}
	if s.TriggerProbe() {
		t.Fatal("overlapping probe sweep must be rejected")
	}
	if s.TriggerProbe() {
		t.Fatal("overlapping probe sweep must still be rejected")
	}
	if got := sw.count(); got != 1 {
		t.Fatalf("expected 1 sweep, got %d", got)
	}
	close(sw.block)
	waitFor(t, "sweep completion", func() bool { return !s.singleBusy("probe") })
	if !s.TriggerProbe() {
		t.Fatal("probe should be triggerable again")
	}
	select {
	case <-sw.started:
	case <-time.After(2 * time.Second):
		t.Fatal("second sweep did not start")
	}
}

func TestStartStopLifecycle(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !s.IsRunning() {
		t.Fatal("scheduler should be running")
	}
	if err := s.Start(ctx); err != nil {
		t.Fatalf("second Start should be idempotent: %v", err)
	}
	stopCtx, stopCancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer stopCancel()
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if err := s.Stop(stopCtx); err != nil {
		t.Fatalf("second Stop should be idempotent: %v", err)
	}
	if s.IsRunning() {
		t.Fatal("scheduler should not be running after Stop")
	}
	if err := s.Start(ctx); err == nil {
		t.Fatal("Start after Stop must fail")
	}
}

func TestRefreshErrorIsLoggedNotFatal(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	store.setSource(domain.Source{ID: 5, Enabled: true, Schedule: domain.SourceSchedule{IntervalSeconds: 60}})
	s := newTestScheduler(t, store, clock, time.Hour)
	ref := newFakeRefresher()
	ref.err = errors.New("fetch failed")
	s.Bind(ref, nil)
	if !s.TriggerSource(5) {
		t.Fatal("trigger failed")
	}
	waitFor(t, "failed refresh to complete", func() bool { return !s.singleBusy("source:5") })
	if s.IsRunning() {
		t.Fatal("scheduler should not be running")
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

// singleBusy reports whether key is currently marked in flight (test helper).
func (s *Scheduler) singleBusy(key string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	_, busy := s.inflight[key]
	return busy
}
