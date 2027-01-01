package scheduler

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/go-co-op/gocron/v2"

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

type fakeTierProber struct {
	mu      sync.Mutex
	calls   map[domain.NodeTier]int
	started chan domain.NodeTier
	block   chan struct{}
	err     error
}

func newFakeTierProber() *fakeTierProber {
	return &fakeTierProber{
		calls:   map[domain.NodeTier]int{},
		started: make(chan domain.NodeTier, 32),
	}
}

func (f *fakeTierProber) ProbeNodeAccessForTier(ctx context.Context, tier domain.NodeTier) error {
	f.mu.Lock()
	f.calls[tier]++
	block := f.block
	f.mu.Unlock()
	select {
	case f.started <- tier:
	default:
	}
	if block != nil {
		select {
		case <-block:
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	return f.err
}

func (f *fakeTierProber) count(tier domain.NodeTier) int {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.calls[tier]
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

type failRegistration struct {
	gocron.Scheduler
	remaining int
}

func (f *failRegistration) NewJob(def gocron.JobDefinition, task gocron.Task, opts ...gocron.JobOption) (gocron.Job, error) {
	f.remaining--
	if f.remaining == 0 {
		return nil, errors.New("injected registration failure")
	}
	return f.Scheduler.NewJob(def, task, opts...)
}

func TestStartRollsBackJobsOnTierRegistrationFailure(t *testing.T) {
	s := newTestScheduler(t, &fakeStore{}, &fakeClock{}, time.Hour)
	// Fail registering T2, after the source scan and T1 were registered.
	s.sched = &failRegistration{Scheduler: s.sched, remaining: 3}
	defer func() { _ = s.Stop(context.Background()) }()
	if err := s.Start(context.Background()); err == nil || !strings.Contains(err.Error(), "node_access_tier2") {
		t.Fatalf("Start error = %v, want T2 registration failure", err)
	}
	if s.IsRunning() || len(s.sched.Jobs()) != 0 {
		t.Fatal("failed Start left scheduler running or retained startup jobs")
	}
	if err := s.Start(context.Background()); err != nil {
		t.Fatalf("retry Start: %v", err)
	}
	if got := len(s.sched.Jobs()); got != 3 {
		t.Fatalf("retry registered %d jobs, want source scan and both tier jobs", got)
	}
}

func TestNodeAccessTierJobs(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	s := newTestScheduler(t, &fakeStore{}, clock, time.Hour)
	if s.Trigger("node_access_tier1", 0) {
		t.Fatal("tier probe without a bound prober must return false")
	}
	prober := newFakeTierProber()
	prober.block = make(chan struct{})
	s.BindNodeAccessTierProber(prober)
	for range 2 {
		if err := s.Start(context.Background()); err != nil {
			t.Fatalf("Start: %v", err)
		}
	}
	defer func() { _ = s.Stop(context.Background()) }()

	want := map[string]domain.NodeTier{
		"node_access_tier1": domain.NodeTierT1,
		"node_access_tier2": domain.NodeTierT2,
	}
	for _, job := range s.sched.Jobs() {
		if job.Name() == "sources.scan" {
			continue
		}
		tier, ok := want[job.Name()]
		if !ok {
			t.Fatalf("unexpected or duplicate job %s", job.Name())
		}
		delete(want, job.Name())
		if err := job.RunNow(); err != nil {
			t.Fatalf("run registered job %s: %v", job.Name(), err)
		}
		select {
		case got := <-prober.started:
			if got != tier {
				t.Fatalf("job %s dispatched tier %d, want %d", job.Name(), got, tier)
			}
		case <-time.After(2 * time.Second):
			t.Fatalf("job %s did not start", job.Name())
		}
		if s.Trigger(job.Name(), 0) {
			t.Fatalf("overlapping probe for %s must be rejected", job.Name())
		}
	}
	if len(want) != 0 {
		t.Fatalf("missing job registrations: %v", want)
	}
	if s.Trigger("node_access_tier3", 0) {
		t.Fatal("there is no T3 scheduler job")
	}

	// Both tiers are blocked until shutdown cancels their shared context.
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	if err := s.Stop(ctx); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	if s.singleBusy("node_access_tier1") || s.singleBusy("node_access_tier2") {
		t.Fatal("Stop returned before the tier probes finished")
	}
	if s.Trigger("node_access_tier1", 0) || s.Trigger("node_access_tier2", 0) {
		t.Fatal("tier probes must not start after Stop")
	}
}

type captureLogBus struct {
	mu   sync.Mutex
	logs []domain.LogEntry
}

func (b *captureLogBus) Publish(context.Context, domain.Event) error { return nil }

func (b *captureLogBus) PublishLog(_ context.Context, entry domain.LogEntry) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.logs = append(b.logs, entry)
}

func (b *captureLogBus) Subscribe([]string, int64) (<-chan app.StreamMessage, func()) {
	ch := make(chan app.StreamMessage)
	return ch, func() {}
}

func (b *captureLogBus) LatestSeq() int64 { return 0 }

func (b *captureLogBus) snapshot() []domain.LogEntry {
	b.mu.Lock()
	defer b.mu.Unlock()
	return append([]domain.LogEntry(nil), b.logs...)
}

func TestNodeAccessTierProbeSuccessDoesNotPublishBusLog(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	bus := &captureLogBus{}
	var debugBuf bytes.Buffer
	logger := slog.New(slog.NewTextHandler(&debugBuf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	s, err := New(Options{Store: store, Clock: clock, Bus: bus, Logger: logger, TickInterval: time.Hour})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	prober := newFakeTierProber()
	s.BindNodeAccessTierProber(prober)
	if !s.Trigger("node_access_tier1", 0) {
		t.Fatal("trigger failed")
	}
	waitFor(t, "tier probe to complete", func() bool { return !s.singleBusy("node_access_tier1") })
	if got := prober.count(domain.NodeTierT1); got != 1 {
		t.Fatalf("T1 calls = %d, want 1", got)
	}
	if logs := bus.snapshot(); len(logs) != 0 {
		t.Fatalf("successful tier probe published %d bus logs: %+v", len(logs), logs)
	}
	if !strings.Contains(debugBuf.String(), "node-access tier probe finished") {
		t.Fatalf("debug logger missing tier success line: %s", debugBuf.String())
	}

	// Errors keep the warn bus log.
	prober.err = errors.New("probe chain failed")
	if !s.Trigger("node_access_tier2", 0) {
		t.Fatal("trigger failed")
	}
	waitFor(t, "failed tier probe to complete", func() bool { return !s.singleBusy("node_access_tier2") })
	logs := bus.snapshot()
	if len(logs) != 1 {
		t.Fatalf("failed tier probe bus logs = %d, want 1", len(logs))
	}
	if logs[0].Level != "warn" || logs[0].Message != "node-access tier probe failed" {
		t.Fatalf("failed tier probe log = %+v", logs[0])
	}
	if logs[0].Attrs["error"] != "probe chain failed" {
		t.Fatalf("failed tier probe log attrs = %#v", logs[0].Attrs)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestProbeScheduleFromSettingsAndEnsureProbe(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{settings: domain.Settings{ProbeIntervalS: 3600}}
	s := newTestScheduler(t, store, clock, time.Hour)
	sw := &fakeSweeper{started: make(chan struct{}, 16)}
	s.Bind(nil, sw)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Replace the long default schedule with a short one; EnsureProbe must
	// remove the old job and register the new cadence.
	if err := s.EnsureProbe(10 * time.Millisecond); err != nil {
		t.Fatalf("EnsureProbe: %v", err)
	}
	waitFor(t, "scheduled probe sweep", func() bool { return sw.count() >= 2 })
	if err := s.EnsureProbe(0); err != nil {
		t.Fatalf("EnsureProbe(0): %v", err)
	}
	time.Sleep(30 * time.Millisecond)
	after := sw.count()
	time.Sleep(40 * time.Millisecond)
	if got := sw.count(); got != after {
		t.Fatalf("probe schedule still firing after removal: %d -> %d", after, got)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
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
	if err := s.EnsureProbe(time.Second); err == nil {
		t.Fatal("EnsureProbe after Stop must fail")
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
