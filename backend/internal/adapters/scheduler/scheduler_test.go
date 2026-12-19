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

type fakeAutoChainProber struct {
	mu      sync.Mutex
	calls   int
	started chan struct{}
	block   chan struct{}
	err     error
}

func (f *fakeAutoChainProber) ProbeAllAutoChains(ctx context.Context) error {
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
			return ctx.Err()
		}
	}
	return f.err
}

func (f *fakeAutoChainProber) count() int {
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

func (f *fakeTierProber) ProbeNodeChainsForTier(ctx context.Context, tier domain.NodeTier) error {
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

func (f *fakeTierProber) total() int {
	f.mu.Lock()
	defer f.mu.Unlock()
	n := 0
	for _, c := range f.calls {
		n += c
	}
	return n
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

func TestTriggerAutoChainProbeSingleFlight(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := &fakeAutoChainProber{started: make(chan struct{}, 4), block: make(chan struct{})}
	s.BindAutoChainProber(prober)
	if !s.TriggerAutoChainProbe() {
		t.Fatal("first TriggerAutoChainProbe should start")
	}
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("auto-chain probe did not start")
	}
	if s.TriggerAutoChainProbe() {
		t.Fatal("overlapping auto-chain probe must be rejected")
	}
	if s.Trigger("auto_chain_probe", 0) {
		t.Fatal("overlapping auto-chain probe must be rejected through Trigger")
	}
	if got := prober.count(); got != 1 {
		t.Fatalf("expected 1 auto-chain probe, got %d", got)
	}
	close(prober.block)
	waitFor(t, "auto-chain probe completion", func() bool { return !s.singleBusy("auto_chain_probe") })
	if !s.TriggerAutoChainProbe() {
		t.Fatal("auto-chain probe should be triggerable again")
	}
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("second auto-chain probe did not start")
	}
	waitFor(t, "second auto-chain probe", func() bool { return prober.count() == 2 })
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestTriggerAutoChainProbeWithoutProberIsRejected(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	if s.TriggerAutoChainProbe() {
		t.Fatal("auto-chain probe without a bound prober must return false")
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestDefaultNodeChainTierIntervals(t *testing.T) {
	if got := DefaultNodeChainTierInterval(domain.NodeTierT1); got != 60*time.Second {
		t.Fatalf("T1 interval = %v, want 60s", got)
	}
	if got := DefaultNodeChainTierInterval(domain.NodeTierT2); got != 300*time.Second {
		t.Fatalf("T2 interval = %v, want 300s", got)
	}
	if got := DefaultNodeChainTierInterval(domain.NodeTierT3); got != 900*time.Second {
		t.Fatalf("T3 interval = %v, want 900s", got)
	}
	if got := DefaultNodeChainTierInterval(domain.NodeTier(0)); got != 300*time.Second {
		t.Fatalf("invalid tier interval = %v, want T2 fallback", got)
	}
}

func TestDefaultNodeChainTierTicks(t *testing.T) {
	if got := DefaultNodeChainTierTick(domain.NodeTierT1); got != 10*time.Second {
		t.Fatalf("T1 tick = %v, want 10s", got)
	}
	if got := DefaultNodeChainTierTick(domain.NodeTierT2); got != 10*time.Second {
		t.Fatalf("T2 tick = %v, want 10s", got)
	}
	if got := DefaultNodeChainTierTick(domain.NodeTierT3); got != 900*time.Second {
		t.Fatalf("T3 tick = %v, want 900s", got)
	}
	if got := DefaultNodeChainTierTick(domain.NodeTier(0)); got != 10*time.Second {
		t.Fatalf("invalid tier tick = %v, want T2 fallback 10s", got)
	}
}

func TestStartRegistersNodeChainTierJobs(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for _, name := range []string{"node_chain_tier1", "node_chain_tier2", "node_chain_tier3"} {
		if got := s.countJob(name); got != 1 {
			t.Fatalf("job %s registered %d times, want 1", name, got)
		}
	}
	// Jobs use the domain ticks (T1/T2 10s, T3 900s) while the semantic
	// periods stay 60s/300s/900s.
	s.mu.Lock()
	gotTicks := map[domain.NodeTier]time.Duration{}
	for tier, d := range s.tierInterval {
		gotTicks[tier] = d
	}
	s.mu.Unlock()
	if gotTicks[domain.NodeTierT1] != 10*time.Second || gotTicks[domain.NodeTierT2] != 10*time.Second || gotTicks[domain.NodeTierT3] != 900*time.Second {
		t.Fatalf("registered tier ticks = %v, want T1/T2 10s T3 900s", gotTicks)
	}
	// Start is idempotent and must not duplicate the tier jobs.
	if err := s.Start(ctx); err != nil {
		t.Fatalf("second Start: %v", err)
	}
	for _, name := range []string{"node_chain_tier1", "node_chain_tier2", "node_chain_tier3"} {
		if got := s.countJob(name); got != 1 {
			t.Fatalf("after second Start job %s registered %d times, want 1", name, got)
		}
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
	for _, name := range []string{"node_chain_tier1", "node_chain_tier2", "node_chain_tier3"} {
		if s.hasJob(name) {
			t.Fatalf("job %s still registered after Stop", name)
		}
	}
	if err := s.EnsureNodeChainTierProbe(domain.NodeTierT1, time.Second); err == nil {
		t.Fatal("EnsureNodeChainTierProbe after Stop must fail")
	}
}

func TestEnsureNodeChainTierProbeIdempotentAndRemovable(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := newFakeTierProber()
	s.BindNodeChainTierProber(prober)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	// Replacing T1's seeded cadence with a short one must leave exactly one
	// T1 job; repeating the same Ensure must still leave exactly one.
	if err := s.EnsureNodeChainTierProbe(domain.NodeTierT1, 10*time.Millisecond); err != nil {
		t.Fatalf("EnsureNodeChainTierProbe: %v", err)
	}
	if err := s.EnsureNodeChainTierProbe(domain.NodeTierT1, 10*time.Millisecond); err != nil {
		t.Fatalf("second EnsureNodeChainTierProbe: %v", err)
	}
	if got := s.countJob("node_chain_tier1"); got != 1 {
		t.Fatalf("T1 job count = %d, want 1", got)
	}
	waitFor(t, "tier1 probe", func() bool { return prober.count(domain.NodeTierT1) >= 2 })
	// The other tiers keep their default (long) cadence and do not fire.
	if got := prober.count(domain.NodeTierT2); got != 0 {
		t.Fatalf("T2 fired on default cadence: %d", got)
	}
	if got := prober.count(domain.NodeTierT3); got != 0 {
		t.Fatalf("T3 fired on default cadence: %d", got)
	}
	if err := s.EnsureNodeChainTierProbe(domain.NodeTierT1, 0); err != nil {
		t.Fatalf("EnsureNodeChainTierProbe(0): %v", err)
	}
	if s.hasJob("node_chain_tier1") {
		t.Fatal("T1 job still registered after EnsureNodeChainTierProbe(0)")
	}
	if !s.hasJob("node_chain_tier2") || !s.hasJob("node_chain_tier3") {
		t.Fatal("removing T1 removed another tier job")
	}
	time.Sleep(30 * time.Millisecond)
	after := prober.count(domain.NodeTierT1)
	time.Sleep(40 * time.Millisecond)
	if got := prober.count(domain.NodeTierT1); got != after {
		t.Fatalf("T1 schedule still firing after removal: %d -> %d", after, got)
	}
	if err := s.EnsureNodeChainTierProbe(domain.NodeTier(9), time.Second); err == nil {
		t.Fatal("invalid tier must be rejected")
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestNodeChainTierJobsDispatchEachTier(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := newFakeTierProber()
	s.BindNodeChainTierProber(prober)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	for _, tier := range []domain.NodeTier{domain.NodeTierT1, domain.NodeTierT2, domain.NodeTierT3} {
		if err := s.EnsureNodeChainTierProbe(tier, 15*time.Millisecond); err != nil {
			t.Fatalf("Ensure tier %d: %v", tier, err)
		}
	}
	waitFor(t, "all tier jobs to fire", func() bool {
		return prober.count(domain.NodeTierT1) >= 1 &&
			prober.count(domain.NodeTierT2) >= 1 &&
			prober.count(domain.NodeTierT3) >= 1
	})
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestNodeChainTierProbeSingleFlightPerTier(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := newFakeTierProber()
	prober.block = make(chan struct{})
	s.BindNodeChainTierProber(prober)
	if !s.TriggerNodeChainTierProbe(domain.NodeTierT1) {
		t.Fatal("first T1 trigger should start")
	}
	select {
	case tier := <-prober.started:
		if tier != domain.NodeTierT1 {
			t.Fatalf("started tier = %d, want T1", tier)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("T1 probe did not start")
	}
	if s.TriggerNodeChainTierProbe(domain.NodeTierT1) {
		t.Fatal("overlapping T1 probe must be rejected")
	}
	// A different tier has its own single-flight key and must run concurrently.
	if !s.TriggerNodeChainTierProbe(domain.NodeTierT2) {
		t.Fatal("T2 probe should run while T1 is in flight")
	}
	select {
	case tier := <-prober.started:
		if tier != domain.NodeTierT2 {
			t.Fatalf("started tier = %d, want T2", tier)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("T2 probe did not start")
	}
	if s.TriggerNodeChainTierProbe(domain.NodeTierT2) {
		t.Fatal("overlapping T2 probe must be rejected")
	}
	if s.TriggerNodeChainTierProbe(domain.NodeTier(0)) {
		t.Fatal("invalid tier must be rejected")
	}
	if !s.Trigger("node_chain_tier3", 0) {
		t.Fatal("Trigger(node_chain_tier3) should start")
	}
	select {
	case tier := <-prober.started:
		if tier != domain.NodeTierT3 {
			t.Fatalf("started tier = %d, want T3", tier)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("T3 probe did not start")
	}
	if got := prober.total(); got != 3 {
		t.Fatalf("in-flight probes = %d, want 3", got)
	}
	close(prober.block)
	waitFor(t, "tier probes to finish", func() bool {
		return !s.singleBusy("node_chain_tier:1") && !s.singleBusy("node_chain_tier:2") && !s.singleBusy("node_chain_tier:3")
	})
	if !s.TriggerNodeChainTierProbe(domain.NodeTierT1) {
		t.Fatal("T1 should be triggerable again after completion")
	}
	waitFor(t, "second T1 probe", func() bool { return prober.count(domain.NodeTierT1) == 2 })
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestTriggerNodeChainTierProbeWithoutProberIsRejected(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	if s.TriggerNodeChainTierProbe(domain.NodeTierT1) {
		t.Fatal("tier probe without a bound prober must return false")
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestNodeChainTierProbeErrorIsLoggedNotFatal(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := newFakeTierProber()
	prober.err = errors.New("probe chain failed")
	s.BindNodeChainTierProber(prober)
	if !s.TriggerNodeChainTierProbe(domain.NodeTierT2) {
		t.Fatal("trigger failed")
	}
	waitFor(t, "failed tier probe to complete", func() bool { return !s.singleBusy("node_chain_tier:2") })
	if got := prober.count(domain.NodeTierT2); got != 1 {
		t.Fatalf("T2 calls = %d, want 1", got)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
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

func TestNodeChainTierProbeSuccessDoesNotPublishBusLog(t *testing.T) {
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
	s.BindNodeChainTierProber(prober)
	if !s.TriggerNodeChainTierProbe(domain.NodeTierT1) {
		t.Fatal("trigger failed")
	}
	waitFor(t, "tier probe to complete", func() bool { return !s.singleBusy("node_chain_tier:1") })
	if got := prober.count(domain.NodeTierT1); got != 1 {
		t.Fatalf("T1 calls = %d, want 1", got)
	}
	if logs := bus.snapshot(); len(logs) != 0 {
		t.Fatalf("successful tier probe published %d bus logs: %+v", len(logs), logs)
	}
	if !strings.Contains(debugBuf.String(), "node-chain tier probe finished") {
		t.Fatalf("debug logger missing tier success line: %s", debugBuf.String())
	}

	// Errors keep the warn bus log.
	prober.err = errors.New("probe chain failed")
	if !s.TriggerNodeChainTierProbe(domain.NodeTierT2) {
		t.Fatal("trigger failed")
	}
	waitFor(t, "failed tier probe to complete", func() bool { return !s.singleBusy("node_chain_tier:2") })
	logs := bus.snapshot()
	if len(logs) != 1 {
		t.Fatalf("failed tier probe bus logs = %d, want 1", len(logs))
	}
	if logs[0].Level != "warn" || logs[0].Message != "node-chain tier probe failed" {
		t.Fatalf("failed tier probe log = %+v", logs[0])
	}
	if logs[0].Attrs["error"] != "probe chain failed" {
		t.Fatalf("failed tier probe log attrs = %#v", logs[0].Attrs)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestPreRegisteredTierScheduleSurvivesStart(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := newFakeTierProber()
	s.BindNodeChainTierProber(prober)
	// Register a short T1 cadence before Start; Start must not replace it
	// with the long default or add a second T1 job.
	if err := s.EnsureNodeChainTierProbe(domain.NodeTierT1, 10*time.Millisecond); err != nil {
		t.Fatalf("Ensure before Start: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if got := s.countJob("node_chain_tier1"); got != 1 {
		t.Fatalf("T1 job count after Start = %d, want 1", got)
	}
	waitFor(t, "pre-registered T1 schedule to fire", func() bool {
		return prober.count(domain.NodeTierT1) >= 1
	})
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStopBeforeStartCleansTierJobs(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{}
	s := newTestScheduler(t, store, clock, time.Hour)
	if err := s.EnsureNodeChainTierProbe(domain.NodeTierT1, time.Second); err != nil {
		t.Fatalf("EnsureNodeChainTierProbe: %v", err)
	}
	if !s.hasJob("node_chain_tier1") {
		t.Fatal("pre-start tier job not registered")
	}
	done := make(chan error, 1)
	go func() { done <- s.Stop(context.Background()) }()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("Stop: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Stop hung before Start")
	}
	if s.hasJob("node_chain_tier1") {
		t.Fatal("tier job still visible after Stop")
	}
}

func TestAutoChainProbeScheduleFromSettingsAndEnsure(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{settings: domain.Settings{AutoChainProbeIntervalS: 3600}}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := &fakeAutoChainProber{started: make(chan struct{}, 16)}
	s.BindAutoChainProber(prober)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if !s.hasJob("auto_chain.probe") {
		t.Fatal("Start did not seed the auto-chain probe schedule from settings")
	}
	// Replace the long seeded cadence with a short one; EnsureAutoChainProbe
	// must remove the old job and register the new one.
	if err := s.EnsureAutoChainProbe(10 * time.Millisecond); err != nil {
		t.Fatalf("EnsureAutoChainProbe: %v", err)
	}
	waitFor(t, "scheduled auto-chain probe", func() bool { return prober.count() >= 2 })
	if err := s.EnsureAutoChainProbe(0); err != nil {
		t.Fatalf("EnsureAutoChainProbe(0): %v", err)
	}
	if s.hasJob("auto_chain.probe") {
		t.Fatal("auto-chain probe job still registered after EnsureAutoChainProbe(0)")
	}
	time.Sleep(30 * time.Millisecond)
	after := prober.count()
	time.Sleep(40 * time.Millisecond)
	if got := prober.count(); got != after {
		t.Fatalf("auto-chain probe schedule still firing after removal: %d -> %d", after, got)
	}
	if err := s.Stop(context.Background()); err != nil {
		t.Fatalf("Stop: %v", err)
	}
}

func TestStartDoesNotSeedAutoChainProbeWhenIntervalZero(t *testing.T) {
	clock := &fakeClock{now: time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)}
	store := &fakeStore{settings: domain.Settings{ProbeIntervalS: 3600, AutoChainProbeIntervalS: 0}}
	s := newTestScheduler(t, store, clock, time.Hour)
	prober := &fakeAutoChainProber{started: make(chan struct{}, 4)}
	s.BindAutoChainProber(prober)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	if err := s.Start(ctx); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if s.hasJob("auto_chain.probe") {
		t.Fatal("auto-chain probe job must not be registered when the interval is 0")
	}
	if !s.hasJob("probe.sweep") {
		t.Fatal("probe sweep job should still be seeded independently")
	}
	time.Sleep(30 * time.Millisecond)
	if got := prober.count(); got != 0 {
		t.Fatalf("auto-chain probe ran with interval 0: %d calls", got)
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
	if err := s.EnsureAutoChainProbe(time.Second); err == nil {
		t.Fatal("EnsureAutoChainProbe after Stop must fail")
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

// hasJob reports whether a gocron job with the given name is registered.
func (s *Scheduler) hasJob(name string) bool {
	return s.countJob(name) > 0
}

// countJob counts registered gocron jobs with the given name (test helper).
func (s *Scheduler) countJob(name string) int {
	n := 0
	for _, job := range s.sched.Jobs() {
		if job.Name() == name {
			n++
		}
	}
	return n
}
