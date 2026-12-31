package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func probeLogs(store *memStore) []domain.LogEntry {
	store.mu.Lock()
	defer store.mu.Unlock()
	return append([]domain.LogEntry(nil), store.logs...)
}

func findProbeLog(store *memStore, message string) (domain.LogEntry, bool) {
	for _, e := range probeLogs(store) {
		if e.Message == message {
			return e, true
		}
	}
	return domain.LogEntry{}, false
}

// flightBlockingProber blocks the first Probe call until release is closed and
// counts every call. It never sleeps.
type flightBlockingProber struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	calls   int
	outcome map[string]ProbeOutcome
	errs    map[string]error
}

func newFlightBlockingProber() *flightBlockingProber {
	return &flightBlockingProber{
		started: make(chan struct{}),
		release: make(chan struct{}),
		outcome: map[string]ProbeOutcome{},
		errs:    map[string]error{},
	}
}

func (p *flightBlockingProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	p.calls++
	out := p.outcome[target.Tag]
	err := p.errs[target.Tag]
	p.mu.Unlock()
	p.once.Do(func() {
		close(p.started)
		<-p.release
	})
	if err != nil {
		return ProbeOutcome{}, err
	}
	if out.OK || out.Error != "" {
		out.Target = target
		return out, nil
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 50}, nil
}

func (p *flightBlockingProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// ctxBlockingProber blocks each Probe call until release is closed or the
// caller context is canceled.
type ctxBlockingProber struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
	mu      sync.Mutex
	calls   int
}

func newCtxBlockingProber() *ctxBlockingProber {
	return &ctxBlockingProber{started: make(chan struct{}), release: make(chan struct{})}
}

func (p *ctxBlockingProber) Probe(ctx context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	p.once.Do(func() { close(p.started) })
	select {
	case <-ctx.Done():
		return ProbeOutcome{}, ctx.Err()
	case <-p.release:
		return ProbeOutcome{Target: target, OK: true, LatencyMS: 50}, nil
	}
}

func (p *ctxBlockingProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// flightNodeStore adds the node catalog/health methods ProbeNode needs on top
// of lockedMemStore.
type flightNodeStore struct {
	*lockedMemStore
	base *memStore
}

func (s *flightNodeStore) GetNode(_ context.Context, key domain.NodeKey) (domain.Node, error) {
	s.base.mu.Lock()
	defer s.base.mu.Unlock()
	for _, cfg := range s.base.configs {
		if cfg.Key != key {
			continue
		}
		h, ok := s.base.health[key]
		if !ok {
			h = domain.Health{State: domain.HealthUnknown}
		}
		return domain.Node{
			NodeBase: domain.NodeBase{
				Key: key, Name: cfg.Name, Protocol: cfg.Protocol, Server: cfg.Server,
				Port: cfg.Port, Country: cfg.Country, Disabled: cfg.Disabled, Tags: cfg.Tags,
			},
			Health: h,
		}, nil
	}
	return domain.Node{}, domain.ErrNotFound
}

func (s *flightNodeStore) UpdateNodeHealth(_ context.Context, key domain.NodeKey, mutate func(*domain.Health) error) (domain.Health, error) {
	s.base.mu.Lock()
	defer s.base.mu.Unlock()
	h, ok := s.base.health[key]
	if !ok {
		h = domain.Health{State: domain.HealthUnknown}
	}
	if err := mutate(&h); err != nil {
		return domain.Health{}, err
	}
	if s.base.health == nil {
		s.base.health = domain.HealthIndex{}
	}
	s.base.health[key] = h
	return h, nil
}

func (s *flightNodeStore) GetNodeProfile(context.Context, domain.NodeKey) (domain.NodeProfile, bool, error) {
	return domain.NodeProfile{}, false, nil
}

func (s *flightNodeStore) PutNodeProfile(context.Context, domain.NodeKey, domain.NodeProfile) error {
	return nil
}

func TestProbeNodeAccessLandingConcurrentCallersProbeOnce(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	store := &lockedMemStore{memStore: base}
	prober := newFlightBlockingProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	const callers = 8
	results := make([]domain.Health, callers)
	errs := make([]error, callers)
	var wg sync.WaitGroup
	gate := make(chan struct{})
	for i := 0; i < callers; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			<-gate
			results[i], errs[i] = a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		}(i)
	}
	close(gate)
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not start probing")
	}
	// Give every caller a chance to observe the in-flight call, then release.
	time.Sleep(10 * time.Millisecond)
	close(prober.release)
	wg.Wait()
	for i := 0; i < callers; i++ {
		if errs[i] != nil {
			t.Fatalf("caller %d error: %v", i, errs[i])
		}
		if results[i].State != domain.HealthHealthy {
			t.Fatalf("caller %d health = %+v, want healthy", i, results[i])
		}
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("prober calls = %d, want 2 (one landing round, budget 2)", got)
	}
}

func TestProbeNodeAccessLandingReusesRecentResultWithinWindow(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)

	first, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("first probe calls = %d, want 2", got)
	}
	clock.now = clock.now.Add(4999 * time.Millisecond)
	second, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe within reuse window dialed again: calls=%d", got)
	}
	if second.State != first.State || second.CheckedAt == nil || !second.CheckedAt.Equal(*first.CheckedAt) {
		t.Fatalf("reused health = %+v, want same as first %+v", second, first)
	}
	logEntry, ok := findProbeLog(store, "node access path probe reused")
	if !ok {
		t.Fatal("reused log missing")
	}
	attrs := logEntry.Attrs
	if attrs["reused"] != true || attrs["landing_node_key"] != "nk_l" || attrs["source"] != "window" {
		t.Fatalf("reused log attrs = %#v", attrs)
	}
	if attrs["age_ms"] != int64(4999) || attrs["window_ms"] != int64(5000) {
		t.Fatalf("reused log age/window = %#v", attrs)
	}
	if attrs["health_state"] != "healthy" {
		t.Fatalf("reused log health_state = %#v", attrs["health_state"])
	}
	// Exactly 5s after completion the window is over and a new probe runs.
	clock.now = clock.now.Add(1 * time.Millisecond)
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 4 {
		t.Fatalf("probe after reuse window calls = %d, want 4", got)
	}
}

func TestProbeNodeAccessLandingWaiterCancellationDoesNotAffectLeader(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	store := &lockedMemStore{memStore: base}
	prober := newFlightBlockingProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		leaderDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not start")
	}

	waitCtx, cancel := context.WithCancel(ctx)
	waiterDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeAccessLanding(waitCtx, landing.LandingNodeKey)
		waiterDone <- err
	}()
	cancel()
	select {
	case err := <-waiterDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled waiter error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("canceled waiter did not return")
	}

	// Another waiter stays alive and receives the leader result.
	otherDone := make(chan error, 1)
	otherHealth := make(chan domain.Health, 1)
	go func() {
		h, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		otherHealth <- h
		otherDone <- err
	}()
	time.Sleep(10 * time.Millisecond)
	close(prober.release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader error: %v", err)
	}
	if err := <-otherDone; err != nil {
		t.Fatalf("other waiter error: %v", err)
	}
	if h := <-otherHealth; h.State != domain.HealthHealthy {
		t.Fatalf("other waiter health = %+v, want healthy", h)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("prober calls = %d, want 2 (leader only)", got)
	}
}

func TestProbeNodeAccessLandingLeaderCancellationRetriesForLiveWaiter(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	store := &lockedMemStore{memStore: base}
	prober := newCtxBlockingProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeAccessLanding(leaderCtx, landing.LandingNodeKey)
		leaderDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not start")
	}
	waiterDone := make(chan error, 1)
	waiterHealth := make(chan domain.Health, 1)
	go func() {
		h, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		waiterHealth <- h
		waiterDone <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancelLeader()
	select {
	case err := <-leaderDone:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("leader error = %v, want context.Canceled", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not return after cancel")
	}
	// The canceled leader's result must not be cached as a reusable result.
	if _, ok := a.Probes.nodeFlights.lastCompletedAt(landing.LandingNodeKey); ok {
		t.Fatal("canceled leader result was cached")
	}
	// Release the new leader (the retried waiter) and expect success.
	close(prober.release)
	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("live waiter error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("live waiter did not finish")
	}
	if h := <-waiterHealth; h.State != domain.HealthHealthy {
		t.Fatalf("live waiter health = %+v, want healthy", h)
	}
	if got := prober.callCount(); got < 2 {
		t.Fatalf("prober calls = %d, want at least the retried leader's budget", got)
	}
	// The retried leader's successful result is cached for the reuse window.
	if _, ok := a.Probes.nodeFlights.lastCompletedAt(landing.LandingNodeKey); !ok {
		t.Fatal("successful retry result was not cached")
	}
}

func TestProbeNodeAccessLandingFlightInvalidatedByCatalogAndNodeChanges(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landing := nodeProbeTestLanding(t, base)
	store := &flightNodeStore{lockedMemStore: &lockedMemStore{memStore: base}, base: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	probe := func() {
		t.Helper()
		if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
			t.Fatalf("ProbeNodeAccessLanding: %v", err)
		}
	}
	probe()
	if got := prober.callCount(); got != 2 {
		t.Fatalf("initial calls = %d, want 2", got)
	}

	// Catalog refresh (catalog/policy change) invalidates the reuse window.
	clock.now = clock.now.Add(time.Second)
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	probe()
	if got := prober.callCount(); got != 4 {
		t.Fatalf("calls after Catalog.Refresh = %d, want 4", got)
	}

	// A node health write (ProbeNode) invalidates reusable results once.
	clock.now = clock.now.Add(time.Second)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	probe()
	if got := prober.callCount(); got != 7 {
		// ProbeNode itself dialed once; the next landing probe re-dialed its
		// budget instead of reusing the invalidated result.
		t.Fatalf("calls after node health change = %d, want 7", got)
	}

	// In-flight invalidation: a catalog refresh while a leader is probing does
	// not cancel the probe or its waiters, but its completion is not cached.
	// Use a fresh app/landing to avoid the old coordinator's cached results.
	base2 := newMemStore()
	base2.configs = nodeTestConfigs()
	base2.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landing2 := nodeProbeTestLanding(t, base2)
	store2 := &lockedMemStore{memStore: base2}
	blocking2 := newFlightBlockingProber()
	clock2 := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	a3, err := New(Deps{Clock: clock2, Store: store2, Prober: blocking2})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a3)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := a3.Probes.ProbeNodeAccessLanding(ctx, landing2.LandingNodeKey)
		leaderDone <- err
	}()
	select {
	case <-blocking2.started:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight leader did not start")
	}
	// Invalidate while the leader holds the per-landing lock (catalog refresh
	// does not need it).
	if err := a3.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	close(blocking2.release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("in-flight probe error: %v", err)
	}
	callsBefore := blocking2.callCount()
	if _, err := a3.Probes.ProbeNodeAccessLanding(ctx, landing2.LandingNodeKey); err != nil {
		t.Fatalf("probe after in-flight invalidation: %v", err)
	}
	if blocking2.callCount() <= callsBefore {
		t.Fatalf("in-flight invalidated result was cached: calls %d -> %d", callsBefore, blocking2.callCount())
	}
}

func TestProbeNodeAccessTierSkipsInFlightLanding(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store := &lockedMemStore{memStore: base}
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, domain.NodeAccessTierInterval(domain.NodeTierNormal), domain.NodeAccessTierTick(domain.NodeTierNormal), time.Time{})
	prober := newFlightBlockingProber()
	logger, debugLog := newDebugLogCapture()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	manualDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		manualDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("manual leader did not start")
	}
	// Tier sees the in-flight landing and returns immediately without dialing.
	tierDone := make(chan error, 1)
	go func() { tierDone <- a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal) }()
	select {
	case err := <-tierDone:
		if err != nil {
			t.Fatalf("tier probe: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tier probe waited on the in-flight landing")
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("prober calls while leader blocked = %d, want 1", got)
	}
	if _, ok := findProbeLog(base, "node chain tier probe round finished"); ok {
		t.Fatal("no-work tier round (only in-flight skipped) must not publish a bus log")
	}
	if !debugLog.Contains("node chain tier probe round finished") || !debugLog.Contains("skipped_inflight_landings=1") {
		t.Fatalf("debug log missing in-flight round summary: %s", debugLog.String())
	}
	close(prober.release)
	if err := <-manualDone; err != nil {
		t.Fatalf("manual probe: %v", err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("prober calls after leader finished = %d, want 2", got)
	}
}

func TestProbeNodeAccessTierSkipsNotDue(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	logger, debugLog := newDebugLogCapture()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, time.Time{})
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("manual calls = %d, want 2", got)
	}
	// Just before the semantic interval elapses the landing is not due.
	clock.now = clock.now.Add(interval - time.Second)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("tier probe before due dialed: calls=%d", got)
	}
	if _, ok := findProbeLog(store, "node chain tier probe round finished"); ok {
		t.Fatal("not-due tier round must not publish a bus log")
	}
	if !debugLog.Contains("skipped_not_due_landings=1") {
		t.Fatalf("debug log missing not-due round summary: %s", debugLog.String())
	}
	// At the next matching slot after the interval the landing is due again.
	clock.now = clock.now.Add(time.Second)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 4 {
		t.Fatalf("tier probe at due slot calls = %d, want 4", got)
	}
	if _, ok := findProbeLog(store, "node chain tier probe round finished"); !ok {
		t.Fatal("due tier round summary bus log missing")
	}
}

func TestProbeNodeAccessForTierSpreadsByLandingSlot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	keyA, keyB := nodeLandingKeysDifferentSlots(t, interval, tick)
	createNodeProbeLanding(t, base, clock, keyA)
	createNodeProbeLanding(t, base, clock, keyB)
	base.quality[keyA] = domain.NodeQualityState{NodeKey: keyA, Tier: domain.NodeTierNormal}
	base.quality[keyB] = domain.NodeQualityState{NodeKey: keyB, Tier: domain.NodeTierNormal}
	// Each landing was last probed on its own most recent slot boundary, so both
	// are inside their current cycle and the never-probed shortcut does not
	// bypass the slot schedule this test pins.
	for _, key := range []domain.NodeKey{keyA, keyB} {
		at := lastNodeAccessSlotTime(clock.now, key, interval, tick)
		if err := base.SetNodeAccessLandingHealth(ctx, key, domain.Health{State: domain.HealthHealthy, CheckedAt: &at}); err != nil {
			t.Fatal(err)
		}
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: base, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Run every tick of one full interval. Each landing is probed exactly once,
	// on the tick of its own slot, and never on the other landing's slot.
	probedAt := map[domain.NodeKey][]time.Time{}
	for i := 0; i < int(interval/tick); i++ {
		clock.now = clock.now.Add(tick)
		resetProberCalls(prober)
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		seen := map[domain.NodeKey]int{}
		for _, c := range prober.snapshotCalls() {
			seen[c.NodeKey]++
		}
		for key, n := range seen {
			if n != 2 {
				t.Fatalf("landing %s probed %d paths in one tick, want 2", key, n)
			}
			if !domain.NodeAccessProbeSlotMatches(key, interval, tick, clock.now) {
				t.Fatalf("landing %s probed off its slot at %v", key, clock.now)
			}
			probedAt[key] = append(probedAt[key], clock.now)
		}
	}
	for _, key := range []domain.NodeKey{keyA, keyB} {
		if got := len(probedAt[key]); got != 1 {
			t.Fatalf("landing %s probed %d times in one interval, want 1 (%v)", key, got, probedAt[key])
		}
	}
	if probedAt[keyA][0].Equal(probedAt[keyB][0]) {
		t.Fatalf("landings in different slots were probed on the same tick %v", probedAt[keyA][0])
	}
}

// TestProbeNodeAccessForTierCatchesUpMissedSlot pins the catch-up rule: when
// the tick on a landing's slot never ran (the previous round overran it), the
// landing is probed on the next tick instead of waiting a whole interval.
func TestProbeNodeAccessForTierCatchesUpMissedSlot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	key := domain.NodeKey("nk_catch_up")
	createNodeProbeLanding(t, base, clock, key)
	base.quality[key] = domain.NodeQualityState{NodeKey: key, Tier: domain.NodeTierNormal}
	slot := lastNodeAccessSlotTime(clock.now, key, interval, tick)
	// The last probe started a little after its slot boundary, as a real round
	// does once the snapshot is loaded.
	last := slot.Add(40 * time.Millisecond)
	if err := base.SetNodeAccessLandingHealth(ctx, key, domain.Health{State: domain.HealthHealthy, CheckedAt: &last}); err != nil {
		t.Fatal(err)
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: base, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	// One tick before the next boundary: still inside the cycle.
	clock.now = slot.Add(interval - tick)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probed %d paths before the next slot boundary", got)
	}
	// The boundary tick is skipped entirely; the tick after it catches up.
	clock.now = slot.Add(interval + tick)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("catch-up tick probed %d paths, want 2", got)
	}
	// The catch-up does not shift the schedule: the landing is due again on its
	// own next boundary, not a full interval after the late start.
	resetProberCalls(prober)
	clock.now = slot.Add(2*interval - tick)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probed %d paths before the following boundary", got)
	}
	clock.now = slot.Add(2 * interval)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("following boundary probed %d paths, want 2", got)
	}
}

func TestProbeNodeAccessForTierMaxDuePerTick(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	keys := nodeLandingKeysSameSlot(t, interval, tick, 40)
	for i, key := range keys {
		createNodeProbeLanding(t, base, clock, key)
		base.quality[key] = domain.NodeQualityState{NodeKey: key, Tier: domain.NodeTierNormal}
		_ = i
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: base}, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != nodeChainMaxDuePerTick*2 {
		t.Fatalf("prober calls = %d, want %d (32 landings x budget 2)", got, nodeChainMaxDuePerTick*2)
	}
	logEntry, ok := findProbeLog(base, "node chain tier probe round finished")
	if !ok {
		t.Fatal("tier summary log missing")
	}
	if logEntry.Attrs["landings"] != len(keys) {
		t.Fatalf("max-due summary landings = %#v, want %d", logEntry.Attrs["landings"], len(keys))
	}
	if logEntry.Attrs["due_landings"] != nodeChainMaxDuePerTick || logEntry.Attrs["probed_landings"] != int64(nodeChainMaxDuePerTick) {
		t.Fatalf("max-due summary = %#v", logEntry.Attrs)
	}
	if logEntry.Attrs["probed_candidates"] != int64(nodeChainMaxDuePerTick*2) {
		t.Fatalf("max-due probed candidates = %#v", logEntry.Attrs["probed_candidates"])
	}
}

func TestProbeNodeAccessLandingZeroProbeCooldownRound(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %+v, %v, want 4", cands, err)
	}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, time.Time{})
	probeAt := clock.now
	until := probeAt.Add(60 * time.Second)
	// Age the samples past staleAfter (3*300s = 900s) so the tier direct-sample
	// reuse rule keeps this all-cooldown fixture's full path set unchanged
	// (cooldown itself is pinned explicitly by CooldownUntil).
	oldChecked := probeAt.Add(-time.Hour)
	for i, c := range cands {
		h := domain.NodeAccessPathHealth{
			State: domain.HealthDown, ConsecutiveFailures: 3,
			CooldownUntil: &until, CheckedAt: &oldChecked, SampleCount: 1, FailureCount: 1,
			Stale: i == 0,
		}
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, c.Tag, h); err != nil {
			t.Fatal(err)
		}
	}
	landingChecked := probeAt.Add(-interval - time.Minute)
	beforeLandingHealth := domain.Health{State: domain.HealthHealthy, CheckedAt: &landingChecked, Source: "marker"}
	if err := store.SetNodeAccessLandingHealth(ctx, landing.LandingNodeKey, beforeLandingHealth); err != nil {
		t.Fatal(err)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}

	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("all-cooldown round probed %d paths, want 0: calls=%+v", got, prober.snapshotCalls())
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	for i, c := range cands {
		h := idx[c.Tag]
		if h.State != domain.HealthDown || h.SampleCount != 1 || h.Stale != (i == 0) {
			t.Fatalf("cooldown-skipped path %s changed: %+v", c.Tag, h)
		}
	}
	stored, _ := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if stored.Health.State != domain.HealthHealthy || stored.Health.CheckedAt == nil || !stored.Health.CheckedAt.Equal(landingChecked) {
		t.Fatalf("zero-probe round wrote landing health: %+v", stored.Health)
	}
	logEntry, ok := findProbeLog(store, "node chain tier probe round finished")
	if !ok {
		t.Fatal("tier summary log missing")
	}
	if logEntry.Attrs["probed_landings"] != int64(0) || logEntry.Attrs["probed_candidates"] != int64(0) ||
		logEntry.Attrs["skipped_cooldown_candidates"] != int64(4) {
		t.Fatalf("zero-probe summary = %#v", logEntry.Attrs)
	}

	// nextDue is min(cooldown expiry, interval) = 60s: not due before then.
	clock.now = probeAt.Add(59 * time.Second)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probed before cooldown expiry override: calls=%d", got)
	}
	// At cooldown expiry the landing is due and its down paths are probed as
	// recovery candidates: the best probeable path first, then the oldest
	// (direct) path in the exploration slot.
	clock.now = probeAt.Add(60 * time.Second)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe at cooldown expiry calls = %d, want 2", got)
	}
	if got, want := tagsOf(prober.snapshotCalls()), []string{"p:nk_a/nk_l", "n:nk_l"}; !reflectStrings(got, want) {
		t.Fatalf("probe at cooldown expiry tags = %v, want %v", got, want)
	}
}

func TestProbeNodeAccessPathCooldownCapKeepsPathFresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	engine := &currentPathEngine{fakeEngine: &fakeEngine{}, tag: "n:nk_l"}
	a, clock := newNodeProbeApp(t, store, prober, engine)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	failing := cands[0]
	other := cands[1]
	if failing.Tag != "n:nk_l" || other.Tag != "p:nk_a/nk_l" {
		t.Fatalf("fixture tags = %s / %s, want n:nk_l / p:nk_a/nk_l", failing.Tag, other.Tag)
	}
	prober.outcomes[failing.Tag] = ProbeOutcome{OK: false, Error: "timeout"}
	failAt := clock.now
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"n:nk_l", "p:nk_a/nk_l"}) {
		t.Fatalf("failure round probed tags = %v", got)
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	h := idx[failing.Tag]
	if h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 {
		t.Fatalf("failed path = %+v, want degraded 1 failure", h)
	}
	if h.CooldownUntil == nil {
		t.Fatal("degraded failure has no cooldown_until")
	}
	staleAfter := 3 * nodeChainProbeInterval(store.settings)
	cap := domain.NodeAccessCandidateCooldown(domain.NodeAccessTierInterval(domain.NodeTierNormal), 1, staleAfter)
	if got := h.CooldownUntil.Sub(failAt); got > cap {
		t.Fatalf("cooldown = %v, want <= %v (min(30m, staleAfter/2))", got, cap)
	}
	if cap > staleAfter/2 {
		t.Fatalf("cooldown cap %v exceeds staleAfter/2 %v", cap, staleAfter/2)
	}
	// The other path is healthy and unaffected.
	if otherH := idx[other.Tag]; otherH.State != domain.HealthHealthy || otherH.SampleCount != 1 {
		t.Fatalf("healthy path = %+v", otherH)
	}
	// After the cooldown expires the current path is probed again and recovers
	// before staleAfter can mark it stale.
	prober.outcomes[failing.Tag] = ProbeOutcome{OK: true, LatencyMS: 80}
	clock.now = failAt.Add(cap + time.Second)
	resetProberCalls(prober)
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"n:nk_l", "p:nk_b/nk_l"}) {
		t.Fatalf("recovery round probed tags = %v", got)
	}
	idx, _ = store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	h = idx[failing.Tag]
	if h.State != domain.HealthHealthy || h.CooldownUntil != nil || h.Stale || h.ConsecutiveFailures != 0 {
		t.Fatalf("recovered path = %+v", h)
	}
	if h.CheckedAt == nil || h.CheckedAt.Sub(failAt) >= staleAfter {
		t.Fatalf("recovery checked_at = %v, want before staleAfter %v", h.CheckedAt, failAt.Add(staleAfter))
	}
}

type nodeChainReaderEngine struct {
	*fakeEngine
	mu  sync.Mutex
	tag string
	ok  bool
}

func (e *nodeChainReaderEngine) CurrentNodeAccessPath(domain.NodeKey) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.tag, e.ok
}

func (e *nodeChainReaderEngine) set(tag string, ok bool) {
	e.mu.Lock()
	e.tag, e.ok = tag, ok
	e.mu.Unlock()
}

func TestProbeNodeAccessSelectiveCurrentAlwaysProbedEvenDegraded(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	engine := &nodeChainReaderEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, prober, engine)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	current := cands[0]
	other := cands[1]
	if current.Tag != "n:nk_l" || other.Tag != "p:nk_a/nk_l" {
		t.Fatalf("fixture tags = %s / %s", current.Tag, other.Tag)
	}
	until := clock.now.Add(5 * time.Minute)
	oldChecked := clock.now.Add(-30 * time.Second)
	if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, current.Tag, domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 1, CooldownUntil: &until,
		CheckedAt: &oldChecked, SampleCount: 1, FailureCount: 1, Stale: true,
	}); err != nil {
		t.Fatal(err)
	}
	engine.set(current.Tag, true)
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls = %d, want 2", got)
	}
	if calls := prober.snapshotCalls(); len(calls) == 0 || calls[0].Tag != current.Tag {
		t.Fatalf("first probe = %+v, want current path tag %s", calls, current.Tag)
	}
	if got, want := tagsOf(prober.snapshotCalls()), []string{"n:nk_l", "p:nk_a/nk_l"}; !reflectStrings(got, want) {
		t.Fatalf("probed tags = %v, want %v", got, want)
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	h := idx[current.Tag]
	if h.State != domain.HealthHealthy || h.CooldownUntil != nil || h.Stale || h.SampleCount != 2 {
		t.Fatalf("current path after probe = %+v, want healthy/cooldown cleared", h)
	}
	if otherH := idx[other.Tag]; otherH.SampleCount != 1 || otherH.State != domain.HealthHealthy {
		t.Fatalf("other path = %+v", otherH)
	}

	// A reader path that is down is invalid: fall back to the best probeable
	// challenger and keep the down path skipped by cooldown.
	resetProberCalls(prober)
	clock.now = clock.now.Add(6 * time.Second)
	downUntil := clock.now.Add(5 * time.Minute)
	downChecked := clock.now.Add(-10 * time.Second)
	if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, current.Tag, domain.NodeAccessPathHealth{
		State: domain.HealthDown, ConsecutiveFailures: 3, CooldownUntil: &downUntil,
		CheckedAt: &downChecked, SampleCount: 2, FailureCount: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, other.Tag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, SampleCount: 1, SuccessCount: 1, EWMAms: 100, CheckedAt: &downChecked,
	}); err != nil {
		t.Fatal(err)
	}
	engine.set(current.Tag, true)
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls with down current = %d, want 2 (best challenger + exploration)", got)
	}
	if got, want := tagsOf(prober.snapshotCalls()), []string{"p:nk_a/nk_l", "p:nk_b/nk_l"}; !reflectStrings(got, want) {
		t.Fatalf("probes with down current = %v, want %v", got, want)
	}
	idx, _ = store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if got := idx[current.Tag]; got.State != domain.HealthDown || got.SampleCount != 2 || got.ConsecutiveFailures != 3 {
		t.Fatalf("down current path changed = %+v", got)
	}
	if got := idx[other.Tag]; got.State != domain.HealthHealthy || got.SampleCount != 2 {
		t.Fatalf("challenger path health = %+v", got)
	}
	if got := idx["p:nk_b/nk_l"]; got.State != domain.HealthHealthy || got.SampleCount != 1 {
		t.Fatalf("exploration path health = %+v", got)
	}
}

func TestProbeNodeAccessSelectiveFallbackWithoutReader(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	// fakeEngine does not implement NodeAccessSelectionReader.
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	checked := clock.now.Add(-10 * time.Second)
	// Make the second path clearly faster; without a reader the fallback
	// score-based selection picks it as the current path.
	latSlow, latFast := int64(300), int64(20)
	if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, cands[0].Tag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &latSlow, EWMAms: 300, SampleCount: 5, SuccessCount: 5, CheckedAt: &checked,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, cands[1].Tag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &latFast, EWMAms: 20, SampleCount: 5, SuccessCount: 5, CheckedAt: &checked,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	fastTag := cands[1].Tag
	if fastTag != "p:nk_a/nk_l" {
		t.Fatalf("fast fixture tag = %s, want p:nk_a/nk_l", fastTag)
	}
	if calls := prober.snapshotCalls(); len(calls) != 2 || calls[0].Tag != fastTag {
		t.Fatalf("fallback probes = %+v, want best path %s first", calls, fastTag)
	}
	if got, want := tagsOf(prober.snapshotCalls()), []string{"p:nk_a/nk_l", "p:nk_b/nk_l"}; !reflectStrings(got, want) {
		t.Fatalf("fallback probed tags = %v, want %v", got, want)
	}
}

type orderRecorder struct {
	mu    sync.Mutex
	items []string
}

func (r *orderRecorder) add(s string) {
	r.mu.Lock()
	r.items = append(r.items, s)
	r.mu.Unlock()
}

func (r *orderRecorder) snapshot() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	return append([]string(nil), r.items...)
}

type orderStore struct {
	*memStore
	rec *orderRecorder
}

func (s *orderStore) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	s.rec.add(fmt.Sprintf("write:%s", landing))
	return s.memStore.SetNodeAccessPathHealthBatch(ctx, landing, health)
}

type orderEngine struct {
	*fakeEngine
	rec *orderRecorder
}

func (e *orderEngine) UpdatePathHealth(index domain.PathHealthIndex) {}

func (e *orderEngine) EvaluateNodeAccessSelection(landing domain.NodeKey) (NodeAccessSelectionTransition, bool) {
	e.rec.add(fmt.Sprintf("eval:%s", landing))
	return NodeAccessSelectionTransition{}, false
}

func TestProbeNodeAccessTierEvaluatesImmediately(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	base.settings.ProbeConcurrency = 1
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	keys := nodeLandingKeysSameSlot(t, interval, tick, 2)
	createNodeProbeLanding(t, base, clock, keys[0])
	createNodeProbeLanding(t, base, clock, keys[1])
	for _, key := range keys {
		base.quality[key] = domain.NodeQualityState{NodeKey: key, Tier: domain.NodeTierNormal}
	}
	rec := &orderRecorder{}
	store := &orderStore{memStore: base, rec: rec}
	engine := &orderEngine{fakeEngine: &fakeEngine{}, rec: rec}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	items := rec.snapshot()
	if len(items) != 4 {
		t.Fatalf("order events = %v, want 4 (write/eval per landing)", items)
	}
	ordered := append([]domain.NodeKey(nil), keys...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	want := []string{
		"write:" + string(ordered[0]), "eval:" + string(ordered[0]),
		"write:" + string(ordered[1]), "eval:" + string(ordered[1]),
	}
	if !reflectStrings(items, want) {
		t.Fatalf("order events = %v, want %v (per-landing write then immediate eval)", items, want)
	}
	if engine.setPolicy != 0 || engine.applyCalls != 0 {
		t.Fatalf("probe triggered SetPolicy=%d Apply=%d, want 0", engine.setPolicy, engine.applyCalls)
	}
}

func TestProbeNodeAccessEventOnlyOnRealSwitch(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	engine := &selectingFakeEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, nil, engine)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	prober := newNodeFakeProber()
	a.Probes.prober = prober
	// First probe: engine reports no transition -> no event.
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if events := nodeChainSwitchEvents(store); len(events) != 0 {
		t.Fatalf("events without transition = %d, want 0", len(events))
	}
	// Second probe after the reuse window: engine reports one real transition.
	clock.now = clock.now.Add(6 * time.Second)
	engine.mu.Lock()
	engine.queue = append(engine.queue, NodeAccessSelectionTransition{
		LandingNodeKey: "nk_l",
		OldTag:         cands[0].Tag,
		NewTag:         cands[1].Tag,
		OldHops:        cands[0].Hops,
		NewHops:        cands[1].Hops,
		OldState:       "healthy",
		NewState:       "healthy",
		Reason:         "faster",
		ToleranceMS:    50,
	})
	engine.mu.Unlock()
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	events := nodeChainSwitchEvents(store)
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1 real switch", len(events))
	}
	if events[0].Data["landing_node_key"] != "nk_l" {
		t.Fatalf("switch event data = %#v", events[0].Data)
	}
	if events[0].Data["old_tag"] != "n:nk_l" || events[0].Data["new_tag"] != "p:nk_a/nk_l" {
		t.Fatalf("switch event tags = %#v / %#v", events[0].Data["old_tag"], events[0].Data["new_tag"])
	}
	if _, has := events[0].Data["chain_id"]; has {
		t.Fatalf("switch event must not carry chain_id: %#v", events[0].Data)
	}
	if _, has := events[0].Data["managed"]; has {
		t.Fatalf("switch event must not carry managed: %#v", events[0].Data)
	}
	if engine.setPolicy != 0 || engine.applyCalls != 0 {
		t.Fatalf("probe triggered SetPolicy=%d Apply=%d, want 0", engine.setPolicy, engine.applyCalls)
	}
}

func TestProbeNodeAccessSkippedPathsKeepHealth(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	checked := clock.now.Add(-10 * time.Second)
	for _, c := range cands {
		if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, c.Tag, domain.NodeAccessPathHealth{
			State: domain.HealthHealthy, SampleCount: 1, SuccessCount: 1, EWMAms: 100,
			LatencyMS: int64Ptr(100), CheckedAt: &checked,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls = %d, want 2 (budget)", got)
	}
	if got, want := tagsOf(prober.snapshotCalls()), []string{"n:nk_l", "p:nk_a/nk_l"}; !reflectStrings(got, want) {
		t.Fatalf("probed tags = %v, want %v", got, want)
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	probedTags := map[string]bool{}
	for _, c := range prober.snapshotCalls() {
		probedTags[c.Tag] = true
	}
	for _, c := range cands {
		h := idx[c.Tag]
		if probedTags[c.Tag] {
			if h.SampleCount != 2 {
				t.Fatalf("probed path %s samples = %d, want 2", c.Tag, h.SampleCount)
			}
		} else if h.SampleCount != 1 || h.State != domain.HealthHealthy {
			t.Fatalf("budget-skipped path %s health = %+v, want preserved", c.Tag, h)
		}
	}
	if listed, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey); len(listed) != len(cands) {
		t.Fatalf("path set changed: %d -> %d", len(cands), len(listed))
	}
}

// TestNodeAccessProbeForgetOnMissingLandingClearsOverride pins R6: a probe
// that finds its landing row deleted must forget the in-memory flight state so
// a recreated landing with the same key is not suppressed by a stale schedule
// override from an earlier all-cooldown round.
func TestNodeAccessProbeForgetOnMissingLandingClearsOverride(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	a, err := New(Deps{Clock: clock, Store: store, Prober: newNodeFakeProber(), Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	now := clock.now
	// Simulate the all-cooldown round outcome: the leader completes without
	// advancing the schedule and reports a next-due override in the future.
	st := a.Probes.nodeFlights.start(landing.LandingNodeKey, nodeChainProbeTier, now, interval, tick, nil, true)
	if !st.leader {
		t.Fatalf("expected leader start, got %+v", st)
	}
	slot := lastNodeAccessSlotTime(now, landing.LandingNodeKey, interval, tick).Add(interval)
	next := slot.Add(interval)
	a.Probes.nodeFlights.complete(landing.LandingNodeKey, st.call, domain.Health{State: domain.HealthHealthy}, nil, now, true, false, &next)
	if a.Probes.nodeFlights.due(landing.LandingNodeKey, nil, interval, tick, slot) {
		t.Fatal("test precondition: overrideDue did not suppress due at the next slot")
	}

	// Delete the landing row; the probe must fail not_found and forget state.
	if err := store.DeleteNodeAccessLanding(ctx, landing.LandingNodeKey, landing.Revision); err != nil {
		t.Fatal(err)
	}
	_, _, perr := a.Probes.probeNodeAccessLandingWithOutcome(ctx, landing.LandingNodeKey)
	if code, _ := CodeOf(perr); code != CodeNotFound {
		t.Fatalf("probe on deleted landing code = %q err=%v, want not_found", code, perr)
	}
	if _, ok := a.Probes.nodeFlights.byLanding[landing.LandingNodeKey]; ok {
		t.Fatal("probe on missing landing did not forget flight state")
	}
	if !a.Probes.nodeFlights.due(landing.LandingNodeKey, nil, interval, tick, slot) {
		t.Fatal("forget did not restore the fresh slot schedule")
	}
	if a.Probes.nodeFlights.due(landing.LandingNodeKey, nil, interval, tick, slot.Add(tick)) {
		t.Fatal("fresh schedule is due off its slot")
	}

	// Recreate the same landing key: the old override must not suppress it.
	recreated, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing.LandingNodeKey}, clock.now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return nodeAccessPathsFromRelays(l.LandingNodeKey, []domain.NodeKey{"nk_a", "nk_b", "nk_c"})
	})
	if err != nil {
		t.Fatal(err)
	}
	fresh := a.Probes.nodeFlights.start(recreated.LandingNodeKey, nodeChainProbeTier, slot, interval, tick, nil, false)
	if fresh.skip != "" || !fresh.leader {
		t.Fatalf("recreated landing suppressed by stale override: %+v", fresh)
	}
}

// TestNodeAccessProbeCoordinatorForgetClearsOverride is the coordinator-level
// half of R6: forget drops the landing's overrideDue state, so a never-probed
// landing with the same key is due on its slot again and starts immediately
// instead of being skipped as not_due.
func TestNodeAccessProbeCoordinatorForgetClearsOverride(t *testing.T) {
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	key := domain.NodeKey("nk_slot_forget")
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	slot := lastNodeAccessSlotTime(now, key, interval, tick).Add(interval)
	c := newNodeChainProbeCoordinator()
	st := c.start(key, nodeChainProbeTier, now, interval, tick, nil, true)
	if !st.leader {
		t.Fatalf("expected leader start, got %+v", st)
	}
	next := slot.Add(interval)
	c.complete(key, st.call, domain.Health{State: domain.HealthHealthy}, nil, now, true, false, &next)
	if c.due(key, nil, interval, tick, slot) {
		t.Fatal("overrideDue did not suppress due at the next slot")
	}
	if again := c.start(key, nodeChainProbeTier, slot, interval, tick, nil, false); again.skip != "not_due" {
		t.Fatalf("start with override = %+v, want skip not_due", again)
	}

	c.forget(key)
	if !c.due(key, nil, interval, tick, slot) {
		t.Fatal("forget did not restore the fresh slot schedule")
	}
	if c.due(key, nil, interval, tick, slot.Add(tick)) {
		t.Fatal("fresh schedule is due off its slot")
	}
	fresh := c.start(key, nodeChainProbeTier, slot, interval, tick, nil, false)
	if fresh.skip != "" || !fresh.leader {
		t.Fatalf("fresh landing suppressed after forget: %+v", fresh)
	}
}
