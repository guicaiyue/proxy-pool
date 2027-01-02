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
			h = domain.Health{}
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
		h = domain.Health{}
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
	base.health["nk_l"] = domain.Health{}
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
			results[i], _, errs[i] = a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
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
		if results[i].StateAt(clock.Now()) != domain.HealthHealthy {
			t.Fatalf("caller %d health = %+v, want healthy", i, results[i])
		}
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("prober calls = %d, want 1 (one manual round of the single current path)", got)
	}
}

func TestProbeNodeAccessLandingReusesRecentResultWithinWindow(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)

	first, firstOutcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if firstOutcome.Reused || !firstOutcome.Sampled {
		t.Fatalf("first outcome = %+v, want a fresh sampled probe", firstOutcome)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("first probe calls = %d, want 1", got)
	}
	clock.now = clock.now.Add(4999 * time.Millisecond)
	second, secondOutcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if !secondOutcome.Reused || !secondOutcome.Sampled {
		t.Fatalf("second outcome = %+v, want reused sampled result", secondOutcome)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("probe within reuse window dialed again: calls=%d", got)
	}
	if second.StateAt(clock.Now()) != first.StateAt(clock.Now()) || second.CheckedAt == nil || !second.CheckedAt.Equal(*first.CheckedAt) {
		t.Fatalf("reused health = %+v, want same as first %+v", second, first)
	}
	// Exactly 5s after completion the window is over and a new probe runs.
	clock.now = clock.now.Add(1 * time.Millisecond)
	if _, thirdOutcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	} else if thirdOutcome.Reused {
		t.Fatalf("third outcome after reuse window = %+v, want a fresh probe", thirdOutcome)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe after reuse window calls = %d, want 2", got)
	}
}

func TestProbeNodeAccessLandingWaiterCancellationDoesNotAffectLeader(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
		_, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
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
		_, _, err := a.Probes.ProbeNodeAccessLanding(waitCtx, landing.LandingNodeKey)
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
		h, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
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
	if h := <-otherHealth; h.StateAt(clock.Now()) != domain.HealthHealthy {
		t.Fatalf("other waiter health = %+v, want healthy", h)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("prober calls = %d, want 1 (leader only, single current path)", got)
	}
}

func hasCachedNodeAccessProbe(c *nodeAccessProbeCoordinator, landing domain.NodeKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	return st != nil && st.last != nil
}

func TestProbeNodeAccessLandingLeaderCancellationLeavesNoSample(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
		_, _, err := a.Probes.ProbeNodeAccessLanding(leaderCtx, landing.LandingNodeKey)
		leaderDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not start")
	}
	waiterDone := make(chan error, 1)
	waiterOutcome := make(chan NodeAccessProbeOutcome, 1)
	go func() {
		_, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		waiterOutcome <- outcome
		waiterDone <- err
	}()
	time.Sleep(10 * time.Millisecond)
	cancelLeader()
	select {
	case err := <-leaderDone:
		// The canceled leader's probe closure treats the context error as "no
		// sample" instead of a probe failure; the caller sees a clean round.
		if err != nil {
			t.Fatalf("leader error = %v, want nil (canceled round writes no sample)", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("leader did not return after cancel")
	}
	// The canceled leader's result must not be cached as a reusable result.
	if hasCachedNodeAccessProbe(a.Probes.nodeFlights, landing.LandingNodeKey) {
		t.Fatal("canceled leader result was cached")
	}
	// A waiter that joined the canceled flight receives its unsampled result.
	select {
	case err := <-waiterDone:
		if err != nil {
			t.Fatalf("live waiter error: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("live waiter did not finish")
	}
	if outcome := <-waiterOutcome; outcome.Sampled {
		t.Fatalf("waiter outcome = %+v, want no sampled evidence from a canceled leader", outcome)
	}
	if h := base.health["nk_l"]; h.CheckedAt != nil || h.LatencyMS != nil || h.FailStreak != 0 {
		t.Fatalf("canceled leader wrote node health: %+v", h)
	}
	// Release the prober and start a fresh manual round: it samples and is
	// cached for the reuse window.
	close(prober.release)
	outcome, err := func() (NodeAccessProbeOutcome, error) {
		_, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		return outcome, err
	}()
	if err != nil {
		t.Fatalf("fresh probe error: %v", err)
	}
	if outlier := outcome; outlier.Reused || !outlier.Sampled {
		t.Fatalf("fresh probe outcome = %+v, want a sampled leader round", outcome)
	}
	if got := prober.callCount(); got < 2 {
		t.Fatalf("prober calls = %d, want at least one retried manual measurement", got)
	}
	// The fresh leader's successful result is cached for the reuse window.
	if !hasCachedNodeAccessProbe(a.Probes.nodeFlights, landing.LandingNodeKey) {
		t.Fatal("successful fresh result was not cached")
	}
}

func TestProbeNodeAccessLandingFlightInvalidatedByCatalogAndNodeChanges(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
		if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
			t.Fatalf("ProbeNodeAccessLanding: %v", err)
		}
	}
	probe()
	if got := prober.callCount(); got != 1 {
		t.Fatalf("initial calls = %d, want 1", got)
	}

	// Catalog refresh (catalog/policy change) invalidates the reuse window.
	clock.now = clock.now.Add(time.Second)
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	probe()
	if got := prober.callCount(); got != 2 {
		t.Fatalf("calls after Catalog.Refresh = %d, want 2", got)
	}

	// A node health write (ProbeNode) invalidates reusable results once.
	clock.now = clock.now.Add(time.Second)
	if _, err := a.Probes.ProbeNode(ctx, "nk_a"); err != nil {
		t.Fatalf("ProbeNode: %v", err)
	}
	probe()
	if got := prober.callCount(); got != 4 {
		// ProbeNode itself dialed once (3); the next landing probe re-dialed
		// its current path instead of reusing the invalidated result (4).
		t.Fatalf("calls after node health change = %d, want 4", got)
	}

	// In-flight invalidation: a catalog refresh while a leader is probing does
	// not cancel the probe or its waiters, but its completion is not cached.
	// Use a fresh app/landing to avoid the old coordinator's cached results.
	base2 := newMemStore()
	base2.configs = nodeTestConfigs()
	base2.health["nk_l"] = domain.Health{}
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
		_, _, err := a3.Probes.ProbeNodeAccessLanding(ctx, landing2.LandingNodeKey)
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
	if _, _, err := a3.Probes.ProbeNodeAccessLanding(ctx, landing2.LandingNodeKey); err != nil {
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
	base.health["nk_l"] = domain.Health{}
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
		_, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		manualDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("manual leader did not start")
	}
	// Tier sees the in-flight landing and returns immediately without dialing.
	tierDone := make(chan error, 1)
	go func() { tierDone <- a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal) }()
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
	if _, ok := findProbeLog(base, "node access tier probe round finished"); ok {
		t.Fatal("no-work tier round (only in-flight skipped) must not publish a bus log")
	}
	if !debugLog.Contains("node access tier probe round finished") || !debugLog.Contains("skipped_inflight_landings=1") {
		t.Fatalf("debug log missing in-flight round summary: %s", debugLog.String())
	}
	close(prober.release)
	if err := <-manualDone; err != nil {
		t.Fatalf("manual probe: %v", err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("prober calls after leader finished = %d, want 1", got)
	}
}

// observedFlightContext signals that the manual request has started waiting
// on the in-flight keepalive, without relying on goroutine scheduling delays.
type observedFlightContext struct {
	context.Context
	waiting chan struct{}
	once    sync.Once
}

func (c *observedFlightContext) Done() <-chan struct{} {
	c.once.Do(func() { close(c.waiting) })
	return c.Context.Done()
}

func TestProbeNodeAccessManualDoesNotReuseKeepalive(t *testing.T) {
	for _, concurrent := range []bool{false, true} {
		t.Run(fmt.Sprintf("concurrent=%t", concurrent), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			base := newMemStore()
			base.configs = nodeTestConfigs()
			base.health["nk_l"] = domain.Health{}
			base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
			clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
			landing := createNodeProbeLanding(t, base, clock, "nk_l")
			prober := newFlightBlockingProber()
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(prober.release) }) }
			defer release()
			a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: base}, Prober: prober})
			if err != nil {
				t.Fatal(err)
			}
			pauseNodeAccessWake(a)
			tierDone := make(chan error, 1)
			go func() { tierDone <- a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal) }()
			select {
			case <-prober.started:
			case <-ctx.Done():
				t.Fatal("keepalive did not start")
			}
			manualDone := make(chan error, 1)
			manual := func(ctx context.Context) {
				_, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
				if err == nil && (outcome.Reused || !outcome.Sampled) {
					err = fmt.Errorf("manual result = %+v, want fresh measurement", outcome)
				}
				manualDone <- err
			}
			if concurrent {
				observed := &observedFlightContext{Context: ctx, waiting: make(chan struct{})}
				go manual(observed)
				select {
				case <-observed.waiting:
				case <-ctx.Done():
					t.Fatal("manual probe did not wait for keepalive")
				}
			}
			release()
			if err := <-tierDone; err != nil {
				t.Fatalf("keepalive: %v", err)
			}
			if !concurrent {
				if got := prober.callCount(); got != 1 {
					t.Fatalf("keepalive probes = %d, want 1", got)
				}
				go manual(ctx)
			}
			select {
			case err := <-manualDone:
				if err != nil {
					t.Fatal(err)
				}
			case <-ctx.Done():
				t.Fatal("manual probe did not finish")
			}
			if got := prober.callCount(); got != 2 {
				t.Fatalf("total probes = %d, want 1 keepalive + 1 manual", got)
			}
		})
	}
}

func TestProbeNodeAccessTierSkipsNotDue(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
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
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("manual calls = %d, want 1", got)
	}
	// Just before the semantic interval elapses the landing is not due.
	clock.now = clock.now.Add(interval - time.Second)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("tier probe before due dialed: calls=%d", got)
	}
	if _, ok := findProbeLog(store, "node access tier probe round finished"); ok {
		t.Fatal("not-due tier round must not publish a bus log")
	}
	if !debugLog.Contains("skipped_not_due_landings=1") {
		t.Fatalf("debug log missing not-due round summary: %s", debugLog.String())
	}
	// At the next matching slot after the interval the landing is due again.
	clock.now = clock.now.Add(time.Second)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("tier probe at due slot calls = %d, want 2 (one more current path)", got)
	}
	if _, ok := findProbeLog(store, "node access tier probe round finished"); !ok {
		t.Fatal("due tier round summary bus log missing")
	}
}

func TestProbeNodeAccessForTierSpreadsByLandingSlot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
		lat := int64(80)
		if ok, err := base.SetNodeAccessPathSample(ctx, key, "n:"+string(key), &lat, at); err != nil || !ok {
			t.Fatalf("seed path sample for %s = %v, %v", key, ok, err)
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
		if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		seen := map[domain.NodeKey]int{}
		for _, c := range prober.snapshotCalls() {
			seen[c.NodeKey]++
		}
		for key, n := range seen {
			if n != 1 {
				t.Fatalf("landing %s probed %d paths in one tick, want 1", key, n)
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
	base.health["nk_l"] = domain.Health{}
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
	lat := int64(80)
	if ok, err := base.SetNodeAccessPathSample(ctx, key, "n:"+string(key), &lat, last); err != nil || !ok {
		t.Fatalf("seed path sample for %s = %v, %v", key, ok, err)
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: base, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	// One tick before the next boundary: still inside the cycle.
	clock.now = slot.Add(interval - tick)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probed %d paths before the next slot boundary", got)
	}
	// The boundary tick is skipped entirely; the tick after it catches up.
	clock.now = slot.Add(interval + tick)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("catch-up tick probed %d paths, want 1", got)
	}
	// The catch-up does not shift the schedule: the landing is due again on its
	// own next boundary, not a full interval after the late start.
	resetProberCalls(prober)
	clock.now = slot.Add(2*interval - tick)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probed %d paths before the following boundary", got)
	}
	// The catch-up moved lastStart to the catch-up tick, so the next cycle
	// boundary is due again and probes the single current path once.
	clock.now = slot.Add(2 * interval)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("following boundary calls = %d, want 1", got)
	}
}

func TestProbeNodeAccessForTierMaxDuePerTick(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != nodeAccessMaxDuePerTick {
		t.Fatalf("prober calls = %d, want %d (32 landings x 1 current path)", got, nodeAccessMaxDuePerTick)
	}
	logEntry, ok := findProbeLog(base, "node access tier probe round finished")
	if !ok {
		t.Fatal("tier summary log missing")
	}
	if logEntry.Attrs["landings"] != len(keys) {
		t.Fatalf("max-due summary landings = %#v, want %d", logEntry.Attrs["landings"], len(keys))
	}
	if logEntry.Attrs["due_landings"] != nodeAccessMaxDuePerTick || logEntry.Attrs["probed_landings"] != int64(nodeAccessMaxDuePerTick) {
		t.Fatalf("max-due summary = %#v", logEntry.Attrs)
	}
	if logEntry.Attrs["probed_candidates"] != int64(nodeAccessMaxDuePerTick) {
		t.Fatalf("max-due probed candidates = %#v", logEntry.Attrs["probed_candidates"])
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

func (s *orderStore) SetNodeAccessPathSample(ctx context.Context, landing domain.NodeKey, tag string, latencyMS *int64, checkedAt time.Time) (bool, error) {
	s.rec.add(fmt.Sprintf("write:%s", landing))
	return s.memStore.SetNodeAccessPathSample(ctx, landing, tag, latencyMS, checkedAt)
}

type orderEngine struct {
	*fakeEngine
	rec *orderRecorder
}

func (e *orderEngine) EvaluateNodeAccessSelection(landing domain.NodeKey) (NodeAccessSelectionTransition, bool) {
	e.rec.add(fmt.Sprintf("eval:%s", landing))
	return NodeAccessSelectionTransition{}, false
}

func TestProbeNodeAccessTierEvaluatesImmediately(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	items := rec.snapshot()
	ordered := append([]domain.NodeKey(nil), keys...)
	sort.Slice(ordered, func(i, j int) bool { return ordered[i] < ordered[j] })
	// Every probed landing writes its path sample first; after the round
	// finishes, the catalog refresh evaluates node-access selections for every
	// landing. No path-health push happens in between.
	want := []string{
		"write:" + string(ordered[0]), "write:" + string(ordered[1]),
		"eval:" + string(ordered[0]), "eval:" + string(ordered[1]),
	}
	if !reflectStrings(items, want) {
		t.Fatalf("order events = %v, want %v (all samples written before the refresh evaluation)", items, want)
	}
}

func TestProbeNodeAccessEventOnlyOnRealSwitch(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	engine := &selectingFakeEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, nil, engine)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	prober := newNodeFakeProber()
	a.Probes.prober = prober
	// First probe: engine reports no transition -> no event.
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if events := nodeAccessSwitchEvents(store); len(events) != 0 {
		t.Fatalf("events without transition = %d, want 0", len(events))
	}
	// Second probe after the reuse window: engine reports one real transition
	// from the direct current path to a transit path.
	clock.now = clock.now.Add(6 * time.Second)
	transitTag := domain.PathTerminalTag([]domain.NodeKey{"nk_a", "nk_l"})
	engine.mu.Lock()
	engine.queue = append(engine.queue, NodeAccessSelectionTransition{
		LandingNodeKey: "nk_l",
		OldTag:         cands[0].Tag,
		NewTag:         transitTag,
		OldHops:        cands[0].Hops,
		NewHops:        []domain.NodeKey{"nk_a", "nk_l"},
		OldState:       "healthy",
		NewState:       "healthy",
		Reason:         "faster",
	})
	engine.mu.Unlock()
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	events := nodeAccessSwitchEvents(store)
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
}

func TestProbeNodeAccessSkippedLandingKeepsPathSample(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	checked := clock.now.Add(-time.Minute)
	lat := int64(100)
	if ok, err := store.SetNodeAccessPathSample(ctx, landing.LandingNodeKey, "n:nk_l", &lat, checked); err != nil || !ok {
		t.Fatalf("seed path sample = %v, %v", ok, err)
	}
	// Config disabled: the landing is filtered out before any dial, so its
	// current path sample and node health stay exactly as stored.
	disableProbeNodeConfig(store, landing.LandingNodeKey)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probe calls = %d, want 0 (unprobeable landing skipped)", got)
	}
	paths := mustListNodeAccessPaths(t, store, landing.LandingNodeKey)
	if len(paths) != 1 || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 100 || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(checked) {
		t.Fatalf("skipped landing path sample changed: %+v", paths)
	}
	if h := store.health["nk_l"]; h.LatencyMS != nil || h.CheckedAt != nil || h.FailStreak != 0 {
		t.Fatalf("skipped landing node health changed: %+v", h)
	}
	if listed, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey); err != nil || len(listed) != 1 {
		t.Fatalf("path set changed: %+v, %v", listed, err)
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
	store.health["nk_l"] = domain.Health{}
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
	st := a.Probes.nodeFlights.start(landing.LandingNodeKey, nodeAccessProbeTier, now, interval, tick, nil, true)
	if !st.leader {
		t.Fatalf("expected leader start, got %+v", st)
	}
	slot := lastNodeAccessSlotTime(now, landing.LandingNodeKey, interval, tick).Add(interval)
	next := slot.Add(interval)
	a.Probes.nodeFlights.complete(landing.LandingNodeKey, st.call, domain.Health{}, nil, now, true, false, &next)
	if a.Probes.nodeFlights.due(landing.LandingNodeKey, nil, interval, tick, slot) {
		t.Fatal("test precondition: overrideDue did not suppress due at the next slot")
	}

	// Delete the landing row; the probe must fail not_found and forget state.
	if err := store.DeleteNodeAccessLanding(ctx, landing.LandingNodeKey, landing.Revision); err != nil {
		t.Fatal(err)
	}
	_, _, perr := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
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
		return []domain.NodeAccessPath{testPath(l.LandingNodeKey, l.LandingNodeKey)}
	})
	if err != nil {
		t.Fatal(err)
	}
	fresh := a.Probes.nodeFlights.start(recreated.LandingNodeKey, nodeAccessProbeTier, slot, interval, tick, nil, false)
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
	c := newNodeAccessProbeCoordinator()
	st := c.start(key, nodeAccessProbeTier, now, interval, tick, nil, true)
	if !st.leader {
		t.Fatalf("expected leader start, got %+v", st)
	}
	next := slot.Add(interval)
	c.complete(key, st.call, domain.Health{}, nil, now, true, false, &next)
	if c.due(key, nil, interval, tick, slot) {
		t.Fatal("overrideDue did not suppress due at the next slot")
	}
	if again := c.start(key, nodeAccessProbeTier, slot, interval, tick, nil, false); again.skip != "not_due" {
		t.Fatalf("start with override = %+v, want skip not_due", again)
	}

	c.forget(key)
	if !c.due(key, nil, interval, tick, slot) {
		t.Fatal("forget did not restore the fresh slot schedule")
	}
	if c.due(key, nil, interval, tick, slot.Add(tick)) {
		t.Fatal("fresh schedule is due off its slot")
	}
	fresh := c.start(key, nodeAccessProbeTier, slot, interval, tick, nil, false)
	if fresh.skip != "" || !fresh.leader {
		t.Fatalf("fresh landing suppressed after forget: %+v", fresh)
	}
}
