package app

import (
	"context"
	"errors"
	"fmt"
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

func TestProbeNodeChainConcurrentCallersProbeOnce(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
	store := &lockedMemStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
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
			results[i], errs[i] = a.Probes.ProbeNodeChain(ctx, chain.ID)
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
		t.Fatalf("prober calls = %d, want 2 (one chain round, budget 2)", got)
	}
}

func TestProbeNodeChainReusesRecentResultWithinWindow(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)

	first, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("first probe calls = %d, want 2", got)
	}
	clock.now = clock.now.Add(4999 * time.Millisecond)
	second, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe within reuse window dialed again: calls=%d", got)
	}
	if second.State != first.State || second.CheckedAt == nil || !second.CheckedAt.Equal(*first.CheckedAt) {
		t.Fatalf("reused health = %+v, want same as first %+v", second, first)
	}
	logEntry, ok := findProbeLog(store, "node chain probe reused")
	if !ok {
		t.Fatal("reused log missing")
	}
	attrs := logEntry.Attrs
	if attrs["reused"] != true || attrs["chain_id"] != chain.ID || attrs["source"] != "window" {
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
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 4 {
		t.Fatalf("probe after reuse window calls = %d, want 4", got)
	}
}

func TestProbeNodeChainWaiterCancellationDoesNotAffectLeader(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
	store := &lockedMemStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newFlightBlockingProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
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
		_, err := a.Probes.ProbeNodeChain(waitCtx, chain.ID)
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
		h, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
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

func TestProbeNodeChainLeaderCancellationRetriesForLiveWaiter(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
	store := &lockedMemStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newCtxBlockingProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	leaderCtx, cancelLeader := context.WithCancel(ctx)
	leaderDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeChain(leaderCtx, chain.ID)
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
		h, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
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
	if _, ok := a.Probes.nodeFlights.lastCompletedAt(chain.ID); ok {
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
	if _, ok := a.Probes.nodeFlights.lastCompletedAt(chain.ID); !ok {
		t.Fatal("successful retry result was not cached")
	}
}

func TestProbeNodeChainFlightInvalidatedByCatalogAndNodeChanges(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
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
		if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
			t.Fatalf("ProbeNodeChain: %v", err)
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
		// ProbeNode itself dialed once; the next chain probe re-dialed its
		// budget instead of reusing the invalidated result.
		t.Fatalf("calls after node health change = %d, want 7", got)
	}

	// In-flight invalidation: a catalog refresh while a leader is probing does
	// not cancel the probe or its waiters, but its completion is not cached.
	// Use a fresh app/chain to avoid the old coordinator's cached results.
	base2 := newMemStore()
	base2.configs = nodeTestConfigs()
	base2.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain2 := nodeProbeTestChain(t, base2, 1, 2, 2)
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
		_, err := a3.Probes.ProbeNodeChain(ctx, chain2.ID)
		leaderDone <- err
	}()
	select {
	case <-blocking2.started:
	case <-time.After(2 * time.Second):
		t.Fatal("in-flight leader did not start")
	}
	// Invalidate while the leader holds the per-chain lock (catalog refresh
	// does not need it).
	if err := a3.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	close(blocking2.release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("in-flight probe error: %v", err)
	}
	callsBefore := blocking2.callCount()
	if _, err := a3.Probes.ProbeNodeChain(ctx, chain2.ID); err != nil {
		t.Fatalf("probe after in-flight invalidation: %v", err)
	}
	if blocking2.callCount() <= callsBefore {
		t.Fatalf("in-flight invalidated result was cached: calls %d -> %d", callsBefore, blocking2.callCount())
	}
}

func TestProbeNodeChainTierSkipsInFlightChain(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
	for i := range base.chains {
		base.chains[i].Managed = true
	}
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store := &lockedMemStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	advanceFixedClockToNodeChainDue(clock, chain.ID, domain.NodeChainTierInterval(domain.NodeTierNormal), domain.NodeChainTierTick(domain.NodeTierNormal), time.Time{})
	prober := newFlightBlockingProber()
	logger, debugLog := newDebugLogCapture()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	manualDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
		manualDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("manual leader did not start")
	}
	// Tier sees the in-flight chain and returns immediately without dialing.
	tierDone := make(chan error, 1)
	go func() { tierDone <- a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal) }()
	select {
	case err := <-tierDone:
		if err != nil {
			t.Fatalf("tier probe: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("tier probe waited on the in-flight chain")
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("prober calls while leader blocked = %d, want 1", got)
	}
	if _, ok := findProbeLog(base, "node chain tier probe round finished"); ok {
		t.Fatal("no-work tier round (only in-flight skipped) must not publish a bus log")
	}
	if !debugLog.Contains("node chain tier probe round finished") || !debugLog.Contains("skipped_inflight_chains=1") {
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

func TestProbeNodeChainTierSkipsNotDue(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	logger, debugLog := newDebugLogCapture()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: &fakeEngine{}, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	for i := range store.chains {
		store.chains[i].Managed = true
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, time.Time{})
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("manual calls = %d, want 2", got)
	}
	// Just before the semantic interval elapses the chain is not due.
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
	if !debugLog.Contains("skipped_not_due_chains=1") {
		t.Fatalf("debug log missing not-due round summary: %s", debugLog.String())
	}
	// At the next matching slot after the interval the chain is due again.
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

func TestProbeNodeChainsForTierSpreadsBySlot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	// Find two chain IDs with different slots.
	idA, idB := int64(0), int64(0)
	slotA := -1
	for id := int64(2000); id < 10000 && idB == 0; id++ {
		s := domain.NodeChainProbeSlot(id, interval, tick)
		if idA == 0 {
			idA, slotA = id, s
			continue
		}
		if s != slotA {
			idB = id
		}
	}
	if idA == 0 || idB == 0 {
		t.Fatal("could not find chain ids with different slots")
	}
	chA := createNodeProbeChainWithID(t, base, clock, idA, "slot-a", 1, 2, 2)
	chB := createNodeProbeChainWithID(t, base, clock, idB, "slot-b", 1, 2, 2)
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	// Only managed node-access chains are implicitly referenced. Each chain
	// was last probed on its own most recent slot boundary, so both are inside
	// their current cycle and the managed-chain first-probe shortcut does not
	// bypass the slot schedule this test pins.
	lastSlot := func(id int64) time.Time {
		at := clock.now
		for i := 0; i < int(interval/tick)+2 && !domain.NodeChainProbeSlotMatches(id, interval, tick, at); i++ {
			at = at.Add(-tick)
		}
		return at
	}
	for i := range base.chains {
		at := lastSlot(base.chains[i].ID)
		base.chains[i].Managed = true
		base.chains[i].Health.CheckedAt = &at
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: base, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Run every tick of one full interval. Each chain is probed exactly once,
	// on the tick of its own slot, and never on the other chain's slot.
	probedAt := map[int64][]time.Time{}
	for i := 0; i < int(interval/tick); i++ {
		clock.now = clock.now.Add(tick)
		prober.calls = nil
		if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
			t.Fatal(err)
		}
		seen := map[int64]int{}
		for _, c := range prober.snapshotCalls() {
			seen[c.ChainID]++
		}
		for id, n := range seen {
			if n != 2 {
				t.Fatalf("chain %d probed %d candidates in one tick, want 2", id, n)
			}
			if !domain.NodeChainProbeSlotMatches(id, interval, tick, clock.now) {
				t.Fatalf("chain %d probed off its slot at %v", id, clock.now)
			}
			probedAt[id] = append(probedAt[id], clock.now)
		}
	}
	for _, ch := range []domain.Chain{chA, chB} {
		if got := len(probedAt[ch.ID]); got != 1 {
			t.Fatalf("chain %d probed %d times in one interval, want 1 (%v)", ch.ID, got, probedAt[ch.ID])
		}
	}
	if probedAt[chA.ID][0].Equal(probedAt[chB.ID][0]) {
		t.Fatalf("chains in different slots were probed on the same tick %v", probedAt[chA.ID][0])
	}
}

// TestProbeNodeChainsForTierCatchesUpMissedSlot pins the catch-up rule: when
// the tick on a chain's slot never ran (the previous round overran it), the
// chain is probed on the next tick instead of waiting a whole interval.
func TestProbeNodeChainsForTierCatchesUpMissedSlot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	ch := createNodeProbeChainWithID(t, base, clock, 2000, "catch-up", 1, 2, 2)
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	slot := clock.now
	for i := 0; i < int(interval/tick)+2 && !domain.NodeChainProbeSlotMatches(ch.ID, interval, tick, slot); i++ {
		slot = slot.Add(-tick)
	}
	// The last probe started a little after its slot boundary, as a real
	// round does once the snapshot is loaded.
	last := slot.Add(40 * time.Millisecond)
	for i := range base.chains {
		base.chains[i].Managed = true
		base.chains[i].Health.CheckedAt = &last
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
		t.Fatalf("probed %d candidates before the next slot boundary", got)
	}
	// The boundary tick is skipped entirely; the tick after it catches up.
	clock.now = slot.Add(interval + tick)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("catch-up tick probed %d candidates, want 2", got)
	}
	// The catch-up does not shift the schedule: the chain is due again on its
	// own next boundary, not a full interval after the late start.
	prober.calls = nil
	clock.now = slot.Add(2*interval - tick)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probed %d candidates before the following boundary", got)
	}
	clock.now = slot.Add(2 * interval)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("following boundary probed %d candidates, want 2", got)
	}
}

func TestProbeNodeChainsForTierMaxDuePerTick(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	ids := nodeChainIDsSameSlot(t, interval, tick, 40)
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for i, id := range ids {
		createNodeProbeChainWithID(t, base, clock, id, fmt.Sprintf("due-%d", i), 1, 2, 2)
	}
	for i := range base.chains {
		base.chains[i].Managed = true
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: base}, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeChainDue(clock, ids[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != nodeChainMaxDuePerTick*2 {
		t.Fatalf("prober calls = %d, want %d (32 chains x budget 2)", got, nodeChainMaxDuePerTick*2)
	}
	logEntry, ok := findProbeLog(base, "node chain tier probe round finished")
	if !ok {
		t.Fatal("tier summary log missing")
	}
	if logEntry.Attrs["due_chains"] != nodeChainMaxDuePerTick || logEntry.Attrs["probed_chains"] != int64(nodeChainMaxDuePerTick) {
		t.Fatalf("max-due summary = %#v", logEntry.Attrs)
	}
	if logEntry.Attrs["probed_candidates"] != int64(nodeChainMaxDuePerTick*2) {
		t.Fatalf("max-due probed candidates = %#v", logEntry.Attrs["probed_candidates"])
	}
}

func TestProbeNodeChainZeroProbeCooldownRound(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 2 {
		t.Fatalf("candidates = %+v, %v", cands, err)
	}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, time.Time{})
	probeAt := clock.now
	until := probeAt.Add(60 * time.Second)
	oldChecked := probeAt.Add(-time.Minute)
	for i, c := range cands {
		h := domain.ChainCandidateHealth{
			State: domain.HealthDown, ConsecutiveFailures: 3,
			CooldownUntil: &until, CheckedAt: &oldChecked, SampleCount: 1, FailureCount: 1,
			Stale: i == 0,
		}
		if err := store.SetChainCandidateHealth(ctx, chain.ID, c.PathKey, h); err != nil {
			t.Fatal(err)
		}
	}
	chainChecked := probeAt.Add(-interval - time.Minute)
	beforeChainHealth := domain.Health{State: domain.HealthHealthy, CheckedAt: &chainChecked, Source: "marker"}
	if err := store.SetChainHealth(ctx, chain.ID, beforeChainHealth); err != nil {
		t.Fatal(err)
	}
	for i := range store.chains {
		store.chains[i].Managed = true
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}

	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("all-cooldown round probed %d candidates, want 0", got)
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	for i, c := range cands {
		h := idx[c.PathKey]
		if h.State != domain.HealthDown || h.SampleCount != 1 || h.Stale != (i == 0) {
			t.Fatalf("cooldown-skipped candidate %s changed: %+v", c.PathKey, h)
		}
	}
	stored, _ := store.GetChain(ctx, chain.ID)
	if stored.Health.State != domain.HealthHealthy || stored.Health.CheckedAt == nil || !stored.Health.CheckedAt.Equal(chainChecked) {
		t.Fatalf("zero-probe round wrote chain health: %+v", stored.Health)
	}
	logEntry, ok := findProbeLog(store, "node chain tier probe round finished")
	if !ok {
		t.Fatal("tier summary log missing")
	}
	if logEntry.Attrs["probed_chains"] != int64(0) || logEntry.Attrs["probed_candidates"] != int64(0) ||
		logEntry.Attrs["skipped_cooldown_candidates"] != int64(2) {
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
	// At cooldown expiry the chain is due and its down candidates are probed
	// as recovery candidates.
	clock.now = probeAt.Add(60 * time.Second)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe at cooldown expiry calls = %d, want 2", got)
	}
}

func TestProbeNodeChainCooldownCapKeepsCandidateFresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	cands, _ := store.ListChainCandidates(ctx, chain.ID)
	failing := cands[0]
	other := cands[1]
	tagFailing := domain.ChainCandidateTerminalTag(chain.ID, failing.Slot, len(failing.Hops))
	prober.outcomes[tagFailing] = ProbeOutcome{OK: false, Error: "timeout"}
	failAt := clock.now
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	h := idx[failing.PathKey]
	if h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 {
		t.Fatalf("failed candidate = %+v, want degraded 1 failure", h)
	}
	if h.CooldownUntil == nil {
		t.Fatal("degraded failure has no cooldown_until")
	}
	staleAfter := 3 * nodeChainProbeInterval(store.settings)
	cap := domain.NodeChainCandidateCooldown(domain.NodeChainTierInterval(domain.NodeTierNormal), 1, staleAfter)
	if got := h.CooldownUntil.Sub(failAt); got > cap {
		t.Fatalf("cooldown = %v, want <= %v (min(30m, staleAfter/2))", got, cap)
	}
	if cap > staleAfter/2 {
		t.Fatalf("cooldown cap %v exceeds staleAfter/2 %v", cap, staleAfter/2)
	}
	// The other candidate is healthy and unaffected.
	if otherH := idx[other.PathKey]; otherH.State != domain.HealthHealthy || otherH.SampleCount != 1 {
		t.Fatalf("healthy candidate = %+v", otherH)
	}
	// After the cooldown expires the candidate is probed again and recovers
	// before staleAfter can mark it stale.
	prober.outcomes[tagFailing] = ProbeOutcome{OK: true, LatencyMS: 80}
	clock.now = failAt.Add(cap + time.Second)
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	h = idx[failing.PathKey]
	if h.State != domain.HealthHealthy || h.CooldownUntil != nil || h.Stale || h.ConsecutiveFailures != 0 {
		t.Fatalf("recovered candidate = %+v", h)
	}
	if h.CheckedAt == nil || h.CheckedAt.Sub(failAt) >= staleAfter {
		t.Fatalf("recovery checked_at = %v, want before staleAfter %v", h.CheckedAt, failAt.Add(staleAfter))
	}
}

type nodeChainReaderEngine struct {
	*fakeEngine
	mu      sync.Mutex
	pathKey string
	ok      bool
}

func (e *nodeChainReaderEngine) CurrentNodeChainPath(int64) (string, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.pathKey, e.ok
}

func (e *nodeChainReaderEngine) set(pathKey string, ok bool) {
	e.mu.Lock()
	e.pathKey, e.ok = pathKey, ok
	e.mu.Unlock()
}

func TestProbeNodeChainSelectiveCurrentAlwaysProbedEvenDegraded(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	engine := &nodeChainReaderEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, prober, engine)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	cands, _ := store.ListChainCandidates(ctx, chain.ID)
	current := cands[0]
	other := cands[1]
	until := clock.now.Add(5 * time.Minute)
	oldChecked := clock.now.Add(-30 * time.Second)
	if err := store.SetChainCandidateHealth(ctx, chain.ID, current.PathKey, domain.ChainCandidateHealth{
		State: domain.HealthDegraded, ConsecutiveFailures: 1, CooldownUntil: &until,
		CheckedAt: &oldChecked, SampleCount: 1, FailureCount: 1, Stale: true,
	}); err != nil {
		t.Fatal(err)
	}
	engine.set(current.PathKey, true)
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls = %d, want 2", got)
	}
	firstTag := domain.ChainCandidateTerminalTag(chain.ID, current.Slot, len(current.Hops))
	if calls := prober.snapshotCalls(); len(calls) == 0 || calls[0].Tag != firstTag {
		t.Fatalf("first probe = %+v, want current path tag %s", calls, firstTag)
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	h := idx[current.PathKey]
	if h.State != domain.HealthHealthy || h.CooldownUntil != nil || h.Stale || h.SampleCount != 2 {
		t.Fatalf("current candidate after probe = %+v, want healthy/cooldown cleared", h)
	}
	if otherH := idx[other.PathKey]; otherH.SampleCount != 1 || otherH.State != domain.HealthHealthy {
		t.Fatalf("other candidate = %+v", otherH)
	}

	// A reader path that is down is invalid: fall back to the best probeable
	// challenger and keep the down candidate skipped by cooldown.
	prober.calls = nil
	clock.now = clock.now.Add(6 * time.Second)
	downUntil := clock.now.Add(5 * time.Minute)
	downChecked := clock.now.Add(-10 * time.Second)
	if err := store.SetChainCandidateHealth(ctx, chain.ID, current.PathKey, domain.ChainCandidateHealth{
		State: domain.HealthDown, ConsecutiveFailures: 3, CooldownUntil: &downUntil,
		CheckedAt: &downChecked, SampleCount: 2, FailureCount: 2,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetChainCandidateHealth(ctx, chain.ID, other.PathKey, domain.ChainCandidateHealth{
		State: domain.HealthHealthy, SampleCount: 1, SuccessCount: 1, EWMAms: 100, CheckedAt: &downChecked,
	}); err != nil {
		t.Fatal(err)
	}
	engine.set(current.PathKey, true)
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("probe calls with down current = %d, want 1 (only challenger)", got)
	}
	otherTag := domain.ChainCandidateTerminalTag(chain.ID, other.Slot, len(other.Hops))
	if calls := prober.snapshotCalls(); len(calls) != 1 || calls[0].Tag != otherTag {
		t.Fatalf("probes with down current = %+v, want only %s", calls, otherTag)
	}
}

func TestProbeNodeChainSelectiveFallbackWithoutReader(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	// fakeEngine does not implement NodeChainSelectionReader.
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	cands, _ := store.ListChainCandidates(ctx, chain.ID)
	checked := clock.now.Add(-10 * time.Second)
	// Make the second candidate clearly faster; without a reader the fallback
	// score-based selection picks it as slot 1.
	latSlow, latFast := int64(300), int64(20)
	if err := store.SetChainCandidateHealth(ctx, chain.ID, cands[0].PathKey, domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &latSlow, EWMAms: 300, SampleCount: 5, SuccessCount: 5, CheckedAt: &checked,
	}); err != nil {
		t.Fatal(err)
	}
	if err := store.SetChainCandidateHealth(ctx, chain.ID, cands[1].PathKey, domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &latFast, EWMAms: 20, SampleCount: 5, SuccessCount: 5, CheckedAt: &checked,
	}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	fastTag := domain.ChainCandidateTerminalTag(chain.ID, cands[1].Slot, len(cands[1].Hops))
	if calls := prober.snapshotCalls(); len(calls) != 2 || calls[0].Tag != fastTag {
		t.Fatalf("fallback probes = %+v, want best candidate %s first", calls, fastTag)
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

func (s *orderStore) SetChainCandidateHealthBatch(ctx context.Context, chainID int64, landing domain.NodeKey, health map[string]domain.ChainCandidateHealth) error {
	s.rec.add(fmt.Sprintf("write:%d", chainID))
	return s.memStore.SetChainCandidateHealthBatch(ctx, chainID, landing, health)
}

type orderEngine struct {
	*fakeEngine
	rec *orderRecorder
}

func (e *orderEngine) UpdatePathHealth(index domain.PathHealthIndex) {}

func (e *orderEngine) EvaluateNodeChainSelection(chainID int64) (NodeChainSelectionTransition, bool) {
	e.rec.add(fmt.Sprintf("eval:%d", chainID))
	return NodeChainSelectionTransition{}, false
}

func TestProbeNodeChainTierEvaluatesImmediately(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	base.settings.ProbeConcurrency = 1
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	ids := nodeChainIDsSameSlot(t, interval, tick, 2)
	ch1 := createNodeProbeChainWithID(t, base, clock, ids[0], "order-1", 1, 2, 2)
	ch2 := createNodeProbeChainWithID(t, base, clock, ids[1], "order-2", 1, 2, 2)
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for i := range base.chains {
		base.chains[i].Managed = true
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
	advanceFixedClockToNodeChainDue(clock, ch1.ID, interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	items := rec.snapshot()
	if len(items) != 4 {
		t.Fatalf("order events = %v, want 4 (write/eval per chain)", items)
	}
	if items[0] != fmt.Sprintf("write:%d", ch1.ID) || items[1] != fmt.Sprintf("eval:%d", ch1.ID) ||
		items[2] != fmt.Sprintf("write:%d", ch2.ID) || items[3] != fmt.Sprintf("eval:%d", ch2.ID) {
		t.Fatalf("order events = %v, want per-chain write then immediate eval", items)
	}
	if engine.setPolicy != 0 || engine.applyCalls != 0 {
		t.Fatalf("probe triggered SetPolicy=%d Apply=%d, want 0", engine.setPolicy, engine.applyCalls)
	}
}

func TestProbeNodeChainEventOnlyOnRealSwitch(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	engine := &selectingFakeEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, nil, engine)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	cands, _ := store.ListChainCandidates(ctx, chain.ID)
	prober := newNodeFakeProber()
	a.Probes.prober = prober
	// First probe: engine reports no transition -> no event.
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	if events := nodeChainSwitchEvents(store); len(events) != 0 {
		t.Fatalf("events without transition = %d, want 0", len(events))
	}
	// Second probe after the reuse window: engine reports one real transition.
	clock.now = clock.now.Add(6 * time.Second)
	engine.mu.Lock()
	engine.queue = append(engine.queue, NodeChainSelectionTransition{
		ChainID:        chain.ID,
		LandingNodeKey: "nk_l",
		OldPathKey:     cands[0].PathKey,
		NewPathKey:     cands[1].PathKey,
		OldHops:        cands[0].Hops,
		NewHops:        cands[1].Hops,
		OldSlot:        cands[0].Slot,
		NewSlot:        cands[1].Slot,
		OldState:       "healthy",
		NewState:       "healthy",
		Reason:         "faster",
		ToleranceMS:    50,
	})
	engine.mu.Unlock()
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	events := nodeChainSwitchEvents(store)
	if len(events) != 1 {
		t.Fatalf("events = %d, want 1 real switch", len(events))
	}
	if events[0].Data["chain_id"] != chain.ID || events[0].Data["landing_node_key"] != "nk_l" {
		t.Fatalf("switch event data = %#v", events[0].Data)
	}
	if engine.setPolicy != 0 || engine.applyCalls != 0 {
		t.Fatalf("probe triggered SetPolicy=%d Apply=%d, want 0", engine.setPolicy, engine.applyCalls)
	}
}

func TestProbeNodeChainSkippedCandidatesKeepHealth(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 4)
	cands, _ := store.ListChainCandidates(ctx, chain.ID)
	checked := clock.now.Add(-10 * time.Second)
	for _, c := range cands {
		if err := store.SetChainCandidateHealth(ctx, chain.ID, c.PathKey, domain.ChainCandidateHealth{
			State: domain.HealthHealthy, SampleCount: 1, SuccessCount: 1, EWMAms: 100,
			LatencyMS: int64Ptr(100), CheckedAt: &checked,
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls = %d, want 2 (budget)", got)
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	probedTags := map[string]bool{}
	for _, c := range prober.snapshotCalls() {
		probedTags[c.Tag] = true
	}
	for _, c := range cands {
		h := idx[c.PathKey]
		tag := domain.ChainCandidateTerminalTag(chain.ID, c.Slot, len(c.Hops))
		if probedTags[tag] {
			if h.SampleCount != 2 {
				t.Fatalf("probed candidate %s samples = %d, want 2", c.PathKey, h.SampleCount)
			}
		} else if h.SampleCount != 1 || h.State != domain.HealthHealthy {
			t.Fatalf("budget-skipped candidate %s health = %+v, want preserved", c.PathKey, h)
		}
	}
	if listed, _ := store.ListChainCandidates(ctx, chain.ID); len(listed) != len(cands) {
		t.Fatalf("candidate set changed: %d -> %d", len(cands), len(listed))
	}
}
