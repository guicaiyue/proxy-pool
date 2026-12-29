package app

import (
	"context"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type nodeFakeProber struct {
	mu       sync.Mutex
	outcomes map[string]ProbeOutcome
	errs     map[string]error
	calls    []ProbeTarget
	lastOpts ProbeOptions
}

func newNodeFakeProber() *nodeFakeProber {
	return &nodeFakeProber{
		outcomes: map[string]ProbeOutcome{},
		errs:     map[string]error{},
	}
}

func (p *nodeFakeProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, target)
	p.lastOpts = opts
	if err := p.errs[target.Tag]; err != nil {
		return ProbeOutcome{}, err
	}
	if out, ok := p.outcomes[target.Tag]; ok {
		out.Target = target
		return out, nil
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 100}, nil
}

func (p *nodeFakeProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

func (p *nodeFakeProber) snapshotCalls() []ProbeTarget {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]ProbeTarget(nil), p.calls...)
}

// testNodeAccessMaxLandings is the managed-chain cap the rotation regression
// fixtures run under. Production keeps one chain per landing up to what the
// outbound budget holds (NodeAccessMaxLandings); these fixtures seed 65-300
// landings, so they lower the cap to keep exercising capacity pressure,
// rotation, donors and pre-delete revalidation.
const testNodeAccessMaxLandings = 64

func newNodeProbeApp(t *testing.T, store *memStore, prober Prober, engine EngineRuntime) (*App, *fixedClock) {
	t.Helper()
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	if engine == nil {
		engine = &fakeEngine{}
	}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	// These fixtures drive probes and the injected clock synchronously and
	// mutate the fixture store between steps; keep background discovery from
	// racing those assertions. Tests that exercise a real wake call
	// resumeNodeAccessWake explicitly.
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	return a, clock
}

// pauseNodeAccessWake stops background discovery wakes for tests that mutate
// a manual fixture store/clock between synchronous probe iterations.
func pauseNodeAccessWake(a *App) {
	a.NodeAccess.wakeMu.Lock()
	a.NodeAccess.wakeDisabled = true
	a.NodeAccess.wakeMu.Unlock()
}

func resumeNodeAccessWake(a *App) {
	a.NodeAccess.wakeMu.Lock()
	a.NodeAccess.wakeDisabled = false
	a.NodeAccess.wakeMu.Unlock()
}

// nodeChainTestRefreshAt is a fixture refresh time ahead of the fixed clocks in
// probe tests (2026-12-19 02:00 UTC), so the slow-refresh timer is not due
// unless a test seeds candidates_updated_at explicitly.
var nodeChainTestRefreshAt = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

func nodeProbeTestChain(t *testing.T, store *memStore, minHops, maxHops, limit int) domain.Chain {
	t.Helper()
	ctx := context.Background()
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name:           "node-probe",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		MinHops:        minHops,
		MaxHops:        maxHops,
		CandidateLimit: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	changed, err := replaceNodeChainCandidates(ctx, store, chain, nodeChainTestRefreshAt)
	if err != nil || !changed {
		t.Fatalf("replace candidates changed=%v err=%v", changed, err)
	}
	return chain
}

// advanceFixedClockToNodeChainDue advances the fixed clock (in tick steps)
// until the chain's deterministic slot matches and at least interval has
// elapsed since the given last probe start (zero time means never probed).
func advanceFixedClockToNodeChainDue(clock *fixedClock, chainID int64, interval, tick time.Duration, since time.Time) {
	slots := int(interval / tick)
	if slots < 1 {
		slots = 1
	}
	for i := 0; i < 2*slots+4; i++ {
		clock.now = clock.now.Add(tick)
		if !clock.now.Before(since.Add(interval)) && domain.NodeChainProbeSlotMatches(chainID, interval, tick, clock.now) {
			return
		}
	}
	panic("no node chain due slot found")
}

func TestProbeNodeChainUpdatesCandidateHealthAndSamples(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.settings.ProbeLatencyURLs = []string{"https://global1.example/204", "https://global2.example/204"}
	store.settings.ProbeLatencyURL = "https://global1.example/204"
	store.settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	store.settings.ProbeIPURL = "https://ip1.example/json"
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	oldTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := store.setChainCandidatesUpdatedAt(ctx, chain.ID, oldTime); err != nil {
		t.Fatal(err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 2 {
		t.Fatalf("candidates = %+v, %v", cands, err)
	}
	latencies := map[string]int64{}
	for i, c := range cands {
		tag := domain.ChainCandidateTerminalTag(chain.ID, c.Slot, len(c.Hops))
		lat := int64(100 + i*20)
		latencies[tag] = lat
		prober.outcomes[tag] = ProbeOutcome{OK: true, LatencyMS: lat}
	}

	for round := 0; round < 5; round++ {
		if round > 0 {
			clock.now = clock.now.Add(6 * time.Second)
		}
		health, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
		if err != nil {
			t.Fatalf("ProbeChain round %d: %v", round, err)
		}
		if health.State != domain.HealthHealthy {
			t.Fatalf("aggregate health = %+v", health)
		}
	}
	if got := prober.callCount(); got != 2*5 {
		t.Fatalf("probe calls = %d, want %d", got, 2*5)
	}
	calls := prober.snapshotCalls()
	for _, target := range calls {
		if target.Kind != ProbeTargetChainCandidate || target.ChainID != chain.ID || target.Tag == "" {
			t.Fatalf("unexpected probe target = %+v", target)
		}
	}
	if prober.lastOpts.IPURLs != nil {
		t.Fatalf("candidate probe IPURLs = %#v, want nil", prober.lastOpts.IPURLs)
	}
	if !reflect.DeepEqual(prober.lastOpts.LatencyURLs, []string{"https://global1.example/204"}) {
		t.Fatalf("candidate probe LatencyURLs = %#v, want only the first global target", prober.lastOpts.LatencyURLs)
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cands {
		h := idx[c.PathKey]
		if h.SuccessCount != 5 || h.SampleCount != 5 || len(h.RecentSamples) != 5 {
			t.Fatalf("candidate %s health = %+v", c.PathKey, h)
		}
		if h.State != domain.HealthHealthy {
			t.Fatalf("candidate %s state = %q", c.PathKey, h.State)
		}
		wantLat := latencies[domain.ChainCandidateTerminalTag(chain.ID, c.Slot, len(c.Hops))]
		if h.P95ms != float64(wantLat) {
			t.Fatalf("candidate %s p95 = %v, want %d", c.PathKey, h.P95ms, wantLat)
		}
	}
	// Probing never regenerates or removes candidates and never bumps
	// candidates_updated_at.
	after, _ := store.ListChainCandidates(ctx, chain.ID)
	if len(after) != 2 {
		t.Fatalf("candidates after probe = %d, want 2", len(after))
	}
	stored, _ := store.GetChain(ctx, chain.ID)
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(oldTime) {
		t.Fatalf("probe changed candidates_updated_at: %v", stored.CandidatesUpdatedAt)
	}
}

func TestProbeNodeChainFailureKeepsCandidateAndRecordsSample(t *testing.T) {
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
	// Fail the first candidate (direct path) on every round.
	failing := domain.ChainCandidateTerminalTag(chain.ID, cands[0].Slot, len(cands[0].Hops))
	prober.outcomes[failing] = ProbeOutcome{OK: false, Error: "timeout"}

	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	listed, _ := store.ListChainCandidates(ctx, chain.ID)
	if len(listed) != 2 {
		t.Fatalf("candidate removed after one failure: %d", len(listed))
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	h := idx[cands[0].PathKey]
	if h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 || h.FailureCount != 1 || h.SampleCount != 1 {
		t.Fatalf("health after one failure = %+v", h)
	}
	if len(h.RecentSamples) != 1 || h.RecentSamples[0].OK {
		t.Fatalf("failure sample not recorded: %+v", h.RecentSamples)
	}

	// Three consecutive failures mark the candidate down but keep the row.
	// The failure cooldown is min(30m, staleAfter/2) = 7.5m here, so advance
	// past it before each retry (the candidate is then probed as challenger).
	for i := 0; i < 2; i++ {
		clock.now = clock.now.Add(451 * time.Second)
		if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
			t.Fatal(err)
		}
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	h = idx[cands[0].PathKey]
	if h.State != domain.HealthDown || h.ConsecutiveFailures != 3 {
		t.Fatalf("health after three failures = %+v", h)
	}
	if listed, _ := store.ListChainCandidates(ctx, chain.ID); len(listed) != 2 {
		t.Fatalf("candidate removed after down: %d", len(listed))
	}
	// The other candidate keeps succeeding.
	if other := idx[cands[1].PathKey]; other.SuccessCount != 3 || other.State != domain.HealthHealthy {
		t.Fatalf("other candidate health = %+v", other)
	}
}

func TestProbeNodeChainLandingUnavailableSkipsRound(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, _ := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 4)

	// Landing down: skip whole round without candidate writes, return
	// target_unavailable for the manual probe path.
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	_, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
	code, _ := CodeOf(err)
	if code != CodeTargetUnavailable {
		t.Fatalf("landing down code = %q err=%v, want target_unavailable", code, err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("probed candidates with landing down: %d calls", prober.callCount())
	}
	if idx, _ := store.GetChainCandidateHealth(ctx, chain.ID); len(idx) != 0 {
		t.Fatalf("candidate health written with landing down: %+v", idx)
	}

	// Landing disabled: same skip.
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.configs[0].Disabled = true
	_, err = a.Probes.ProbeNodeChain(ctx, chain.ID)
	if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("landing disabled code = %q err=%v", code, err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("probed candidates with landing disabled: %d calls", prober.callCount())
	}

	// Landing config missing: same skip.
	store.configs = store.configs[1:]
	_, err = a.Probes.ProbeNodeChain(ctx, chain.ID)
	if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("landing missing code = %q err=%v", code, err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("probed candidates with landing missing: %d calls", prober.callCount())
	}
}

func TestProbeNodeChainBudgetTwoNeverSuspect(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeConfig{Key: "nk_l", Protocol: "vless", Server: "l.example", Port: 443, Country: "US", SourceIDs: []int64{1}}
	configs := []domain.NodeConfig{landing}
	for _, k := range []string{"nk_a", "nk_b", "nk_c", "nk_d"} {
		configs = append(configs, domain.NodeConfig{Key: domain.NodeKey(k), Protocol: "vless", Server: k + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}})
	}
	store.configs = configs
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, _ := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 8)
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 5 {
		t.Fatalf("candidates = %d, %v, want 5", len(cands), err)
	}
	for _, c := range cands {
		tag := domain.ChainCandidateTerminalTag(chain.ID, c.Slot, len(c.Hops))
		prober.outcomes[tag] = ProbeOutcome{OK: false, Error: "timeout"}
	}
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	// With the per-round budget of 2 the single-chain suspect threshold (5
	// samples) is unreachable; the two probed failures are recorded normally.
	if prober.callCount() != 2 {
		t.Fatalf("probe calls = %d, want 2 (budget 2)", prober.callCount())
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	if len(idx) != 2 {
		t.Fatalf("probed candidate health entries = %d, want 2: %+v", len(idx), idx)
	}
	for pathKey, h := range idx {
		if h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 || h.SampleCount != 1 {
			t.Fatalf("candidate %s health = %+v, want one recorded failure", pathKey, h)
		}
	}
	if listed, _ := store.ListChainCandidates(ctx, chain.ID); len(listed) != 5 {
		t.Fatalf("probe round changed candidate list: %d", len(listed))
	}
}

func TestProbeNodeChainInfraErrorsSkipSamples(t *testing.T) {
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
	tagInfra := domain.ChainCandidateTerminalTag(chain.ID, cands[0].Slot, len(cands[0].Hops))
	tagOK := domain.ChainCandidateTerminalTag(chain.ID, cands[1].Slot, len(cands[1].Hops))
	prober.outcomes[tagInfra] = ProbeOutcome{
		OK:    false,
		Error: "Get latency: runtime: target unavailable: target_unavailable: outbound not available",
	}
	prober.outcomes[tagOK] = ProbeOutcome{OK: true, LatencyMS: 120}
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	if _, exists := idx[cands[0].PathKey]; exists {
		t.Fatalf("infra failure recorded as sample: %+v", idx[cands[0].PathKey])
	}
	h := idx[cands[1].PathKey]
	if h.SuccessCount != 1 || h.SampleCount != 1 || len(h.RecentSamples) != 1 || !h.RecentSamples[0].OK {
		t.Fatalf("healthy candidate health = %+v", h)
	}

	// A Prober-level error is also infrastructure and records no failure.
	// Advance past the 5s reuse window so the second probe really runs.
	clock.now = clock.now.Add(6 * time.Second)
	prober.outcomes[tagOK] = ProbeOutcome{OK: true, LatencyMS: 120}
	prober.errs[tagOK] = context.DeadlineExceeded
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ = store.GetChainCandidateHealth(ctx, chain.ID)
	if idx[cands[1].PathKey].SampleCount != 1 || idx[cands[1].PathKey].SuccessCount != 1 {
		t.Fatalf("prober error changed samples: %+v", idx[cands[1].PathKey])
	}
}

func TestProbeNodeChainMarksStaleCandidates(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.settings.ProbeIntervalS = 300
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	cands, _ := store.ListChainCandidates(ctx, chain.ID)
	tagStale := domain.ChainCandidateTerminalTag(chain.ID, cands[0].Slot, len(cands[0].Hops))
	tagOK := domain.ChainCandidateTerminalTag(chain.ID, cands[1].Slot, len(cands[1].Hops))
	oldChecked := clock.now.Add(-1000 * time.Second)
	lat := int64(90)
	if err := store.SetChainCandidateHealth(ctx, chain.ID, cands[0].PathKey, domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 90, SampleCount: 1, SuccessCount: 1, CheckedAt: &oldChecked,
	}); err != nil {
		t.Fatal(err)
	}
	prober.outcomes[tagStale] = ProbeOutcome{OK: false, Error: "runtime: target unavailable: outbound not available", At: clock.now}
	prober.outcomes[tagOK] = ProbeOutcome{OK: true, LatencyMS: 100, At: clock.now}
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatal(err)
	}
	idx, _ := store.GetChainCandidateHealth(ctx, chain.ID)
	stale := idx[cands[0].PathKey]
	if !stale.Stale || stale.CheckedAt == nil || !stale.CheckedAt.Equal(oldChecked) || stale.SampleCount != 1 {
		t.Fatalf("unprobed stale candidate = %+v", stale)
	}
	ok := idx[cands[1].PathKey]
	if ok.Stale || ok.SampleCount != 1 || !ok.RecentSamples[0].OK {
		t.Fatalf("probed candidate = %+v", ok)
	}
}

func TestProbeNodeChainsForTierFiltersReferencesAndTiers(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 1, 2, 2)
	if err := store.setChainCandidatesUpdatedAt(ctx, chain.ID, clock.now); err != nil {
		t.Fatal(err)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	t2Interval, t2Tick := domain.NodeChainTierInterval(domain.NodeTierNormal), domain.NodeChainTierTick(domain.NodeTierNormal)
	t1Interval, t1Tick := domain.NodeChainTierInterval(domain.NodeTierHigh), domain.NodeChainTierTick(domain.NodeTierHigh)

	// Unreferenced node chains are not probed by the tier job, even when due.
	advanceFixedClockToNodeChainDue(clock, chain.ID, t2Interval, t2Tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("tier probe unreferenced: %v", err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("unreferenced chain probed: %d calls", prober.callCount())
	}

	// Reference the chain implicitly: only managed node-access chains are
	// referenced now that entries no longer point at chains.
	for i := range store.chains {
		if store.chains[i].ID == chain.ID {
			store.chains[i].Managed = true
		}
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierHigh); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T1 job probed T2 landing: %d calls", prober.callCount())
	}
	// T3 job never probes.
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierBad); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T3 job probed chains: %d calls", prober.callCount())
	}
	// Matching tier probes the due chain's budget of active candidates (the
	// chain was never probed, so it is still due at the current slot time).
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("T2 job calls = %d, want 2", prober.callCount())
	}

	// A T3 landing chain is skipped even by the T1/T2 jobs after it recovers
	// to another tier it matches again.
	prober.calls = nil
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierBad}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierHigh); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T3 landing probed by tier job: %d calls", prober.callCount())
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierHigh}
	advanceFixedClockToNodeChainDue(clock, chain.ID, t1Interval, t1Tick, clock.now)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierHigh); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("T1 job calls = %d, want 2", prober.callCount())
	}

	// Unknown quality state defaults to T2.
	prober.calls = nil
	delete(store.quality, "nk_l")
	advanceFixedClockToNodeChainDue(clock, chain.ID, t2Interval, t2Tick, clock.now)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("unknown-tier job calls = %d, want 2", prober.callCount())
	}
}

func TestProbeNodeChainsForTierSlowRefresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	chain := nodeProbeTestChain(t, store, 2, 2, 8)
	for i := range store.chains {
		if store.chains[i].ID == chain.ID {
			store.chains[i].Managed = true
		}
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	old := clock.now.Add(-2 * time.Hour)
	if err := store.setChainCandidatesUpdatedAt(ctx, chain.ID, old); err != nil {
		t.Fatal(err)
	}
	// Add a transit node so the slow refresh adds a new candidate path.
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	advanceFixedClockToNodeChainDue(clock, chain.ID, domain.NodeChainTierInterval(domain.NodeTierNormal), domain.NodeChainTierTick(domain.NodeTierNormal), time.Time{})

	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 4 {
		t.Fatalf("candidates after slow refresh = %d, want 4", len(cands))
	}
	if prober.callCount() != 2 {
		t.Fatalf("probe calls after slow refresh = %d, want 2 (budget 2)", prober.callCount())
	}
	stored, _ := store.GetChain(ctx, chain.ID)
	if stored.CandidatesUpdatedAt == nil || stored.CandidatesUpdatedAt.Equal(old) {
		t.Fatalf("slow refresh did not update candidates_updated_at: %v", stored.CandidatesUpdatedAt)
	}
}

type selectingFakeEngine struct {
	*fakeEngine
	mu    sync.Mutex
	queue []NodeChainSelectionTransition
	calls int
}

func (e *selectingFakeEngine) EvaluateNodeChainSelection(chainID int64) (NodeChainSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	for i, tr := range e.queue {
		if tr.ChainID != chainID {
			continue
		}
		e.queue = append(e.queue[:i], e.queue[i+1:]...)
		return tr, true
	}
	return NodeChainSelectionTransition{}, false
}

func (e *selectingFakeEngine) evaluateCalls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func TestCatalogPublishesNodeChainSwitchEventBridge(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	engine := &selectingFakeEngine{fakeEngine: &fakeEngine{}}
	a, _ := newNodeProbeApp(t, store, nil, engine)
	chain := nodeProbeTestChain(t, store, 1, 2, 4)

	oldPath := domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_a", "nk_l"})
	newPath := domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_l"})
	engine.queue = append(engine.queue, NodeChainSelectionTransition{
		ChainID:        chain.ID,
		LandingNodeKey: "nk_l",
		OldPathKey:     oldPath,
		NewPathKey:     newPath,
		OldHops:        []domain.NodeKey{"nk_a", "nk_l"},
		NewHops:        []domain.NodeKey{"nk_l"},
		OldSlot:        0,
		NewSlot:        1,
		OldState:       "unknown",
		NewState:       "healthy",
		Reason:         "faster",
		ToleranceMS:    75,
	})
	if err := a.Catalog.PushPathHealth(ctx); err != nil {
		t.Fatal(err)
	}
	events := nodeChainSwitchEvents(store)
	if len(events) != 1 {
		t.Fatalf("chain.node_switched events = %d, want 1", len(events))
	}
	data := events[0].Data
	if data["chain_id"] != chain.ID || data["landing_node_key"] != "nk_l" {
		t.Fatalf("event identity = %#v", data)
	}
	if data["old_path_key"] != oldPath || data["new_path_key"] != newPath {
		t.Fatalf("event path keys = %#v", data)
	}
	if data["old_slot"] != 0 || data["new_slot"] != 1 {
		t.Fatalf("event slots = %#v", data)
	}
	if data["old_state"] != "unknown" || data["new_state"] != "healthy" {
		t.Fatalf("event states = %#v", data)
	}
	if data["reason"] != "faster" || data["tolerance_ms"] != 75 {
		t.Fatalf("event reason/tolerance = %#v", data)
	}
	oldHops, _ := data["old_hops"].([]string)
	newHops, _ := data["new_hops"].([]string)
	if len(oldHops) != 2 || oldHops[0] != "nk_a" || oldHops[1] != "nk_l" || len(newHops) != 1 || newHops[0] != "nk_l" {
		t.Fatalf("event hops = %#v %#v", data["old_hops"], data["new_hops"])
	}
	oldPrefix, _ := data["old_prefix"].([]string)
	newPrefix, _ := data["new_prefix"].([]string)
	if len(oldPrefix) != 1 || oldPrefix[0] != "nk_a" || len(newPrefix) != 0 {
		t.Fatalf("event prefixes = %#v %#v", data["old_prefix"], data["new_prefix"])
	}

	// No transition returned => no event.
	if err := a.Catalog.PushPathHealth(ctx); err != nil {
		t.Fatal(err)
	}
	if got := nodeChainSwitchEvents(store); len(got) != 1 {
		t.Fatalf("events without transition = %d, want 1", len(got))
	}
	if engine.evaluateCalls() < 2 {
		t.Fatalf("evaluator calls = %d, want >=2", engine.evaluateCalls())
	}

	// Refresh evaluates after reconcile and publishes a real transition.
	engine.queue = append(engine.queue, NodeChainSelectionTransition{
		ChainID:        chain.ID,
		LandingNodeKey: "nk_l",
		OldPathKey:     newPath,
		NewPathKey:     oldPath,
		OldHops:        []domain.NodeKey{"nk_l"},
		NewHops:        []domain.NodeKey{"nk_a", "nk_l"},
		OldSlot:        1,
		NewSlot:        0,
		OldState:       "healthy",
		NewState:       "healthy",
		Reason:         "faster",
		ToleranceMS:    50,
	})
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if got := nodeChainSwitchEvents(store); len(got) != 2 {
		t.Fatalf("events after Refresh = %d, want 2", len(got))
	}
}

func nodeChainSwitchEvents(store *memStore) []domain.Event {
	store.mu.Lock()
	defer store.mu.Unlock()
	out := make([]domain.Event, 0)
	for _, e := range store.events {
		if e.Type == domain.EventChainNodeSwitched {
			out = append(out, e)
		}
	}
	return out
}
