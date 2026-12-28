package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// advanceFixedClockToNodeChainDueAtOrAfter advances the fixed clock in ticks
// until the chain's deterministic slot matches and the clock is at or after the
// given instant.
func advanceFixedClockToNodeChainDueAtOrAfter(clock *fixedClock, chainID int64, interval, tick time.Duration, at time.Time) {
	for i := 0; i < 5000; i++ {
		clock.now = clock.now.Add(tick)
		if !clock.now.Before(at) && domain.NodeChainProbeSlotMatches(chainID, interval, tick, clock.now) {
			return
		}
	}
	panic("no node chain due slot found")
}

// TestNodeChainSlowRefreshCadenceUsesLastRefreshTime drives three T2 rounds
// about five minutes apart with a stable candidate set. Only the first round
// refreshes candidates because the successful refresh moves
// candidates_updated_at to the clock time; the next two rounds are still
// expired-free and keep probing. Reaching the next slow period refreshes once
// more.
func TestNodeChainSlowRefreshCadenceUsesLastRefreshTime(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, base, clock, "cadence", 2, 2, 8)
	if err := base.setChainCandidatesUpdatedAt(ctx, chain.ID, clock.now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	tier := domain.NodeTierNormal
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: tier}
	for i := range base.chains {
		base.chains[i].Managed = true
	}
	store := &nodeChainWriteFaultStore{memStore: base}
	p := newNodeFakeProber()
	a, err := New(Deps{Store: store, Clock: clock, Prober: p})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	interval := domain.NodeChainTierInterval(tier)
	tick := domain.NodeChainTierTick(tier)
	slow := nodeChainSlowRefreshInterval(base.settings)
	if slow != 50*time.Minute {
		t.Fatalf("slow refresh interval = %v, want 50m", slow)
	}

	// T2 rounds are ~5 minutes apart; three rounds stay well inside the 50m
	// slow period and share one stable candidate set.
	var firstStamp time.Time
	for round := 1; round <= 3; round++ {
		advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, clock.now)
		if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if store.replaceCalls != 1 {
			t.Fatalf("round %d cumulative candidate replacements = %d, want 1", round, store.replaceCalls)
		}
		stored, err := base.GetChain(ctx, chain.ID)
		if err != nil {
			t.Fatal(err)
		}
		if round == 1 {
			firstStamp = clock.now
			if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(firstStamp) {
				t.Fatalf("round 1 refresh timestamp = %v, want %v", stored.CandidatesUpdatedAt, firstStamp)
			}
		} else if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(firstStamp) {
			t.Fatalf("round %d moved the refresh timestamp without refreshing: %v, want %v", round, stored.CandidatesUpdatedAt, firstStamp)
		}
		if got, want := p.callCount(), 2*round; got != want {
			t.Fatalf("round %d probe calls = %d, want %d (probing continues on unchanged rounds)", round, got, want)
		}
	}

	// Next slow period: the refresh is due once more and replaces once.
	advanceFixedClockToNodeChainDueAtOrAfter(clock, chain.ID, interval, tick, firstStamp.Add(slow))
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("next-slow-period round: %v", err)
	}
	if store.replaceCalls != 2 {
		t.Fatalf("cumulative candidate replacements after next slow period = %d, want 2", store.replaceCalls)
	}
	stored, err := base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(clock.now) {
		t.Fatalf("next-slow-period refresh timestamp = %v, want %v", stored.CandidatesUpdatedAt, clock.now)
	}
	if got := p.callCount(); got != 8 {
		t.Fatalf("probe calls after next slow period = %d, want 8", got)
	}
	if cands, err := base.ListChainCandidates(ctx, chain.ID); err != nil || len(cands) != 3 {
		t.Fatalf("candidates after next slow period = %+v, %v", cands, err)
	}
}

// TestNodeChainSlowRefreshFailureRetriesOnNextDueRound injects a candidate
// write failure during a due slow refresh. The failure must roll back (old
// candidates and refresh time kept, no catalog refresh) and leave the refresh
// time expired, so the very next due round retries successfully even though
// the clock only advanced by one T2 interval.
func TestNodeChainSlowRefreshFailureRetriesOnNextDueRound(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, base, clock, "retry", 2, 2, 8)
	tier := domain.NodeTierNormal
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: tier}
	for i := range base.chains {
		base.chains[i].Managed = true
	}
	store := &nodeChainWriteFaultStore{memStore: base}
	p := newNodeFakeProber()
	a, err := New(Deps{Store: store, Clock: clock, Prober: p, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Record the node catalog fingerprint for the current 3-node catalog so the
	// successful retry probes the slow-refresh retry itself.
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("prime catalog: %v", err)
	}
	store.replaceCalls = 0
	store.refreshTimes = nil
	oldStamp := clock.now.Add(-2 * time.Hour)
	if err := base.setChainCandidatesUpdatedAt(ctx, chain.ID, oldStamp); err != nil {
		t.Fatal(err)
	}
	// A new transit node makes a successful refresh add a fourth candidate.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	interval := domain.NodeChainTierInterval(tier)
	tick := domain.NodeChainTierTick(tier)

	// The due slow refresh fails: the round still probes, but candidates and
	// the refresh time stay as they were.
	advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, time.Time{})
	store.replaceErr = errors.New("candidate write failed")
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("failing slow refresh round: %v", err)
	}
	if store.replaceCalls != 1 {
		t.Fatalf("replace attempts during failed round = %d, want 1", store.replaceCalls)
	}
	if len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(clock.now) {
		t.Fatalf("failed round refresh times = %v, want one attempt stamped %v", store.refreshTimes, clock.now)
	}
	stored, err := base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(oldStamp) {
		t.Fatalf("refresh time after failed slow refresh = %v, want %v", stored.CandidatesUpdatedAt, oldStamp)
	}
	if cands, err := base.ListChainCandidates(ctx, chain.ID); err != nil || len(cands) != 3 {
		t.Fatalf("candidates after failed slow refresh = %d, %v, want 3 (rolled back)", len(cands), err)
	}
	if got := p.callCount(); got != 2 {
		t.Fatalf("probe calls after failed slow refresh = %d, want 2", got)
	}

	// The next due round still sees an expired refresh time and retries
	// immediately. Its changed set triggers the catalog refresh, which
	// regenerates the now-stable set once more.
	store.replaceErr = nil
	advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, clock.now)
	store.replaceCalls = 0
	store.refreshTimes = nil
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("retry round: %v", err)
	}
	if store.replaceCalls != 2 {
		t.Fatalf("replace attempts during retry round = %d, want 2 (slow refresh + catalog refresh)", store.replaceCalls)
	}
	cands, err := base.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 4 {
		t.Fatalf("candidates after retry = %d, %v, want 4", len(cands), err)
	}
	stored, err = base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(clock.now) {
		t.Fatalf("refresh time after retry = %v, want %v", stored.CandidatesUpdatedAt, clock.now)
	}
	if got := p.callCount(); got != 4 {
		t.Fatalf("probe calls after retry = %d, want 4", got)
	}
}

// countBusEvents returns how many captured events have the given type.
func countBusEvents(bus *captureBus, eventType string) int {
	n := 0
	for _, evt := range bus.snapshot() {
		if evt.Type == eventType {
			n++
		}
	}
	return n
}

// TestNodeChainRefreshTimestampDoesNotRebuildEngine advances only a node
// chain's candidates_updated_at (via the manual refresh with an unchanged
// candidate set), then republishes policy through Catalog.Refresh and through
// the independent EngineService.Reconcile. The timestamp participates in the
// policy revision (so the published snapshot and /snapshot revision change),
// but the engine spec hash does not: no extra Apply and no engine.rebuilt event
// may happen.
func TestNodeChainRefreshTimestampDoesNotRebuildEngine(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clk := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	engine := &fakeEngine{}
	bus := &captureBus{}
	a, err := New(Deps{Store: store, Clock: clk, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	landing := domain.NodeKey("nk_l")
	created, err := store.CreateChainWithCandidates(ctx, domain.Chain{
		Name: "node-access:nk_l", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
		MinHops: 1, MaxHops: 2, CandidateLimit: 8, Managed: true,
	}, clk.now, func(c domain.Chain) []domain.ChainCandidate {
		hops := []domain.NodeKey{"nk_a", landing}
		return []domain.ChainCandidate{{
			ChainID: c.ID, Slot: 0, Hops: hops,
			PathKey: domain.NodeChainPathKey(c.ID, landing, hops), Active: true,
		}}
	})
	if err != nil {
		t.Fatalf("CreateChainWithCandidates: %v", err)
	}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("Apply calls after create = %d, want 1", engine.applyCalls)
	}
	rebuiltAfterCreate := countBusEvents(bus, domain.EventEngineRebuilt)
	if rebuiltAfterCreate != 1 {
		t.Fatalf("engine.rebuilt events after create = %d, want 1", rebuiltAfterCreate)
	}
	before, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if before.Chains[0].CandidatesUpdatedAt == nil || !before.Chains[0].CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("initial policy refresh time = %v, want %v", before.Chains[0].CandidatesUpdatedAt, clk.now)
	}

	// Only the refresh time moves: the active path_key set is unchanged and a
	// new clock time is stamped (the slow-refresh path).
	clk.now = clk.now.Add(5 * time.Minute)
	cands, err := store.ListChainCandidates(ctx, created.ID)
	if err != nil {
		t.Fatalf("ListChainCandidates: %v", err)
	}
	if err := store.ReplaceNodeChainCandidates(ctx, created.ID, created.Revision, cands, &clk.now); err != nil {
		t.Fatalf("ReplaceNodeChainCandidates: %v", err)
	}
	stamped, err := store.GetChain(ctx, created.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stamped.CandidatesUpdatedAt == nil || !stamped.CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("chain refresh time = %v, want %v", stamped.CandidatesUpdatedAt, clk.now)
	}
	after, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if after.Revision == before.Revision {
		t.Fatalf("timestamp-only refresh left policy revision unchanged: %q", after.Revision)
	}

	// Publishing the newer snapshot must not rebuild the engine.
	setPolicyBefore := engine.setPolicy
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("Catalog.Refresh: %v", err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("Apply calls after timestamp-only refresh = %d, want 1 (no rebuild)", engine.applyCalls)
	}
	if got := countBusEvents(bus, domain.EventEngineRebuilt); got != rebuiltAfterCreate {
		t.Fatalf("engine.rebuilt events after timestamp-only refresh = %d, want %d", got, rebuiltAfterCreate)
	}
	if engine.setPolicy <= setPolicyBefore {
		t.Fatal("timestamp-only Catalog.Refresh did not republish the policy snapshot")
	}
	if engine.lastPolicy.Revision != after.Revision {
		t.Fatalf("published policy revision = %q, want %q", engine.lastPolicy.Revision, after.Revision)
	}
	if len(engine.lastPolicy.Chains) != 1 || engine.lastPolicy.Chains[0].CandidatesUpdatedAt == nil ||
		!engine.lastPolicy.Chains[0].CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("published chain refresh time = %+v, want %v", engine.lastPolicy.Chains, clk.now)
	}

	// The independent reconcile path reaches the same no-op decision.
	if _, err := a.EngineService.Reconcile(ctx); err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if engine.applyCalls != 1 {
		t.Fatalf("Apply calls after independent Reconcile = %d, want 1 (no rebuild)", engine.applyCalls)
	}
	if got := countBusEvents(bus, domain.EventEngineRebuilt); got != rebuiltAfterCreate {
		t.Fatalf("engine.rebuilt events after independent Reconcile = %d, want %d", got, rebuiltAfterCreate)
	}

	// /snapshot reports the same revision and the new refresh time.
	view, err := a.Catalog.Snapshot(ctx)
	if err != nil {
		t.Fatalf("Snapshot: %v", err)
	}
	if view.Revision != after.Revision {
		t.Fatalf("snapshot revision = %q, want %q", view.Revision, after.Revision)
	}
	if len(view.Chains) != 1 || view.Chains[0].CandidatesUpdatedAt == nil || !view.Chains[0].CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("snapshot chain refresh time = %+v, want %v", view.Chains, clk.now)
	}
}
