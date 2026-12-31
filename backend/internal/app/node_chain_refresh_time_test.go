package app

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// advanceFixedClockToNodeAccessDueAtOrAfter advances the fixed clock in ticks
// until the landing's deterministic probe slot matches and the clock is at or
// after the given instant.
func advanceFixedClockToNodeAccessDueAtOrAfter(clock *fixedClock, landing domain.NodeKey, interval, tick time.Duration, at time.Time) {
	for i := 0; i < 5000; i++ {
		clock.now = clock.now.Add(tick)
		if !clock.now.Before(at) && domain.NodeAccessProbeSlotMatches(landing, interval, tick, clock.now) {
			return
		}
	}
	panic("no node access due slot found")
}

// TestNodeAccessSlowRefreshCadenceUsesLastRefreshTime drives three T2 rounds
// about five minutes apart with a stable path set. Only the first round
// refreshes paths because the successful refresh moves paths_updated_at to the
// clock time; the next two rounds are still expired-free and keep probing.
// Reaching the next slow period refreshes once more.
func TestNodeAccessSlowRefreshCadenceUsesLastRefreshTime(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeAccessTestLanding(t, base, "nk_l", clock.now)
	if err := base.setPathsUpdatedAt(ctx, landing.LandingNodeKey, clock.now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	tier := domain.NodeTierNormal
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: tier}
	store := &nodeChainWriteFaultStore{memStore: base}
	p := newNodeFakeProber()
	a, err := New(Deps{Store: store, Clock: clock, Prober: p})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	slow := nodeChainSlowRefreshInterval(base.settings)
	if slow != 50*time.Minute {
		t.Fatalf("slow refresh interval = %v, want 50m", slow)
	}

	// T2 rounds are ~5 minutes apart; three rounds stay well inside the 50m
	// slow period and share one stable path set.
	var firstStamp time.Time
	for round := 1; round <= 3; round++ {
		advanceFixedClockToNodeAccessDueAtOrAfter(clock, landing.LandingNodeKey, interval, tick, clock.now.Add(interval))
		if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
			t.Fatalf("round %d: %v", round, err)
		}
		if store.replaceCalls != 1 {
			t.Fatalf("round %d cumulative path replacements = %d, want 1", round, store.replaceCalls)
		}
		stored, err := base.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
		if err != nil {
			t.Fatal(err)
		}
		if round == 1 {
			firstStamp = clock.now
			if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(firstStamp) {
				t.Fatalf("round 1 refresh timestamp = %v, want %v", stored.PathsUpdatedAt, firstStamp)
			}
		} else if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(firstStamp) {
			t.Fatalf("round %d moved the refresh timestamp without refreshing: %v, want %v", round, stored.PathsUpdatedAt, firstStamp)
		}
		if got, want := p.callCount(), 2*round; got != want {
			t.Fatalf("round %d probe calls = %d, want %d (probing continues on unchanged rounds)", round, got, want)
		}
	}

	// Next slow period: the refresh is due once more and replaces once.
	advanceFixedClockToNodeAccessDueAtOrAfter(clock, landing.LandingNodeKey, interval, tick, firstStamp.Add(slow))
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("next-slow-period round: %v", err)
	}
	if store.replaceCalls != 2 {
		t.Fatalf("cumulative path replacements after next slow period = %d, want 2", store.replaceCalls)
	}
	stored, err := base.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(clock.now) {
		t.Fatalf("next-slow-period refresh timestamp = %v, want %v", stored.PathsUpdatedAt, clock.now)
	}
	if got := p.callCount(); got != 8 {
		t.Fatalf("probe calls after next slow period = %d, want 8", got)
	}
	if paths, err := base.ListNodeAccessPaths(ctx, landing.LandingNodeKey); err != nil || len(paths) != 4 {
		t.Fatalf("paths after next slow period = %+v, %v", paths, err)
	}
}

// TestNodeAccessSlowRefreshFailureRetriesOnNextDueRound injects a path write
// failure during a due slow refresh. The failure must roll back (old paths and
// refresh time kept, no catalog refresh) and leave the refresh time expired,
// so the very next due round retries successfully even though the clock only
// advanced by one T2 interval.
func TestNodeAccessSlowRefreshFailureRetriesOnNextDueRound(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeAccessTestLanding(t, base, "nk_l", clock.now)
	tier := domain.NodeTierNormal
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: tier}
	store := &nodeChainWriteFaultStore{memStore: base}
	p := newNodeFakeProber()
	a, err := New(Deps{Store: store, Clock: clock, Prober: p, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Record the node catalog fingerprint for the current 4-node catalog so the
	// successful retry probes the slow-refresh retry itself.
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatalf("prime catalog: %v", err)
	}
	store.replaceCalls = 0
	store.refreshTimes = nil
	oldStamp := clock.now.Add(-2 * time.Hour)
	if err := base.setPathsUpdatedAt(ctx, landing.LandingNodeKey, oldStamp); err != nil {
		t.Fatal(err)
	}
	// A new transit node makes a successful refresh add its path tag.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	// A low prior latency puts nk_d into the top 3 relays so the active tag set
	// changes (count stays at the managed limit of 4).
	base.health["nk_d"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(10)}
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)

	// The due slow refresh fails: the round still probes, but paths and the
	// refresh time stay as they were.
	advanceFixedClockToNodeAccessDueAtOrAfter(clock, landing.LandingNodeKey, interval, tick, time.Time{})
	store.replaceErr = errors.New("path write failed")
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("failing slow refresh round: %v", err)
	}
	if store.replaceCalls != 1 {
		t.Fatalf("replace attempts during failed round = %d, want 1", store.replaceCalls)
	}
	if len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(clock.now) {
		t.Fatalf("failed round refresh times = %v, want one attempt stamped %v", store.refreshTimes, clock.now)
	}
	stored, err := base.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(oldStamp) {
		t.Fatalf("refresh time after failed slow refresh = %v, want %v", stored.PathsUpdatedAt, oldStamp)
	}
	if paths, err := base.ListNodeAccessPaths(ctx, landing.LandingNodeKey); err != nil || len(paths) != 4 {
		t.Fatalf("paths after failed slow refresh = %d, %v, want 4 (rolled back)", len(paths), err)
	}
	if got := p.callCount(); got != 2 {
		t.Fatalf("probe calls after failed slow refresh = %d, want 2", got)
	}

	// The next due round still sees an expired refresh time and retries
	// immediately. Its changed set triggers the catalog refresh, which
	// regenerates the now-stable set once more.
	store.replaceErr = nil
	advanceFixedClockToNodeAccessDueAtOrAfter(clock, landing.LandingNodeKey, interval, tick, clock.now.Add(interval))
	store.replaceCalls = 0
	store.refreshTimes = nil
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("retry round: %v", err)
	}
	if store.replaceCalls != 2 {
		t.Fatalf("replace attempts during retry round = %d, want 2 (slow refresh + catalog refresh)", store.replaceCalls)
	}
	paths, err := base.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(paths) != 4 {
		t.Fatalf("paths after retry = %d, %v, want 4", len(paths), err)
	}
	hasD := false
	for _, c := range paths {
		if c.Tag == "p:nk_d/nk_l" {
			hasD = true
		}
	}
	if !hasD {
		t.Fatalf("paths after retry = %+v, want the new nk_d relay tag", paths)
	}
	stored, err = base.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(clock.now) {
		t.Fatalf("refresh time after retry = %v, want %v", stored.PathsUpdatedAt, clock.now)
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

// TestNodeAccessRefreshTimestampDoesNotRebuildEngine advances only a landing's
// paths_updated_at (via the manual path replacement with an unchanged path
// set), then republishes policy through Catalog.Refresh and through the
// independent EngineService.Reconcile. The timestamp participates in the policy
// revision (so the published snapshot and /snapshot revision change), but the
// engine spec hash does not: no extra Apply and no engine.rebuilt event may
// happen.
func TestNodeAccessRefreshTimestampDoesNotRebuildEngine(t *testing.T) {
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
	created, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, clk.now,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{testPath(l.LandingNodeKey, "nk_a", l.LandingNodeKey)}
		})
	if err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths: %v", err)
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
	if before.NodeAccessLandings[0].PathsUpdatedAt == nil || !before.NodeAccessLandings[0].PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("initial policy refresh time = %v, want %v", before.NodeAccessLandings[0].PathsUpdatedAt, clk.now)
	}

	// Only the refresh time moves: the active tag set is unchanged and a new
	// clock time is stamped (the slow-refresh path).
	clk.now = clk.now.Add(5 * time.Minute)
	paths, err := store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	if _, err := store.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, &clk.now); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths: %v", err)
	}
	stamped, err := store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if stamped.PathsUpdatedAt == nil || !stamped.PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("landing refresh time = %v, want %v", stamped.PathsUpdatedAt, clk.now)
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
	if len(engine.lastPolicy.NodeAccessLandings) != 1 || engine.lastPolicy.NodeAccessLandings[0].PathsUpdatedAt == nil ||
		!engine.lastPolicy.NodeAccessLandings[0].PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("published landing refresh time = %+v, want %v", engine.lastPolicy.NodeAccessLandings, clk.now)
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
	if len(view.NodeAccessLandings) != 1 || view.NodeAccessLandings[0].PathsUpdatedAt == nil ||
		!view.NodeAccessLandings[0].PathsUpdatedAt.Equal(clk.now) {
		t.Fatalf("snapshot landing refresh time = %+v, want %v", view.NodeAccessLandings, clk.now)
	}
}
