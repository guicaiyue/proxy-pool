package app

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestProbeNodeAccessForTierSlowRefreshPublishesOnce verifies that one tier
// round refreshing several expired landings' path sets publishes the policy to
// the runtime only once, instead of once per changed landing.
func TestProbeNodeAccessForTierSlowRefreshPublishesOnce(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	base.settings.ProbeConcurrency = 2
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	tier := domain.NodeTierNormal
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	keys := nodeLandingKeysSameSlot(t, interval, tick, 6)
	landings := make([]domain.NodeAccessLanding, 0, len(keys))
	for _, key := range keys {
		landings = append(landings, createNodeProbeLanding(t, base, clock, key))
		base.quality[key] = domain.NodeQualityState{NodeKey: key, Tier: tier}
	}
	for _, l := range landings {
		if err := base.setPathsUpdatedAt(ctx, l.LandingNodeKey, clock.now.Add(-2*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	// A new transit node makes every expired landing's path set change.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	// Give nk_d a low prior latency so it enters the top 3 relays and changes
	// every landing's path tag set.
	base.health["nk_d"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(10)}
	engine := &fakeEngine{}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: base, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	// Keep one policy publish per Catalog.Refresh (publishCurrentPolicy only)
	// and stop Catalog.Refresh from re-stamping all landings through the catalog
	// fingerprint path, so the assertion measures slow-refresh publishes alone.
	a.Catalog.engineSvc = nil
	a.Catalog.nodeCatalogFP = nodeCatalogFingerprint(base.configs)

	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	before := engine.setPolicy
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	delta := engine.setPolicy - before
	t.Logf("policy publish count (SetPolicy delta): got %d, want 1", delta)
	for _, l := range landings {
		cands, err := base.ListNodeAccessPaths(ctx, l.LandingNodeKey)
		if err != nil || len(cands) != 4 {
			t.Fatalf("landing %s paths after slow refresh = %d, %v, want 4", l.LandingNodeKey, len(cands), err)
		}
		for _, c := range cands {
			if c.Tag != "n:"+string(l.LandingNodeKey) && c.Hops[0] != "nk_d" && c.Hops[0] != "nk_a" && c.Hops[0] != "nk_b" {
				t.Fatalf("landing %s path %s hops = %v, want nk_d first relay", l.LandingNodeKey, c.Tag, c.Hops)
			}
		}
	}
	if delta != 1 {
		t.Fatalf("policy publish count (SetPolicy delta) = %d, want 1", delta)
	}
}

type slowRefreshIdleStore struct {
	Store
	reads   atomic.Int64
	writes  atomic.Int64
	configs atomic.Int64
	health  atomic.Int64
}

func (s *slowRefreshIdleStore) GetNodeAccessLanding(ctx context.Context, landing domain.NodeKey) (domain.NodeAccessLanding, error) {
	s.reads.Add(1)
	return s.Store.GetNodeAccessLanding(ctx, landing)
}

func (s *slowRefreshIdleStore) ListNodeAccessPaths(ctx context.Context, landing domain.NodeKey) ([]domain.NodeAccessPath, error) {
	s.reads.Add(1)
	return s.Store.ListNodeAccessPaths(ctx, landing)
}

func (s *slowRefreshIdleStore) ReplaceNodeAccessPaths(ctx context.Context, landing domain.NodeKey, rev string, cands []domain.NodeAccessPath, at *time.Time) (bool, error) {
	s.writes.Add(1)
	return s.Store.ReplaceNodeAccessPaths(ctx, landing, rev, cands, at)
}

func (s *slowRefreshIdleStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.configs.Add(1)
	return s.Store.ListNodeConfigs(ctx)
}

func (s *slowRefreshIdleStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.health.Add(1)
	return s.Store.GetHealthIndex(ctx)
}

// TestRefreshExpiredNodeAccessPathsIdleReadsNothing verifies the batch
// slow-refresh pre-step performs no store reads, writes or policy publishes
// when no landing has expired paths (or when paths are expired only on other
// tiers / in-flight landings).
func TestRefreshExpiredNodeAccessPathsIdleReadsNothing(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	tier := domain.NodeTierNormal
	interval := domain.NodeAccessTierInterval(tier)
	tick := domain.NodeAccessTierTick(tier)
	keys := nodeLandingKeysSameSlot(t, interval, tick, 2)
	for _, key := range keys {
		createNodeProbeLanding(t, base, clock, key)
		base.quality[key] = domain.NodeQualityState{NodeKey: key, Tier: tier}
	}
	// Paths were just refreshed at clock.now: not expired.

	counting := &slowRefreshIdleStore{Store: base}
	engine := &fakeEngine{}
	a, err := New(Deps{Clock: clock, Store: counting, Prober: newNodeFakeProber(), Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	light, err := a.Probes.loadNodeChainProbeLight(ctx)
	if err != nil {
		t.Fatal(err)
	}
	snap, err := a.Probes.loadNodeChainProbeSnapshotFrom(ctx, light)
	if err != nil {
		t.Fatal(err)
	}
	counting.reads.Store(0)
	counting.writes.Store(0)
	counting.configs.Store(0)
	counting.health.Store(0)
	beforeSetPolicy := engine.setPolicy

	a.Probes.refreshExpiredNodeAccessPaths(ctx, light, snap, tier, &nodeChainProbeRoundStats{})

	if counting.reads.Load() != 0 || counting.writes.Load() != 0 ||
		counting.configs.Load() != 0 || counting.health.Load() != 0 {
		t.Fatalf("idle batch slow refresh did store work: reads=%d writes=%d configs=%d health=%d",
			counting.reads.Load(), counting.writes.Load(), counting.configs.Load(), counting.health.Load())
	}
	if engine.setPolicy != beforeSetPolicy {
		t.Fatalf("idle batch slow refresh published policy: setPolicy %d -> %d", beforeSetPolicy, engine.setPolicy)
	}
}
