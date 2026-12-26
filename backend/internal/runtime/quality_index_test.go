package runtime

import (
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// qualityGatePolicy is a one-entry policy whose entry only accepts T1 nodes,
// plus the health every node needs to be usable.
func qualityGatePolicy() domain.PolicySnapshot {
	limit := domain.SystemCategoryHighQualityMS
	return domain.PolicySnapshot{
		Entries: []domain.Entry{{
			ID: 1, Enabled: true, Mode: domain.EntryModeRandom, Strategy: domain.StrategyLeastConn,
			Filter: domain.Filter{
				MaxLatencyMS: &limit,
				QualityTiers: []domain.NodeTier{domain.NodeTierHigh},
			},
		}},
		Nodes: []domain.NodeRoute{{Key: "nk_t1"}, {Key: "nk_t2"}},
	}
}

// TestQualityIndexPublishIsCopyIsolated pins the publish/read isolation of the
// quality index: SetQuality copies its input and Quality hands out a copy, so a
// caller that keeps mutating the map it published (or the one it read) can
// never change what routing decides.
func TestQualityIndexPublishIsCopyIsolated(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	applyBase(t, m, "nk_t1", "nk_t2")

	fast := int64(100)
	checkedAt := time.Now()
	m.SetHealth(domain.HealthIndex{
		"nk_t1": {State: domain.HealthHealthy, LatencyMS: &fast, CheckedAt: &checkedAt},
		"nk_t2": {State: domain.HealthHealthy, LatencyMS: &fast, CheckedAt: &checkedAt},
	})
	m.SetPolicy(qualityGatePolicy())

	published := domain.QualityIndex{"nk_t1": domain.NodeTierHigh, "nk_t2": domain.NodeTierNormal}
	m.SetQuality(published)
	// The caller mutates the map it handed over: routing must not follow.
	published["nk_t1"] = domain.NodeTierBad
	published["nk_t2"] = domain.NodeTierHigh
	for i := 0; i < 6; i++ {
		decision, err := m.Decide(1, "")
		if err != nil {
			t.Fatalf("decide %d: %v", i, err)
		}
		if decision.Node != "nk_t1" {
			t.Fatalf("decide %d picked %q after the caller mutated its map, want nk_t1", i, decision.Node)
		}
	}

	// Quality() hands out a copy: mutating it must not reach routing either.
	read := m.Quality()
	read["nk_t1"] = domain.NodeTierNormal
	read["nk_t2"] = domain.NodeTierHigh
	if got := m.Quality().Tier("nk_t1"); got != domain.NodeTierHigh {
		t.Fatalf("published tier changed through a Quality() copy: Tier(nk_t1) = %v", got)
	}
	if got := m.Quality().Tier("nk_t2"); got != domain.NodeTierNormal {
		t.Fatalf("published tier changed through a Quality() copy: Tier(nk_t2) = %v", got)
	}
	for i := 0; i < 6; i++ {
		decision, err := m.Decide(1, "")
		if err != nil {
			t.Fatalf("decide %d: %v", i, err)
		}
		if decision.Node != "nk_t1" {
			t.Fatalf("decide %d picked %q after a reader mutated its copy, want nk_t1", i, decision.Node)
		}
	}
}

// TestSetQualityDoesNotRebuildEngine pins the separation of quality from the
// engine generation: publishing a new tier index must not build, apply or
// otherwise touch the box, and must not change the engine hash.
func TestSetQualityDoesNotRebuildEngine(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	applyBase(t, m, "nk_t1", "nk_t2")
	if got := b.buildCount(); got != 1 {
		t.Fatalf("builds after apply = %d, want 1", got)
	}
	before := m.Status()
	if before.Hash == "" {
		t.Fatal("engine hash is empty after apply")
	}

	for i := 0; i < 5; i++ {
		m.SetQuality(domain.QualityIndex{"nk_t1": domain.NodeTierHigh, "nk_t2": domain.NodeTierNormal})
		m.SetQuality(domain.QualityIndex{"nk_t1": domain.NodeTierBad})
		m.SetQuality(domain.QualityIndex{})
		m.SetQuality(nil)
	}
	if got := b.buildCount(); got != 1 {
		t.Fatalf("SetQuality rebuilt the engine: builds = %d, want 1", got)
	}
	after := m.Status()
	if after.Hash != before.Hash || after.Generation != before.Generation {
		t.Fatalf("engine status changed by SetQuality: before=%+v after=%+v", before, after)
	}
	if got := m.Quality().Tier("nk_t1"); got != 0 {
		t.Fatalf("tier after publishing an empty index = %v, want 0 (cleared)", got)
	}
}

// TestRoutingViewExposesPublishedState pins the read capability the candidate
// view uses: it reports the routes, health, quality and outbounds the runtime
// published, hands out copies for the indexes, and says when no policy has been
// published yet so the caller can fall back to the store.
func TestRoutingViewExposesPublishedState(t *testing.T) {
	b := newFakeBuilder()
	m := newTestManager(t, b, Options{})
	if view := m.RoutingView(); view.Loaded {
		t.Fatal("RoutingView reports a loaded policy before SetPolicy")
	}

	applyBase(t, m, "nk_a", "nk_b")
	m.SetHealth(domain.HealthIndex{"nk_a": {State: domain.HealthHealthy}})
	m.SetQuality(domain.QualityIndex{"nk_a": domain.NodeTierHigh})
	m.SetPolicy(basePolicy())

	view := m.RoutingView()
	if !view.Loaded {
		t.Fatal("RoutingView reports no policy after SetPolicy")
	}
	if len(view.Nodes) != 3 {
		t.Fatalf("view routes = %+v, want the three published routes", view.Nodes)
	}
	if got := view.Health["nk_a"].State; got != domain.HealthHealthy {
		t.Fatalf("view health = %q, want healthy", got)
	}
	if got := view.Quality.Tier("nk_a"); got != domain.NodeTierHigh {
		t.Fatalf("view quality tier = %v, want T1", got)
	}
	if !view.Outbounds["nk_a"] || !view.Outbounds["nk_b"] {
		t.Fatalf("view outbounds = %v, want the applied nodes", view.Outbounds)
	}
	if view.Outbounds["nk_c"] {
		t.Fatalf("view outbounds = %v, want nk_c without an outbound", view.Outbounds)
	}

	// The caller owns the copies: mutating them never reaches the runtime.
	view.Health["nk_a"] = domain.Health{State: domain.HealthDown}
	view.Quality["nk_a"] = domain.NodeTierBad
	view.Outbounds["nk_c"] = true
	fresh := m.RoutingView()
	if fresh.Health["nk_a"].State != domain.HealthHealthy {
		t.Fatalf("published health changed through the view copy: %+v", fresh.Health["nk_a"])
	}
	if got := fresh.Quality.Tier("nk_a"); got != domain.NodeTierHigh {
		t.Fatalf("published tier changed through the view copy: %v", got)
	}
	if fresh.Outbounds["nk_c"] {
		t.Fatalf("outbound map is shared with the runtime: %v", fresh.Outbounds)
	}
}
