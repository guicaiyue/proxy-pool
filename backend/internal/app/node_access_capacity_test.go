package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// capacityDiscoveryFixture is mixedPriorityDiscoveryFixture on the production
// cap: every landing is a slow JP node that the one 100ms port needs explored.
// maxLandings 0 keeps NodeAccessMaxLandings.
func capacityDiscoveryFixture(t *testing.T, count, maxLandings int) (*memStore, *nodeAccessRoutingEngine, *App, *fixedClock) {
	t.Helper()
	st := newMemStore()
	st.entries = []domain.Entry{{ID: 1, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}}}
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: st, Prober: newNodeFakeProber(), Engine: rt, NodeAccessMaxLandings: maxLandings})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	rt.view = RoutingView{Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{}, Effective: map[domain.NodeKey]domain.EffectivePathObservation{}}
	for i := 0; i < count; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%04d", i))
		st.configs = append(st.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}})
		ms := int64(300)
		at := clock.now
		st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: &at}
		rt.view.Outbounds[key] = true
		rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &ms, CheckedAt: &at}
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	return st, rt, a, clock
}

// refreshCapacityFixture keeps the direct baseline and every transit sample
// fresh, as the periodic probes do. No transit path meets the port limit, which
// is the production shape: exploration finished and found nothing faster.
func refreshCapacityFixture(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, now time.Time) {
	t.Helper()
	for key, h := range st.health {
		h.CheckedAt = &now
		st.health[key] = h
		path := rt.view.Effective[key]
		path.CheckedAt = &now
		rt.view.Effective[key] = path
	}
	setDiscoveryTransitSamples(t, st, rt, now, nil, nil)
}

// TestNodeAccessDefaultCapIsWhatTheBudgetHolds pins the relationship that
// makes the count cap redundant below the outbound budget: the default cap is
// exactly the number of managed landings the budget can reserve, so the two
// limits are reached together and neither starves the other.
func TestNodeAccessDefaultCapIsWhatTheBudgetHolds(t *testing.T) {
	cost := nodeAccessOutboundCost()
	if cost <= 0 {
		t.Fatalf("managed landing cost = %d", cost)
	}
	if got, want := NodeAccessMaxLandings, NodeAccessOutboundBudget/cost; got != want {
		t.Fatalf("NodeAccessMaxLandings = %d, want budget/cost = %d/%d = %d", got, NodeAccessOutboundBudget, cost, want)
	}
	if NodeAccessMaxLandings*cost > NodeAccessOutboundBudget {
		t.Fatalf("default cap %d x cost %d exceeds budget %d", NodeAccessMaxLandings, cost, NodeAccessOutboundBudget)
	}
}

// TestNodeAccessMaxLandingsIs1024 pins the managed landing cap derived from the
// fixed NodeAccessCandidateLimit x (NodeAccessMaxHops - 1) = 4 reserved
// outbounds per managed landing (1024 x 4 = 4096 budget).
func TestNodeAccessMaxLandingsIs1024(t *testing.T) {
	if NodeAccessMaxLandings != 1024 {
		t.Fatalf("NodeAccessMaxLandings = %d, want 1024", NodeAccessMaxLandings)
	}
	if NodeAccessOutboundBudget != 4096 {
		t.Fatalf("NodeAccessOutboundBudget = %d, want 4096", NodeAccessOutboundBudget)
	}
	cost := nodeAccessOutboundCost()
	if cost != 4 {
		t.Fatalf("managed cost helper = %d, want 4", cost)
	}
	if cost != domain.NodeAccessOutboundCost() {
		t.Fatalf("managed cost helper = %d, want domain.NodeAccessOutboundCost %d", cost, domain.NodeAccessOutboundCost())
	}
	if NodeAccessMaxLandings*cost > NodeAccessOutboundBudget {
		t.Fatalf("NodeAccessMaxLandings %d x cost %d exceeds budget %d", NodeAccessMaxLandings, cost, NodeAccessOutboundBudget)
	}
}

// TestNodeAccessAllLandingsManagedWithoutRotation is the production case that
// motivated raising the cap: 300 explorable landings, all needed by a port
// whose latency limit no path meets. With the default cap every landing gets
// its own landing row in the first pass, nothing waits for an exploration slot,
// and later passes neither create nor remove a row after the dwell expired.
func TestNodeAccessAllLandingsManagedWithoutRotation(t *testing.T) {
	ctx := context.Background()
	const landings = 300
	st, rt, a, clock := capacityDiscoveryFixture(t, landings, 0)

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Created) != landings || first.Managed != landings {
		t.Fatalf("first pass created=%d managed=%d, want %d/%d", len(first.Created), first.Managed, landings, landings)
	}
	if len(first.Capped) != 0 || len(first.OverBudget) != 0 || first.Queued != 0 {
		t.Fatalf("first pass capped=%d over_budget=%d queued=%d, want none waiting", len(first.Capped), len(first.OverBudget), first.Queued)
	}

	// Well past the measurement dwell and the no-benefit backoff: a pool that
	// fits keeps every landing, pass after pass.
	for round := 2; round <= 8; round++ {
		clock.now = clock.now.Add(16 * time.Minute)
		refreshCapacityFixture(t, st, rt, clock.now)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 || len(res.Removed) != 0 {
			t.Fatalf("round %d created=%d removed=%d, want a stable set", round, len(res.Created), len(res.Removed))
		}
		if res.Managed != landings || len(res.Capped) != 0 || len(res.OverBudget) != 0 || res.Queued != 0 {
			t.Fatalf("round %d managed=%d capped=%d over_budget=%d queued=%d", round, res.Managed, len(res.Capped), len(res.OverBudget), res.Queued)
		}
		if res.Refreshed {
			t.Fatalf("round %d published a catalog refresh although nothing changed", round)
		}
	}

	// No landing reports a capacity wait in its detail view.
	for _, key := range []domain.NodeKey{"nk_0000", "nk_0150", "nk_0299"} {
		view, err := a.NodeAccess.View(ctx, key)
		if err != nil {
			t.Fatal(err)
		}
		if !view.Managed || view.WaitingReason == NodeAccessWaitCapacity || view.ReasonCode == NodeAccessReasonCapExceeded {
			t.Fatalf("%s view managed=%v reason=%q waiting=%q", key, view.Managed, view.ReasonCode, view.WaitingReason)
		}
	}
}

// TestNodeAccessPoolLargerThanBudgetStillRotates keeps the bound honest above
// the cap: with more landings than the cap holds, the cap and the budget are
// both respected, the rest are reported as waiting, and rotation still reaches
// them. The cap is injected low so the unit test stays fast while exercising
// the same rotation path as the production cap.
func TestNodeAccessPoolLargerThanBudgetStillRotates(t *testing.T) {
	ctx := context.Background()
	const cap = 64
	landings := cap + 40
	st, rt, a, clock := capacityDiscoveryFixture(t, landings, cap)
	// No port: every landing is background exploration and may be reclaimed
	// after its dwell, which is what lets the overflow take a turn.
	st.entries = nil
	seen := map[domain.NodeKey]bool{}
	for round := 1; round <= 3; round++ {
		refreshCapacityFixture(t, st, rt, clock.now)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if res.Managed != cap {
			t.Fatalf("round %d managed=%d, want cap %d", round, res.Managed, cap)
		}
		used := 0
		for _, l := range st.landings {
			if l.LandingNodeKey != "" {
				used += nodeAccessOutboundCost()
			}
		}
		if used > NodeAccessOutboundBudget {
			t.Fatalf("round %d reserved %d outbounds, budget %d", round, used, NodeAccessOutboundBudget)
		}
		if round == 1 && len(res.Capped)+len(res.OverBudget) != landings-cap {
			t.Fatalf("round 1 waiting capped=%d over_budget=%d, want %d", len(res.Capped), len(res.OverBudget), landings-cap)
		}
		for _, key := range res.Created {
			seen[key] = true
		}
		clock.now = clock.now.Add(16 * time.Minute)
	}
	if len(seen) != landings {
		t.Fatalf("rotation covered %d/%d landings in three rounds", len(seen), landings)
	}
}
