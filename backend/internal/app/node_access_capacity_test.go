package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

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
		st.health[key] = domain.Health{LatencyMS: &ms, CheckedAt: &at}
		rt.view.Outbounds[key] = true
		rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &ms, CheckedAt: &at}
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	return st, rt, a, clock
}

func TestNodeAccessDefaultCapIsWhatTheBudgetHolds(t *testing.T) {
	// Each landing keeps one active path with at most (MaxHops - 1) relay hops,
	// so it reserves exactly (MaxHops - 1) relay outbound slots.
	const cost = domain.NodeAccessMaxHops - 1
	if got, want := NodeAccessMaxLandings, NodeAccessOutboundBudget/cost; got != want {
		t.Fatalf("NodeAccessMaxLandings = %d, want budget/cost = %d/%d = %d", got, NodeAccessOutboundBudget, cost, want)
	}
	if NodeAccessMaxLandings*cost > NodeAccessOutboundBudget {
		t.Fatalf("default cap %d x cost %d exceeds budget %d", NodeAccessMaxLandings, cost, NodeAccessOutboundBudget)
	}
}

func TestRelayPublicationPriorityAndIsolation(t *testing.T) {
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}, demand: []LandingDemand{{Key: "used"}}}
	checked := time.Now()
	c := CatalogService{clock: &fixedClock{now: checked}, nodeAccess: &NodeAccessService{maxLandings: 3}, engine: engine}
	snap := domain.PolicySnapshot{
		Entries:  []domain.Entry{{ID: 1, Enabled: true}},
		Accounts: []domain.Account{{EntryID: 1, Enabled: true, Target: &domain.AccountTarget{NodeKey: "pinned"}}},
	}
	for _, key := range []domain.NodeKey{"direct", "a", "used", "pinned", "winner"} {
		paths := measuredTestPaths(key, "relay")
		if key == "winner" {
			paths[0].LatencyMS, paths[1].LatencyMS = int64Ptr(200), int64Ptr(40)
			paths[0].CheckedAt, paths[1].CheckedAt = &checked, &checked
		}
		if key == "direct" {
			paths = paths[:1]
		}
		snap.NodeAccessLandings = append(snap.NodeAccessLandings, domain.NodeAccessLanding{LandingNodeKey: key, Paths: paths})
	}
	stored := snap.NodeAccessLandings[1].Paths
	limited := c.limitRelayOutbounds(snap)
	// pinned and demanded landings stay; the rest are taken in key order, so
	// "winner" is the over-cap landing (no latency race / primary flag).
	if len(limited) != 1 || !limited["winner"] || c.relayCapped("a") {
		t.Fatalf("unexpected limits or read-only build changed publication: %v", limited)
	}
	if len(stored) != 2 || stored[1].RelayNodeKey != "relay" || len(snap.NodeAccessLandings[1].Paths) != 2 {
		t.Fatal("capping must affect only the over-cap published landing, not other policy path slices")
	}
	if got := snap.NodeAccessLandings[4].Paths; len(got) != 1 || got[0].RelayNodeKey != "" || got[0].Tag != domain.PathTerminalTag([]domain.NodeKey{"winner"}) {
		t.Fatalf("over-cap landing paths = %+v, want direct-only fallback", got)
	}
}

func TestNodeAccessMaxLandingsMatchesOutboundBudget(t *testing.T) {
	// 1 active path per landing x (NodeAccessMaxHops (3) - 1) = 2 reserved slots per landing.
	if NodeAccessMaxLandings != 2048 {
		t.Fatalf("NodeAccessMaxLandings = %d, want 2048", NodeAccessMaxLandings)
	}
	if NodeAccessOutboundBudget != 4096 {
		t.Fatalf("NodeAccessOutboundBudget = %d, want 4096", NodeAccessOutboundBudget)
	}
}

func TestNodeAccessAllLandingsManagedWithoutRotation(t *testing.T) {
	ctx := context.Background()
	const landings = 300
	_, _, a, clock := capacityDiscoveryFixture(t, landings, 2)

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(first.Created) != landings || first.Managed != landings {
		t.Fatalf("first pass created=%d managed=%d, want %d/%d", len(first.Created), first.Managed, landings, landings)
	}
	for round := 2; round <= 8; round++ {
		clock.now = clock.now.Add(16 * time.Minute)
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if len(res.Created) != 0 || len(res.Removed) != 0 {
			t.Fatalf("round %d created=%d removed=%d, want a stable set", round, len(res.Created), len(res.Removed))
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
