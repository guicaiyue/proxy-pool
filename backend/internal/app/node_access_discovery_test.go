package app

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessExplorePriorityClasses pins the planner priority order:
// pinned > recent traffic > port-matched needing exploration > unmatched
// needing exploration > port-ready > background. All six landings are
// eligible in one pass, so Created order exposes the planner ordering.
func TestNodeAccessExplorePriorityClasses(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = []domain.NodeConfig{
		{Key: "nk_pin", Name: "pin", Protocol: "vless", Server: "pin.example", Port: 443, Country: "CA", SourceIDs: []int64{1}, Tags: []string{"pinned"}},
		{Key: "nk_traffic", Name: "traffic", Protocol: "vless", Server: "traffic.example", Port: 443, Country: "DE", SourceIDs: []int64{1}},
		{Key: "nk_port_need", Name: "port-need", Protocol: "vless", Server: "pn.example", Port: 443, Country: "JP", SourceIDs: []int64{1}},
		{Key: "nk_need", Name: "need", Protocol: "vless", Server: "need.example", Port: 443, Country: "US", SourceIDs: []int64{1}},
		{Key: "nk_port_ready", Name: "port-ready", Protocol: "vless", Server: "pr.example", Port: 443, Country: "JP", SourceIDs: []int64{1}},
		{Key: "nk_bg", Name: "background", Protocol: "vless", Server: "bg.example", Port: 443, Country: "US", SourceIDs: []int64{1}},
	}
	store.entries = []domain.Entry{
		{ID: 1, Name: "pinned", Enabled: true, Filter: domain.Filter{Tags: []string{"pinned"}}},
		{ID: 2, Name: "jp-limit", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
	}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_pin"}},
	}
	health := func(ms int64) domain.Health {
		return domain.Health{State: domain.HealthHealthy, LatencyMS: &ms}
	}
	store.health = domain.HealthIndex{
		"nk_pin":        health(50),
		"nk_traffic":    health(50),
		"nk_port_need":  health(300), // JP + over the 100ms limit
		"nk_need":       {State: domain.HealthDown},
		"nk_port_ready": health(50), // JP + within the limit
		"nk_bg":         health(50),
	}
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), engine)
	engine.demand = []LandingDemand{{Key: "nk_traffic", LastUsed: clock.now.Add(-time.Minute)}}

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	wantOrder := []domain.NodeKey{"nk_pin", "nk_traffic", "nk_port_need", "nk_need", "nk_port_ready", "nk_bg"}
	if len(res.Created) != len(wantOrder) {
		t.Fatalf("created = %v, want %v", res.Created, wantOrder)
	}
	for i, want := range wantOrder {
		if res.Created[i] != want {
			t.Fatalf("created order = %v, want %v", res.Created, wantOrder)
		}
	}
	if res.Eligible != 6 || res.Managed != 6 || res.Pinned != 1 || res.Demanded != 2 {
		t.Fatalf("result = %+v, want 6 eligible/managed, 1 pinned, 2 demanded", res)
	}
}

// TestNodeAccessCapRotationKeepsPinnedBinding: with more eligible landings
// than the cap, rotation replaces background chains after dwell but never
// squeezes the pinned account's managed chain; the next batch of traffic
// landings enters while the oldest background chains leave.
func TestNodeAccessCapRotationKeepsPinnedBinding(t *testing.T) {
	ctx := context.Background()
	const total = 66
	store := newMemStore()
	for i := 0; i < total; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		store.configs = append(store.configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
			Port: 443, Country: "JP", SourceIDs: []int64{1},
		})
		lat := int64(100)
		store.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
	}
	store.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true}}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_000"}},
	}
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), engine)

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}
	if first.Managed != testNodeAccessMaxLandings || len(first.Created) != testNodeAccessMaxLandings {
		t.Fatalf("first reconcile = %+v, want %d managed", first, testNodeAccessMaxLandings)
	}
	if first.Created[0] != "nk_000" {
		t.Fatalf("first created = %s, want pinned nk_000", first.Created[0])
	}
	if !nodeAccessKeySetEqual(first.Capped, "nk_064", "nk_065") {
		t.Fatalf("first capped = %v, want nk_064 and nk_065", first.Capped)
	}
	if _, err := store.GetNodeAccessLanding(ctx, "nk_000"); err != nil {
		t.Fatalf("pinned landing nk_000 has no managed row after first pass: %v", err)
	}

	// Dwell expires, and recent traffic arrives for landings 060..065: 064/065
	// are new traffic, and the pinned landing must stay in its slot.
	clock.now = clock.now.Add(20 * time.Minute)
	for i := 60; i < total; i++ {
		engine.demand = append(engine.demand, LandingDemand{
			Key:      domain.NodeKey(fmt.Sprintf("nk_%03d", i)),
			LastUsed: clock.now.Add(time.Duration(i) * time.Second),
		})
	}
	second, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if second.Eligible != total || second.Managed != testNodeAccessMaxLandings {
		t.Fatalf("second reconcile = %+v, want eligible=%d managed=%d", second, total, testNodeAccessMaxLandings)
	}
	if !nodeAccessKeySetEqual(second.Created, "nk_064", "nk_065") {
		t.Fatalf("second created = %v, want previously capped traffic landings nk_064/nk_065", second.Created)
	}
	if !nodeAccessKeySetEqual(second.Removed, "nk_058", "nk_059") {
		t.Fatalf("second removed = %v, want oldest background chains nk_058/nk_059", second.Removed)
	}
	if !nodeAccessKeySetEqual(second.Capped, "nk_058", "nk_059") {
		t.Fatalf("second capped = %v, want the evicted background landings nk_058/nk_059", second.Capped)
	}
	if _, err := store.GetNodeAccessLanding(ctx, "nk_000"); err != nil {
		t.Fatalf("pinned landing nk_000 was removed by cap rotation: %v", err)
	}
	if got := store.entries[0]; got.ID != 1 || !got.Enabled {
		t.Fatalf("pinned entry changed during rotation: %+v", got)
	}
	if acc := store.accounts[1][0]; acc.Target == nil || acc.Target.NodeKey != "nk_000" {
		t.Fatalf("pinned account target changed during rotation: %+v", acc)
	}
}

// TestNodeAccessMeasureNowAndWake: the explicit measure action runs one
// reconcile and one single-chain probe without changing config, clears a
// backoff, and reports what happened; a disabled node is refused; a wake runs
// the same discovery pass without boosting any landing.
func TestNodeAccessMeasureNowAndWake(t *testing.T) {
	ctx := context.Background()
	t.Run("measure now", func(t *testing.T) {
		store := newMemStore()
		store.configs = nodeTestConfigs()
		for _, cfg := range store.configs {
			store.health[cfg.Key] = domain.Health{State: domain.HealthHealthy}
		}
		a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
		var mu sync.Mutex
		var probed []domain.NodeKey
		a.NodeAccess.SetLandingProber(func(ctx context.Context, landing domain.NodeKey) (bool, error) {
			mu.Lock()
			probed = append(probed, landing)
			mu.Unlock()
			return true, nil
		})
		// Seed a no-benefit backoff: MeasureNow must clear it and retry.
		a.NodeAccess.mu.Lock()
		a.NodeAccess.explore = map[domain.NodeKey]nodeAccessExploreRecord{
			"nk_l": {LastAttempt: a.NodeAccess.clock.Now().Add(-time.Hour), BackoffUntil: a.NodeAccess.clock.Now().Add(time.Hour)},
		}
		a.NodeAccess.mu.Unlock()

		res, err := a.NodeAccess.MeasureNow(ctx, "nk_l")
		if err != nil {
			t.Fatalf("MeasureNow: %v", err)
		}
		if !res.Created || !res.Managed || !res.Probed {
			t.Fatalf("MeasureNow result = %+v, want created/managed/probed", res)
		}
		if !res.View.Managed {
			t.Fatalf("MeasureNow view = %+v, want managed chain", res.View)
		}
		landingsAfterFirst, err := store.ListNodeAccessLandings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		foundLandingRow := false
		for _, l := range landingsAfterFirst {
			if l.LandingNodeKey == "nk_l" {
				foundLandingRow = true
			}
		}
		if !foundLandingRow {
			t.Fatal("expected stored landing row for nk_l")
		}
		if res.View.LastAttemptAt == nil || !res.View.LastAttemptAt.Equal(a.NodeAccess.clock.Now()) {
			t.Fatalf("MeasureNow last_attempt_at = %v, want now", res.View.LastAttemptAt)
		}
		if res.View.QueuedCount != 0 || res.View.UntestedCount != 4 {
			t.Fatalf("MeasureNow queued=%d untested=%d, want 0 queued (all eligible covered) and 4 untested candidates",
				res.View.QueuedCount, res.View.UntestedCount)
		}
		mu.Lock()
		got := append([]domain.NodeKey(nil), probed...)
		mu.Unlock()
		if len(got) != 1 || got[0] != "nk_l" {
			t.Fatalf("probed landings = %v, want [nk_l]", got)
		}

		// A second measure reuses the chain (no new chain) and still probes.
		again, err := a.NodeAccess.MeasureNow(ctx, "nk_l")
		if err != nil {
			t.Fatal(err)
		}
		if again.Created || !again.Managed || !again.Probed {
			t.Fatalf("second MeasureNow = %+v, want existing chain + probe", again)
		}
		landingsAfterSecond, err := store.ListNodeAccessLandings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !again.View.Managed || len(landingsAfterSecond) != len(landingsAfterFirst) {
			t.Fatalf("second MeasureNow changed landing set: %d -> %d", len(landingsAfterFirst), len(landingsAfterSecond))
		}

		// Disabled node: no chain, no probe, disabled view.
		store.configs[2].Disabled = true // nk_b
		mu.Lock()
		before := len(probed)
		mu.Unlock()
		disabled, err := a.NodeAccess.MeasureNow(ctx, "nk_b")
		if err != nil {
			t.Fatalf("MeasureNow disabled: %v", err)
		}
		if disabled.Created || disabled.Managed || disabled.Probed || disabled.View.State != NodeAccessStateDisabled {
			t.Fatalf("disabled MeasureNow = %+v, want disabled view without probe", disabled)
		}
		mu.Lock()
		after := len(probed)
		mu.Unlock()
		if after != before {
			t.Fatalf("disabled MeasureNow probed a chain: %d -> %d", before, after)
		}

		if _, err := a.NodeAccess.MeasureNow(ctx, "nk_missing"); err == nil {
			t.Fatal("MeasureNow on a missing node returned nil error")
		}
	})

	t.Run("wake runs discovery", func(t *testing.T) {
		store := newMemStore()
		const total = 66
		for i := 0; i < total; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
			store.configs = append(store.configs, domain.NodeConfig{
				Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
				Port: 443, Country: "JP", SourceIDs: []int64{1},
			})
			lat := int64(100)
			store.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
		}
		a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
		first, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("first Reconcile: %v", err)
		}
		if !nodeAccessKeySetEqual(first.Capped, "nk_064", "nk_065") {
			t.Fatalf("first capped = %v, want nk_064/nk_065", first.Capped)
		}
		// Expire the background chains' measurement dwell so the two untried
		// landings can take rotating slots, and move past MaybeReconcile's
		// throttle. Wake only asks for a reconcile; it does not boost a landing.
		clock := a.NodeAccess.clock.(*fixedClock)
		clock.now = clock.now.Add(20 * time.Minute)
		resumeNodeAccessWake(a)
		a.NodeAccess.Wake()
		deadline := time.Now().Add(3 * time.Second)
		for {
			landings, err := store.ListNodeAccessLandings(ctx)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, l := range landings {
				if l.LandingNodeKey == "nk_065" {
					found = true
				}
			}
			if found {
				break
			}
			if time.Now().After(deadline) {
				t.Fatal("wake never created a managed chain for nk_065")
			}
			time.Sleep(10 * time.Millisecond)
		}
		landings, err := store.ListNodeAccessLandings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		managed := 0
		for _, l := range landings {
			if l.LandingNodeKey != "" {
				managed++
			}
		}
		if managed != testNodeAccessMaxLandings {
			t.Fatalf("managed landings after boost = %d, want cap %d", managed, testNodeAccessMaxLandings)
		}
	})
}

// TestNodeAccessPinnedAndBoostPreemptDwell: a newly pinned landing and an
// explicit measure request get a slot immediately even when every existing
// managed chain is still inside its measurement dwell; the oldest background
// chain is reclaimed instead. Recent traffic alone still waits for dwell
// (covered by TestNodeAccessReconcileRestartGraceAndLRU).
func TestNodeAccessPinnedAndBoostPreemptDwell(t *testing.T) {
	ctx := context.Background()
	const total = 66
	newFixture := func(t *testing.T) (*memStore, *nodeAccessDemandEngine, *App, *fixedClock) {
		t.Helper()
		store := newMemStore()
		for i := 0; i < total; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
			store.configs = append(store.configs, domain.NodeConfig{
				Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
				Port: 443, Country: "JP", SourceIDs: []int64{1},
			})
			lat := int64(100)
			store.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
		}
		engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
		a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), engine)
		first, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("seed reconcile: %v", err)
		}
		if first.Managed != testNodeAccessMaxLandings || len(first.Capped) != 2 {
			t.Fatalf("seed reconcile = %+v, want full cap with 2 waiting", first)
		}
		return store, engine, a, clock
	}

	t.Run("pinned", func(t *testing.T) {
		store, _, a, _ := newFixture(t)
		store.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true}}
		store.accounts[1] = []domain.Account{
			{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_065"}},
		}
		// No clock advance: every existing chain is still inside its dwell.
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if len(res.Created) != 1 || res.Created[0] != "nk_065" || res.Managed != testNodeAccessMaxLandings {
			t.Fatalf("pinned reconcile = %+v, want nk_065 created and cap kept", res)
		}
		if len(res.Removed) != 1 || res.Removed[0] != "nk_063" {
			t.Fatalf("pinned reconcile removed = %v, want newest background chain nk_063", res.Removed)
		}
	})

	t.Run("measure now boost", func(t *testing.T) {
		store, _, a, _ := newFixture(t)
		a.NodeAccess.SetLandingProber(func(ctx context.Context, landing domain.NodeKey) (bool, error) { return true, nil })
		// No clock advance: MeasureNow must still create and probe nk_065.
		res, err := a.NodeAccess.MeasureNow(ctx, "nk_065")
		if err != nil {
			t.Fatalf("MeasureNow: %v", err)
		}
		if !res.Created || !res.Managed || !res.Probed || !res.View.Managed {
			t.Fatalf("MeasureNow on capped dwelling batch = %+v, want created/managed/probed", res)
		}
		landings, err := store.ListNodeAccessLandings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		managed := 0
		found := false
		for _, l := range landings {
			if l.LandingNodeKey != "" {
				managed++
			}
			if l.LandingNodeKey == "nk_065" {
				found = true
			}
		}
		if managed != testNodeAccessMaxLandings || !found {
			t.Fatalf("managed after measure = %d found=%v, want cap %d including nk_065", managed, found, testNodeAccessMaxLandings)
		}
	})
}

// TestEntryCandidatesCountsPathTypesAndNegativeAdmission covers the port
// candidate partition and the single admission rule: only a known usable
// effective path with a fresh latency inside the limit (and fresh required
// service evidence) is listed. Over-limit, stale/unmeasured and pending-engine
// paths are excluded; counts expose why nodes are waiting rather than silently
// dropping them.
func TestEntryCandidatesCountsPathTypesAndNegativeAdmission(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = append(nodeTestConfigs(), domain.NodeConfig{
		Key: "nk_p", Name: "pending", Protocol: "vless", Server: "p.example", Port: 443, Country: "JP", SourceIDs: []int64{1},
	})
	store.entries = []domain.Entry{
		{ID: 1, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 2, Name: "jp-service", Enabled: true, Filter: domain.Filter{
			Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"},
		}},
	}
	routes := nodeRoutesFromConfigs(store.configs)
	health := domain.HealthIndex{}
	outbounds := map[domain.NodeKey]bool{}
	for _, r := range routes {
		health[r.Key] = domain.Health{State: domain.HealthHealthy}
		outbounds[r.Key] = true
	}
	engine := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), engine)
	now := clock.now
	ms := func(v int64) *int64 { return &v }
	engine.view = RoutingView{
		Loaded: true, Nodes: routes, Health: health, Outbounds: outbounds,
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{
			// nk_a: fresh transit path inside the limit → admitted, path_type transit.
			"nk_a": {Known: true, Usable: true, Managed: true, Transit: true, Tag: "p:nk_a_relay/nk_a", LatencyMS: ms(40), LatencyFresh: true},
			// nk_b: fresh transit path over the limit → counted over_limit, not admitted.
			"nk_b": {Known: true, Usable: true, Managed: true, Transit: true, Tag: "p:nk_b_relay/nk_b", LatencyMS: ms(150), LatencyFresh: true},
			// nk_c: only a historical (stale) low latency exists → to_explore, not admitted.
			"nk_c": {Known: true, Usable: true, Managed: true, Transit: true, Tag: "p:nk_c_relay/nk_c", LatencyMS: ms(20), LatencyFresh: false},
			// nk_p: evaluated path exists but engine tags are not ready → excluded.
			"nk_p": {Known: true, Usable: false, Managed: true, Transit: true, Tag: "p:nk_p_relay/nk_p", LatencyMS: ms(30), LatencyFresh: true},
			// nk_l: filters out by country (US); its fast path must not count.
			"nk_l": {Known: true, Usable: true, LatencyMS: ms(10), LatencyFresh: true},
		},
	}

	first, err := a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatalf("Candidates(jp): %v", err)
	}
	if first.EligibleCount != 3 || first.ToExploreCount != 1 || first.OverLimitCount != 1 {
		t.Fatalf("counts = eligible %d to_explore %d over_limit %d, want 3/1/1", first.EligibleCount, first.ToExploreCount, first.OverLimitCount)
	}
	if len(first.Items) != 1 || first.Items[0].NodeKey != "nk_a" {
		t.Fatalf("admitted rows = %+v, want only nk_a (fresh 40ms transit)", first.Items)
	}
	row := first.Items[0]
	if row.PathType != PathTypeTransit || row.LatencyMS == nil || *row.LatencyMS != 40 {
		t.Fatalf("nk_a row = %+v, want transit path_type and 40ms effective latency", row)
	}

	// Required service evidence: a fresh pass admits nk_a; a failing/stale
	// service status excludes the only otherwise-admissible candidate while the
	// counts stay a pure path/filter partition.
	engine.view.Services = domain.ServiceIndex{
		"nk_a": {CheckedAt: now, ExitCountry: "jp", Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass}},
	}
	second, err := a.Entries.Candidates(ctx, 2)
	if err != nil {
		t.Fatalf("Candidates(jp-service pass): %v", err)
	}
	if len(second.Items) != 1 || second.Items[0].NodeKey != "nk_a" {
		t.Fatalf("service-pass rows = %+v, want nk_a", second.Items)
	}
	if second.EligibleCount != 3 || second.ToExploreCount != 1 || second.OverLimitCount != 1 {
		t.Fatalf("service counts = %d/%d/%d, want 3/1/1", second.EligibleCount, second.ToExploreCount, second.OverLimitCount)
	}
	engine.view.Services = domain.ServiceIndex{
		"nk_a": {CheckedAt: now, ExitCountry: "jp", Statuses: map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityFail}},
	}
	third, err := a.Entries.Candidates(ctx, 2)
	if err != nil {
		t.Fatalf("Candidates(jp-service fail): %v", err)
	}
	if len(third.Items) != 0 {
		t.Fatalf("service-fail rows = %+v, want none admitted", third.Items)
	}
	if third.EligibleCount != 3 || third.ToExploreCount != 1 || third.OverLimitCount != 1 {
		t.Fatalf("service-fail counts = %d/%d/%d, want 3/1/1 (services not part of path partition)", third.EligibleCount, third.ToExploreCount, third.OverLimitCount)
	}

	// Missing path/unknown path report unknown path_type in the helper and are
	// never admitted.
	if got := effectivePathType(domain.EffectivePathObservation{}); got != PathTypeUnknown {
		t.Fatalf("effectivePathType(unknown) = %q", got)
	}
	if got := effectivePathType(domain.EffectivePathObservation{Known: true}); got != PathTypeDirect {
		t.Fatalf("effectivePathType(known direct) = %q", got)
	}
	if got := effectivePathType(domain.EffectivePathObservation{Known: true, Transit: true}); got != PathTypeTransit {
		t.Fatalf("effectivePathType(known transit) = %q", got)
	}
	// Zero-value filter: every durable match with a known usable path counts
	// (nk_l, nk_a, nk_b, nk_c); pending nk_p stays excluded, and without a
	// limit there is no over-limit bucket.
	eligible, toExplore, overLimit := entryCandidateCounts(candidateView{
		routes: routes, health: health, effective: engine.view.Effective, outbounds: outbounds, outboundsChecked: true,
	}, domain.Filter{})
	if eligible != 4 || toExplore != 1 || overLimit != 0 {
		t.Fatalf("unbounded counts = %d/%d/%d, want 4/1/0", eligible, toExplore, overLimit)
	}
}

func nodeAccessKeySetEqual(got []domain.NodeKey, want ...string) bool {
	if len(got) != len(want) {
		return false
	}
	seen := make(map[domain.NodeKey]bool, len(got))
	for _, k := range got {
		seen[k] = true
	}
	for _, w := range want {
		if !seen[domain.NodeKey(w)] {
			return false
		}
	}
	return true
}

// TestPushNodeAccessPathHealthManagedPublishesMeasuredEvent: a node chain's
// probe round publishes node.access_measured (so candidate views and SSE
// refresh without polling) and reports the landing and refresh time.
func TestPushNodeAccessPathHealthManagedPublishesMeasuredEvent(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	clock := &fixedClock{now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)}
	paths := []domain.NodeAccessPath{testPath(landing, "nk_a", landing)}
	if _, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, clock.now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return paths
	}); err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths: %v", err)
	}
	if err := store.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{
		paths[0].Tag: {State: domain.HealthHealthy, EWMAms: 80, Source: "probe"},
	}); err != nil {
		t.Fatalf("SetNodeAccessPathHealthBatch: %v", err)
	}

	engine := &updatingPushEngine{basePushEngine: &basePushEngine{
		transitions: map[domain.NodeKey]NodeAccessSelectionTransition{},
	}}
	bus := &captureBus{}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine, Bus: bus, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	// The event assertions are about the synchronous push path; the wake is
	// exercised by TestNodeAccessMeasureNowAndWake above, so keep this test
	// deterministic.
	a.Catalog.nodeAccess = nil

	if err := a.Catalog.PushNodeAccessPathHealth(ctx, landing); err != nil {
		t.Fatalf("PushNodeAccessPathHealth(managed): %v", err)
	}
	events := bus.snapshot()
	if len(events) != 1 || events[0].Type != domain.EventNodeAccessMeasured {
		t.Fatalf("managed push events = %+v, want one %s", events, domain.EventNodeAccessMeasured)
	}
	evt := events[0]
	if evt.Data["node_key"] != string(landing) {
		t.Fatalf("measured event node_key = %+v, want %s", evt.Data, landing)
	}
	for _, forbidden := range []string{"chain_id", "managed", "candidates_updated_at"} {
		if _, has := evt.Data[forbidden]; has {
			t.Fatalf("measured event must not carry %s: %+v", forbidden, evt.Data)
		}
	}
	at, ok := evt.Data["measured_at"].(time.Time)
	if !ok || !at.Equal(clock.now) {
		t.Fatalf("measured_at = %v, want %v", evt.Data["measured_at"], clock.now)
	}

}
