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
		{ID: 1, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify, Filter: domain.Filter{Tags: []string{"pinned"}}},
		{ID: 2, Name: "jp-limit", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
	}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_pin"}},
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
	store.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_000"}},
	}
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), engine)

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}
	if first.Managed != NodeAccessMaxLandings || len(first.Created) != NodeAccessMaxLandings {
		t.Fatalf("first reconcile = %+v, want %d managed", first, NodeAccessMaxLandings)
	}
	if first.Created[0] != "nk_000" {
		t.Fatalf("first created = %s, want pinned nk_000", first.Created[0])
	}
	if !nodeAccessKeySetEqual(first.Capped, "nk_064", "nk_065") {
		t.Fatalf("first capped = %v, want nk_064 and nk_065", first.Capped)
	}
	pinnedChainID := int64(0)
	for _, c := range store.chains {
		if c.Managed && c.LandingNodeKey == "nk_000" {
			pinnedChainID = c.ID
		}
	}
	if pinnedChainID == 0 {
		t.Fatal("pinned landing nk_000 has no managed chain after first pass")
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
	if second.Eligible != total || second.Managed != NodeAccessMaxLandings {
		t.Fatalf("second reconcile = %+v, want eligible=%d managed=%d", second, total, NodeAccessMaxLandings)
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
	foundPinned := false
	for _, c := range store.chains {
		if c.ID == pinnedChainID && c.Managed && c.LandingNodeKey == "nk_000" {
			foundPinned = true
		}
	}
	if !foundPinned {
		t.Fatalf("pinned managed chain %d was removed by cap rotation", pinnedChainID)
	}
	if got := store.entries[0]; got.ID != 1 || got.Mode != domain.EntryModeSpecify {
		t.Fatalf("pinned entry changed during rotation: %+v", got)
	}
	if acc := store.accounts[1][0]; acc.Target == nil || acc.Target.NodeKey != "nk_000" {
		t.Fatalf("pinned account target changed during rotation: %+v", acc)
	}
}

// TestNodeAccessBudgetExhaustionAndRelease: with the shared outbound budget
// nearly exhausted by explicit chains, only part of the eligible landings can
// get a managed chain; the waiting ones report budget_exhausted and take the
// slots as soon as a reference frees budget.
func TestNodeAccessBudgetExhaustionAndRelease(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = []domain.NodeConfig{
		{Key: "nk_exp", Name: "explicit-landing", Protocol: "vless", Server: "exp.example", Port: 443, Country: "JP"},
	}
	const landings = 10
	for i := 0; i < landings; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		store.configs = append(store.configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example",
			Port: 443, Country: "JP", SourceIDs: []int64{1},
		})
		lat := int64(100)
		store.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
	}
	// 63 explicit chains of cost 64 (16 candidates x 4 hops) consume 4032 of
	// the 4096 shared budget, leaving room for exactly eight managed chains
	// (cost 8 each).
	const explicitRefs = 63
	for i := 0; i < explicitRefs; i++ {
		chain, err := store.CreateChain(ctx, domain.Chain{
			Name: fmt.Sprintf("explicit-%02d", i), Enabled: true, Mode: domain.ChainModeNode,
			LandingNodeKey: "nk_exp", MinHops: 1, MaxHops: 4, CandidateLimit: 16,
		})
		if err != nil {
			t.Fatalf("CreateChain %d: %v", i, err)
		}
		id := chain.ID
		store.entries = append(store.entries, domain.Entry{
			ID: int64(i + 1), Name: fmt.Sprintf("port-%02d", i), Port: 20000 + i,
			Enabled: true, Mode: domain.EntryModeChain, ChainID: &id,
		})
	}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})

	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("first Reconcile: %v", err)
	}
	if first.Eligible != landings || first.Managed != 8 || len(first.Created) != 8 {
		t.Fatalf("first reconcile = %+v, want 10 eligible, 8 managed", first)
	}
	if !nodeAccessKeySetEqual(first.Created, "nk_000", "nk_001", "nk_002", "nk_003", "nk_004", "nk_005", "nk_006", "nk_007") {
		t.Fatalf("first created = %v, want first eight background landings by key", first.Created)
	}
	if !nodeAccessKeySetEqual(first.OverBudget, "nk_008", "nk_009") {
		t.Fatalf("first over_budget = %v, want nk_008 and nk_009", first.OverBudget)
	}
	view, err := a.NodeAccess.View(ctx, "nk_008")
	if err != nil {
		t.Fatal(err)
	}
	if view.Managed || view.ReasonCode != NodeAccessReasonBudgetExhausted || view.WaitingReason != NodeAccessWaitBudget {
		t.Fatalf("nk_008 waiting view = %+v, want budget_exhausted/budget without chain", view)
	}
	if view.QueuedCount != 2 || view.LastAttemptAt != nil {
		t.Fatalf("nk_008 queued=%d last_attempt=%v, want queued 2 and no attempt yet", view.QueuedCount, view.LastAttemptAt)
	}

	// Release one explicit reference: the shared budget frees 64, so the two
	// waiting landings fit and are created in the next pass.
	store.entries = store.entries[:len(store.entries)-1]
	second, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("second Reconcile: %v", err)
	}
	if second.Managed != landings || len(second.OverBudget) != 0 {
		t.Fatalf("second reconcile = %+v, want all %d landings managed and no over_budget", second, landings)
	}
	if !nodeAccessKeySetEqual(second.Created, "nk_008", "nk_009") {
		t.Fatalf("second created = %v, want released landings nk_008/nk_009", second.Created)
	}
	view, err = a.NodeAccess.View(ctx, "nk_008")
	if err != nil {
		t.Fatal(err)
	}
	if !view.Managed || view.WaitingReason == NodeAccessWaitBudget {
		t.Fatalf("nk_008 after release = %+v, want managed chain and no budget wait", view)
	}
	if view.LastAttemptAt == nil {
		t.Fatal("nk_008 created chain has no last_attempt_at")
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
		var probed []int64
		a.NodeAccess.SetChainProber(func(ctx context.Context, id int64) (bool, error) {
			mu.Lock()
			probed = append(probed, id)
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
		if res.View.ChainID == nil || !res.View.Managed {
			t.Fatalf("MeasureNow view = %+v, want managed chain", res.View)
		}
		if res.View.LastAttemptAt == nil || !res.View.LastAttemptAt.Equal(a.NodeAccess.clock.Now()) {
			t.Fatalf("MeasureNow last_attempt_at = %v, want now", res.View.LastAttemptAt)
		}
		if res.View.QueuedCount != 0 || res.View.UntestedCount != 4 {
			t.Fatalf("MeasureNow queued=%d untested=%d, want 0 queued (all eligible covered) and 4 untested candidates",
				res.View.QueuedCount, res.View.UntestedCount)
		}
		mu.Lock()
		got := append([]int64(nil), probed...)
		mu.Unlock()
		if len(got) != 1 || got[0] != *res.View.ChainID {
			t.Fatalf("probed chains = %v, want [%d]", got, *res.View.ChainID)
		}

		// A second measure reuses the chain (no new chain) and still probes.
		again, err := a.NodeAccess.MeasureNow(ctx, "nk_l")
		if err != nil {
			t.Fatal(err)
		}
		if again.Created || !again.Managed || !again.Probed {
			t.Fatalf("second MeasureNow = %+v, want existing chain + probe", again)
		}
		if again.View.ChainID == nil || *again.View.ChainID != *res.View.ChainID {
			t.Fatalf("second MeasureNow changed chain id: %v -> %v", res.View.ChainID, again.View.ChainID)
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
			chains, err := store.ListChains(ctx)
			if err != nil {
				t.Fatal(err)
			}
			found := false
			for _, c := range chains {
				if c.Managed && c.LandingNodeKey == "nk_065" {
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
		chains, err := store.ListChains(ctx)
		if err != nil {
			t.Fatal(err)
		}
		managed := 0
		for _, c := range chains {
			if c.Managed {
				managed++
			}
		}
		if managed != NodeAccessMaxLandings {
			t.Fatalf("managed chains after boost = %d, want cap %d", managed, NodeAccessMaxLandings)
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
		if first.Managed != NodeAccessMaxLandings || len(first.Capped) != 2 {
			t.Fatalf("seed reconcile = %+v, want full cap with 2 waiting", first)
		}
		return store, engine, a, clock
	}

	t.Run("pinned", func(t *testing.T) {
		store, _, a, _ := newFixture(t)
		store.entries = []domain.Entry{{ID: 1, Name: "pinned", Enabled: true, Mode: domain.EntryModeSpecify}}
		store.accounts[1] = []domain.Account{
			{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_065"}},
		}
		// No clock advance: every existing chain is still inside its dwell.
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("Reconcile: %v", err)
		}
		if len(res.Created) != 1 || res.Created[0] != "nk_065" || res.Managed != NodeAccessMaxLandings {
			t.Fatalf("pinned reconcile = %+v, want nk_065 created and cap kept", res)
		}
		if len(res.Removed) != 1 || res.Removed[0] != "nk_063" {
			t.Fatalf("pinned reconcile removed = %v, want newest background chain nk_063", res.Removed)
		}
	})

	t.Run("measure now boost", func(t *testing.T) {
		store, _, a, _ := newFixture(t)
		a.NodeAccess.SetChainProber(func(ctx context.Context, id int64) (bool, error) { return true, nil })
		// No clock advance: MeasureNow must still create and probe nk_065.
		res, err := a.NodeAccess.MeasureNow(ctx, "nk_065")
		if err != nil {
			t.Fatalf("MeasureNow: %v", err)
		}
		if !res.Created || !res.Managed || !res.Probed || res.View.ChainID == nil {
			t.Fatalf("MeasureNow on capped dwelling batch = %+v, want created/managed/probed", res)
		}
		chains, err := store.ListChains(ctx)
		if err != nil {
			t.Fatal(err)
		}
		managed := 0
		found := false
		for _, c := range chains {
			if c.Managed {
				managed++
				if c.LandingNodeKey == "nk_065" {
					found = true
				}
			}
		}
		if managed != NodeAccessMaxLandings || !found {
			t.Fatalf("managed after measure = %d found=%v, want cap %d including nk_065", managed, found, NodeAccessMaxLandings)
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
		{ID: 1, Name: "jp", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}},
		{ID: 2, Name: "jp-service", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{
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
			"nk_a": {Known: true, Usable: true, Managed: true, Transit: true, PathKey: "via-a", LatencyMS: ms(40), LatencyFresh: true},
			// nk_b: fresh transit path over the limit → counted over_limit, not admitted.
			"nk_b": {Known: true, Usable: true, Managed: true, Transit: true, PathKey: "via-b", LatencyMS: ms(150), LatencyFresh: true},
			// nk_c: only a historical (stale) low latency exists → to_explore, not admitted.
			"nk_c": {Known: true, Usable: true, Managed: true, Transit: true, PathKey: "via-c", LatencyMS: ms(20), LatencyFresh: false},
			// nk_p: evaluated path exists but engine tags are not ready → excluded.
			"nk_p": {Known: true, Usable: false, Managed: true, Transit: true, PathKey: "via-p", LatencyMS: ms(30), LatencyFresh: true},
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

// TestPushNodeChainPathHealthManagedPublishesMeasuredEvent: a managed node
// chain's probe round publishes node.access_measured (so candidate views and
// SSE refresh without polling) and reports the landing and refresh time; an
// explicit node chain never publishes that discovery event.
func TestPushNodeChainPathHealthManagedPublishesMeasuredEvent(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	landing := domain.NodeKey("nk_l")
	create := func(managed bool, name string) (domain.Chain, []domain.ChainCandidate) {
		t.Helper()
		chain, err := store.CreateChain(ctx, domain.Chain{
			Name: name, Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
			MinHops: 1, MaxHops: 2, CandidateLimit: 4, Managed: managed,
		})
		if err != nil {
			t.Fatalf("CreateChain %s: %v", name, err)
		}
		hops := []domain.NodeKey{"nk_a", landing}
		cands := []domain.ChainCandidate{{
			ChainID: chain.ID, Slot: 0, Hops: hops,
			PathKey: domain.NodeChainPathKey(chain.ID, landing, hops), Active: true,
		}}
		if err := store.ReplaceChainCandidates(ctx, chain.ID, cands, nil); err != nil {
			t.Fatalf("ReplaceChainCandidates %s: %v", name, err)
		}
		if err := store.SetChainCandidateHealthBatch(ctx, chain.ID, landing, map[string]domain.ChainCandidateHealth{
			cands[0].PathKey: {State: domain.HealthHealthy, EWMAms: 80, Source: "probe"},
		}); err != nil {
			t.Fatalf("SetChainCandidateHealthBatch %s: %v", name, err)
		}
		return chain, cands
	}
	managedChain, _ := create(true, "node-access:nk_l")
	explicitChain, _ := create(false, "explicit-node")

	engine := &updatingPushEngine{basePushEngine: &basePushEngine{
		transitions: map[int64]NodeChainSelectionTransition{},
	}}
	bus := &captureBus{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine, Bus: bus})
	if err != nil {
		t.Fatal(err)
	}
	// The event assertions are about the synchronous push path; the wake is
	// exercised by TestNodeAccessMeasureNowAndWake above, so keep this test
	// deterministic.
	a.Catalog.nodeAccess = nil

	if err := a.Catalog.PushNodeChainPathHealth(ctx, managedChain.ID); err != nil {
		t.Fatalf("PushNodeChainPathHealth(managed): %v", err)
	}
	events := bus.snapshot()
	if len(events) != 1 || events[0].Type != domain.EventNodeAccessMeasured {
		t.Fatalf("managed push events = %+v, want one %s", events, domain.EventNodeAccessMeasured)
	}
	evt := events[0]
	if evt.Data["chain_id"] != managedChain.ID || evt.Data["node_key"] != string(landing) || evt.Data["managed"] != true {
		t.Fatalf("measured event data = %+v, want chain %d landing %s managed true", evt.Data, managedChain.ID, landing)
	}
	at, ok := evt.Data["candidates_updated_at"].(time.Time)
	if !ok || !at.Equal(clock.now) {
		t.Fatalf("candidates_updated_at = %v, want %v", evt.Data["candidates_updated_at"], clock.now)
	}

	if err := a.Catalog.PushNodeChainPathHealth(ctx, explicitChain.ID); err != nil {
		t.Fatalf("PushNodeChainPathHealth(explicit): %v", err)
	}
	if events = bus.snapshot(); len(events) != 1 {
		t.Fatalf("explicit chain push published discovery event: %+v", events)
	}
}
