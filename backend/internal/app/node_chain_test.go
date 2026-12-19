package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func nodeTestConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		{Key: "nk_l", Name: "landing", Protocol: "vless", Server: "l.example", Port: 443, Country: "US", SourceIDs: []int64{1}, Tags: []string{"landing"}},
		{Key: "nk_a", Name: "a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_b", Name: "b", Protocol: "vless", Server: "b.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_c", Name: "c", Protocol: "trojan", Server: "c.example", Port: 443, Country: "JP", SourceIDs: []int64{2}, Tags: []string{"other"}},
	}
}

func nodeTestChain() domain.Chain {
	return domain.Chain{
		ID:             1,
		Name:           "node",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		MinHops:        1,
		MaxHops:        2,
		CandidateLimit: 8,
	}
}

func TestBuildNodeChainCandidatesInvariantsAndDeterminism(t *testing.T) {
	configs := nodeTestConfigs()
	health := domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: int64Ptr(80)},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: int64Ptr(120)},
	}
	chain := nodeTestChain()
	cands := buildNodeChainCandidates(chain, configs, health)
	if len(cands) == 0 {
		t.Fatal("no node-chain candidates")
	}
	// min_hops=1 includes the direct [landing] baseline and prior ordering
	// puts it first (no extra hop penalty).
	if len(cands[0].Hops) != 1 || cands[0].Hops[0] != "nk_l" {
		t.Fatalf("first candidate = %v, want direct [nk_l]", cands[0].Hops)
	}
	for i, c := range cands {
		if !c.Active || c.Slot != i {
			t.Fatalf("candidate %d metadata = %+v", i, c)
		}
		if len(c.Hops) < 1 || len(c.Hops) > 2 {
			t.Fatalf("candidate hops = %v", c.Hops)
		}
		if c.Hops[len(c.Hops)-1] != "nk_l" {
			t.Fatalf("candidate last hop = %v, want landing", c.Hops)
		}
		for _, h := range c.Hops[:len(c.Hops)-1] {
			if h == "nk_l" {
				t.Fatalf("prefix contains landing: %v", c.Hops)
			}
		}
		if err := domain.ValidateNodeChainHops(c.Hops, "nk_l"); err != nil {
			t.Fatalf("invalid candidate hops %v: %v", c.Hops, err)
		}
		if want := domain.NodeChainPathKey(chain.ID, "nk_l", c.Hops); c.PathKey != want {
			t.Fatalf("path key = %s, want %s", c.PathKey, want)
		}
	}

	// Input config order must not change the deterministic result.
	rev := append([]domain.NodeConfig(nil), configs...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	cands2 := buildNodeChainCandidates(chain, rev, health)
	if len(cands2) != len(cands) {
		t.Fatalf("reversed candidates = %d, want %d", len(cands2), len(cands))
	}
	for i := range cands {
		if cands[i].PathKey != cands2[i].PathKey || !sameAutoChainHops(cands[i].Hops, cands2[i].Hops) {
			t.Fatalf("candidate %d not deterministic: %v vs %v", i, cands[i].Hops, cands2[i].Hops)
		}
	}

	// Filter applies to transit nodes only: landing is never filtered out and
	// never replaced.
	filtered := chain
	filtered.Filter = domain.Filter{Countries: []string{"jp"}}
	filteredCands := buildNodeChainCandidates(filtered, configs, health)
	if len(filteredCands) == 0 {
		t.Fatal("filtered candidates empty")
	}
	for _, c := range filteredCands {
		if c.Hops[len(c.Hops)-1] != "nk_l" {
			t.Fatalf("filtered candidate lost landing: %v", c.Hops)
		}
		for _, h := range c.Hops[:len(c.Hops)-1] {
			if h != "nk_a" && h != "nk_b" && h != "nk_c" {
				t.Fatalf("filtered candidate contains non-transit node: %v", c.Hops)
			}
		}
	}

	// min_hops/max_hops count total hops including landing.
	twoHop := chain
	twoHop.MinHops = 2
	twoHop.MaxHops = 2
	twoHop.Filter = domain.Filter{Countries: []string{"jp"}}
	twoCands := buildNodeChainCandidates(twoHop, configs, health)
	if len(twoCands) != 3 {
		t.Fatalf("two-hop candidates = %d, want 3", len(twoCands))
	}
	for _, c := range twoCands {
		if len(c.Hops) != 2 || c.Hops[0] == "nk_l" || c.Hops[1] != "nk_l" {
			t.Fatalf("two-hop candidate = %v", c.Hops)
		}
	}

	// max_hops=3 produces prefixes of length 2 with distinct nodes.
	threeHop := chain
	threeHop.MinHops = 1
	threeHop.MaxHops = 3
	threeHop.CandidateLimit = 16
	threeHop.Filter = domain.Filter{Countries: []string{"jp"}}
	threeCands := buildNodeChainCandidates(threeHop, configs, health)
	sawThree := false
	for _, c := range threeCands {
		if len(c.Hops) == 3 {
			sawThree = true
		}
		if err := domain.ValidateNodeChainHops(c.Hops, "nk_l"); err != nil {
			t.Fatalf("three-hop candidate invalid: %v", err)
		}
	}
	if !sawThree {
		t.Fatalf("no 3-hop candidate generated: %+v", threeCands)
	}

	// candidate_limit bounds the result; 16 is the node-chain maximum.
	limited := chain
	limited.MinHops = 1
	limited.MaxHops = 2
	limited.CandidateLimit = 2
	if got := buildNodeChainCandidates(limited, configs, health); len(got) != 2 {
		t.Fatalf("limited candidates = %d, want 2", len(got))
	}
	overflow := threeHop
	overflow.CandidateLimit = 32
	manyConfigs := append([]domain.NodeConfig(nil), configs...)
	for _, k := range []string{"nk_d", "nk_e", "nk_f"} {
		manyConfigs = append(manyConfigs, domain.NodeConfig{Key: domain.NodeKey(k), Protocol: "vless", Server: k + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	}
	if got := buildNodeChainCandidates(overflow, manyConfigs, health); len(got) != 16 {
		t.Fatalf("clamped candidates = %d, want 16", len(got))
	}

	// No transit nodes: direct path remains valid when min_hops=1; min_hops=2
	// yields no candidates.
	emptyPool := chain
	emptyPool.Filter = domain.Filter{Countries: []string{"zz"}}
	got := buildNodeChainCandidates(emptyPool, configs, health)
	if len(got) != 1 || len(got[0].Hops) != 1 || got[0].Hops[0] != "nk_l" {
		t.Fatalf("empty pool min_hops=1 = %+v", got)
	}
	emptyPool.MinHops = 2
	if got := buildNodeChainCandidates(emptyPool, configs, health); len(got) != 0 {
		t.Fatalf("empty pool min_hops=2 = %+v", got)
	}

	// A non-node chain never generates candidates.
	auto := chain
	auto.Mode = domain.ChainModeAuto
	if got := buildNodeChainCandidates(auto, configs, health); len(got) != 0 {
		t.Fatalf("auto chain generated node candidates: %+v", got)
	}
}

func TestReplaceNodeChainCandidatesStableSlots(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name:           "node",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		MinHops:        2,
		MaxHops:        2,
		CandidateLimit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	changed, err := replaceNodeChainCandidates(ctx, store, chain)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 3 {
		t.Fatalf("candidates = %d, want 3", len(cands))
	}
	slots := map[string]int{}
	for _, c := range cands {
		slots[c.PathKey] = c.Slot
	}
	if slots[domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_a", "nk_l"})] != 0 ||
		slots[domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_b", "nk_l"})] != 1 ||
		slots[domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_c", "nk_l"})] != 2 {
		t.Fatalf("initial slots = %v", slots)
	}

	// A prior-only reorder (health latency changes) keeps the same path set,
	// preserves slots, reports no change and does not bump updated_at.
	oldTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	if err := store.SetChainCandidatesUpdatedAt(ctx, chain.ID, oldTime); err != nil {
		t.Fatal(err)
	}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(500)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100)}
	store.health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(300)}
	changed, err = replaceNodeChainCandidates(ctx, store, chain)
	if err != nil || changed {
		t.Fatalf("prior reorder changed=%v err=%v, want false", changed, err)
	}
	cands, _ = store.ListChainCandidates(ctx, chain.ID)
	if len(cands) != 3 {
		t.Fatalf("candidates after reorder = %d", len(cands))
	}
	for _, c := range cands {
		if slots[c.PathKey] != c.Slot {
			t.Fatalf("slot changed for %s: %d -> %d", c.PathKey, slots[c.PathKey], c.Slot)
		}
	}
	stored, _ := store.GetChain(ctx, chain.ID)
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(oldTime) {
		t.Fatalf("updated_at changed on prior reorder: %v", stored.CandidatesUpdatedAt)
	}

	// Removing a node removes its path but never compacts the remaining slots.
	store.configs = []domain.NodeConfig{nodeTestConfigs()[0], nodeTestConfigs()[1], nodeTestConfigs()[3]}
	changed, err = replaceNodeChainCandidates(ctx, store, chain)
	if err != nil || !changed {
		t.Fatalf("removal changed=%v err=%v", changed, err)
	}
	cands, _ = store.ListChainCandidates(ctx, chain.ID)
	if len(cands) != 2 {
		t.Fatalf("candidates after removal = %d", len(cands))
	}
	for _, c := range cands {
		if c.Slot != slots[c.PathKey] {
			t.Fatalf("remaining candidate slot compacted: %s %d -> %d", c.PathKey, slots[c.PathKey], c.Slot)
		}
	}
	if cands[0].Slot != 0 || cands[1].Slot != 2 {
		t.Fatalf("remaining slots = %d,%d, want 0,2", cands[0].Slot, cands[1].Slot)
	}
	stored, _ = store.GetChain(ctx, chain.ID)
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.After(oldTime) {
		t.Fatalf("updated_at not bumped on candidate set change: %v", stored.CandidatesUpdatedAt)
	}

	// A new path takes the smallest free slot (the gap left by nk_b).
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	changed, err = replaceNodeChainCandidates(ctx, store, chain)
	if err != nil || !changed {
		t.Fatalf("addition changed=%v err=%v", changed, err)
	}
	cands, _ = store.ListChainCandidates(ctx, chain.ID)
	newPath := domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_d", "nk_l"})
	foundNew := false
	for _, c := range cands {
		if c.PathKey == newPath {
			foundNew = true
			if c.Slot != 1 {
				t.Fatalf("new candidate slot = %d, want smallest free slot 1", c.Slot)
			}
		}
	}
	if !foundNew {
		t.Fatal("new candidate nk_d not present")
	}
	for _, c := range cands {
		if p := slots[c.PathKey]; p != 0 && p != c.Slot {
			t.Fatalf("retained candidate moved: %s %d -> %d", c.PathKey, p, c.Slot)
		}
	}
}

func TestSelectNodeChainHops(t *testing.T) {
	configs := nodeTestConfigs()
	routes := nodeRoutesFromConfigs(configs)
	chain := nodeTestChain()
	chain.MaxHops = 2
	health := domain.HealthIndex{
		"nk_l": {State: domain.HealthHealthy},
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
		"nk_c": {State: domain.HealthUnknown},
	}
	cands := buildNodeChainCandidates(chain, configs, health)
	byHops := func(hops ...domain.NodeKey) domain.ChainCandidate {
		for _, c := range cands {
			if sameAutoChainHops(c.Hops, hops) {
				return c
			}
		}
		t.Fatalf("candidate %v not found in %+v", hops, cands)
		return domain.ChainCandidate{}
	}
	latA, latB, latL := int64(80), int64(200), int64(300)
	pathHealth := domain.PathHealthIndex{
		byHops("nk_a", "nk_l").PathKey: {State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80, SampleCount: 1},
		byHops("nk_b", "nk_l").PathKey: {State: domain.HealthHealthy, LatencyMS: &latB, EWMAms: 200, SampleCount: 1},
		byHops("nk_l").PathKey:         {State: domain.HealthHealthy, LatencyMS: &latL, EWMAms: 300, SampleCount: 1},
	}
	hops := selectNodeChainHops(cands, pathHealth, routes, health, 50)
	want := []domain.NodeKey{"nk_a", "nk_l"}
	if !sameAutoChainHops(hops, want) {
		t.Fatalf("selected hops = %v, want %v", hops, want)
	}

	// A down transit node is never selected even if its path health is fastest.
	health["nk_b"] = domain.Health{State: domain.HealthDown}
	fast := int64(10)
	pathHealth[byHops("nk_b", "nk_l").PathKey] = domain.ChainCandidateHealth{State: domain.HealthHealthy, LatencyMS: &fast, EWMAms: 10, SampleCount: 1}
	if got := selectNodeChainHops(cands, pathHealth, routes, health, 50); !sameAutoChainHops(got, want) {
		t.Fatalf("selected down-transit hops = %v, want %v", got, want)
	}

	// Unmeasured candidates rank behind measured ones.
	delete(pathHealth, byHops("nk_a", "nk_l").PathKey)
	got := selectNodeChainHops(cands, pathHealth, routes, health, 50)
	if !sameAutoChainHops(got, []domain.NodeKey{"nk_l"}) {
		t.Fatalf("selected with unmeasured fast path = %v, want direct", got)
	}

	// Landing down means nothing is selectable.
	downHealth := domain.HealthIndex{"nk_l": {State: domain.HealthDown}}
	if got := selectNodeChainHops(cands, pathHealth, routes, downHealth, 50); len(got) != 0 {
		t.Fatalf("selected hops with down landing = %v", got)
	}

	// Mixed landings are rejected rather than silently picking one.
	mixed := append([]domain.ChainCandidate(nil), cands...)
	mixed = append(mixed, domain.ChainCandidate{
		ChainID: chain.ID, Slot: 99, Active: true,
		Hops:    []domain.NodeKey{"nk_a", "nk_b"},
		PathKey: domain.NodeChainPathKey(chain.ID, "nk_b", []domain.NodeKey{"nk_a", "nk_b"}),
	})
	if got := selectNodeChainHops(mixed, pathHealth, routes, health, 50); len(got) != 0 {
		t.Fatalf("mixed landing selection = %v", got)
	}
}

func TestCatalogNodeChainViewAndCatalogRefresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name:           "node-view",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		MinHops:        2,
		MaxHops:        2,
		CandidateLimit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replaceNodeChainCandidates(ctx, store, chain); err != nil {
		t.Fatal(err)
	}
	chain, _ = store.GetChain(ctx, chain.ID)
	engine := &fakeEngine{}
	a := newTestApp(t, store, engine)

	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(policy.Chains) != 1 || len(policy.Chains[0].Candidates) != 3 {
		t.Fatalf("policy node candidates = %+v", policy.Chains)
	}
	view, err := a.Catalog.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Chains) != 1 || len(view.Chains[0].Hops) != 2 || view.Chains[0].Hops[1] != "nk_l" {
		t.Fatalf("snapshot node hops = %+v", view.Chains)
	}
	hops, ok := a.Catalog.NodeChainHops(ctx, chain.ID)
	if !ok || len(hops) != 2 || hops[1] != "nk_l" {
		t.Fatalf("NodeChainHops = %v, %v", hops, ok)
	}

	// First Refresh records the node catalog fingerprint.
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	// Catalog change adds a node: Refresh regenerates enabled node candidates
	// without any recursive Refresh call.
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 4 {
		t.Fatalf("candidates after catalog refresh = %d, want 4", len(cands))
	}
}
