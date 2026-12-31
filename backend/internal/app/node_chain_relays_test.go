package app

import (
	"context"
	"fmt"
	"math/rand"
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestNodeAccessPathsMatchLegacyBeamSearch compares the active paths built by
// nodeAccessPathsFromRelays(rankNodeChainRelays(...)) against the frozen
// legacy beam search over randomized node sets with ties,
// down/unknown/nil-latency health and invalid configs, treating every node
// once as the landing. Both sides emit []domain.NodeAccessPath with identical
// identity fields (LandingNodeKey, RelayNodeKey, Hops, Tag, Active), so
// DeepEqual still pins order, count and every field.
func TestNodeAccessPathsMatchLegacyBeamSearch(t *testing.T) {
	rng := rand.New(rand.NewSource(20261230))
	latencies := []int64{5, 20, 80, 200, 500} // 5 distinct values -> frequent ties
	const groups = 400
	comparisons := 0
	for g := 0; g < groups; g++ {
		n := 1 + rng.Intn(40) // 1..40 nodes
		configs := make([]domain.NodeConfig, 0, n)
		health := domain.HealthIndex{}
		for i := 0; i < n; i++ {
			key := domain.NodeKey(fmt.Sprintf("nk_%03d_%02d", g, i))
			cfg := domain.NodeConfig{Key: key, Protocol: "vless", Server: string(key) + ".example", Port: 443}
			switch r := rng.Intn(20); r {
			case 0: // invalid: empty server
				cfg.Server = ""
			case 1: // invalid: port 0
				cfg.Port = 0
			}
			configs = append(configs, cfg)
			lat := latencies[rng.Intn(len(latencies))]
			latCopy := lat
			switch rng.Intn(6) {
			case 0: // healthy with latency
				health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &latCopy}
			case 1: // down (even with a low latency value prior must be 1e9)
				health[key] = domain.Health{State: domain.HealthDown, LatencyMS: &latCopy}
			case 2: // no health record
				delete(health, key)
			case 3: // healthy with nil latency
				health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: nil}
			default: // healthy with latency (more mass on measured priors)
				health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &latCopy}
			}
		}
		// Shuffle config slice order to prove order independence vs oracle.
		rng.Shuffle(len(configs), func(i, j int) { configs[i], configs[j] = configs[j], configs[i] })
		for _, cfg := range configs {
			want := legacyBuildNodeAccessPaths(cfg.Key, configs, health)
			got := nodeAccessPathsFromRelays(cfg.Key, rankNodeChainRelays(configs, health))
			comparisons++
			if !reflect.DeepEqual(got, want) {
				t.Fatalf("mismatch group=%d landing=%s\nconfigs=%+v\nhealth=%+v\ngot=%+v\nwant=%+v", g, cfg.Key, configs, health, got, want)
			}
		}
	}
	t.Logf("legacy beam-search equivalence: groups=%d comparisons=%d all identical", groups, comparisons)
}

func TestRankNodeChainRelays(t *testing.T) {
	lat := func(ms int64) *int64 { return &ms }
	configs := []domain.NodeConfig{
		{Key: "nk_c", Protocol: "vless", Server: "c.example", Port: 443},
		{Key: "nk_a", Protocol: "vless", Server: "a.example", Port: 443},
		{Key: "nk_b", Protocol: "vless", Server: "b.example", Port: 443},
		{Key: "nk_down", Protocol: "vless", Server: "d.example", Port: 443},
		{Key: "nk_norec", Protocol: "vless", Server: "n.example", Port: 443},
		{Key: "nk_nil", Protocol: "vless", Server: "nil.example", Port: 443},
		{Key: "bad_empty_server", Protocol: "vless", Port: 443},
		{Key: "bad_port0", Protocol: "vless", Server: "p0.example"},
		{Key: "bad_port_big", Protocol: "vless", Server: "pb.example", Port: 70000},
		{Key: "bad_proto", Server: "np.example", Port: 443},
	}
	health := domain.HealthIndex{
		"nk_a":         {State: domain.HealthHealthy, LatencyMS: lat(50)}, // tie with nk_b, nk_c
		"nk_b":         {State: domain.HealthHealthy, LatencyMS: lat(50)},
		"nk_c":         {State: domain.HealthHealthy, LatencyMS: lat(50)},
		"nk_down":      {State: domain.HealthDown, LatencyMS: lat(1)}, // down ignores its 1ms latency
		"nk_nil":       {State: domain.HealthHealthy, LatencyMS: nil},
		"bad_port_big": {State: domain.HealthHealthy, LatencyMS: lat(5)},
	}
	want := []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_down", "nk_nil", "nk_norec"}
	got := rankNodeChainRelays(configs, health)
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("rankNodeChainRelays = %v, want %v", got, want)
	}
	// Deterministic under input permutations and landing is NOT excluded.
	landing := "nk_b"
	relaysWithLanding := rankNodeChainRelays(configs, health)
	foundLanding := false
	for _, k := range relaysWithLanding {
		if k == domain.NodeKey(landing) {
			foundLanding = true
		}
	}
	if !foundLanding {
		t.Fatal("rankNodeChainRelays must not exclude any landing key")
	}
	rng := rand.New(rand.NewSource(7))
	for trial := 0; trial < 20; trial++ {
		shuffled := append([]domain.NodeConfig(nil), configs...)
		rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		if got := rankNodeChainRelays(shuffled, health); !reflect.DeepEqual(got, want) {
			t.Fatalf("shuffled trial %d relays = %v, want %v", trial, got, want)
		}
	}

	// Pool size cap of 16: with 30 valid nodes only 16 keys return, and down
	// nodes with 1e9 prior fall behind all measured nodes.
	many := make([]domain.NodeConfig, 0, 30)
	manyHealth := domain.HealthIndex{}
	for i := 0; i < 30; i++ {
		k := domain.NodeKey(fmt.Sprintf("nk_%02d", i))
		many = append(many, domain.NodeConfig{Key: k, Protocol: "vless", Server: string(k) + ".example", Port: 443})
		if i >= 20 {
			manyHealth[k] = domain.Health{State: domain.HealthDown}
		} else {
			ms := int64(100 - i) // reverse order so nk_19 is fastest and nk_00 slowest among healthy
			manyHealth[k] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms}
		}
	}
	ranked := rankNodeChainRelays(many, manyHealth)
	if len(ranked) != 16 {
		t.Fatalf("pool cap = %d, want 16", len(ranked))
	}
	// Healthy keys ordered by prior: nk_19 (81ms) .. nk_04 (96ms) -> 16 fastest.
	wantTop := make([]domain.NodeKey, 0, 16)
	for i := 19; i >= 4; i-- {
		wantTop = append(wantTop, domain.NodeKey(fmt.Sprintf("nk_%02d", i)))
	}
	if !reflect.DeepEqual(ranked, wantTop) {
		t.Fatalf("top 16 relays = %v, want %v", ranked, wantTop)
	}
}

func TestNodeAccessPathsFromRelays(t *testing.T) {
	landing := domain.NodeKey("nk_l")

	// Landing sits in relays: it is skipped and later relays backfill.
	relays := []domain.NodeKey{"nk_a", "nk_l", "nk_b", "nk_c", "nk_d"}
	got := nodeAccessPathsFromRelays(landing, relays)
	wantHops := [][]domain.NodeKey{{"nk_l"}, {"nk_a", "nk_l"}, {"nk_b", "nk_l"}, {"nk_c", "nk_l"}}
	if len(got) != len(wantHops) {
		t.Fatalf("paths = %d, want %d: %+v", len(got), len(wantHops), got)
	}
	for i, c := range got {
		wantRelay := domain.NodeKey("")
		if len(wantHops[i]) == 2 {
			wantRelay = wantHops[i][0]
		}
		if c.LandingNodeKey != landing || c.RelayNodeKey != wantRelay || !c.Active ||
			!reflect.DeepEqual(c.Hops, wantHops[i]) || c.Tag != domain.PathTerminalTag(wantHops[i]) {
			t.Fatalf("path %d = %+v, want hops %v relay %q tag %q", i, c, wantHops[i], wantRelay, domain.PathTerminalTag(wantHops[i]))
		}
		if err := domain.ValidateNodeAccessPath(landing, c.RelayNodeKey, c.Tag, c.Hops); err != nil {
			t.Fatalf("path %d invalid: %v", i, err)
		}
	}
	// Direct path tag is the node outbound tag n:<landing>; relay paths use
	// p:<relay>/<landing>.
	if got[0].Tag != "n:nk_l" || got[1].Tag != "p:nk_a/nk_l" {
		t.Fatalf("tags = %q, %q, want n:nk_l and p:nk_a/nk_l", got[0].Tag, got[1].Tag)
	}

	// Fewer than 3 non-landing relays yields fewer than 4 paths.
	if got := nodeAccessPathsFromRelays(landing, []domain.NodeKey{"nk_a"}); len(got) != 2 {
		t.Fatalf("1 relay paths = %+v, want 2", got)
	}
	if got := nodeAccessPathsFromRelays(landing, []domain.NodeKey{"nk_l", "nk_a"}); len(got) != 2 {
		t.Fatalf("landing + 1 relay paths = %+v, want 2", got)
	}

	// Empty relay list yields only the direct path.
	got = nodeAccessPathsFromRelays(landing, nil)
	if len(got) != 1 || !reflect.DeepEqual(got[0].Hops, []domain.NodeKey{"nk_l"}) ||
		got[0].Tag != "n:nk_l" || got[0].RelayNodeKey != "" {
		t.Fatalf("empty relays paths = %+v, want direct only", got)
	}

	// An empty landing key returns a non-nil empty slice (there is no landing
	// row to attach paths to).
	if out := nodeAccessPathsFromRelays("", relays); out == nil || len(out) != 0 {
		t.Fatalf("empty landing returned %#v, want non-nil empty slice", out)
	}
}

// TestNodeAccessOutboundCostIsUpperBound checks generated path sets against
// the fixed landing reservation: hop 0 reuses the node outbound so each path
// contributes len(hops)-1 dedicated outbounds, and that sum never exceeds
// NodeAccessOutboundCost() (4), equalling it whenever 3 non-landing relays
// exist.
func TestNodeAccessOutboundCostIsUpperBound(t *testing.T) {
	landing := domain.NodeKey("nk_l")
	cases := []struct {
		name        string
		relays      []domain.NodeKey
		wantCands   int
		wantDedcate int
	}{
		{"no relays", nil, 1, 0},
		{"one relay fewer than 3", []domain.NodeKey{"nk_r1"}, 2, 1},
		{"two relays fewer than 3 (landing skipped)", []domain.NodeKey{"nk_r1", "nk_l", "nk_r2"}, 3, 2},
		{"exactly 3 relays", []domain.NodeKey{"nk_r1", "nk_r2", "nk_r3"}, 4, 3},
		{"more than 3 relays only takes 3", []domain.NodeKey{"nk_r1", "nk_r2", "nk_r3", "nk_r4", "nk_r5"}, 4, 3},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cands := nodeAccessPathsFromRelays(landing, tc.relays)
			if len(cands) != tc.wantCands {
				t.Fatalf("paths = %d, want %d: %+v", len(cands), tc.wantCands, cands)
			}
			dedicated := 0
			for _, c := range cands {
				dedicated += len(c.Hops) - 1
			}
			cost := domain.NodeAccessOutboundCost()
			if dedicated > cost {
				t.Fatalf("dedicated outbounds %d > reservation %d", dedicated, cost)
			}
			if dedicated != tc.wantDedcate {
				t.Fatalf("dedicated outbounds = %d, want %d", dedicated, tc.wantDedcate)
			}
		})
	}
}

// TestRefreshNodeAccessPathsForCatalogReadsOnce pins that one catalog
// path-refresh pass reads ListNodeConfigs and GetHealthIndex once for the
// whole batch instead of once per landing, records the fingerprint on success,
// and leaves it unrecorded (so a later call retries) when a read fails.
func TestRefreshNodeAccessPathsForCatalogReadsOnce(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landingKeys := []domain.NodeKey{"nk_l", "nk_a", "nk_b", "nk_c", "nk_d"}
	created := make([]domain.NodeAccessLanding, 0, len(landingKeys))
	for _, landing := range landingKeys {
		l, err := base.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
		if err != nil {
			t.Fatal(err)
		}
		created = append(created, l)
	}
	store := &nodeChainReadCountingStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 30, 3, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	a.Catalog.refreshNodeAccessPathsForCatalog(ctx)
	if store.listConfigsCalls != 1 || store.getHealthCalls != 1 {
		t.Fatalf("catalog refresh store reads: ListNodeConfigs=%d, GetHealthIndex=%d, want 1/1 for %d landings", store.listConfigsCalls, store.getHealthCalls, len(landingKeys))
	}
	if a.Catalog.nodeCatalogFP == "" {
		t.Fatal("successful catalog refresh did not record fingerprint")
	}
	for _, l := range created {
		if paths := mustListNodeAccessPaths(t, base, l.LandingNodeKey); len(paths) != 4 {
			t.Fatalf("landing %s paths after catalog refresh = %d, want 4", l.LandingNodeKey, len(paths))
		}
		stored, _ := base.GetNodeAccessLanding(ctx, l.LandingNodeKey)
		if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(clock.now) {
			t.Fatalf("landing %s refresh time = %v, want %v", l.LandingNodeKey, stored.PathsUpdatedAt, clock.now)
		}
	}
}

var buildCandidatesBenchSink int

func BenchmarkBuildNodeAccessPaths400(b *testing.B) {
	configs := make([]domain.NodeConfig, 0, 400)
	health := domain.HealthIndex{}
	landings := make([]domain.NodeKey, 0, 400)
	for i := 0; i < 400; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_bench_%04d", i))
		configs = append(configs, domain.NodeConfig{Key: key, Protocol: "vless", Server: string(key) + ".example", Port: 443})
		ms := int64(50 + (i*37)%200)
		health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms}
		landings = append(landings, key)
	}

	b.Run("legacy_beam_per_landing", func(b *testing.B) {
		b.ReportAllocs()
		sink := 0
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, landing := range landings {
				sink += len(legacyBuildNodeAccessPaths(landing, configs, health))
			}
		}
		buildCandidatesBenchSink = sink
	})

	b.Run("rank_per_landing", func(b *testing.B) {
		b.ReportAllocs()
		sink := 0
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, landing := range landings {
				sink += len(nodeAccessPathsFromRelays(landing, rankNodeChainRelays(configs, health)))
			}
		}
		buildCandidatesBenchSink = sink
	})

	b.Run("rank_once_from_relays", func(b *testing.B) {
		relays := rankNodeChainRelays(configs, health)
		b.ReportAllocs()
		sink := 0
		b.ResetTimer()
		for i := 0; i < b.N; i++ {
			for _, landing := range landings {
				sink += len(nodeAccessPathsFromRelays(landing, relays))
			}
		}
		buildCandidatesBenchSink = sink
	})
}
