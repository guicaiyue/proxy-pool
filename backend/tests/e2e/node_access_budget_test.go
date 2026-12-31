//go:build e2e

package e2e

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/singbox"
	"github.com/guicaiyue/proxy-pool/backend/internal/adapters/store"
	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
	"github.com/guicaiyue/proxy-pool/backend/internal/runtime"
)

func recheckBudgetApp(t *testing.T, keys ...string) (*app.App, *store.Store) {
	t.Helper()
	dir := t.TempDir()
	st, err := store.Open(dir)
	if err != nil {
		t.Fatalf("store.Open: %v", err)
	}
	t.Cleanup(func() {
		if err := st.Close(); err != nil {
			t.Errorf("close store: %v", err)
		}
	})
	ctx := context.Background()
	opts := domain.DefaultSourceOptions()
	opts.UserAgent = "test-agent"
	src, err := st.CreateSource(ctx, domain.Source{
		Name: "test", URL: "https://example.test/test", Kind: domain.SourceKindURL, Enabled: true,
		Schedule: domain.SourceSchedule{IntervalSeconds: 3600}, Priority: 1, Options: opts, Headers: map[string]string{},
	})
	if err != nil {
		t.Fatal(err)
	}
	records := make([]domain.NodeRecord, 0, len(keys))
	for _, k := range keys {
		server := k + ".example"
		sec := domain.Security{Type: "tls", SNI: server}.Normalize()
		cfg := map[string]any{
			"type": "trojan", "server": server, "server_port": 443, "password": "pass",
			"tls": map[string]any{"enabled": true, "server_name": server},
		}
		records = append(records, domain.NodeRecord{NodeConfig: domain.NodeConfig{
			Key: domain.NodeKey("nk_" + k), Name: k, Protocol: "trojan", Server: server, Port: 443,
			Transport: domain.Transport{}, Security: sec, Tags: []string{}, SourceIDs: []int64{}, Config: cfg,
		}})
	}
	run, err := st.CreateSourceRun(ctx, domain.SourceRun{
		SourceID: src.ID, State: domain.SourceRunApplied, Trigger: "manual", StartedAt: time.Now().UTC(),
		NodeCount: len(records), CandidateNodes: records,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ApplySourceRun(ctx, src.ID, run.ID); err != nil {
		t.Fatal(err)
	}
	// No Engine is wired: this fixture only needs the budget gate and catalog
	// writes to stay fast, then builds one real engine spec at the end.
	a, err := app.New(app.Deps{Store: st, Clock: wallClock{}})
	if err != nil {
		t.Fatal(err)
	}
	return a, st
}

// TestNodeAccessBudgetReservesShortHopsActualOutbounds keeps the evidence-based
// 4096 budget and reserves the fixed managed outbound cost
// (NodeAccessCandidateLimit 4 x (NodeAccessMaxHops 2 - 1) = 4) per node-access
// landing. Entries and accounts no longer reference paths explicitly, so the
// shared budget is consumed by node-access landings. The fixture seeds
// maxLandings = app.NodeAccessMaxLandings = 1024 landings through the store
// exactly as the node-access service does; they reserve 1024 x 4 = 4096
// outbounds, i.e. the entire budget. Each landing is then given the maximum 4
// paths of the managed shape — one direct [landing] path (1 hop) plus three
// [relay, landing] paths (2 hops each) — which is exactly what candidate
// generation produces. Because hop 0 reuses n:<h0> and dedicated p: outbounds
// are deduplicated by path-content tag, each landing occupies 3 x 1 = 3
// dedicated outbounds, which never exceeds its 4-outbound reservation, and the
// sum across all 1024 landings (3072) stays within the 4096 budget.
func TestNodeAccessBudgetReservesShortHopsActualOutbounds(t *testing.T) {
	ctx := context.Background()
	start := time.Now()
	// Reserved per landing: NodeAccessCandidateLimit x (NodeAccessMaxHops - 1) = 4.
	perLanding := domain.NodeAccessOutboundCost()
	if perLanding != 4 {
		t.Fatalf("NodeAccessOutboundCost() = %d, want 4", perLanding)
	}
	maxLandings := app.NodeAccessMaxLandings // 1024
	if maxLandings*perLanding != app.NodeAccessOutboundBudget {
		t.Fatalf("NodeAccessMaxLandings x perLanding = %d x %d = %d, want budget %d",
			maxLandings, perLanding, maxLandings*perLanding, app.NodeAccessOutboundBudget)
	}
	// A node-access landing is unique per landing node, so the fixture needs
	// one landing node per landing plus three shared transit nodes.
	relays := []domain.NodeKey{"nk_t0", "nk_t1", "nk_t2"}
	keys := make([]string, 0, maxLandings+len(relays))
	for i := 0; i < maxLandings; i++ {
		keys = append(keys, fmt.Sprintf("land%d", i))
	}
	for _, r := range relays {
		keys = append(keys, strings.TrimPrefix(string(r), "nk_"))
	}
	a, st := recheckBudgetApp(t, keys...)

	// Each landing gets at most 4 paths: 1 direct [landing] (1 hop) and 3
	// transit [relay, landing] (2 hops each). CreateNodeAccessLandingWithPaths
	// writes the landing and its paths atomically, modeling the densest managed
	// path set.
	for i := 0; i < maxLandings; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_land%d", i))
		hopSets := [][]domain.NodeKey{{landing}}
		for _, relay := range relays {
			hopSets = append(hopSets, []domain.NodeKey{relay, landing})
		}
		_, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, time.Now().UTC(), func(created domain.NodeAccessLanding) []domain.NodeAccessPath {
			out := make([]domain.NodeAccessPath, 0, len(hopSets))
			for _, hops := range hopSets {
				relay := domain.NodeKey("")
				if len(hops) > 1 {
					relay = hops[0]
				}
				out = append(out, domain.NodeAccessPath{
					LandingNodeKey: created.LandingNodeKey,
					RelayNodeKey:   relay,
					Hops:           hops,
					Tag:            domain.PathTerminalTag(hops),
					Active:         true,
				})
			}
			return out
		})
		if err != nil {
			t.Fatalf("seed node access landing %d: %v", i, err)
		}
	}
	beforeLandings, err := st.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeLandings) != maxLandings {
		t.Fatalf("seeded node access landings = %d, want %d", len(beforeLandings), maxLandings)
	}
	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	cfgs, err := st.ListNodeConfigs(ctx)
	if err != nil {
		t.Fatal(err)
	}
	m := runtime.NewManager(singbox.NewBuilder(), runtime.Options{})
	defer func() { _ = m.Close() }()
	spec, err := m.BuildSpec(app.EngineInput{Policy: policy, Nodes: cfgs})
	if err != nil {
		t.Fatal(err)
	}
	byTag := make(map[string]domain.OutboundSpec, len(spec.Outbounds))
	dedicated := 0
	for _, ob := range spec.Outbounds {
		byTag[ob.Tag] = ob
		if strings.HasPrefix(ob.Tag, "p:") {
			dedicated++
		}
	}

	totalReservation := 0
	for _, l := range beforeLandings {
		cost := domain.NodeAccessOutboundCost()
		if cost != perLanding {
			t.Fatalf("landing %s NodeAccessOutboundCost() = %d, want %d", l.LandingNodeKey, cost, perLanding)
		}
		totalReservation += cost
	}
	if totalReservation != maxLandings*perLanding || totalReservation != app.NodeAccessOutboundBudget {
		t.Fatalf("total reservation = %d, want maxLandings x perLanding = budget = %d", totalReservation, app.NodeAccessOutboundBudget)
	}

	// Dedicated outbounds per landing are computed from the fixed paths
	// [landing] (0) and [relay, landing] (1 each -> 3 total).
	expectedDedicatedPerLanding := len(relays) * (domain.NodeAccessMaxHops - 1) // 3
	totalReservedBySpec := 0
	for _, l := range beforeLandings {
		landing := l.LandingNodeKey
		perLandingTags := map[string]struct{}{}
		paths := [][]domain.NodeKey{{landing}}
		for _, relay := range relays {
			paths = append(paths, []domain.NodeKey{relay, landing})
		}
		for _, hops := range paths {
			for hop := 1; hop < len(hops); hop++ {
				tag := domain.PathHopTag(hops, hop)
				if tag == "" {
					t.Fatalf("landing %s produced empty hop tag for %v", landing, hops)
				}
				if _, ok := byTag[tag]; !ok {
					t.Fatalf("landing %s path outbound %s missing from spec", landing, tag)
				}
				perLandingTags[tag] = struct{}{}
			}
		}
		perLandingDedicated := len(perLandingTags)
		if perLandingDedicated != expectedDedicatedPerLanding {
			t.Fatalf("landing %s dedicated outbounds = %d, want %d", landing, perLandingDedicated, expectedDedicatedPerLanding)
		}
		if limit := domain.NodeAccessOutboundCost(); perLandingDedicated > limit {
			t.Fatalf("landing %s dedicated outbounds = %d > NodeAccessOutboundCost %d", landing, perLandingDedicated, limit)
		}
		totalReservedBySpec += perLandingDedicated
	}
	if totalReservedBySpec > totalReservation {
		t.Fatalf("sum of per-landing dedicated outbounds = %d > total reservation %d", totalReservedBySpec, totalReservation)
	}
	wantDedicated := maxLandings * expectedDedicatedPerLanding
	if totalReservedBySpec != wantDedicated {
		t.Fatalf("sum of per-landing dedicated outbounds = %d, want %d x %d = %d", totalReservedBySpec, maxLandings, expectedDedicatedPerLanding, wantDedicated)
	}
	if dedicated > totalReservedBySpec {
		t.Fatalf("deduplicated spec outbounds %d > sum of per-landing outbounds %d", dedicated, totalReservedBySpec)
	}
	if dedicated != wantDedicated {
		t.Fatalf("actual dedicated p: outbounds = %d, want %d (3 per landing)", dedicated, wantDedicated)
	}
	if dedicated > app.NodeAccessOutboundBudget {
		t.Fatalf("actual candidate outbounds = %d > budget %d", dedicated, app.NodeAccessOutboundBudget)
	}
	if totalReservedBySpec > app.NodeAccessOutboundBudget {
		t.Fatalf("sum of per-landing p: outbounds = %d > budget %d", totalReservedBySpec, app.NodeAccessOutboundBudget)
	}
	t.Logf("managed budget check: landings=%d totalReservation=%d budget=%d totalDedicatedByLanding=%d specPDedicated=%d elapsed=%s",
		maxLandings, totalReservation, app.NodeAccessOutboundBudget, totalReservedBySpec, dedicated, time.Since(start).Round(time.Millisecond))
}
