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
// (1 candidate x (NodeAccessMaxHops 3 - 1) = 2) per node-access landing: each
// landing materializes at most one active path (the single winning chain), so
// the worst case is a three-hop path [R1, R2, landing] whose two dedicated p:
// outbounds fit the per-landing reservation. The fixture seeds
// maxLandings = app.NodeAccessMaxLandings = 2048 landings through the store
// exactly as the node-access service does; they reserve 2048 x 2 = 4096
// outbounds, i.e. the entire budget. Each landing gets the densest single
// three-hop path [relay_i, relay_(i+1), landing]; hop-1 tags are shared by
// several landings while hop-2 tags are unique per landing, so the deduplicated
// spec stays within the 4096 budget.
func TestNodeAccessBudgetReservesShortHopsActualOutbounds(t *testing.T) {
	ctx := context.Background()
	start := time.Now()
	// Reserved per landing: 1 candidate x (NodeAccessMaxHops - 1) = 2.
	const perLanding = 1 * (domain.NodeAccessMaxHops - 1)
	if perLanding != 2 {
		t.Fatalf("per-landing reservation = %d, want 2", perLanding)
	}
	maxLandings := app.NodeAccessMaxLandings // 2048
	if maxLandings != 2048 {
		t.Fatalf("NodeAccessMaxLandings = %d, want 2048", maxLandings)
	}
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

	at := time.Now().UTC()
	for i := 0; i < maxLandings; i++ {
		landing := domain.NodeKey(fmt.Sprintf("nk_land%d", i))
		r1 := relays[i%len(relays)]
		r2 := relays[(i+1)%len(relays)]
		hops := []domain.NodeKey{r1, r2, landing}
		created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
		if err != nil {
			t.Fatal(err)
		}
		// The store keeps exactly one active path per landing.
		path := domain.NodeAccessPath{
			LandingNodeKey: created.LandingNodeKey,
			RelayNodeKey:   hops[0],
			Hops:           hops,
			Tag:            domain.PathTerminalTag(hops),
			Active:         true,
		}
		if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{path}, &at); err != nil {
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

	totalReservation := len(beforeLandings) * perLanding

	// Dedicated outbounds per landing: a single three-hop path emits one
	// p:<r1>/<r2> tag (shared across landings) and one unique
	// p:<r1>/<r2>/<landing> tag, for 2 hop tags per landing.
	pairTags := map[string]struct{}{}
	totalReservedBySpec := 0
	for _, l := range beforeLandings {
		landing := l.LandingNodeKey
		paths, err := st.ListNodeAccessPaths(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		if len(paths) != 1 {
			t.Fatalf("landing %s active paths = %d, want exactly 1", landing, len(paths))
		}
		hops := paths[0].Hops
		perLandingTags := map[string]struct{}{}
		for hop := 1; hop < len(hops); hop++ {
			tag := domain.PathHopTag(hops, hop)
			if tag == "" {
				t.Fatalf("landing %s produced empty hop tag for %v", landing, hops)
			}
			if _, ok := byTag[tag]; !ok {
				t.Fatalf("landing %s path outbound %s missing from spec", landing, tag)
			}
			perLandingTags[tag] = struct{}{}
			if hop == 1 {
				pairTags[tag] = struct{}{}
			}
		}
		perLandingDedicated := len(perLandingTags)
		if perLandingDedicated != perLanding {
			t.Fatalf("landing %s dedicated outbounds = %d, want %d (worst-case three-hop path)", landing, perLandingDedicated, perLanding)
		}
		totalReservedBySpec += perLandingDedicated
	}
	if totalReservedBySpec != totalReservation {
		t.Fatalf("sum of per-landing dedicated outbounds = %d, want reservation %d", totalReservedBySpec, totalReservation)
	}
	// The spec deduplicates the shared hop-1 pair tags: actual p: outbounds are
	// the 2048 unique terminal tags plus the distinct pair tags.
	wantDedicated := maxLandings + len(pairTags)
	if dedicated != wantDedicated {
		t.Fatalf("actual dedicated p: outbounds = %d, want %d unique terminals + %d shared pair tags", dedicated, maxLandings, len(pairTags))
	}
	if dedicated > totalReservedBySpec {
		t.Fatalf("deduplicated spec outbounds %d > sum of per-landing outbounds %d", dedicated, totalReservedBySpec)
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
