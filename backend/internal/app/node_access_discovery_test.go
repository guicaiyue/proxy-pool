package app

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessMeasureNowAndWake(t *testing.T) {
	ctx := context.Background()
	t.Run("measure now", func(t *testing.T) {
		store := newMemStore()
		store.configs = nodeTestConfigs()
		for _, cfg := range store.configs {
			store.health[cfg.Key] = domain.Health{LatencyMS: int64Ptr(80)}
		}
		prober := newNodeFakeProber()
		a, clock := newNodeProbeApp(t, store, prober, &fakeEngine{})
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
		if got := prober.snapshotCalls(); len(got) != 1 || got[0].NodeKey != "nk_l" || got[0].Tag != "n:nk_l" {
			t.Fatalf("probes = %v, want only the new landing's direct path", got)
		}

		reused, err := a.NodeAccess.MeasureNow(ctx, "nk_l")
		// Reusing the direct sample does not finish the pending relay comparison.
		if err != nil || reused.Probed || reused.Created || reused.WaitingReason != res.WaitingReason || prober.callCount() != 1 {
			t.Fatalf("fresh manual result should be reused: %+v, %v", reused, err)
		}
		clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
		again, err := a.NodeAccess.MeasureNow(ctx, "nk_l")
		if err != nil {
			t.Fatal(err)
		}
		if again.Created || !again.Managed || !again.Probed || prober.callCount() != 2 {
			t.Fatalf("MeasureNow after expiry = %+v, want existing landing + probe", again)
		}
		landingsAfterSecond, err := store.ListNodeAccessLandings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if !again.View.Managed || len(landingsAfterSecond) != len(landingsAfterFirst) {
			t.Fatalf("second MeasureNow changed landing set: %d -> %d", len(landingsAfterFirst), len(landingsAfterSecond))
		}

		// Disabled node: no probe, disabled view.
		store.configs[2].Disabled = true // nk_b
		before := prober.callCount()
		disabled, err := a.NodeAccess.MeasureNow(ctx, "nk_b")
		if err != nil {
			t.Fatalf("MeasureNow disabled: %v", err)
		}
		if disabled.Created || disabled.Managed || disabled.Probed || disabled.View.State != NodeAccessStateDisabled {
			t.Fatalf("disabled MeasureNow = %+v, want disabled view without probe", disabled)
		}
		if after := prober.callCount(); after != before {
			t.Fatalf("disabled MeasureNow probed a landing: %d -> %d", before, after)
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
			store.health[key] = domain.Health{LatencyMS: &lat}
		}
		a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
		// Discovery runs without a slot allocation, even over the publication limit.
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
		if managed != total {
			t.Fatalf("managed after wake = %d, want %d", managed, total)
		}
	})
}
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
		health[r.Key] = domain.Health{}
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
			// nk_c: only a historical (stale) low latency exists → unmeasured, not admitted.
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
	if first.EligibleCount != 3 || first.UnmeasuredCount != 1 || first.OverLimitCount != 1 {
		t.Fatalf("counts = eligible %d unmeasured %d over_limit %d, want 3/1/1", first.EligibleCount, first.UnmeasuredCount, first.OverLimitCount)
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
	if second.EligibleCount != 3 || second.UnmeasuredCount != 1 || second.OverLimitCount != 1 {
		t.Fatalf("service counts = %d/%d/%d, want 3/1/1", second.EligibleCount, second.UnmeasuredCount, second.OverLimitCount)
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
	if third.EligibleCount != 3 || third.UnmeasuredCount != 1 || third.OverLimitCount != 1 {
		t.Fatalf("service-fail counts = %d/%d/%d, want 3/1/1 (services not part of path partition)", third.EligibleCount, third.UnmeasuredCount, third.OverLimitCount)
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
	eligible, unmeasured, overLimit := entryCandidateCounts(candidateView{
		routes: routes, health: health, effective: engine.view.Effective, outbounds: outbounds, outboundsChecked: true,
	}, domain.Filter{})
	if eligible != 4 || unmeasured != 1 || overLimit != 0 {
		t.Fatalf("unbounded counts = %d/%d/%d, want 4/1/0", eligible, unmeasured, overLimit)
	}
}

// TestMeasureNowManagedWritesSampleAndView: a manual measure of a managed
// landing probes its single current path, writes the path sample and node
// target_health, and reports the updated optimized view. The retired
// node.access_measured path-health event is never emitted.
func TestMeasureNowManagedWritesSampleAndView(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	store.health["nk_a"] = domain.Health{LatencyMS: int64Ptr(40)}
	landing := domain.NodeKey("nk_l")
	clock := &fixedClock{now: time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)}
	transit := testPath(landing, "nk_a", landing)
	if _, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, clock.now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return []domain.NodeAccessPath{transit}
	}); err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths: %v", err)
	}

	prober := newNodeFakeProber()
	prober.outcomes[transit.Tag] = ProbeOutcome{OK: true, LatencyMS: 80, At: clock.now}
	a, probeClock := newNodeProbeApp(t, store, prober, &fakeEngine{})
	probeClock.now = clock.now

	res, err := a.NodeAccess.MeasureNow(ctx, landing)
	if err != nil {
		t.Fatalf("MeasureNow: %v", err)
	}
	if !res.Probed || !res.Managed {
		t.Fatalf("MeasureNow result = %+v, want managed and probed", res)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{transit.Tag}) {
		t.Fatalf("probe calls = %v, want the single current transit path", got)
	}
	paths := mustListNodeAccessPaths(t, store, landing)
	if len(paths) != 1 || paths[0].Tag != transit.Tag || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 80 ||
		paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(clock.now) {
		t.Fatalf("path sample after MeasureNow = %+v", paths)
	}
	if h := store.health[landing]; h.LatencyMS == nil || *h.LatencyMS != 80 || h.FailStreak != 0 || h.CheckedAt == nil || !h.CheckedAt.Equal(clock.now) {
		t.Fatalf("node health after MeasureNow = %+v", h)
	}
	if res.View.State != NodeAccessStateOptimized || res.View.ReasonCode != NodeAccessReasonPrimaryRetained {
		t.Fatalf("view state/reason = %s/%s, want optimized/primary_retained", res.View.State, res.View.ReasonCode)
	}
	if res.View.Current == nil || res.View.Current.Tag != transit.Tag || res.View.TransitBestMS == nil || *res.View.TransitBestMS != 80 || res.View.TransitMeasured != 1 {
		t.Fatalf("view after MeasureNow = %+v", res.View)
	}
	for _, e := range store.events {
		if e.Type == domain.EventNodeAccessMeasured {
			t.Fatalf("retired node.access_measured event emitted: %+v", e)
		}
	}
}
