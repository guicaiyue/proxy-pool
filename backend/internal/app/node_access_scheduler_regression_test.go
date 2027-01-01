package app

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func schedulerObs(ms int64, at time.Time, managed bool, tag string) domain.EffectivePathObservation {
	v := ms
	return domain.EffectivePathObservation{
		Known: true, Usable: true, Managed: managed, LatencyFresh: true,
		LatencyMS: &v, CheckedAt: &at, Tag: tag,
	}
}

func schedulerTransitObs(ms int64, at time.Time, tag string) domain.EffectivePathObservation {
	ep := schedulerObs(ms, at, true, tag)
	ep.Transit = true
	return ep
}

func schedulerServiceEntry(cfg domain.NodeConfig, at time.Time, statuses map[string]domain.ReachabilityStatus) domain.ServiceIndexEntry {
	return domain.ServiceIndexEntry{
		CheckedAt: at, ExitIP: cfg.ExitIP, ExitCountry: cfg.ExitCountry, Fresh: true,
		Statuses: statuses,
	}
}

func schedulerSetService(rt *nodeAccessRoutingEngine, cfg domain.NodeConfig, at time.Time, statuses map[string]domain.ReachabilityStatus) {
	if rt.view.Services == nil {
		rt.view.Services = domain.ServiceIndex{}
	}
	rt.view.Services[cfg.Key] = schedulerServiceEntry(cfg, at, statuses)
}

func TestNodeAccessTransitAdmissionAndRevocation(t *testing.T) {
	ctx := context.Background()
	st := newMemStore()
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	now := clock.now
	cfg := domain.NodeConfig{Key: "nk_0", Name: "nk_0", Protocol: "vless", Server: "nk_0.example", Port: 443, Country: "JP", ExitCountry: "JP", ExitIP: "1.1.1.1", SourceIDs: []int64{1}}
	relay := domain.NodeConfig{Key: "nk_1", Name: "nk_1", Protocol: "vless", Server: "nk_1.example", Port: 443, Country: "ZZ", ExitCountry: "ZZ", ExitIP: "1.1.1.2", SourceIDs: []int64{1}}
	st.configs = []domain.NodeConfig{cfg, relay}
	lat := int64(300)
	lat1 := int64(90)
	st.health["nk_0"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, CheckedAt: &now}
	st.health["nk_1"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat1, CheckedAt: &now}
	rt.view = RoutingView{
		Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{"nk_0": true, "nk_1": true},
		Nodes: nodeRoutesFromConfigs(st.configs),
		Effective: map[domain.NodeKey]domain.EffectivePathObservation{
			"nk_0": schedulerObs(300, now, false, ""),
			"nk_1": schedulerObs(90, now, false, ""),
		},
	}
	st.entries = []domain.Entry{{ID: 1, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100), RequiredServices: []string{"openai"}}}}
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass})
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	pool := func() []EntryCandidateRow {
		t.Helper()
		p, err := a.Entries.Candidates(ctx, 1)
		if err != nil {
			t.Fatal(err)
		}
		return p.Items
	}
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool with direct 300 > 100 = %+v, want empty", got)
	}
	l, err := st.GetNodeAccessLanding(ctx, "nk_0")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "nk_0", l.Revision, measuredTestPaths("nk_0", "nk_1"), &now); err != nil {
		t.Fatal(err)
	}
	cands, err := st.ListNodeAccessPaths(ctx, "nk_0")
	if err != nil {
		t.Fatal(err)
	}
	var transitTag string
	for _, c := range cands {
		if len(c.Hops) > 1 {
			transitTag = c.Tag
			break
		}
	}
	if transitTag == "" {
		t.Fatalf("landing paths have no transit path: %+v", cands)
	}
	v70 := int64(70)
	if err := st.SetNodeAccessPathHealth(ctx, "nk_0", transitTag, domain.NodeAccessPathHealth{State: domain.HealthHealthy, LatencyMS: &v70, SuccessCount: 2, SampleCount: 2, CheckedAt: &now}); err != nil {
		t.Fatal(err)
	}
	rt.view.Effective["nk_0"] = schedulerTransitObs(70, now, transitTag)
	if got := pool(); len(got) != 1 || got[0].LatencyMS == nil || *got[0].LatencyMS != 70 || got[0].PathType != "transit" {
		t.Fatalf("pool with fresh transit 70 = %+v, want transit candidate at 70ms", got)
	}
	// Revoke the transit: the effective path falls back to direct 300, which
	// is over the limit; the old 70 ms must not be reused.
	rt.view.Effective["nk_0"] = schedulerObs(300, now, false, "")
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool after transit revocation = %+v, want empty", got)
	}
	// Sample expiry: even a managed 70 ms observation with stale freshness is
	// not admitted.
	stale := schedulerTransitObs(70, now, transitTag)
	stale.LatencyFresh = false
	rt.view.Effective["nk_0"] = stale
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool with expired transit sample = %+v, want empty", got)
	}
	// A service failure blocks admission even with a fresh 70 ms path.
	rt.view.Effective["nk_0"] = schedulerTransitObs(70, now, transitTag)
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityFail})
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool with failed service = %+v, want empty", got)
	}
	schedulerSetService(rt, cfg, now, map[string]domain.ReachabilityStatus{"openai": domain.ReachabilityPass})
	if got := pool(); len(got) != 1 {
		t.Fatalf("pool after service pass = %+v, want 1", got)
	}
	// Losing the active engine outbound (generation without the node) also
	// removes admission until the outbound is present again.
	rt.view.Outbounds = map[domain.NodeKey]bool{}
	delete(rt.view.Effective, "nk_0")
	if got := pool(); len(got) != 0 {
		t.Fatalf("pool without engine outbound/effective path = %+v, want empty", got)
	}
	rt.view.Outbounds = map[domain.NodeKey]bool{"nk_0": true, "nk_1": true}
	rt.view.Effective["nk_0"] = schedulerTransitObs(70, now, transitTag)
	if got := pool(); len(got) != 1 {
		t.Fatalf("pool after engine outbound restored = %+v, want 1", got)
	}
}
