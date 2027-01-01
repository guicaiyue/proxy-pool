package app

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// mustDiscoveryLandings lists the stored landing rows.
func mustDiscoveryLandings(t *testing.T, st *memStore) []domain.NodeAccessLanding {
	t.Helper()
	landings, err := st.ListNodeAccessLandings(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	return landings
}

func mixedPriorityDiscoveryFixture(t *testing.T, count, slow int) (*memStore, *nodeAccessRoutingEngine, *App, *fixedClock) {
	t.Helper()
	st := newMemStore()
	st.entries = []domain.Entry{{ID: 1, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}, MaxLatencyMS: int64Ptr(100)}}}
	rt := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	a, clock := newNodeProbeApp(t, st, newNodeFakeProber(), rt)
	rt.view = RoutingView{Loaded: true, Health: st.health, Outbounds: map[domain.NodeKey]bool{}, Effective: map[domain.NodeKey]domain.EffectivePathObservation{}}
	for i := 0; i < count; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		st.configs = append(st.configs, domain.NodeConfig{Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}})
		ms := int64(300)
		if i >= slow {
			ms = 90
		}
		at := clock.now
		st.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: &at}
		rt.view.Outbounds[key] = true
		rt.view.Effective[key] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyFresh: true, LatencyMS: &ms, CheckedAt: &at}
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
	return st, rt, a, clock
}

// setDiscoveryTransitSamples writes a fresh transit sample to every materialized
// path of every landing. Direct paths keep the seeded direct baseline; transit
// paths use transitByLanding when present, otherwise 500ms (over every port
// limit used by these tests), and the effective observation is switched to
// transit only for the explicitly improved landings.
func setDiscoveryTransitSamples(t *testing.T, st *memStore, rt *nodeAccessRoutingEngine, now time.Time, transitByLanding map[domain.NodeKey]int64, improved map[domain.NodeKey]bool, relays ...domain.NodeKey) {
	t.Helper()
	if len(relays) == 0 {
		relays = []domain.NodeKey{"nk_000", "nk_001", "nk_002"}
	}
	ctx := context.Background()
	landings, err := st.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range landings {
		landing := l.LandingNodeKey
		paths, err := st.ListNodeAccessPaths(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		directMS, haveDirect := int64(0), false
		if h, ok := st.health[landing]; ok && h.LatencyMS != nil {
			directMS, haveDirect = *h.LatencyMS, true
		}
		// This helper supplies already-compared fixture paths explicitly; reconcile
		// itself creates only an unranked direct path.
		if _, tested := transitByLanding[landing]; tested && l.PathsUpdatedAt == nil {
			paths = measuredTestPaths(landing, relays...)
			if improved[landing] && len(paths) > 1 {
				paths[0].ScanRank, paths[1].ScanRank = paths[1].ScanRank, paths[0].ScanRank
			}
			if _, err := st.ReplaceNodeAccessPaths(ctx, landing, l.Revision, paths, &now); err != nil {
				t.Fatal(err)
			}
		}
		for _, cand := range paths {
			ms := directMS
			if !haveDirect {
				ms = 500
			}
			if len(cand.Hops) > 1 {
				ms = 500
				if v, ok := transitByLanding[landing]; ok {
					ms = v
				}
				if improved[landing] {
					v := ms
					rt.view.Effective[landing] = domain.EffectivePathObservation{Known: true, Usable: true, Managed: true, Transit: true, LatencyFresh: true, LatencyMS: &v, CheckedAt: &now, Tag: cand.Tag}
				}
			}
			latency := ms
			if err := st.SetNodeAccessPathHealth(ctx, landing, cand.Tag, domain.NodeAccessPathHealth{State: domain.HealthHealthy, LatencyMS: &latency, SuccessCount: 2, SampleCount: 2, CheckedAt: &now}); err != nil {
				t.Fatal(err)
			}
		}
	}
}

func TestNodeAccessServiceRetestContinuesAfterPathPasses(t *testing.T) {
	ctx := context.Background()
	entry := failoverEntryWithLimit(100)
	entry.Filter.Countries = []string{"SG"}
	entry.Filter.RequiredServices = []string{"anthropic"}
	// No account: the landing is a potential-pool node, the same queue the
	// review's 130-node churn case exercises.
	fx := newFailoverFixture(t, entry, nil, func(view *RoutingView, _ *failoverTestStore) {
		at := view.Effective["nk_c"].CheckedAt
		ms := int64(300)
		view.Health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: at}
		view.Effective["nk_c"] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyMS: &ms, LatencyFresh: true, CheckedAt: at}
		view.Services = domain.ServiceIndex{}
	})
	st := newReachabilityTestStore()
	seedReachabilityNode(st, "nk_c", false)
	p := newReachabilityTestProber()
	reach := newReachabilityTestApp(t, st, p, newReachabilityTestEngine("nk_c"), fx.clock)
	fx.svc.SetReachability(reach.Reachability)

	if err := fx.svc.RetestOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if p.nodeCalls("nk_c") != 0 {
		t.Fatalf("service probed before path passed: calls=%d", p.nodeCalls("nk_c"))
	}

	ms := int64(65)
	fx.engine.view.Health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: &ms, CheckedAt: &fx.clock.now}
	fx.engine.view.Effective["nk_c"] = domain.EffectivePathObservation{Known: true, Usable: true, LatencyMS: &ms, LatencyFresh: true, CheckedAt: &fx.clock.now}
	if err := fx.svc.RetestOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if p.nodeCalls("nk_c") == 0 {
		t.Fatal("service retest stopped after the path passed")
	}
	rec, ok := st.record("nk_c")
	if !ok || rec.Status != domain.ReachabilityPass {
		t.Fatalf("service retest record = %+v ok=%v, want fresh pass", rec, ok)
	}
}

func TestNodeAccessMeasureNowDoesNotReportEmptyProbe(t *testing.T) {
	_, _, a, _ := mixedPriorityDiscoveryFixture(t, 8, 8)
	prober := newNodeFakeProber()
	prober.outcomes["n:nk_000"] = ProbeOutcome{Error: "engine not ready"}
	a.Probes.prober = prober
	res, err := a.NodeAccess.MeasureNow(context.Background(), "nk_000")
	if err != nil {
		t.Fatal(err)
	}
	if res.Probed || res.WaitingReason == "" || prober.callCount() != 1 {
		t.Fatalf("empty probe result = probed:%v waiting:%q, want explicit waiting", res.Probed, res.WaitingReason)
	}
}

func configureDiscoveryJPNodes(st *memStore, rt *nodeAccessRoutingEngine) {
	for i := range st.configs {
		st.configs[i].ExitIP = fmt.Sprintf("203.0.113.%d", i+1)
		st.configs[i].ExitCountry = "JP"
	}
	rt.view.Nodes = nodeRoutesFromConfigs(st.configs)
}

type joinedZeroSampleProber struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (p *joinedZeroSampleProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.once.Do(func() {
		close(p.started)
		<-p.release
	})
	return ProbeOutcome{Target: target, OK: false, Error: "engine not ready"}, nil
}

// TestNodeAccessProbeOutcomeJoinedZeroSampleIsNotReused pins the manual
// measure outcome when it joins an in-flight chain probe that finishes without
// samples. Reused only says the flight was shared; it must not be reported as
// reusable sample evidence. The prober gate is the controllable sync point.
func TestNodeAccessProbeOutcomeJoinedZeroSampleIsNotReused(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	landing := nodeProbeTestLanding(t, store)
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := &joinedZeroSampleProber{started: make(chan struct{}), release: make(chan struct{})}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	pauseFailoverWake(a)
	leaderDone := make(chan error, 1)
	go func() {
		_, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		leaderDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("leader probe did not start")
	}
	type outcomeResult struct {
		out NodeAccessMeasureResult
		err error
	}
	waiter := make(chan outcomeResult, 1)
	go func() {
		out, err := a.NodeAccess.MeasureNow(ctx, landing.LandingNodeKey)
		waiter <- outcomeResult{out: out, err: err}
	}()
	time.Sleep(20 * time.Millisecond)
	close(prober.release)
	if err := <-leaderDone; err != nil {
		t.Fatalf("leader probe error: %v", err)
	}
	got := <-waiter
	if got.err != nil {
		t.Fatalf("joined probe error: %v", got.err)
	}
	if got.out.Probed || got.out.WaitingReason == "" {
		t.Fatalf("joined zero-sample outcome = %+v, want waiting without a measurement", got.out)
	}
}
