package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessHealth builds one measured candidate health record.
func nodeAccessHealth(ewma float64, checked time.Time) domain.NodeAccessPathHealth {
	lat := int64(ewma)
	return domain.NodeAccessPathHealth{
		State:        domain.HealthHealthy,
		LatencyMS:    &lat,
		EWMAms:       ewma,
		P95ms:        ewma,
		SampleCount:  5,
		SuccessCount: 5,
		CheckedAt:    &checked,
		UpdatedAt:    checked,
		Source:       "active",
	}
}

func nodeAccessCandidateKeys(cands []domain.NodeAccessPath, landing domain.NodeKey) (direct string, transit []string) {
	for _, c := range cands {
		if len(c.Hops) == 1 && c.Hops[0] == landing {
			direct = c.Tag
			continue
		}
		if len(c.Hops) > 1 {
			transit = append(transit, c.Tag)
		}
	}
	return direct, transit
}

// seedAccessLanding creates one managed landing row for landing with
// the product path shape and returns the stored row and its paths.
func seedAccessLanding(t *testing.T, store *memStore, landing domain.NodeKey, now time.Time) (domain.NodeAccessLanding, []domain.NodeAccessPath) {
	t.Helper()
	ctx := context.Background()
	row, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		paths := measuredTestPaths(l.LandingNodeKey, "nk_a", "nk_b", "nk_c")
		if len(paths) > 1 {
			paths[0].ScanRank, paths[1].ScanRank = paths[1].ScanRank, paths[0].ScanRank
		}
		return paths
	})
	if err != nil {
		t.Fatalf("CreateNodeAccessLandingWithPaths %s: %v", landing, err)
	}
	cands, err := store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths %s: %v", landing, err)
	}
	return row, cands
}

// TestNodeAccessReconcileCreatesSharedChainsAndPrunes covers the all-eligible
// discovery lifecycle: every enabled landing with a present source gets one
// managed chain regardless of demand (two accounts on the same landing share
// one landing), a re-run is idempotent, demand
// disappearing does not remove an eligible landing's chain, and a disabled
// landing is dropped immediately even while pinned.
func TestNodeAccessReconcileCreatesSharedChainsAndPrunes(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{
		{ID: 1, Name: "spec-l", Enabled: true, Failover: &domain.EntryFailover{}},
		{ID: 2, Name: "spec-a", Enabled: true, Failover: &domain.EntryFailover{}},
	}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}},
		{ID: 2, EntryID: 1, Username: "bob", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}},
	}
	store.accounts[2] = []domain.Account{
		{ID: 3, EntryID: 2, Username: "carol", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_a"}},
	}
	a, clock := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	if a.NodeAccess == nil {
		t.Fatal("NodeAccess service not wired")
	}

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	created := map[domain.NodeKey]bool{}
	for _, k := range res.Created {
		created[k] = true
	}
	for _, want := range []domain.NodeKey{"nk_l", "nk_a", "nk_b", "nk_c"} {
		if !created[want] {
			t.Fatalf("created = %v, want every eligible landing including %s", res.Created, want)
		}
	}
	if len(res.Created) != 4 || res.Eligible != 4 || res.Managed != 4 || len(res.Failed) != 0 {
		t.Fatalf("result = %+v, want 4 eligible/managed", res)
	}
	all, err := store.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatalf("ListNodeAccessLandings: %v", err)
	}
	if len(all) != 4 {
		t.Fatalf("managed landings = %d, want 4 (two accounts on nk_l share one)", len(all))
	}
	for _, l := range all {
		if l.LandingNodeKey == "" {
			t.Fatalf("managed landing shape = %+v", l)
		}
		if l.PathsUpdatedAt != nil {
			t.Fatalf("unmeasured landing has paths_updated_at: %+v", l)
		}
		cands, err := store.ListNodeAccessPaths(ctx, l.LandingNodeKey)
		if err != nil {
			t.Fatal(err)
		}
		if len(cands) != 1 || len(cands[0].Hops) != 1 || cands[0].ScanRank != 0 {
			t.Fatalf("unmeasured landing %s paths = %+v, want only unranked direct", l.LandingNodeKey, cands)
		}
		for _, cand := range cands {
			if len(cand.Hops) == 0 || cand.Hops[len(cand.Hops)-1] != l.LandingNodeKey {
				t.Fatalf("path hops = %v do not end at landing %s", cand.Hops, l.LandingNodeKey)
			}
		}
	}

	// Idempotent re-run: nothing created/removed, no refresh.
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Created) != 0 || len(res.Removed) != 0 || res.Managed != 4 || res.Refreshed {
		t.Fatalf("second reconcile = %+v, want no-op", res)
	}

	// Demand for nk_a disappears (account disabled), but it remains eligible.
	store.accounts[2][0].Enabled = false
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 0 || res.Managed != 4 {
		t.Fatalf("reconcile before TTL = %+v, want both retained", res)
	}
	clock.now = clock.now.Add(15 * time.Minute)
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 0 || res.Managed != 4 {
		t.Fatalf("reconcile after demand TTL = %+v, want all eligible retained", res)
	}

	// A disabled landing is dropped immediately, even while pinned.
	store.configs[0].Disabled = true
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 1 || res.Removed[0] != "nk_l" || res.Managed != 3 {
		t.Fatalf("reconcile with disabled landing = %+v, want nk_l removed", res)
	}
}

// nodeAccessDemandEngine is a fake engine that also reports runtime landing
// demand, so Reconcile tests can cover the on-demand source.
type nodeAccessDemandEngine struct {
	*fakeEngine
	demand []LandingDemand
}

func (e *nodeAccessDemandEngine) LandingDemand() []LandingDemand { return e.demand }

// TestNodeAccessViewStatesAndGain drives the read-only node-detail view through
// the main states and checks that gain is only computed from comparable
// end-to-end samples and the current path comes from the server selection.
func TestNodeAccessViewStatesAndGain(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_c"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}},
	}
	row, cands := seedAccessLanding(t, store, "nk_l", now)
	directTag, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directTag == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit: direct=%q transit=%v", directTag, transits)
	}
	transitTag := transits[0]
	if directTag != "n:nk_l" {
		t.Fatalf("direct content tag = %q, want literal n:nk_l", directTag)
	}

	a, viewClock := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	viewClock.now = now
	setFirst := func(tag string) {
		t.Helper()
		paths := measuredTestPaths("nk_l", "nk_a", "nk_b", "nk_c")
		if tag == transitTag {
			paths[0].ScanRank, paths[1].ScanRank = paths[1].ScanRank, paths[0].ScanRank
		}
		if _, err := store.ReplaceNodeAccessPaths(ctx, "nk_l", row.Revision, paths, &now); err != nil {
			t.Fatal(err)
		}
	}

	// 1) Optimized: direct 280ms, transit 40ms → transit selected, gain 240ms.
	setFirst(transitTag)
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  nodeAccessHealth(280, now),
		transitTag: nodeAccessHealth(40, now),
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatalf("View optimized: %v", err)
	}
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonTransitFaster {
		t.Fatalf("optimized state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if !view.Managed || !view.Demand {
		t.Fatalf("optimized view metadata = %+v", view)
	}
	if view.Current == nil || view.Current.Tag != transitTag || !view.Current.Selected || view.Current.Direct {
		t.Fatalf("optimized current = %+v, want selected transit", view.Current)
	}
	if view.Direct == nil || view.Direct.Tag != directTag || !view.Direct.Direct {
		t.Fatalf("optimized direct = %+v, want direct baseline", view.Direct)
	}
	if view.GainMS == nil || *view.GainMS != 240 {
		t.Fatalf("gain_ms = %v, want 240", view.GainMS)
	}
	if view.GainPercent == nil || *view.GainPercent < 85 || *view.GainPercent > 86 {
		t.Fatalf("gain_percent = %v, want ~85.7", view.GainPercent)
	}
	if view.MeasuredAt == nil || !view.MeasuredAt.Equal(now) {
		t.Fatalf("measured_at = %v, want %v", view.MeasuredAt, now)
	}
	selectedCount := 0
	for _, c := range view.Candidates {
		if c.Selected {
			selectedCount++
			if c.Tag != transitTag {
				t.Fatalf("selected candidate tag = %s, want %s", c.Tag, transitTag)
			}
		}
	}
	if selectedCount != 1 {
		t.Fatalf("selected candidates = %d, want 1", selectedCount)
	}

	// 2) Direct faster: direct 40ms, transit 100ms → current direct, no gain.
	setFirst(directTag)
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  nodeAccessHealth(40, now),
		transitTag: nodeAccessHealth(100, now),
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonDirectFaster {
		t.Fatalf("direct-faster state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if view.Current == nil || view.Current.Tag != directTag {
		t.Fatalf("direct-faster current = %+v", view.Current)
	}
	if view.GainMS != nil || view.GainPercent != nil {
		t.Fatalf("direct-faster gain = %v/%v, want null", view.GainMS, view.GainPercent)
	}

	// 3) A faster keepalive sample does not demote the runtime's healthy primary.
	rtEngine := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, landing: "nk_l", currentTag: directTag, ready: map[string]bool{directTag: true, transitTag: true}}
	a2, viewClock2 := newNodeProbeApp(t, store, newNodeFakeProber(), rtEngine)
	viewClock2.now = now
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  nodeAccessHealth(280, now),
		transitTag: nodeAccessHealth(40, now),
	}
	view, err = a2.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.Tag != directTag {
		t.Fatalf("runtime-current view current = %+v, want runtime direct", view.Current)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonPrimaryRetained {
		t.Fatalf("runtime-current state/reason = %s/%s, want direct/primary_retained", view.State, view.ReasonCode)
	}
	if view.GainMS != nil {
		t.Fatalf("direct current gain = %v, want null", view.GainMS)
	}

	// 4) Direct failed (degraded failure sample) while transit is current:
	// reason is direct_unavailable, not direct_unmeasured; gain stays null.
	failed := domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, FailureCount: 1, ConsecutiveFailures: 1, SampleCount: 1, CheckedAt: &now,
	}
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  failed,
		transitTag: nodeAccessHealth(40, now),
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	// Runtime source reports no current selection so the pure selector picks
	// the measured transit path even though the direct node health is usable.
	rtEngine.currentTag = ""
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonDirectUnavailable {
		t.Fatalf("direct-failed state/reason = %s/%s, want optimized/direct_unavailable", view.State, view.ReasonCode)
	}
	if view.GainMS != nil {
		t.Fatalf("direct-failed gain = %v, want null", view.GainMS)
	}

	// 5) Node down and all candidate paths failed: unavailable.
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.pathHealth["nk_l"] = domain.PathHealthIndex{
		directTag:  failed,
		transitTag: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, SampleCount: 3, CheckedAt: &now},
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateUnavailable || view.ReasonCode != NodeAccessReasonLandingUnavailable {
		t.Fatalf("down state/reason = %s/%s, want unavailable/landing_unavailable", view.State, view.ReasonCode)
	}
	if view.Current != nil {
		t.Fatalf("down current = %+v, want null", view.Current)
	}

	// 6) Pending engine: candidates exist but no candidate outbound tag is ready
	// in the active generation while the engine reports a pending rebuild.
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.pathHealth["nk_l"] = domain.PathHealthIndex{}
	pending := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, landing: "nk_l", pending: true, ready: map[string]bool{}}
	a3, _ := newNodeProbeApp(t, store, newNodeFakeProber(), pending)
	view, err = a3.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.ReasonCode != NodeAccessReasonPendingEngine {
		t.Fatalf("pending reason = %s, want pending_engine (state=%s)", view.ReasonCode, view.State)
	}
	if view.Current != nil {
		t.Fatalf("pending current = %+v, want null", view.Current)
	}
	for _, c := range view.Candidates {
		if c.Selected {
			t.Fatalf("pending candidate selected: %+v", c)
		}
	}

	// 7) Disabled node.
	store.configs[0].Disabled = true
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDisabled || view.ReasonCode != NodeAccessReasonDisabled {
		t.Fatalf("disabled state/reason = %s/%s", view.State, view.ReasonCode)
	}
	store.configs[0].Disabled = false

	// 8) Before discovery, the view does not fabricate a path.

	store2 := newMemStore()
	store2.configs = nodeTestConfigs()
	store2.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	a4, _ := newNodeProbeApp(t, store2, newNodeFakeProber(), &fakeEngine{})
	view, err = a4.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Managed || view.Demand || view.ReasonCode != NodeAccessReasonNoCandidates || view.WaitingReason != NodeAccessWaitMeasurement {
		t.Fatalf("queued view = %+v", view)
	}
	if view.Current != nil || len(view.Candidates) != 0 {
		t.Fatalf("queued view should have no current/candidates: %+v", view)
	}

}

// nodeAccessViewEngine is a fake engine that also reports live node-access
// runtime state for one landing.
type nodeAccessViewEngine struct {
	*fakeEngine
	landing    domain.NodeKey
	currentTag string
	pending    bool
	ready      map[string]bool
}

func (e *nodeAccessViewEngine) NodeAccessRuntimeView(landing domain.NodeKey) NodeAccessRuntimeView {
	if landing != e.landing {
		return NodeAccessRuntimeView{CandidateReady: map[string]bool{}}
	}
	ready := make(map[string]bool, len(e.ready))
	for k, v := range e.ready {
		ready[k] = v
	}
	return NodeAccessRuntimeView{CurrentTag: e.currentTag, CandidateReady: ready, Pending: e.pending}
}

// TestNodeAccessManagedProbeRecoversDownLanding covers the probe semantics:
// a landing whose direct probe is down (quality tier T3) is still scheduled at
// the T2 tier for a managed chain, the direct candidate's failure is recorded
// without blocking transit exploration, and the transit success recovers the
// landing end-to-end aggregate.
func TestNodeAccessManagedProbeRecoversDownLanding(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierBad}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	_, cands := seedAccessLanding(t, store, "nk_l", clock.now)
	prober := newNodeFakeProber()
	for _, c := range cands {
		tag := domain.PathTerminalTag(c.Hops)
		if len(c.Hops) == 1 {
			prober.outcomes[tag] = ProbeOutcome{OK: false, Error: "timeout", At: clock.now}
			continue
		}
		prober.outcomes[tag] = ProbeOutcome{OK: true, LatencyMS: 40, At: clock.now}
	}
	a, probeClock := newNodeProbeApp(t, store, prober, &fakeEngine{})
	probeClock.now = clock.now

	// T3 job never probed any chain (the landing is T3); explicit behavior
	// stays; managed chains are scheduled by the T2 job.
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierBad); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T3 job probed %d candidates, want 0", prober.callCount())
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 3 {
		t.Fatalf("T2 job probed %d candidates, want 3 (two usable ranks plus failed direct)", prober.callCount())
	}
	idx, err := store.GetNodeAccessPathHealth(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	directKey, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if h, ok := idx[directKey]; !ok || h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 {
		t.Fatalf("direct candidate health = %+v ok=%v, want recorded failure", h, ok)
	}
	successes := 0
	for _, key := range transits {
		if h, ok := idx[key]; ok && h.State == domain.HealthHealthy && h.SuccessCount == 1 {
			successes++
		}
	}
	if successes == 0 {
		t.Fatalf("no transit candidate got a healthy sample: %+v", idx)
	}
	stored, err := store.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if stored.Health.State != domain.HealthHealthy {
		t.Fatalf("managed chain aggregate health = %+v, want healthy via transit recovery", stored.Health)
	}
}

// TestNodeAccessManagedProbeInfraSkipDoesNotAdvanceDue: when every scheduled
// probe was an infrastructure skip the round writes no health, keeps the first
// probe due flag and retries on the next tick.
func TestNodeAccessManagedProbeInfraSkipDoesNotAdvanceDue(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	// Keep nk_l as the only eligible landing so a background wake-triggered
	// Reconcile cannot add unrelated managed chains to the probe count.
	for i := range store.configs {
		if store.configs[i].Key != "nk_l" {
			store.configs[i].SourceIDs = nil
		}
	}
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	_, cands := seedAccessLanding(t, store, "nk_l", clock.now)
	prober := newNodeFakeProber()
	for _, c := range cands {
		prober.outcomes[domain.PathTerminalTag(c.Hops)] = ProbeOutcome{
			OK: false, Error: "runtime: target unavailable: target_unavailable: outbound not available", At: clock.now,
		}
	}
	a, probeClock := newNodeProbeApp(t, store, prober, &fakeEngine{})
	probeClock.now = clock.now

	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	firstCalls := prober.callCount()
	if firstCalls != len(cands) {
		t.Fatalf("first round probes = %d, want all %d candidates checked", firstCalls, len(cands))
	}
	if idx, _ := store.GetNodeAccessPathHealth(ctx, "nk_l"); len(idx) != 0 {
		t.Fatalf("infra skips wrote candidate health: %+v", idx)
	}
	stored, _ := store.GetNodeAccessLanding(ctx, "nk_l")
	if stored.Health.CheckedAt != nil {
		t.Fatalf("infra-only round stamped chain health: %+v", stored.Health)
	}
	// Same clock, next tick: the managed first probe is still due and retried.
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != firstCalls*2 {
		t.Fatalf("second round probes = %d, want %d (retry after infra skip)", prober.callCount(), firstCalls*2)
	}
	// Now the tags exist: one successful round writes health and advances due.
	for _, c := range cands {
		prober.outcomes[domain.PathTerminalTag(c.Hops)] = ProbeOutcome{OK: true, LatencyMS: 80, At: clock.now}
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	afterSuccess := prober.callCount()
	stored, _ = store.GetNodeAccessLanding(ctx, "nk_l")
	if stored.Health.CheckedAt == nil {
		t.Fatalf("successful round did not stamp chain health: %+v", stored.Health)
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != afterSuccess {
		t.Fatalf("same-clock rerun probed %d, want 0 (not due)", prober.callCount()-afterSuccess)
	}
}

type nodeAccessPublishFaultStore struct {
	*memStore
	mu    sync.Mutex
	calls int
	fail  bool
}

func (s *nodeAccessPublishFaultStore) setFail(fail bool) {
	s.mu.Lock()
	s.fail = fail
	s.mu.Unlock()
}

func (s *nodeAccessPublishFaultStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	s.calls++
	fail := s.fail && s.calls >= 2 // after the scan filter read, fail publication
	s.mu.Unlock()
	if fail {
		return nil, errors.New("injected catalog read failure")
	}
	return s.memStore.ListEntries(ctx)
}

// TestNodeAccessReconcilePublishFailureRetries: when the catalog publish after
// a managed-chain change fails, Reconcile reports the error and remembers the
// pending publish so the next pass retries and publishes without recreating the
// chain.
func TestNodeAccessReconcilePublishFailureRetries(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	base.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true}}
	base.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	fault := &nodeAccessPublishFaultStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: fault, Prober: newNodeFakeProber(), Engine: &fakeEngine{}, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	fault.mu.Lock()
	fault.calls = 0
	fault.mu.Unlock()
	fault.setFail(true)

	res, err := a.NodeAccess.Reconcile(ctx)
	if err == nil {
		t.Fatal("Reconcile succeeded despite injected catalog read failure")
	}
	if res.Refreshed {
		t.Fatalf("Refreshed = true despite failure: %+v", res)
	}
	if len(res.Created) != 4 || res.Managed != 4 {
		t.Fatalf("created/managed after failed publish = %v/%d, want all 4 chains kept", res.Created, res.Managed)
	}

	fault.setFail(false)
	fault.mu.Lock()
	fault.calls = 0
	fault.mu.Unlock()
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("retry Reconcile: %v", err)
	}
	if !res.Refreshed || len(res.Created) != 0 || res.Managed != 4 {
		t.Fatalf("retry reconcile = %+v, want publish-only retry", res)
	}
	all, err := base.ListNodeAccessLandings(ctx)
	if err != nil || len(all) != 4 {
		t.Fatalf("managed landings after retry = %d err=%v, want 4", len(all), err)
	}
}

// nodeAccessRoutingEngine is a fake engine that also publishes a routing view
// (including the reachable override) to the entry candidate service.
type nodeAccessRoutingEngine struct {
	*fakeEngine
	view RoutingView
}

func (e *nodeAccessRoutingEngine) RoutingView() RoutingView { return e.view }

// TestEntryCandidatesUseReachableOverride: the ordinary entry candidate list
// includes a health-down landing only when the runtime reports it reachable via
// a fresh managed-path sample, and the override never bypasses the other
// filter axes (country here).
func TestEntryCandidatesUseReachableOverride(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.entries = []domain.Entry{
		{ID: 1, Name: "all", Enabled: true},
		{ID: 2, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}}},
	}
	routes := nodeRoutesFromConfigs(store.configs)
	health := domain.HealthIndex{
		"nk_l": {State: domain.HealthDown},
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
		"nk_c": {State: domain.HealthHealthy},
	}
	outbounds := map[domain.NodeKey]bool{"nk_l": true, "nk_a": true, "nk_b": true, "nk_c": true}
	engine := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	engine.view = RoutingView{
		Loaded: true, Nodes: routes, Health: health, Outbounds: outbounds,
		Reachable: map[domain.NodeKey]bool{"nk_l": true},
	}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), engine)

	all, err := a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatalf("Candidates(all): %v", err)
	}
	if all.ViewSource != domain.ViewSourceRuntime {
		t.Fatalf("view_source = %q, want runtime", all.ViewSource)
	}
	keys := map[domain.NodeKey]bool{}
	for _, row := range all.Items {
		keys[row.NodeKey] = true
	}
	if !keys["nk_l"] {
		t.Fatalf("healthy-down but reachable landing missing from candidates: %+v", all.Items)
	}
	if !keys["nk_a"] || !keys["nk_b"] || !keys["nk_c"] {
		t.Fatalf("healthy candidates missing: %v", keys)
	}

	jp, err := a.Entries.Candidates(ctx, 2)
	if err != nil {
		t.Fatalf("Candidates(jp): %v", err)
	}
	for _, row := range jp.Items {
		if row.NodeKey == "nk_l" {
			t.Fatalf("reachable override bypassed the country filter: %+v", jp.Items)
		}
	}
	if len(jp.Items) != 3 {
		t.Fatalf("JP candidates = %d, want 3: %+v", len(jp.Items), jp.Items)
	}

	// Without the reachable override the health-down landing is excluded.
	engine.view.Reachable = nil
	all, err = a.Entries.Candidates(ctx, 1)
	if err != nil {
		t.Fatal(err)
	}
	for _, row := range all.Items {
		if row.NodeKey == "nk_l" {
			t.Fatalf("health-down landing listed without reachable override: %+v", all.Items)
		}
	}
}
