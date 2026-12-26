package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessHealth builds one measured candidate health record.
func nodeAccessHealth(ewma float64, checked time.Time) domain.ChainCandidateHealth {
	lat := int64(ewma)
	return domain.ChainCandidateHealth{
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

func nodeAccessCandidateKeys(cands []domain.ChainCandidate, landing domain.NodeKey) (direct string, transit []string) {
	for _, c := range cands {
		if len(c.Hops) == 1 && c.Hops[0] == landing {
			direct = c.PathKey
			continue
		}
		if len(c.Hops) > 1 {
			transit = append(transit, c.PathKey)
		}
	}
	return direct, transit
}

// nodeAccessSeedManagedChain creates one managed chain for landing with the
// product candidate shape and returns the stored chain and its candidates.
func nodeAccessSeedManagedChain(t *testing.T, store *memStore, landing domain.NodeKey, now time.Time) (domain.Chain, []domain.ChainCandidate) {
	t.Helper()
	ctx := context.Background()
	chain, err := store.CreateChain(ctx, nodeAccessManagedChain(landing))
	if err != nil {
		t.Fatalf("CreateChain managed %s: %v", landing, err)
	}
	if _, err := replaceNodeChainCandidates(ctx, store, chain, now); err != nil {
		t.Fatalf("replace managed candidates %s: %v", landing, err)
	}
	chain, err = store.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChain managed %s: %v", landing, err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatalf("ListChainCandidates managed %s: %v", landing, err)
	}
	return chain, cands
}

// TestNodeAccessReconcileCreatesSharedChainsAndPrunes covers the on-demand
// lifecycle: pinned specify landings (two accounts on the same landing share
// one managed chain), idempotent re-run, TTL pruning after demand disappears
// (observed by this process) and immediate deletion of a disabled landing.
func TestNodeAccessReconcileCreatesSharedChainsAndPrunes(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{
		{ID: 1, Name: "spec-l", Enabled: true, Mode: domain.EntryModeSpecify},
		{ID: 2, Name: "spec-a", Enabled: true, Mode: domain.EntryModeSpecify},
	}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}},
		{ID: 2, EntryID: 1, Username: "bob", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}},
	}
	store.accounts[2] = []domain.Account{
		{ID: 3, EntryID: 2, Username: "carol", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_a"}},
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
	if len(res.Created) != 2 || !created["nk_l"] || !created["nk_a"] {
		t.Fatalf("created = %v, want nk_l and nk_a", res.Created)
	}
	if res.Demanded != 2 || res.Pinned != 2 || res.Managed != 2 || len(res.Failed) != 0 {
		t.Fatalf("result = %+v, want 2 pinned/demanded/managed", res)
	}

	all, err := a.Chains.ListFiltered(ctx, domain.ChainModeNode, "", true)
	if err != nil {
		t.Fatalf("ListFiltered includeManaged: %v", err)
	}
	if len(all) != 2 {
		t.Fatalf("managed chains = %d, want 2 (two accounts on nk_l share one)", len(all))
	}
	visible, err := a.Chains.ListFiltered(ctx, "", "", false)
	if err != nil {
		t.Fatal(err)
	}
	if len(visible) != 0 {
		t.Fatalf("managed chains leaked into default list: %+v", visible)
	}
	for _, c := range all {
		if !c.Managed || c.Mode != domain.ChainModeNode || !c.Enabled {
			t.Fatalf("managed chain shape = %+v", c)
		}
		if ChainDisplayName(c) != "node-access:"+string(c.LandingNodeKey) {
			t.Fatalf("managed chain display name = %q", ChainDisplayName(c))
		}
		if c.Name != nodeAccessInternalName(c.LandingNodeKey) {
			t.Fatalf("managed chain internal name = %q", c.Name)
		}
		if c.MinHops != 1 || c.MaxHops != 2 || c.CandidateLimit != 4 {
			t.Fatalf("managed chain bounds = %d/%d/%d, want 1/2/4", c.MinHops, c.MaxHops, c.CandidateLimit)
		}
		if c.CandidatesUpdatedAt == nil {
			t.Fatalf("managed chain missing candidates_updated_at: %+v", c)
		}
		cands, err := store.ListChainCandidates(ctx, c.ID)
		if err != nil {
			t.Fatal(err)
		}
		if len(cands) != 4 {
			t.Fatalf("managed chain %d candidates = %d, want 4", c.ID, len(cands))
		}
		for _, cand := range cands {
			if len(cand.Hops) == 0 || cand.Hops[len(cand.Hops)-1] != c.LandingNodeKey {
				t.Fatalf("candidate hops = %v do not end at landing %s", cand.Hops, c.LandingNodeKey)
			}
		}
	}

	// Idempotent re-run: nothing created/removed, no refresh.
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Created) != 0 || len(res.Removed) != 0 || res.Managed != 2 || res.Refreshed {
		t.Fatalf("second reconcile = %+v, want no-op", res)
	}

	// Demand for nk_a disappears (account disabled). The chain is kept until the
	// demand TTL after this process observed it, then pruned.
	store.accounts[2][0].Enabled = false
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 0 || res.Managed != 2 {
		t.Fatalf("reconcile before TTL = %+v, want both retained", res)
	}
	clock.now = clock.now.Add(NodeAccessDemandTTL + time.Minute)
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 1 || res.Removed[0] != "nk_a" || res.Managed != 1 {
		t.Fatalf("reconcile after TTL = %+v, want nk_a removed", res)
	}

	// A disabled landing is dropped immediately, even while pinned.
	store.configs[0].Disabled = true
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Removed) != 1 || res.Removed[0] != "nk_l" || res.Managed != 0 {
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

// TestNodeAccessReconcileRuntimeDemandPriorityAndCap covers runtime-recorded
// demand, the priority order (pinned > direct-abnormal > recent) and the cap.
func TestNodeAccessReconcileRuntimeDemandPriorityAndCap(t *testing.T) {
	ctx := context.Background()
	const total = 66
	store := newMemStore()
	for i := 0; i < total; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		store.configs = append(store.configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless",
			Server: string(key) + ".example", Port: 443,
			Country: "JP", SourceIDs: []int64{1},
		})
		lat := int64(100)
		h := domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
		switch i {
		case 1:
			h = domain.Health{State: domain.HealthDown}
		case 2:
			h = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat, Stale: true}
		}
		store.health[key] = h
	}
	// Pinned demand: nk_000 through an enabled specify account.
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_000"}},
	}
	base := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
	for i := 0; i < total; i++ {
		engine.demand = append(engine.demand, LandingDemand{
			Key:      domain.NodeKey(fmt.Sprintf("nk_%03d", i)),
			LastUsed: base.Add(time.Duration(i) * time.Second),
		})
	}
	// Newest first, to prove recency alone would pick nk_065..nk_004.
	for i, j := 0, len(engine.demand)-1; i < j; i, j = i+1, j-1 {
		engine.demand[i], engine.demand[j] = engine.demand[j], engine.demand[i]
	}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), engine)

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.Demanded != total || res.Managed != NodeAccessMaxLandings {
		t.Fatalf("result = %+v, want demanded=%d managed=%d", res, total, NodeAccessMaxLandings)
	}
	if len(res.Created) != NodeAccessMaxLandings || len(res.Capped) != total-NodeAccessMaxLandings {
		t.Fatalf("created=%d capped=%d, want %d/%d", len(res.Created), len(res.Capped), NodeAccessMaxLandings, total-NodeAccessMaxLandings)
	}
	if res.Created[0] != "nk_000" {
		t.Fatalf("first created = %s, want pinned nk_000", res.Created[0])
	}
	// Direct-abnormal landings (nk_001 down, nk_002 stale) must outrank healthy
	// recent landings when the cap cuts the demand set.
	// Both abnormal landings outrank healthy ones; nk_002 is staler/newer in
	// recency than nk_001 so it sorts first among the abnormal group.
	if res.Created[1] != "nk_002" || res.Created[2] != "nk_001" {
		t.Fatalf("first created = %v, want pinned then abnormal nk_002/nk_001", res.Created[:4])
	}
	// 64 kept = pinned + 2 abnormal + 61 most recent healthy (nk_065..nk_005);
	// the two oldest healthy landings (nk_004, nk_003) are capped.
	if res.Created[len(res.Created)-1] != "nk_005" {
		t.Fatalf("last created = %s, want oldest kept healthy nk_005", res.Created[len(res.Created)-1])
	}
	cappedSet := map[domain.NodeKey]bool{}
	for _, k := range res.Capped {
		cappedSet[k] = true
	}
	if len(cappedSet) != 2 || !cappedSet["nk_004"] || !cappedSet["nk_003"] {
		t.Fatalf("capped = %v, want nk_004 and nk_003", res.Capped)
	}
	// Every capped landing stays on direct: no managed chain for it.
	capped := map[domain.NodeKey]bool{}
	for _, k := range res.Capped {
		capped[k] = true
	}
	all, err := a.Chains.ListFiltered(ctx, domain.ChainModeNode, "", true)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range all {
		if capped[c.LandingNodeKey] {
			t.Fatalf("capped landing %s has a managed chain", c.LandingNodeKey)
		}
	}
}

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
	store.settings.AutoChainToleranceMS = 50
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}},
	}
	chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", now)
	directKey, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directKey == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit: direct=%q transit=%v", directKey, transits)
	}
	transitKey := transits[0]

	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})

	// 1) Optimized: direct 280ms, transit 40ms → transit selected, gain 240ms.
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  nodeAccessHealth(280, now),
		transitKey: nodeAccessHealth(40, now),
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatalf("View optimized: %v", err)
	}
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonTransitFaster {
		t.Fatalf("optimized state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if !view.Managed || view.ChainID == nil || *view.ChainID != chain.ID || !view.Demand {
		t.Fatalf("optimized view metadata = %+v", view)
	}
	if view.Current == nil || view.Current.PathKey != transitKey || !view.Current.Selected || view.Current.Direct {
		t.Fatalf("optimized current = %+v, want selected transit", view.Current)
	}
	if view.Direct == nil || view.Direct.PathKey != directKey || !view.Direct.Direct {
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
			if c.PathKey != transitKey {
				t.Fatalf("selected candidate = %s, want %s", c.PathKey, transitKey)
			}
		}
	}
	if selectedCount != 1 {
		t.Fatalf("selected candidates = %d, want 1", selectedCount)
	}

	// 2) Direct faster: direct 40ms, transit 100ms → current direct, no gain.
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  nodeAccessHealth(40, now),
		transitKey: nodeAccessHealth(100, now),
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonDirectFaster {
		t.Fatalf("direct-faster state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if view.Current == nil || view.Current.PathKey != directKey {
		t.Fatalf("direct-faster current = %+v", view.Current)
	}
	if view.GainMS != nil || view.GainPercent != nil {
		t.Fatalf("direct-faster gain = %v/%v, want null", view.GainMS, view.GainPercent)
	}

	// 3) Transit keeps direct while within dwell/tolerance: current is direct,
	// reason distinguishes it from "transit unmeasured" and no gain is claimed.
	viewTolerance := domain.HealthIndex{}
	_ = viewTolerance
	// Use a current selection from the runtime source so the dwell state is
	// visible to the view: current direct, transit much faster but still within
	// the dwell window.
	rtEngine := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, chainID: chain.ID, currentPathKey: directKey, ready: map[string]bool{directKey: true, transitKey: true}}
	a2, _ := newNodeProbeApp(t, store, newNodeFakeProber(), rtEngine)
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  nodeAccessHealth(280, now),
		transitKey: nodeAccessHealth(40, now),
	}
	view, err = a2.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.PathKey != directKey {
		t.Fatalf("runtime-current view current = %+v, want runtime direct", view.Current)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonWithinToleranceOrDwell {
		t.Fatalf("runtime-current state/reason = %s/%s, want direct/within_tolerance_or_dwell", view.State, view.ReasonCode)
	}
	if view.GainMS != nil {
		t.Fatalf("direct current gain = %v, want null", view.GainMS)
	}

	// 4) Direct failed (degraded failure sample) while transit is current:
	// reason is direct_unavailable, not direct_unmeasured; gain stays null.
	failed := domain.ChainCandidateHealth{
		State: domain.HealthDegraded, FailureCount: 1, ConsecutiveFailures: 1, SampleCount: 1, CheckedAt: &now,
	}
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  failed,
		transitKey: nodeAccessHealth(40, now),
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	// Runtime source reports no current selection so the pure selector picks
	// the measured transit path even though the direct node health is usable.
	rtEngine.currentPathKey = ""
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonDirectUnavailable {
		t.Fatalf("direct-failed state/reason = %s/%s, want optimized/direct_unavailable", view.State, view.ReasonCode)
	}
	if view.GainMS != nil {
		t.Fatalf("direct-failed gain = %v, want null", view.GainMS)
	}

	// 5) Node down and all candidate paths failed: unavailable.
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  failed,
		transitKey: {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, SampleCount: 3, CheckedAt: &now},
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
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{}
	pending := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, chainID: chain.ID, pending: true, ready: map[string]bool{}}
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

	// 8) No demand and no managed chain: not demanded, direct/unmeasured.
	store2 := newMemStore()
	store2.configs = nodeTestConfigs()
	store2.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	a4, _ := newNodeProbeApp(t, store2, newNodeFakeProber(), &fakeEngine{})
	view, err = a4.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Managed || view.Demand || view.ReasonCode != NodeAccessReasonNotDemanded {
		t.Fatalf("not-demanded view = %+v", view)
	}
	if view.Current != nil || len(view.Candidates) != 0 {
		t.Fatalf("not-demanded view should have no current/candidates: %+v", view)
	}
}

// nodeAccessViewEngine is a fake engine that also reports live node-access
// runtime state for one managed chain.
type nodeAccessViewEngine struct {
	*fakeEngine
	chainID        int64
	currentPathKey string
	pending        bool
	ready          map[string]bool
}

func (e *nodeAccessViewEngine) NodeAccessRuntimeView(chainID int64) NodeAccessRuntimeView {
	if chainID != e.chainID {
		return NodeAccessRuntimeView{CandidateReady: map[string]bool{}}
	}
	ready := make(map[string]bool, len(e.ready))
	for k, v := range e.ready {
		ready[k] = v
	}
	return NodeAccessRuntimeView{CurrentPathKey: e.currentPathKey, CandidateReady: ready, Pending: e.pending}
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
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", clock.now)
	prober := newNodeFakeProber()
	for _, c := range cands {
		tag := domain.AutoChainTerminalTag(chain.ID, c.Slot, len(c.Hops))
		if len(c.Hops) == 1 {
			prober.outcomes[tag] = ProbeOutcome{OK: false, Error: "timeout", At: clock.now}
			continue
		}
		prober.outcomes[tag] = ProbeOutcome{OK: true, LatencyMS: 40, At: clock.now}
	}
	a, _ := newNodeProbeApp(t, store, prober, &fakeEngine{})

	// T3 job never probed any chain (the landing is T3); explicit behavior
	// stays; managed chains are scheduled by the T2 job.
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierBad); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T3 job probed %d candidates, want 0", prober.callCount())
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("T2 job probed %d candidates, want 2 (budget)", prober.callCount())
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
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
	stored, err := store.GetChain(ctx, chain.ID)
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
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", clock.now)
	prober := newNodeFakeProber()
	for _, c := range cands {
		prober.outcomes[domain.AutoChainTerminalTag(chain.ID, c.Slot, len(c.Hops))] = ProbeOutcome{
			OK: false, Error: "runtime: target unavailable: target_unavailable: outbound not available", At: clock.now,
		}
	}
	a, _ := newNodeProbeApp(t, store, prober, &fakeEngine{})

	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	firstCalls := prober.callCount()
	if firstCalls != 2 {
		t.Fatalf("first round probes = %d, want 2", firstCalls)
	}
	if idx, _ := store.GetChainCandidateHealth(ctx, chain.ID); len(idx) != 0 {
		t.Fatalf("infra skips wrote candidate health: %+v", idx)
	}
	stored, _ := store.GetChain(ctx, chain.ID)
	if stored.Health.CheckedAt != nil {
		t.Fatalf("infra-only round stamped chain health: %+v", stored.Health)
	}
	// Same clock, next tick: the managed first probe is still due and retried.
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != firstCalls*2 {
		t.Fatalf("second round probes = %d, want %d (retry after infra skip)", prober.callCount(), firstCalls*2)
	}
	// Now the tags exist: one successful round writes health and advances due.
	for _, c := range cands {
		prober.outcomes[domain.AutoChainTerminalTag(chain.ID, c.Slot, len(c.Hops))] = ProbeOutcome{OK: true, LatencyMS: 80, At: clock.now}
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	afterSuccess := prober.callCount()
	stored, _ = store.GetChain(ctx, chain.ID)
	if stored.Health.CheckedAt == nil {
		t.Fatalf("successful round did not stamp chain health: %+v", stored.Health)
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != afterSuccess {
		t.Fatalf("same-clock rerun probed %d, want 0 (not due)", prober.callCount()-afterSuccess)
	}
}

// TestNodeAccessBudgetCountsManagedChains: the shared node-chain outbound
// budget includes enabled managed chains even though no entry references them.
func TestNodeAccessBudgetCountsManagedChains(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	// One fewer than the full budget's worth of referenced explicit node
	// chains at candidate_limit=16/max_hops=4 leaves room for exactly one more
	// same-size chain (but not for a managed chain on top).
	exactChains := NodeChainOutboundBudget/64 - 1
	for i := 0; i < exactChains; i++ {
		chain, err := store.CreateChain(ctx, domain.Chain{
			Name: fmt.Sprintf("explicit-%d", i), Enabled: true, Mode: domain.ChainModeNode,
			LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 4, CandidateLimit: 16,
		})
		if err != nil {
			t.Fatalf("create explicit chain: %v", err)
		}
		id := chain.ID
		store.entries = append(store.entries, domain.Entry{ID: id, Name: "e", Mode: domain.EntryModeChain, ChainID: &id})
	}
	a := newTestApp(t, store, &fakeEngine{})
	target := domain.Chain{
		Name: "target", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 4, CandidateLimit: 16,
	}
	// Without any managed chain: (budget/64 - 1) * 64 + 64 = budget exactly,
	// allowed.
	if err := a.Chains.checkNodeChainBudget(ctx, nil, &target); err != nil {
		t.Fatalf("budget at exact limit rejected: %v", err)
	}
	// Add one managed chain (cost 4 * 2 = 8) on top, rejected.
	if _, _, err := nodeAccessSeedManagedChainNoCandidates(t, store); err != nil {
		t.Fatal(err)
	}
	err := a.Chains.checkNodeChainBudget(ctx, nil, &target)
	if err == nil {
		t.Fatal("budget over limit accepted with managed chain counted")
	}
	var ae *Error
	if !errors.As(err, &ae) || ae.Code != CodeConflict {
		t.Fatalf("budget error = %v, want conflict", err)
	}
}

func nodeAccessSeedManagedChainNoCandidates(t *testing.T, store *memStore) (domain.Chain, int, error) {
	t.Helper()
	c, err := store.CreateChain(context.Background(), nodeAccessManagedChain("nk_l"))
	return c, 0, err
}

// TestManagedChainsRejectExplicitReferences covers the API-level guards: a
// managed chain cannot be patched/deleted by a user, and neither an entry nor
// an account target may reference one explicitly (while an explicit chain on
// the same landing keeps working).
func TestManagedChainsRejectExplicitReferences(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	managed, _ := nodeAccessSeedManagedChain(t, store, "nk_l", time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC))
	explicit, err := store.CreateChain(ctx, domain.Chain{
		Name: "explicit-node", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 2, MaxHops: 2, CandidateLimit: 4,
	})
	if err != nil {
		t.Fatal(err)
	}
	a := newTestApp(t, store, &fakeEngine{})

	managedID := managed.ID
	// Both reference guards reject a managed chain explicitly.
	if err := a.Entries.validateEntryChain(ctx, domain.Entry{Mode: domain.EntryModeChain, ChainID: &managedID}); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("entry referencing managed chain = %v, want conflict", err)
	}
	if err := a.Entries.validateEntryChain(ctx, domain.Entry{Mode: domain.EntryModeChain, ChainID: &explicit.ID}); err != nil {
		t.Fatalf("entry referencing explicit chain: %v", err)
	}
	if err := a.Accounts.validateTarget(ctx, &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &managedID}); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("account targeting managed chain = %v, want conflict", err)
	}
	if err := a.Accounts.validateTarget(ctx, &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &explicit.ID}); err != nil {
		t.Fatalf("account targeting explicit chain: %v", err)
	}

	name := "renamed"
	if _, err := a.Chains.Update(ctx, managed.ID, managed.Revision, ChainPatch{Name: &name}); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("patch managed chain = %v, want conflict", err)
	}
	if err := a.Chains.Delete(ctx, managed.ID, managed.Revision); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("delete managed chain = %v, want conflict", err)
	}
	if _, err := a.Chains.Update(ctx, explicit.ID, explicit.Revision, ChainPatch{Name: &name}); err != nil {
		t.Fatalf("patch explicit chain: %v", err)
	}
}

func hasErrorCode(err error, code string) bool {
	var ae *Error
	return errors.As(err, &ae) && ae.Code == code
}

// TestNodeAccessReconcileRestartGraceAndLRU: managed chains that existed before
// startup are kept (not deleted immediately) even without observed demand, and
// when a new demanded landing exceeds the cap the least recently used retained
// chain is evicted.
func TestNodeAccessReconcileRestartGraceAndLRU(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	for i := 0; i < 66; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_%03d", i))
		store.configs = append(store.configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless", Server: string(key) + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1},
		})
		lat := int64(100)
		store.health[key] = domain.Health{State: domain.HealthHealthy, LatencyMS: &lat}
	}
	// 64 managed chains from a previous process, no candidates, no demand.
	for i := 0; i < NodeAccessMaxLandings; i++ {
		if _, err := store.CreateChain(ctx, nodeAccessManagedChain(domain.NodeKey(fmt.Sprintf("nk_%03d", i)))); err != nil {
			t.Fatal(err)
		}
	}
	engine := &nodeAccessDemandEngine{fakeEngine: &fakeEngine{}}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), engine)

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("Reconcile: %v", err)
	}
	if res.Managed != NodeAccessMaxLandings || len(res.Removed) != 0 {
		t.Fatalf("startup reconcile = %+v, want 64 managed and no removals", res)
	}
	// New demand nk_065 arrives: it is created in pass 1 and the oldest
	// retained chain (lowest ID, no recency) is evicted to stay at the cap.
	engine.demand = []LandingDemand{{Key: "nk_065", LastUsed: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}}
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Created) != 1 || res.Created[0] != "nk_065" {
		t.Fatalf("created = %v, want nk_065", res.Created)
	}
	if len(res.Removed) != 1 || res.Removed[0] != "nk_063" {
		t.Fatalf("removed = %v, want LRU nk_063 (last created retained chain)", res.Removed)
	}
	if res.Managed != NodeAccessMaxLandings {
		t.Fatalf("managed = %d, want cap %d", res.Managed, NodeAccessMaxLandings)
	}
}

// nodeAccessPublishFaultStore fails ListEntries from a chosen call onward to
// simulate a catalog publish read failure during Reconcile.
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
	fail := s.fail && s.calls >= 3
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
	base.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	base.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	fault := &nodeAccessPublishFaultStore{memStore: base}
	fault.setFail(true)
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: fault, Prober: newNodeFakeProber(), Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}

	res, err := a.NodeAccess.Reconcile(ctx)
	if err == nil {
		t.Fatal("Reconcile succeeded despite injected catalog read failure")
	}
	if res.Refreshed {
		t.Fatalf("Refreshed = true despite failure: %+v", res)
	}
	if len(res.Created) != 1 || res.Created[0] != "nk_l" || res.Managed != 1 {
		t.Fatalf("created/managed after failed publish = %v/%d, want chain kept", res.Created, res.Managed)
	}

	fault.setFail(false)
	fault.mu.Lock()
	fault.calls = 0
	fault.mu.Unlock()
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("retry Reconcile: %v", err)
	}
	if !res.Refreshed || len(res.Created) != 0 || res.Managed != 1 {
		t.Fatalf("retry reconcile = %+v, want publish-only retry", res)
	}
	all, err := a.Chains.ListFiltered(ctx, domain.ChainModeNode, "", true)
	if err != nil || len(all) != 1 {
		t.Fatalf("managed chains after retry = %d err=%v, want 1", len(all), err)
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
		{ID: 1, Name: "all", Enabled: true, Mode: domain.EntryModeRandom},
		{ID: 2, Name: "jp", Enabled: true, Mode: domain.EntryModeRandom, Filter: domain.Filter{Countries: []string{"JP"}}},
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
