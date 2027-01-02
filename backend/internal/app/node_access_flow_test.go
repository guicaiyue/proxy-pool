package app

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// seedAccessLanding creates one managed landing row for landing with a single
// active direct path (the new model keeps at most one active path per landing)
// and returns the stored row and its paths.
func seedAccessLanding(t *testing.T, store *memStore, landing domain.NodeKey, now time.Time) (domain.NodeAccessLanding, []domain.NodeAccessPath) {
	t.Helper()
	ctx := context.Background()
	row, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return []domain.NodeAccessPath{testPath(l.LandingNodeKey, l.LandingNodeKey)}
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
// managed row regardless of demand (two accounts on the same landing share
// one landing), a re-run is idempotent, demand disappearing does not remove an
// eligible landing's row, and a disabled landing is dropped immediately.
func TestNodeAccessReconcileCreatesSharedChainsAndPrunes(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	store.health["nk_a"] = domain.Health{}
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
		if len(cands) != 1 || len(cands[0].Hops) != 1 {
			t.Fatalf("unmeasured landing %s paths = %+v, want only direct", l.LandingNodeKey, cands)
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
		t.Fatalf("reconcile before TTL = %+v, want all retained", res)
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
// the main states of the single-path model.
func TestNodeAccessViewStatesAndGain(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	store := newMemStore()
	store.configs = nodeTestConfigs()
	healthy := domain.Health{LatencyMS: int64Ptr(100), CheckedAt: &now}
	store.health["nk_l"] = healthy
	store.health["nk_a"] = healthy
	store.health["nk_b"] = healthy
	store.health["nk_c"] = healthy
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{
		{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}},
	}
	directTag := "n:nk_l"
	transitTag := domain.PathTerminalTag([]domain.NodeKey{"nk_a", "nk_l"})
	seedAccessLanding(t, store, "nk_l", now)

	a, viewClock := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	viewClock.now = now

	// 1) Direct current: the single stored direct path is selected and measured.
	path := memSamplePath(testPath("nk_l", "nk_l"), 280, now)
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{path}, &now)
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatalf("View direct: %v", err)
	}
	if view.State != NodeAccessStateDirect || view.ReasonCode != NodeAccessReasonDirectFaster {
		t.Fatalf("direct state/reason = %s/%s", view.State, view.ReasonCode)
	}
	if !view.Managed || !view.Demand {
		t.Fatalf("direct view metadata = %+v", view)
	}
	if view.Current == nil || view.Current.Tag != directTag || !view.Current.Selected || !view.Current.Direct ||
		view.Current.LatencyMS == nil || *view.Current.LatencyMS != 280 {
		t.Fatalf("direct current = %+v, want selected direct 280ms", view.Current)
	}
	if view.Direct == nil || view.Direct.Tag != directTag || !view.Direct.Direct {
		t.Fatalf("direct baseline = %+v, want the current direct path", view.Direct)
	}
	if view.GainMS != nil || view.GainPercent != nil {
		t.Fatalf("direct gain = %v/%v, want null", view.GainMS, view.GainPercent)
	}
	if view.MeasuredAt == nil || !view.MeasuredAt.Equal(now) {
		t.Fatalf("measured_at = %v, want %v", view.MeasuredAt, now)
	}
	if view.TransitBestMS != nil || view.TransitMeasured != 0 {
		t.Fatalf("direct transit metrics = %v/%d, want null/0", view.TransitBestMS, view.TransitMeasured)
	}
	if len(view.Candidates) != 1 || !view.Candidates[0].Selected || view.Candidates[0].Tag != directTag {
		t.Fatalf("direct candidates = %+v, want one selected direct", view.Candidates)
	}

	// 2) Transit current: optimized/primary_retained, the transit latency is the
	// measured transit best, gain and direct baseline are not synthesized.
	transit := memSamplePath(testPath("nk_l", "nk_a", "nk_l"), 40, now)
	replaceProbeLandingPaths(t, store, "nk_l", []domain.NodeAccessPath{transit}, &now)
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonPrimaryRetained {
		t.Fatalf("transit state/reason = %s/%s, want optimized/primary_retained", view.State, view.ReasonCode)
	}
	if view.Current == nil || view.Current.Tag != transitTag || !view.Current.Selected || view.Current.Direct ||
		view.Current.LatencyMS == nil || *view.Current.LatencyMS != 40 {
		t.Fatalf("transit current = %+v, want selected transit 40ms", view.Current)
	}
	if view.Direct != nil {
		t.Fatalf("transit direct baseline = %+v, want nil", view.Direct)
	}
	if view.GainMS != nil || view.GainPercent != nil {
		t.Fatalf("transit gain = %v/%v, want null", view.GainMS, view.GainPercent)
	}
	if view.Stale {
		t.Fatal("fresh transit sample marked stale")
	}
	if view.TransitBestMS == nil || *view.TransitBestMS != 40 || view.TransitMeasured != 1 {
		t.Fatalf("transit metrics = %v/%d, want 40/1", view.TransitBestMS, view.TransitMeasured)
	}
	if len(view.Candidates) != 1 || !view.Candidates[0].Selected || view.Candidates[0].Tag != transitTag ||
		len(view.Candidates[0].Prefix) != 1 || view.Candidates[0].Prefix[0] != "nk_a" {
		t.Fatalf("transit candidates = %+v", view.Candidates)
	}

	// 3) The runtime's current selection wins when it is ready.
	rtEngine := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, landing: "nk_l", currentTag: transitTag, ready: map[string]bool{transitTag: true}}
	a2, viewClock2 := newNodeProbeApp(t, store, newNodeFakeProber(), rtEngine)
	viewClock2.now = now
	view, err = a2.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.Tag != transitTag {
		t.Fatalf("runtime-current view current = %+v, want runtime transit", view.Current)
	}
	if view.State != NodeAccessStateOptimized || view.ReasonCode != NodeAccessReasonPrimaryRetained {
		t.Fatalf("runtime-current state/reason = %s/%s", view.State, view.ReasonCode)
	}

	// 4) Pending engine: a candidate exists but no candidate outbound tag is
	// ready in the active generation while the engine reports a pending rebuild.
	pending := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, landing: "nk_l", pending: true, ready: map[string]bool{}}
	a3, pendingClock := newNodeProbeApp(t, store, newNodeFakeProber(), pending)
	pendingClock.now = now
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

	// 5) Node inside its disabled window mirrors landing_unavailable: no
	// current path and nothing selected.
	until := now.Add(time.Hour)
	store.health["nk_l"] = domain.Health{LatencyMS: int64Ptr(100), CheckedAt: &now, FailStreak: 2, DisabledUntil: &until}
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
	for _, c := range view.Candidates {
		if c.Selected {
			t.Fatalf("down view selected candidate: %+v", c)
		}
	}
	store.health["nk_l"] = healthy

	// 6) Disabled node.
	store.configs[0].Disabled = true
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.State != NodeAccessStateDisabled || view.ReasonCode != NodeAccessReasonDisabled {
		t.Fatalf("disabled state/reason = %s/%s", view.State, view.ReasonCode)
	}
	store.configs[0].Disabled = false

	// 7) Before discovery, the view does not fabricate a path.
	store2 := newMemStore()
	store2.configs = nodeTestConfigs()
	store2.health["nk_l"] = healthy
	a4, clock4 := newNodeProbeApp(t, store2, newNodeFakeProber(), &fakeEngine{})
	clock4.now = now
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

// TestNodeAccessTierProbeReselectsDisabledLandingAndRecovers covers the new
// probe semantics: a landing inside its disabled window is skipped (never
// dialed) and reselects a relay path without advancing health; once the node
// health is cleared, a T2 round probes the current path and records the sample.
func TestNodeAccessTierProbeReselectsDisabledLandingAndRecovers(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	until := time.Date(2026, 12, 25, 13, 0, 0, 0, time.UTC)
	store.health["nk_l"] = domain.Health{FailStreak: 2, DisabledUntil: &until}
	store.health["nk_a"] = domain.Health{LatencyMS: int64Ptr(50), CheckedAt: &until}
	store.health["nk_b"] = domain.Health{LatencyMS: int64Ptr(100), CheckedAt: &until}
	store.health["nk_c"] = domain.Health{LatencyMS: int64Ptr(200), CheckedAt: &until}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierBad}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Failover: &domain.EntryFailover{}}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	seedAccessLanding(t, store, "nk_l", clock.now)
	prober := newNodeFakeProber()
	prober.outcomes["p:nk_a/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 40, At: clock.now}
	a, probeClock := newNodeProbeApp(t, store, prober, &fakeEngine{})
	probeClock.now = clock.now

	// T3 job never probed any chain (the landing is T3); managed landings are
	// scheduled by the T2 job.
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierBad); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T3 job probed %d candidates, want 0", prober.callCount())
	}
	// T2 job: the landing's only hop is inside its disabled window, so it is not
	// dialed and a relay replacement is selected instead.
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T2 job probed %d paths while the landing was disabled, want 0", prober.callCount())
	}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths) != 1 || paths[0].Tag != "p:nk_a/nk_l" || paths[0].CheckedAt != nil {
		t.Fatalf("reselect after disabled landing = %+v, want p:nk_a/nk_l without a sample", paths)
	}
	// The replacement carries the chosen relay's node latency as its current
	// estimate, but never invents a checked_at sample.
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 50 {
		t.Fatalf("reselect replacement latency = %v, want relay health 50ms", paths[0].LatencyMS)
	}
	if h := store.health["nk_l"]; h.DisabledUntil == nil || !h.DisabledUntil.Equal(until) || h.FailStreak != 2 {
		t.Fatalf("disabled landing health changed by skipped probe = %+v", h)
	}

	// Once node health is cleared, the T2 round probes the current relay path
	// and records its sample plus node target_health.
	store.health["nk_l"] = domain.Health{}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	interval, tick := domain.NodeAccessTierInterval(domain.NodeTierNormal), domain.NodeAccessTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeAccessDue(probeClock, "nk_l", interval, tick, clock.now)
	prober.outcomes["p:nk_a/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 40, At: probeClock.now}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"p:nk_a/nk_l"}) {
		t.Fatalf("recovered tier probes = %v, want [p:nk_a/nk_l]", got)
	}
	paths = mustListNodeAccessPaths(t, store, "nk_l")
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 40 || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(probeClock.now) {
		t.Fatalf("recovered path sample = %+v", paths[0])
	}
	if h := store.health["nk_l"]; h.LatencyMS == nil || *h.LatencyMS != 40 || h.FailStreak != 0 || h.CheckedAt == nil || !h.CheckedAt.Equal(probeClock.now) {
		t.Fatalf("recovered node health = %+v", h)
	}
}

// TestNodeAccessManagedProbeInfraSkipDoesNotAdvanceDue: when the scheduled
// probe was an infrastructure skip the round writes no sample, keeps the first
// probe due flag and retries on the next tick.
func TestNodeAccessManagedProbeInfraSkipDoesNotAdvanceDue(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	seedAccessLanding(t, store, "nk_l", clock.now)
	prober := newNodeFakeProber()
	prober.outcomes["n:nk_l"] = ProbeOutcome{
		OK: false, Error: "runtime: target unavailable: target_unavailable: outbound not available", At: clock.now,
	}
	a, probeClock := newNodeProbeApp(t, store, prober, &fakeEngine{})
	probeClock.now = clock.now

	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if firstCalls := prober.callCount(); firstCalls != 1 {
		t.Fatalf("first round probes = %d, want 1 (current path)", firstCalls)
	}
	// Neither a path sample nor node health was written by the infra skip.
	if paths := mustListNodeAccessPaths(t, store, "nk_l"); paths[0].LatencyMS != nil || paths[0].CheckedAt != nil {
		t.Fatalf("infra skip wrote a path sample: %+v", paths[0])
	}
	if h := store.health["nk_l"]; h.CheckedAt != nil || h.LatencyMS != nil || h.FailStreak != 0 {
		t.Fatalf("infra skip stamped node health: %+v", h)
	}
	// Same clock, next tick: the never-probed landing is still due and retried.
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("second round probes = %d, want 2 (retry after infra skip)", prober.callCount())
	}
	// Now the path exists: one successful round writes health and advances due.
	prober.outcomes["n:nk_l"] = ProbeOutcome{OK: true, LatencyMS: 80, At: clock.now}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 3 {
		t.Fatalf("third round probes = %d, want 3", prober.callCount())
	}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 80 || paths[0].CheckedAt == nil {
		t.Fatalf("successful round did not write the path sample: %+v", paths[0])
	}
	if h := store.health["nk_l"]; h.CheckedAt == nil || h.LatencyMS == nil || *h.LatencyMS != 80 {
		t.Fatalf("successful round did not stamp node health: %+v", h)
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 3 {
		t.Fatalf("same-clock rerun probed %d, want 0 (not due)", prober.callCount()-3)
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
// a managed-row change fails, Reconcile reports the error and remembers the
// pending publish so the next pass retries and publishes without recreating
// landings.
func TestNodeAccessReconcilePublishFailureRetries(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
		t.Fatalf("created/managed after failed publish = %v/%d, want all 4 landings kept", res.Created, res.Managed)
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

// TestEntryCandidatesUseHealthNotReachableOverride: in the simplified health
// model a node inside its disabled window is never listed as an ordinary
// candidate or as a missing outbound, even when a legacy runtime still reports
// it reachable; the runtime view's other filter axes (country) still apply.
func TestEntryCandidatesUseHealthNotReachableOverride(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.entries = []domain.Entry{
		{ID: 1, Name: "all", Enabled: true},
		{ID: 2, Name: "jp", Enabled: true, Filter: domain.Filter{Countries: []string{"JP"}}},
	}
	routes := nodeRoutesFromConfigs(store.configs)
	until := now.Add(time.Hour)
	health := domain.HealthIndex{
		"nk_l": {FailStreak: 2, DisabledUntil: &until},
		"nk_a": {LatencyMS: int64Ptr(90), CheckedAt: &now},
		"nk_b": {LatencyMS: int64Ptr(80), CheckedAt: &now},
		"nk_c": {LatencyMS: int64Ptr(70), CheckedAt: &now},
	}
	outbounds := map[domain.NodeKey]bool{"nk_l": true, "nk_a": true, "nk_b": false, "nk_c": true}
	engine := &nodeAccessRoutingEngine{fakeEngine: &fakeEngine{}}
	engine.view = RoutingView{
		Loaded: true, Nodes: routes, Health: health, Outbounds: outbounds,
		Reachable: map[domain.NodeKey]bool{"nk_l": true},
	}
	clock := &fixedClock{now: now}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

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
	if keys["nk_l"] {
		t.Fatalf("disabled-window landing listed even though reachable override claims it: %+v", all.Items)
	}
	if !keys["nk_a"] || !keys["nk_c"] || keys["nk_b"] {
		t.Fatalf("healthy candidates with active outbounds = %v, want nk_a and nk_c only", keys)
	}
	// nk_b passes health/filter but has no active outbound: reported missing.
	foundMissing := false
	for _, key := range all.MissingOutbound {
		if key == "nk_l" {
			t.Fatalf("disabled-window landing listed as missing outbound: %v", all.MissingOutbound)
		}
		if key == "nk_b" {
			foundMissing = true
		}
	}
	if !foundMissing {
		t.Fatalf("missing outbound list = %v, want nk_b", all.MissingOutbound)
	}

	jp, err := a.Entries.Candidates(ctx, 2)
	if err != nil {
		t.Fatalf("Candidates(jp): %v", err)
	}
	jpKeys := map[domain.NodeKey]bool{}
	for _, row := range jp.Items {
		if row.NodeKey == "nk_l" {
			t.Fatalf("disabled-window landing bypassed the country filter: %+v", jp.Items)
		}
		jpKeys[row.NodeKey] = true
	}
	if len(jp.Items) != 2 || !jpKeys["nk_a"] || !jpKeys["nk_c"] || jpKeys["nk_b"] {
		t.Fatalf("JP candidates = %+v, want nk_a and nk_c only", jp.Items)
	}
}
