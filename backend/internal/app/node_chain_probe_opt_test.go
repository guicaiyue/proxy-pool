package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestProbeNodeAccessLandingDegradedStillProbed(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	// Degraded landing with FailStreak/Stale must still be probed: only down is
	// unusable for routing. A degraded transit hop is also still probed.
	store.health["nk_l"] = domain.Health{State: domain.HealthDegraded, FailStreak: 2, Stale: true}
	store.health["nk_a"] = domain.Health{State: domain.HealthDegraded, FailStreak: 1}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %d, %v, want 4", len(cands), err)
	}
	manualStart := clock.now
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding with degraded landing: %v", err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls with degraded landing = %d, want 2 (budget 2)", got)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"n:nk_l", "p:nk_a/nk_l"}) {
		t.Fatalf("degraded landing probed tags = %v, want [n:nk_l p:nk_a/nk_l]", got)
	}
	idx, err := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, tag := range []string{"n:nk_l", "p:nk_a/nk_l"} {
		h, ok := idx[tag]
		if !ok || h.SampleCount != 1 || h.SuccessCount != 1 || h.State != domain.HealthHealthy {
			t.Fatalf("path %s health after degraded round = %+v ok=%v", tag, h, ok)
		}
	}
	if len(idx) != 2 {
		t.Fatalf("sampled paths = %d, want 2", len(idx))
	}

	// The tier job also probes a landing whose landing node is degraded once due.
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	resetProberCalls(prober)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, domain.NodeAccessTierInterval(domain.NodeTierNormal), domain.NodeAccessTierTick(domain.NodeTierNormal), manualStart)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("tier probe with degraded landing: %v", err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("tier probe calls with degraded landing = %d, want 2 (budget 2)", got)
	}
	// The manual round above left a fresh direct sample, so the tier round
	// reuses it (regardless of Source) and spends the budget on two relays:
	// the best challenger (r1) first, then the oldest untested relay (r2).
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"p:nk_a/nk_l", "p:nk_b/nk_l"}) {
		t.Fatalf("tier probed tags = %v, want [p:nk_a/nk_l p:nk_b/nk_l]", got)
	}
}

func TestProbeNodeAccessPathsSkipDownDisabledOrMissingTransitHops(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthDown}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	// Keep only the 3 transit paths so disabling/removing their transit hops
	// leaves no direct path to probe.
	allCands, lerr := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if lerr != nil {
		t.Fatal(lerr)
	}
	transitOnly := make([]domain.NodeAccessPath, 0, len(allCands))
	for _, c := range allCands {
		if len(c.Hops) > 1 {
			transitOnly = append(transitOnly, c)
		}
	}
	replaceProbeLandingPaths(t, store, landing.LandingNodeKey, transitOnly, &clock.now)
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 3 {
		t.Fatalf("paths = %d, %v, want 3", len(cands), err)
	}
	skippedTag := ""
	expectedTags := map[string]bool{}
	for _, c := range cands {
		if c.Hops[0] == "nk_a" {
			skippedTag = c.Tag
			continue
		}
		expectedTags[c.Tag] = true
	}
	if skippedTag == "" {
		t.Fatal("no path routed through nk_a")
	}
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding: %v", err)
	}
	calls := prober.snapshotCalls()
	if len(calls) != len(expectedTags) {
		t.Fatalf("probe calls = %d, want %d (down transit path skipped)", len(calls), len(expectedTags))
	}
	for _, call := range calls {
		if !expectedTags[call.Tag] {
			t.Fatalf("probed a path with a down transit hop: %+v", call)
		}
	}
	if got, want := tagsOf(calls), []string{"p:nk_b/nk_l", "p:nk_c/nk_l"}; !reflectStrings(got, want) {
		t.Fatalf("probed tags = %v, want %v", got, want)
	}
	idx, err := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := idx[skippedTag]; ok {
		t.Fatalf("down transit path received health: %+v", idx[skippedTag])
	}
	for _, c := range cands {
		if c.Tag == skippedTag {
			continue
		}
		if h, ok := idx[c.Tag]; !ok || h.SampleCount != 1 {
			t.Fatalf("healthy transit path %s health = %+v ok=%v", c.Tag, h, ok)
		}
	}

	// Disabled and missing transit nodes are skipped too: all paths are now
	// unusable, so no probe runs. Advance past the reuse window first so the
	// second manual probe really executes.
	clock.now = clock.now.Add(6 * time.Second)
	before := prober.callCount()
	for i := range store.configs {
		if store.configs[i].Key == "nk_b" {
			store.configs[i].Disabled = true
		}
	}
	kept := make([]domain.NodeConfig, 0, len(store.configs))
	for _, cfg := range store.configs {
		if cfg.Key == "nk_c" {
			continue
		}
		kept = append(kept, cfg)
	}
	store.configs = kept
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding with all paths skipped: %v", err)
	}
	if got := prober.callCount(); got != before {
		t.Fatalf("probe calls with disabled/missing transit = %d, want unchanged %d", got, before)
	}
	stored, err := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Health.State != domain.HealthDown {
		t.Fatalf("landing health with all paths unavailable = %q, want down", stored.Health.State)
	}
	if stored.Health.LastError != "no usable node access path" {
		t.Fatalf("landing health last error = %q, want no usable node access path", stored.Health.LastError)
	}
}

// TestProbeNodeAccessPathsBrokenTransitsStillProbeDirect covers the managed
// shape's direct baseline when every transit relay is broken: the transit paths
// are skipped, only direct [landing] is probed and sampled, and the landing's
// aggregate health stays healthy rather than going down.
func TestProbeNodeAccessPathsBrokenTransitsStillProbeDirect(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthDown}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %d, %v, want 4 (direct + 3 relays)", len(cands), err)
	}
	// One transit down (nk_a already), one disabled (nk_b), one removed (nk_c).
	for i := range store.configs {
		if store.configs[i].Key == "nk_b" {
			store.configs[i].Disabled = true
		}
	}
	kept := make([]domain.NodeConfig, 0, len(store.configs))
	for _, cfg := range store.configs {
		if cfg.Key != "nk_c" {
			kept = append(kept, cfg)
		}
	}
	store.configs = kept

	health, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatalf("ProbeNodeAccessLanding with broken transits: %v", err)
	}
	calls := prober.snapshotCalls()
	if len(calls) != 1 || calls[0].Tag != "n:nk_l" {
		t.Fatalf("probe calls with broken transits = %+v, want exactly 1 call to n:nk_l", calls)
	}
	idx, err := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cands {
		if len(c.Hops) == 1 {
			h, ok := idx[c.Tag]
			if !ok || h.SampleCount != 1 || h.State != domain.HealthHealthy {
				t.Fatalf("direct path health = %+v ok=%v, want 1 healthy sample", h, ok)
			}
			continue
		}
		if _, ok := idx[c.Tag]; ok {
			t.Fatalf("broken transit path %v received health: %+v", c.Hops, idx[c.Tag])
		}
	}
	stored, err := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Health.State != domain.HealthHealthy || health.State != domain.HealthHealthy {
		t.Fatalf("landing aggregate health = stored %q / returned %q, want healthy", stored.Health.State, health.State)
	}
}

type countingNodeProbeStore struct {
	*memStore
	listConfigs   atomic.Int32
	getHealth     atomic.Int32
	getSettings   atomic.Int32
	listLandings  atomic.Int32
	listQuality   atomic.Int32
	listEntries   atomic.Int32
	listAccounts  atomic.Int32
	singleWrites  atomic.Int32
	batchWrites   atomic.Int32
	batchMu       sync.Mutex
	batchLandings []domain.NodeKey
	batchSizes    []int
}

func (s *countingNodeProbeStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	s.getSettings.Add(1)
	return s.memStore.GetSettings(ctx)
}
func (s *countingNodeProbeStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.listConfigs.Add(1)
	return s.memStore.ListNodeConfigs(ctx)
}
func (s *countingNodeProbeStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.getHealth.Add(1)
	return s.memStore.GetHealthIndex(ctx)
}
func (s *countingNodeProbeStore) ListNodeAccessLandings(ctx context.Context) ([]domain.NodeAccessLanding, error) {
	s.listLandings.Add(1)
	return s.memStore.ListNodeAccessLandings(ctx)
}
func (s *countingNodeProbeStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.listQuality.Add(1)
	return s.memStore.ListNodeQualityStates(ctx)
}
func (s *countingNodeProbeStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.listEntries.Add(1)
	return s.memStore.ListEntries(ctx)
}
func (s *countingNodeProbeStore) ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error) {
	s.listAccounts.Add(1)
	return s.memStore.ListAccounts(ctx, entryID)
}
func (s *countingNodeProbeStore) SetNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey, tag string, health domain.NodeAccessPathHealth) error {
	s.singleWrites.Add(1)
	return s.memStore.SetNodeAccessPathHealth(ctx, landing, tag, health)
}
func (s *countingNodeProbeStore) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	s.batchWrites.Add(1)
	s.batchMu.Lock()
	s.batchLandings = append(s.batchLandings, landing)
	s.batchSizes = append(s.batchSizes, len(health))
	s.batchMu.Unlock()
	return s.memStore.SetNodeAccessPathHealthBatch(ctx, landing, health)
}

func TestProbeNodeAccessForTierLoadsSnapshotOnceAndBatchesHealth(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	base.settings.ProbeConcurrency = 1
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	keys := nodeLandingKeysSameSlot(t, interval, tick, 3)
	for _, key := range keys {
		createNodeProbeLanding(t, base, clock, key)
		base.quality[key] = domain.NodeQualityState{NodeKey: key, Tier: domain.NodeTierNormal}
	}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	if got := store.getSettings.Load(); got != 1 {
		t.Fatalf("GetSettings calls = %d, want 1 per round", got)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls = %d, want 1 per round", got)
	}
	// One snapshot read plus one landing-availability re-read per leader.
	if got := store.getHealth.Load(); got != 4 {
		t.Fatalf("GetHealthIndex calls = %d, want 4 (snapshot + 3 leader re-reads)", got)
	}
	if got := store.listLandings.Load(); got != 1 {
		t.Fatalf("ListNodeAccessLandings calls = %d, want 1 per round", got)
	}
	if got := store.listQuality.Load(); got != 1 {
		t.Fatalf("ListNodeQualityStates calls = %d, want 1 per round", got)
	}
	if got := store.listEntries.Load(); got != 0 {
		t.Fatalf("ListEntries calls = %d, want 0 (landing references no longer read entries)", got)
	}
	if got := store.listAccounts.Load(); got != 0 {
		t.Fatalf("ListAccounts calls = %d, want 0 (landing references no longer read accounts)", got)
	}
	if got := store.singleWrites.Load(); got != 0 {
		t.Fatalf("single path health writes = %d, want 0 (batch only)", got)
	}
	if got := store.batchWrites.Load(); got != 3 {
		t.Fatalf("batch path health writes = %d, want 3 (one per landing)", got)
	}
	store.batchMu.Lock()
	defer store.batchMu.Unlock()
	seenLandings := map[domain.NodeKey]bool{}
	for i, landing := range store.batchLandings {
		seenLandings[landing] = true
		if store.batchSizes[i] != 2 {
			t.Fatalf("batch %d size = %d, want 2 (budget 2)", i, store.batchSizes[i])
		}
	}
	for _, key := range keys {
		if !seenLandings[key] {
			t.Fatalf("batch writes missing landing %s: %v", key, store.batchLandings)
		}
	}
	if got := prober.callCount(); got != 6 {
		t.Fatalf("probe calls = %d, want 6 (3 landings x budget 2)", got)
	}
	// Every landing probes its direct path plus its tag-lowest relay.
	gotTags := tagsOf(prober.snapshotCalls())
	wantTags := map[string]bool{}
	for _, key := range keys {
		wantTags["n:"+string(key)] = true
		wantTags["p:nk_a/"+string(key)] = true
	}
	if len(gotTags) != 6 {
		t.Fatalf("probed tags = %v, want 6", gotTags)
	}
	for _, tag := range gotTags {
		if !wantTags[tag] {
			t.Fatalf("unexpected probed tag %q (all=%v)", tag, gotTags)
		}
	}
}

func TestProbeNodeAccessForTierSlowRefreshUsesSnapshot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	if err := base.setPathsUpdatedAt(ctx, landing.LandingNodeKey, clock.now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	// A new transit node makes the slow refresh re-rank relays.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, domain.NodeAccessTierInterval(domain.NodeTierNormal), domain.NodeAccessTierTick(domain.NodeTierNormal), time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls with slow refresh = %d, want 1 (snapshot reused)", got)
	}
	// One snapshot read plus one landing-availability re-read by the leader.
	if got := store.getHealth.Load(); got != 2 {
		t.Fatalf("GetHealthIndex calls with slow refresh = %d, want 2 (snapshot + leader re-read)", got)
	}
	cands, err := base.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths after slow refresh = %d, %v, want 4", len(cands), err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls after slow refresh = %d, want 2 (budget 2)", got)
	}
	if got := store.batchWrites.Load(); got != 1 {
		t.Fatalf("batch writes after slow refresh = %d, want 1", got)
	}
}

// TestProbeNodeAccessForTierSlowRefreshMultipleLandingsReuseSnapshot verifies
// a tier round that expires several landings' paths still reads the node
// catalog once and regenerates every landing through the shared snapshot write
// path.
func TestProbeNodeAccessForTierSlowRefreshMultipleLandingsReuseSnapshot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	// Serial leaders keep the in-memory store helper's unsynchronized landing
	// reads/writes on one goroutine; the snapshot reuse assertion is unaffected.
	base.settings.ProbeConcurrency = 1
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	keys := nodeLandingKeysSameSlot(t, interval, tick, 3)
	landings := make([]domain.NodeAccessLanding, 0, len(keys))
	for _, key := range keys {
		landings = append(landings, createNodeProbeLanding(t, base, clock, key))
	}
	// A new transit node makes every expired landing's slow refresh re-rank
	// relays through the shared snapshot.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	for _, l := range landings {
		base.quality[l.LandingNodeKey] = domain.NodeQualityState{NodeKey: l.LandingNodeKey, Tier: domain.NodeTierNormal}
		if err := base.setPathsUpdatedAt(ctx, l.LandingNodeKey, clock.now.Add(-2*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls with %d expired landings = %d, want 1 (snapshot reused)", len(landings), got)
	}
	for _, l := range landings {
		cands, err := base.ListNodeAccessPaths(ctx, l.LandingNodeKey)
		if err != nil || len(cands) != 4 {
			t.Fatalf("landing %s paths after slow refresh = %d, %v, want 4", l.LandingNodeKey, len(cands), err)
		}
	}
}

type batchGuardStore struct {
	*memStore
	mu          sync.Mutex
	calls       int
	ret         error
	lastLanding domain.NodeKey
	lastSize    int
}

func (s *batchGuardStore) SetNodeAccessPathHealthBatch(ctx context.Context, landing domain.NodeKey, health map[string]domain.NodeAccessPathHealth) error {
	s.mu.Lock()
	s.calls++
	s.lastLanding = landing
	s.lastSize = len(health)
	ret := s.ret
	s.mu.Unlock()
	if ret != nil {
		return ret
	}
	return s.memStore.SetNodeAccessPathHealthBatch(ctx, landing, health)
}

func (s *batchGuardStore) setRet(err error) {
	s.mu.Lock()
	s.ret = err
	s.mu.Unlock()
}

func (s *batchGuardStore) snapshot() (int, domain.NodeKey, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.lastLanding, s.lastSize
}

func TestProbeNodeAccessLandingBatchGuardDiscardAndError(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	store := &batchGuardStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	// A concurrent path/landing change makes the guarded batch discard the
	// writes; the round is not treated as a failure.
	for _, guardErr := range []error{
		fmt.Errorf("%w: path removed", domain.ErrNotFound),
		fmt.Errorf("%w: landing changed", domain.ErrConflict),
	} {
		store.setRet(guardErr)
		clock.now = clock.now.Add(6 * time.Second)
		if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
			t.Fatalf("ProbeNodeAccessLanding with guard error %v: %v", guardErr, err)
		}
		calls, batchLanding, size := store.snapshot()
		if batchLanding != "nk_l" || size != 2 {
			t.Fatalf("batch call landing/size = %q/%d, want nk_l/2", batchLanding, size)
		}
		if calls == 0 {
			t.Fatal("batch write was never attempted")
		}
	}
	idx, err := base.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != 0 {
		t.Fatalf("guarded batch still wrote path health: %+v", idx)
	}
	stored, err := base.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Health.CheckedAt == nil {
		t.Fatal("landing aggregate health not stored after discarded batch")
	}

	// A real store failure still fails the round.
	store.setRet(errors.New("disk failure"))
	clock.now = clock.now.Add(6 * time.Second)
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err == nil {
		t.Fatal("ProbeNodeAccessLanding succeeded despite store batch failure")
	}
}

type incrementalProbeEngine struct {
	*fakeEngine
	mu       sync.Mutex
	updates  []domain.PathHealthIndex
	evaluted []domain.NodeKey
}

func (e *incrementalProbeEngine) UpdatePathHealth(index domain.PathHealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := domain.PathHealthIndex{}
	for k, v := range index {
		cp[k] = v
	}
	e.updates = append(e.updates, cp)
}

func (e *incrementalProbeEngine) EvaluateNodeAccessSelection(landing domain.NodeKey) (NodeAccessSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evaluted = append(e.evaluted, landing)
	return NodeAccessSelectionTransition{}, false
}

func (e *incrementalProbeEngine) snapshot() (updates []domain.PathHealthIndex, evaluated []domain.NodeKey) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]domain.PathHealthIndex(nil), e.updates...), append([]domain.NodeKey(nil), e.evaluted...)
}

func TestProbeNodeAccessLandingPushesOnlyPerLandingPathHealth(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	other := createNodeProbeLanding(t, store, clock, "nk_other")
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %d, %v, want 4", len(cands), err)
	}
	otherCands, err := store.ListNodeAccessPaths(ctx, other.LandingNodeKey)
	if err != nil || len(otherCands) != 4 {
		t.Fatalf("other paths = %d, %v, want 4", len(otherCands), err)
	}
	engine := &incrementalProbeEngine{fakeEngine: &fakeEngine{}}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding: %v", err)
	}
	if engine.setPolicy != 0 {
		t.Fatalf("SetPolicy calls = %d, want 0 (PublishPolicy must be removed from probe)", engine.setPolicy)
	}
	if engine.applyCalls != 0 {
		t.Fatalf("Apply calls = %d, want 0 (no engine rebuild from probe)", engine.applyCalls)
	}
	updates, evaluated := engine.snapshot()
	if len(updates) != 1 {
		t.Fatalf("incremental path-health updates = %d, want 1", len(updates))
	}
	wantKeys := map[string]bool{}
	for _, c := range cands {
		wantKeys[c.Tag] = true
	}
	probedIdx, err := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if len(probedIdx) != 2 {
		t.Fatalf("store path health entries = %d, want 2 (budget 2)", len(probedIdx))
	}
	if len(updates[0]) != len(probedIdx) {
		t.Fatalf("updated path tags = %d, want %d (probed paths only)", len(updates[0]), len(probedIdx))
	}
	for key := range updates[0] {
		if !wantKeys[key] {
			t.Fatalf("incremental update included foreign path tag %q", key)
		}
	}
	for _, c := range otherCands {
		if _, ok := updates[0][c.Tag]; ok {
			t.Fatalf("incremental update included other landing path %q", c.Tag)
		}
	}
	if len(evaluated) != 1 || evaluated[0] != landing.LandingNodeKey {
		t.Fatalf("selection evaluations = %v, want [%s]", evaluated, landing.LandingNodeKey)
	}

	// A landing with no paths still pushes/evaluates only itself and never
	// rebuilds the policy.
	ensureProbeNodeConfig(store, "nk_empty")
	empty, err := store.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_empty"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Probes.ProbeNodeAccessLanding(ctx, empty.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding empty: %v", err)
	}
	updates, evaluated = engine.snapshot()
	if len(updates) != 1 {
		t.Fatalf("empty landing triggered path-health update: %d updates", len(updates))
	}
	if len(evaluated) != 2 || evaluated[1] != empty.LandingNodeKey {
		t.Fatalf("selection evaluations = %v, want landing then empty landing", evaluated)
	}
	if engine.setPolicy != 0 {
		t.Fatalf("SetPolicy calls after empty probe = %d, want 0", engine.setPolicy)
	}
}

func TestProbeNodeAccessForTierLogsRoundSummary(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, time.Time{})
	firstStart := clock.now
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	logs := func() []domain.LogEntry {
		store.mu.Lock()
		defer store.mu.Unlock()
		return append([]domain.LogEntry(nil), store.logs...)
	}
	findSummary := func() map[string]any {
		t.Helper()
		all := logs()
		for i := len(all) - 1; i >= 0; i-- {
			if all[i].Message == "node chain tier probe round finished" {
				return all[i].Attrs
			}
		}
		t.Fatal("tier round summary log not found")
		return nil
	}
	attrs := findSummary()
	if attrs["tier"] != int(domain.NodeTierNormal) {
		t.Fatalf("log tier = %#v, want %d", attrs["tier"], int(domain.NodeTierNormal))
	}
	if attrs["landings"] != 1 || attrs["probed_landings"] != int64(1) || attrs["due_landings"] != 1 {
		t.Fatalf("log landing counts = %#v", attrs)
	}
	if attrs["skipped_unprobeable_landings"] != int64(0) || attrs["skipped_no_path_landings"] != int64(0) {
		t.Fatalf("log skipped landings = %#v", attrs)
	}
	if attrs["probed_candidates"] != int64(2) || attrs["skipped_candidates"] != int64(0) {
		t.Fatalf("log candidate counts = %#v", attrs)
	}
	if attrs["skipped_budget_candidates"] != int64(2) || attrs["skipped_cooldown_candidates"] != int64(0) {
		t.Fatalf("log skipped candidate reasons = %#v", attrs)
	}
	if attrs["skipped_inflight_landings"] != int64(0) || attrs["skipped_not_due_landings"] != int64(0) {
		t.Fatalf("log due filter counts = %#v", attrs)
	}
	if _, ok := attrs["duration_ms"].(int64); !ok {
		t.Fatalf("log duration_ms missing or wrong type: %#v", attrs["duration_ms"])
	}
	if _, ok := attrs["refreshed_landings"].(int64); !ok {
		t.Fatalf("log refreshed_landings missing: %#v", attrs["refreshed_landings"])
	}

	// Landing disabled: advance to the next due slot; the landing is counted as
	// skipped (unprobeable) and not probed. A landing keeps exploring transit
	// while its direct probe is down, so the landing gate is triggered by a
	// disabled/missing landing config instead.
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, firstStart)
	for i := range store.configs {
		if store.configs[i].Key == "nk_l" {
			store.configs[i].Disabled = true
		}
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	attrs = findSummary()
	if attrs["landings"] != 1 || attrs["probed_landings"] != int64(0) || attrs["skipped_unprobeable_landings"] != int64(1) || attrs["due_landings"] != 1 {
		t.Fatalf("log counts with disabled landing = %#v", attrs)
	}
	if attrs["probed_candidates"] != int64(0) {
		t.Fatalf("log probed candidates with disabled landing = %#v", attrs)
	}
}

// TestProbeNodeAccessForTierEmptyRoundSkipsSnapshotLoad verifies that an
// empty tier tick (no due landings) reads only landings and landing tiers and
// never loads settings, configs, health or entry/account references.
func TestProbeNodeAccessForTierEmptyRoundSkipsSnapshotLoad(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	// Give the landing a recent probe timestamp so it is not force-due as a
	// never-probed landing; its T2 slot is also non-matching below.
	checkedAt := clock.now
	if err := base.SetNodeAccessLandingHealth(ctx, landing.LandingNodeKey, domain.Health{State: domain.HealthHealthy, CheckedAt: &checkedAt}); err != nil {
		t.Fatal(err)
	}
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	logger, debugLog := newDebugLogCapture()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Pick a clock time that is NOT the landing's T2 slot.
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	for i := 0; i < 64 && domain.NodeAccessProbeSlotMatches(landing.LandingNodeKey, interval, tick, clock.now); i++ {
		clock.now = clock.now.Add(tick)
	}
	if domain.NodeAccessProbeSlotMatches(landing.LandingNodeKey, interval, tick, clock.now) {
		t.Fatal("could not find a non-matching slot time")
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("empty round probed %d paths", prober.callCount())
	}
	if got := store.listLandings.Load(); got != 1 {
		t.Fatalf("ListNodeAccessLandings calls = %d, want 1", got)
	}
	if got := store.listQuality.Load(); got != 1 {
		t.Fatalf("ListNodeQualityStates calls = %d, want 1", got)
	}
	if got := store.listEntries.Load(); got != 0 {
		t.Fatalf("ListEntries calls in empty round = %d, want 0", got)
	}
	if got := store.listAccounts.Load(); got != 0 {
		t.Fatalf("ListAccounts calls in empty round = %d, want 0", got)
	}
	if got := store.getSettings.Load(); got != 0 {
		t.Fatalf("GetSettings calls in empty round = %d, want 0", got)
	}
	if got := store.listConfigs.Load(); got != 0 {
		t.Fatalf("ListNodeConfigs calls in empty round = %d, want 0", got)
	}
	if got := store.getHealth.Load(); got != 0 {
		t.Fatalf("GetHealthIndex calls in empty round = %d, want 0", got)
	}
	// The empty round must not publish a durable bus log; it only goes to the
	// process debug logger with due_landings=0.
	base.mu.Lock()
	defer base.mu.Unlock()
	for _, entry := range base.logs {
		if entry.Message == "node chain tier probe round finished" {
			t.Fatalf("empty round published a bus log: level %q attrs %#v", entry.Level, entry.Attrs)
		}
	}
	if !debugLog.Contains("node chain tier probe round finished") || !debugLog.Contains("due_landings=0") {
		t.Fatalf("debug log missing empty round summary: %s", debugLog.String())
	}
}

// reflectStrings compares two string slices without importing reflect in every
// probe fixture test.
func reflectStrings(got, want []string) bool {
	if len(got) != len(want) {
		return false
	}
	for i := range got {
		if got[i] != want[i] {
			return false
		}
	}
	return true
}
