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
	// Degraded means FailStreak > 0 while usably outside any disabled window:
	// such a node (and a degraded transit hop) must still be probed.
	store.health["nk_l"] = domain.Health{FailStreak: 2}
	store.health["nk_a"] = domain.Health{FailStreak: 1}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	landing := createNodeProbeTransitLanding(t, store, clock, "nk_l", "nk_a")
	manualStart := clock.now
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding with degraded landing: %v", err)
	}
	if got := prober.callCount(); got != 1 {
		t.Fatalf("probe calls = %d, want 1 (the single current path)", got)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"p:nk_a/nk_l"}) {
		t.Fatalf("degraded landing probed tags = %v, want the current transit path", got)
	}
	paths := mustListNodeAccessPaths(t, store, landing.LandingNodeKey)
	if len(paths) != 1 || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 100 ||
		paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(manualStart) {
		t.Fatalf("path sample after degraded round = %+v", paths)
	}
	// A transit-path success refreshes the landing health observation
	// (latency/checked_at) but does not clear the node-level fail_streak:
	// only a direct [L] path success resets that streak.
	if h := store.health["nk_l"]; h.FailStreak != 2 || h.LatencyMS == nil || *h.LatencyMS != 100 ||
		h.CheckedAt == nil || !h.CheckedAt.Equal(manualStart) {
		t.Fatalf("node health after degraded transit round = %+v, want latency refreshed and fail_streak kept", h)
	}

	// The tier keepalive probes the same single current path again.
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	resetProberCalls(prober)
	interval, tick := domain.NodeAccessTierInterval(domain.NodeTierNormal), domain.NodeAccessTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, manualStart)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("tier keepalive with degraded node: %v", err)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"p:nk_a/nk_l"}) {
		t.Fatalf("tier keepalive probed %v, want current path", got)
	}
}

func TestProbeNodeAccessPathSkipsUnusableHopsAndReselects(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	landing := createNodeProbeTransitLanding(t, store, clock, "nk_l", "nk_a")
	// The current path runs through a node inside its disabled window: the round
	// must not dial it and instead reselects the fastest usable relay (nk_b).
	until := clock.now.Add(time.Hour)
	store.health["nk_a"] = domain.Health{FailStreak: 2, DisabledUntil: &until}
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding with down transit: %v", err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probe calls with down transit = %d, want 0", got)
	}
	paths, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(paths) != 1 || paths[0].Tag != "p:nk_b/nk_l" {
		t.Fatalf("paths after down transit = %+v, %v; want reselected p:nk_b/nk_l", paths, err)
	}
	if paths[0].LatencyMS != nil || paths[0].CheckedAt != nil {
		t.Fatalf("skipped probe recorded a sample: %+v", paths[0])
	}

	// Now the reselected relay is disabled and the other relay was removed:
	// the round still dials nothing and falls back to the direct path.
	clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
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
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding with no usable relay: %v", err)
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probe calls with no usable hop = %d, want 0", got)
	}
	paths, err = store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(paths) != 1 || paths[0].Tag != "n:nk_l" {
		t.Fatalf("paths with no usable relay = %+v, %v; want direct fallback", paths, err)
	}
	if paths[0].LatencyMS != nil || paths[0].CheckedAt != nil {
		t.Fatalf("skipped probe recorded a sample on direct fallback: %+v", paths[0])
	}
}

// TestProbeNodeAccessManualOnlyDialsCurrentUsablePath verifies that manual
// measurements dial only the landing's current path and cannot reach disabled
// or missing nodes.
func TestProbeNodeAccessManualOnlyDialsCurrentUsablePath(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	// One relay down (nk_a), one disabled (nk_b), one removed (nk_c): only the
	// direct path remains usable.
	until := time.Date(2026, 12, 19, 3, 0, 0, 0, time.UTC)
	store.health["nk_a"] = domain.Health{FailStreak: 2, DisabledUntil: &until}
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
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	landing := createNodeProbeLanding(t, store, clock, "nk_l")

	health, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatalf("ProbeNodeAccessLanding: %v", err)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflectStrings(got, []string{"n:nk_l"}) {
		t.Fatalf("manual probes = %v, want only the direct path", got)
	}
	paths := mustListNodeAccessPaths(t, store, landing.LandingNodeKey)
	if len(paths) != 1 || paths[0].Tag != "n:nk_l" || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 100 {
		t.Fatalf("direct path sample = %+v", paths)
	}
	if health.LatencyMS == nil || *health.LatencyMS != 100 || health.FailStreak != 0 {
		t.Fatalf("node health after probe = %+v, want healthy sample", health)
	}
}

type countingNodeProbeStore struct {
	*memStore
	listConfigs  atomic.Int32
	getHealth    atomic.Int32
	getSettings  atomic.Int32
	listLandings atomic.Int32
	listQuality  atomic.Int32
	listEntries  atomic.Int32
	listAccounts atomic.Int32
	listAllPaths atomic.Int32
	sampleWrites atomic.Int32
	sampleMu     sync.Mutex
	sampleTags   []string
	sampleErr    error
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
func (s *countingNodeProbeStore) ListAllNodeAccessPaths(ctx context.Context) (map[domain.NodeKey][]domain.NodeAccessPath, error) {
	s.listAllPaths.Add(1)
	return s.memStore.ListAllNodeAccessPaths(ctx)
}
func (s *countingNodeProbeStore) SetNodeAccessPathSample(ctx context.Context, landing domain.NodeKey, tag string, latencyMS *int64, checkedAt time.Time) (bool, error) {
	s.sampleWrites.Add(1)
	s.sampleMu.Lock()
	if s.sampleErr != nil {
		err := s.sampleErr
		s.sampleMu.Unlock()
		return false, err
	}
	s.sampleTags = append(s.sampleTags, tag)
	s.sampleMu.Unlock()
	return s.memStore.SetNodeAccessPathSample(ctx, landing, tag, latencyMS, checkedAt)
}

func TestProbeNodeAccessForTierLoadsSnapshotOnceAndWritesSingleSamples(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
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
	pauseFailoverWake(a)
	advanceFixedClockToNodeAccessDue(clock, keys[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeAccessForTier: %v", err)
	}
	if got := store.getSettings.Load(); got != 1 {
		t.Fatalf("GetSettings calls = %d, want 1 per round", got)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls = %d, want 1 per round", got)
	}
	// One snapshot read plus one health re-read per leader.
	if got := store.getHealth.Load(); got != 4 {
		t.Fatalf("GetHealthIndex calls = %d, want 4 (snapshot + 3 leader re-reads)", got)
	}
	if got := store.listLandings.Load(); got != 1 {
		t.Fatalf("ListNodeAccessLandings calls = %d, want 1 per round", got)
	}
	if got := store.listQuality.Load(); got != 1 {
		t.Fatalf("ListNodeQualityStates calls = %d, want 1 per round", got)
	}
	if got := store.listAllPaths.Load(); got != 1 {
		t.Fatalf("ListAllNodeAccessPaths calls = %d, want 1 per round", got)
	}
	if got := store.listEntries.Load(); got != 1 {
		t.Fatalf("ListEntries calls = %d, want 1 per round (port latency limits)", got)
	}
	if got := store.listAccounts.Load(); got != 0 {
		t.Fatalf("ListAccounts calls = %d, want 0 (landing references no longer read accounts)", got)
	}
	if got := store.sampleWrites.Load(); got != 3 {
		t.Fatalf("path sample writes = %d, want 3 (one per probed landing)", got)
	}
	if got := prober.callCount(); got != 3 {
		t.Fatalf("probe calls = %d, want 3 (3 landings x 1 current path)", got)
	}
	gotTags := tagsOf(prober.snapshotCalls())
	wantTags := map[string]bool{}
	for _, key := range keys {
		wantTags["n:"+string(key)] = true
	}
	if len(gotTags) != 3 {
		t.Fatalf("probed tags = %v, want 3", gotTags)
	}
	for _, tag := range gotTags {
		if !wantTags[tag] {
			t.Fatalf("unexpected probed tag %q (all=%v)", tag, gotTags)
		}
	}
	store.sampleMu.Lock()
	tags := append([]string(nil), store.sampleTags...)
	store.sampleMu.Unlock()
	if len(tags) != 3 {
		t.Fatalf("sampled tags = %v, want 3", tags)
	}
}

func TestProbeNodeAccessLandingSampleWriteFailureSkipsRound(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)

	// A path write that fails (e.g. the path row disappeared concurrently)
	// makes the probe closure report no sampled evidence, so the round is not
	// counted and no node health is published. The dial itself did happen.
	wantCalls := 0
	for _, guardErr := range []error{
		fmt.Errorf("%w: path removed", domain.ErrNotFound),
		fmt.Errorf("%w: landing changed", domain.ErrConflict),
	} {
		store.sampleMu.Lock()
		store.sampleErr = guardErr
		store.sampleMu.Unlock()
		clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
		if _, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil || outcome.Sampled {
			t.Fatalf("failed sample write %v: outcome=%+v err=%v; want no sampled evidence", guardErr, outcome, err)
		}
		wantCalls++
		if got := prober.callCount(); got != wantCalls {
			t.Fatalf("probe calls after %v = %d, want %d (dialed but sample write discarded the round)", guardErr, got, wantCalls)
		}
	}
	paths := mustListNodeAccessPaths(t, base, landing.LandingNodeKey)
	if paths[0].LatencyMS != nil || paths[0].CheckedAt != nil {
		t.Fatalf("failed sample write stored a sample: %+v", paths[0])
	}
	if h := base.health["nk_l"]; h.LatencyMS != nil || h.CheckedAt != nil || h.FailStreak != 0 {
		t.Fatalf("failed sample write changed node health: %+v", h)
	}

	// With the store healthy again the same probe records its sample.
	store.sampleMu.Lock()
	store.sampleErr = nil
	store.sampleMu.Unlock()
	clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
	if _, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil || !outcome.Sampled {
		t.Fatalf("recovered probe = %+v, %v; want sampled", outcome, err)
	}
	if paths := mustListNodeAccessPaths(t, base, landing.LandingNodeKey); paths[0].LatencyMS == nil || *paths[0].LatencyMS != 100 {
		t.Fatalf("recovered path sample = %+v", paths[0])
	}
}

// TestProbeNodeAccessLandingWritesOnlyItsOwnPathAndHealth pins per-landing
// isolation in the single-path model: a probe refreshes the current path sample
// and node target_health of the probed landing only, never another landing's
// rows, and never bumps paths_updated_at.
func TestProbeNodeAccessLandingWritesOnlyItsOwnPathAndHealth(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeTransitLanding(t, store, clock, "nk_l", "nk_a")
	other := createNodeProbeTransitLanding(t, store, clock, "nk_other", "nk_a")
	engine := &fakeEngine{}
	a, err := New(Deps{Clock: clock, Store: store, Prober: newNodeFakeProber(), Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("ProbeNodeAccessLanding: %v", err)
	}
	// The probed landing carries the fresh sample and node health.
	paths := mustListNodeAccessPaths(t, store, landing.LandingNodeKey)
	if len(paths) != 1 || paths[0].Tag != "p:nk_a/nk_l" || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 100 {
		t.Fatalf("probed landing paths = %+v", paths)
	}
	if h := store.health["nk_l"]; h.LatencyMS == nil || *h.LatencyMS != 100 {
		t.Fatalf("probed landing node health = %+v", h)
	}
	// The other landing keeps its path untouched and its node health absent.
	otherPaths := mustListNodeAccessPaths(t, store, other.LandingNodeKey)
	if len(otherPaths) != 1 || otherPaths[0].Tag != "p:nk_a/nk_other" || otherPaths[0].LatencyMS != nil || otherPaths[0].CheckedAt != nil {
		t.Fatalf("other landing paths changed by probe = %+v", otherPaths)
	}
	if h, ok := store.health["nk_other"]; ok && (h.LatencyMS != nil || h.CheckedAt != nil) {
		t.Fatalf("other landing node health changed by probe = %+v", h)
	}
	for _, key := range []domain.NodeKey{landing.LandingNodeKey, other.LandingNodeKey} {
		got, err := store.GetNodeAccessLanding(ctx, key)
		if err != nil || got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(clock.now) {
			t.Fatalf("paths_updated_at for %s changed by probe = %+v, %v", key, got.PathsUpdatedAt, err)
		}
	}

	// A landing with no active path still completes without writing anything
	// and without affecting other landings.
	ensureProbeNodeConfig(store, "nk_empty")
	if _, err := store.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_empty"}); err != nil {
		t.Fatal(err)
	}
	if _, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, "nk_empty"); err != nil || outcome.Sampled {
		t.Fatalf("empty landing probe = %+v, %v; want no samples", outcome, err)
	}
	if paths := mustListNodeAccessPaths(t, store, "nk_empty"); len(paths) != 0 {
		t.Fatalf("empty landing gained paths: %+v", paths)
	}
	if h, ok := store.health["nk_empty"]; ok && (h.LatencyMS != nil || h.CheckedAt != nil) {
		t.Fatalf("empty landing gained node health: %+v", h)
	}
}

func TestProbeNodeAccessForTierLogsRoundSummary(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, time.Time{})
	firstStart := clock.now
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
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
			if all[i].Message == "node access tier probe round finished" {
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
	if attrs["probed_candidates"] != int64(1) {
		t.Fatalf("log candidate counts = %#v, want 1 current path", attrs)
	}
	if attrs["skipped_inflight_landings"] != int64(0) || attrs["skipped_not_due_landings"] != int64(0) {
		t.Fatalf("log due filter counts = %#v", attrs)
	}
	if _, ok := attrs["duration_ms"].(int64); !ok {
		t.Fatalf("log duration_ms missing or wrong type: %#v", attrs["duration_ms"])
	}

	// Landing disabled: advance to the next due slot; the landing is counted as
	// skipped (unprobeable) and not probed.
	advanceFixedClockToNodeAccessDue(clock, landing.LandingNodeKey, interval, tick, firstStart)
	for i := range store.configs {
		if store.configs[i].Key == "nk_l" {
			store.configs[i].Disabled = true
		}
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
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
// empty tier tick (no due landings) reads only landings, landing tiers and
// current-path timestamps, and never loads settings, configs, health or
// entry/account references.
func TestProbeNodeAccessForTierEmptyRoundSkipsSnapshotLoad(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, base, clock, "nk_l")
	// Give the landing a recent current-path sample so it is not force-due as a
	// never-probed landing; its T2 slot is also non-matching below.
	checkedAt := clock.now
	if ok, err := base.SetNodeAccessPathSample(ctx, landing.LandingNodeKey, "n:nk_l", int64Ptr(80), checkedAt); err != nil || !ok {
		t.Fatalf("seed path sample = %v, %v", ok, err)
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
	pauseFailoverWake(a)
	// Pick a clock time that is NOT the landing's T2 slot.
	interval := domain.NodeAccessTierInterval(domain.NodeTierNormal)
	tick := domain.NodeAccessTierTick(domain.NodeTierNormal)
	for i := 0; i < 64 && domain.NodeAccessProbeSlotMatches(landing.LandingNodeKey, interval, tick, clock.now); i++ {
		clock.now = clock.now.Add(tick)
	}
	if domain.NodeAccessProbeSlotMatches(landing.LandingNodeKey, interval, tick, clock.now) {
		t.Fatal("could not find a non-matching slot time")
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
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
	if got := store.listAllPaths.Load(); got != 1 {
		t.Fatalf("ListAllNodeAccessPaths calls = %d, want 1 (current-path timestamps)", got)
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
	if got := store.sampleWrites.Load(); got != 0 {
		t.Fatalf("sample writes in empty round = %d, want 0", got)
	}
	// The empty round must not publish a durable bus log; it only goes to the
	// process debug logger with due_landings=0.
	base.mu.Lock()
	defer base.mu.Unlock()
	for _, entry := range base.logs {
		if entry.Message == "node access tier probe round finished" {
			t.Fatalf("empty round published a bus log: level %q attrs %#v", entry.Level, entry.Attrs)
		}
	}
	if !debugLog.Contains("node access tier probe round finished") || !debugLog.Contains("due_landings=0") {
		t.Fatalf("debug log missing empty round summary: %s", debugLog.String())
	}
}

// TestProbeNodeAccessLandingStoreHealthFailureLeavesNoSampledEvidence: a store
// error from the node health writer does not panic and does not fail the probe
// caller, but it also leaves the round unsampled and the node health unwritten.
func TestProbeNodeAccessLandingStoreHealthFailureLeavesNoSampledEvidence(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	a, err := New(Deps{Clock: clock, Store: &failingHealthUpdateStore{memStore: store}, Prober: newNodeFakeProber()})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	_, outcome, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatalf("ProbeNodeAccessLanding returned the health write error: %v", err)
	}
	if outcome.Sampled {
		t.Fatalf("outcome = %+v, want no sampled evidence when node health could not be written", outcome)
	}
	if h := store.health["nk_l"]; h.LatencyMS != nil || h.CheckedAt != nil || h.FailStreak != 0 {
		t.Fatalf("node health was written despite the store failure: %+v", h)
	}
}

type failingHealthUpdateStore struct {
	*memStore
}

func (s *failingHealthUpdateStore) UpdateNodeHealth(context.Context, domain.NodeKey, func(*domain.Health) error) (domain.Health, error) {
	return domain.Health{}, errors.New("disk failure")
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
