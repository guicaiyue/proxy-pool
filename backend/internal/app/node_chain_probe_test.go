package app

import (
	"context"
	"fmt"
	"reflect"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type nodeFakeProber struct {
	mu       sync.Mutex
	outcomes map[string]ProbeOutcome
	errs     map[string]error
	calls    []ProbeTarget
	lastOpts ProbeOptions
}

func newNodeFakeProber() *nodeFakeProber {
	return &nodeFakeProber{
		outcomes: map[string]ProbeOutcome{},
		errs:     map[string]error{},
	}
}

func (p *nodeFakeProber) Probe(_ context.Context, target ProbeTarget, opts ProbeOptions) (ProbeOutcome, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	p.calls = append(p.calls, target)
	p.lastOpts = opts
	if err := p.errs[target.Tag]; err != nil {
		return ProbeOutcome{}, err
	}
	if out, ok := p.outcomes[target.Tag]; ok {
		out.Target = target
		return out, nil
	}
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 100}, nil
}

func (p *nodeFakeProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return len(p.calls)
}

func (p *nodeFakeProber) snapshotCalls() []ProbeTarget {
	p.mu.Lock()
	defer p.mu.Unlock()
	return append([]ProbeTarget(nil), p.calls...)
}

func resetProberCalls(p *nodeFakeProber) {
	p.mu.Lock()
	p.calls = nil
	p.mu.Unlock()
}

// Lower the publication limit without restricting storage or comparison.
const testNodeAccessMaxLandings = 64

func newNodeProbeApp(t *testing.T, store *memStore, prober Prober, engine EngineRuntime) (*App, *fixedClock) {
	t.Helper()
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	if engine == nil {
		engine = &fakeEngine{}
	}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine, NodeAccessMaxLandings: testNodeAccessMaxLandings})
	if err != nil {
		t.Fatal(err)
	}
	// These fixtures drive probes and the injected clock synchronously and
	// mutate the fixture store between steps; keep background discovery from
	// racing those assertions. Tests that exercise a real wake call
	// resumeNodeAccessWake explicitly.
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	return a, clock
}

// Reserve the wake slot so fixture mutations only queue a follow-up pass.
func pauseNodeAccessWake(a *App) {
	a.NodeAccess.wakeMu.Lock()
	a.NodeAccess.wakeRunning = true
	a.NodeAccess.wakeMu.Unlock()
}

func resumeNodeAccessWake(a *App) {
	a.NodeAccess.wakeMu.Lock()
	a.NodeAccess.wakeRunning = false
	a.NodeAccess.wakePending = false
	a.NodeAccess.wakeMu.Unlock()
}

// nodeAccessTestRefreshAt is the fixture timestamp of a completed comparison.
var nodeAccessTestRefreshAt = time.Date(2026, 12, 20, 0, 0, 0, 0, time.UTC)

// ensureProbeNodeConfig upserts a valid, enabled node config for landing so the
// landing probe gate (config present and not disabled) never blocks a fixture.
func ensureProbeNodeConfig(store *memStore, landing domain.NodeKey) {
	for i := range store.configs {
		if store.configs[i].Key == landing {
			return
		}
	}
	store.configs = append(store.configs, domain.NodeConfig{
		Key: landing, Name: string(landing), Protocol: "vless",
		Server: string(landing) + ".example", Port: 443, Country: "US",
		SourceIDs: []int64{1},
	})
}

// createNodeProbeLanding creates a node-access landing for landing with a
// direct path plus up to three relay paths. It ensures a valid config exists
// for the landing and enough valid relay configs exist so the probe gates do
// not skip the fixture. PathsUpdatedAt is set to clock.now.
func createNodeProbeLanding(t *testing.T, store *memStore, clock *fixedClock, landing domain.NodeKey) domain.NodeAccessLanding {
	t.Helper()
	ctx := context.Background()
	ensureProbeNodeConfig(store, landing)
	var relays []domain.NodeKey
	seen := map[domain.NodeKey]bool{landing: true}
	for _, cfg := range store.configs {
		if cfg.Key == landing || seen[cfg.Key] {
			continue
		}
		if cfg.Disabled {
			continue
		}
		seen[cfg.Key] = true
		relays = append(relays, cfg.Key)
	}
	for i := 1; len(relays) < domain.NodeAccessCandidateLimit-1; i++ {
		key := domain.NodeKey(fmt.Sprintf("%s_r%d", landing, i))
		if seen[key] {
			continue
		}
		store.configs = append(store.configs, domain.NodeConfig{
			Key: key, Name: string(key), Protocol: "vless",
			Server: string(key) + ".example", Port: 443, Country: "JP",
			SourceIDs: []int64{1},
		})
		seen[key] = true
		relays = append(relays, key)
	}
	slices.Sort(relays)
	now := clock.now
	l, err := store.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return measuredTestPaths(l.LandingNodeKey, relays[:domain.NodeAccessCandidateLimit-1]...)
	})
	if err != nil {
		t.Fatalf("createNodeProbeLanding %q: %v", landing, err)
	}
	return l
}

// nodeProbeTestLanding creates the default ranked landing fixture.
func nodeProbeTestLanding(t *testing.T, store *memStore) domain.NodeAccessLanding {
	t.Helper()
	return createNodeProbeLanding(t, store, &fixedClock{now: nodeAccessTestRefreshAt}, "nk_l")
}

// replaceProbeLandingPaths replaces the active path set of a landing fixture
// without a revision guard (the test reads the current revision first).
func replaceProbeLandingPaths(t *testing.T, store *memStore, landing domain.NodeKey, paths []domain.NodeAccessPath, at *time.Time) {
	t.Helper()
	ctx := context.Background()
	l, err := store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessLanding %q: %v", landing, err)
	}
	if _, err := store.ReplaceNodeAccessPaths(ctx, landing, l.Revision, paths, at); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths %q: %v", landing, err)
	}
}

// nodeLandingKeysSameSlot returns count distinct landing keys whose
// deterministic probe slot is identical for the given tier interval and tick.
func nodeLandingKeysSameSlot(t *testing.T, interval, tick time.Duration, count int) []domain.NodeKey {
	t.Helper()
	bySlot := map[int][]domain.NodeKey{}
	for i := 1; i < 100000; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_slot_%d", i))
		slot := domain.NodeAccessProbeSlot(key, interval, tick)
		bySlot[slot] = append(bySlot[slot], key)
		if len(bySlot[slot]) >= count {
			return bySlot[slot][:count]
		}
	}
	t.Fatal("could not find landing keys sharing a probe slot")
	return nil
}

// nodeLandingKeysDifferentSlots returns two landing keys whose deterministic
// probe slots differ for the given tier interval and tick.
func nodeLandingKeysDifferentSlots(t *testing.T, interval, tick time.Duration) (domain.NodeKey, domain.NodeKey) {
	t.Helper()
	var first domain.NodeKey
	firstSlot := -1
	for i := 1; i < 100000; i++ {
		key := domain.NodeKey(fmt.Sprintf("nk_diff_%d", i))
		slot := domain.NodeAccessProbeSlot(key, interval, tick)
		if firstSlot < 0 {
			first, firstSlot = key, slot
			continue
		}
		if slot != firstSlot {
			return first, key
		}
	}
	t.Fatal("could not find landing keys with different probe slots")
	return "", ""
}

// lastNodeAccessSlotTime walks at backwards by tick until it lands on the
// landing's deterministic probe slot.
func lastNodeAccessSlotTime(at time.Time, landing domain.NodeKey, interval, tick time.Duration) time.Time {
	for i := 0; i < int(interval/tick)+2 && !domain.NodeAccessProbeSlotMatches(landing, interval, tick, at); i++ {
		at = at.Add(-tick)
	}
	return at
}

// advanceFixedClockToNodeAccessDue advances the fixed clock (in tick steps)
// until the landing's deterministic slot matches and at least interval has
// elapsed since the given last probe start (zero time means never probed).
func advanceFixedClockToNodeAccessDue(clock *fixedClock, landing domain.NodeKey, interval, tick time.Duration, since time.Time) {
	slots := int(interval / tick)
	if slots < 1 {
		slots = 1
	}
	for i := 0; i < 2*slots+4; i++ {
		clock.now = clock.now.Add(tick)
		if !clock.now.Before(since.Add(interval)) && domain.NodeAccessProbeSlotMatches(landing, interval, tick, clock.now) {
			return
		}
	}
	panic("no node access due slot found")
}

func TestProbeNodeAccessLandingUpdatesPathHealthAndSamples(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.settings.ProbeLatencyURLs = []string{"https://global1.example/204", "https://global2.example/204"}
	store.settings.ProbeLatencyURL = "https://global1.example/204"
	store.settings.ProbeIPURLs = []string{"https://ip1.example/json", "https://ip2.example/json"}
	store.settings.ProbeIPURL = "https://ip1.example/json"
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	oldTime := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	// Manual measurements must leave the comparison timestamp untouched.
	if err := store.setPathsUpdatedAt(ctx, landing.LandingNodeKey, oldTime); err != nil {
		t.Fatal(err)
	}
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %+v, %v, want 4", cands, err)
	}
	// Direct path first, then relays in tag order: n:nk_l, p:nk_a/nk_l,
	// p:nk_b/nk_l, p:nk_c/nk_l.
	latencies := map[string]int64{}
	for i, c := range cands {
		lat := int64(100 + i*20)
		latencies[c.Tag] = lat
		prober.outcomes[c.Tag] = ProbeOutcome{OK: true, LatencyMS: lat}
	}
	wantRoundTags := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}
	probedCounts := map[string]int{}
	for round := 0; round < 5; round++ {
		if round > 0 {
			clock.now = clock.now.Add(6 * time.Second)
		}
		before := len(prober.snapshotCalls())
		health, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
		if err != nil {
			t.Fatalf("ProbeNodeAccessLanding round %d: %v", round, err)
		}
		if health.State != domain.HealthHealthy {
			t.Fatalf("aggregate health = %+v", health)
		}
		calls := prober.snapshotCalls()[before:]
		gotTags := tagsOf(calls)
		if !reflect.DeepEqual(gotTags, wantRoundTags) {
			t.Fatalf("round %d probed tags = %v, want %v", round, gotTags, wantRoundTags)
		}
		for _, tag := range gotTags {
			probedCounts[tag]++
		}
	}
	if got := prober.callCount(); got != 4*5 {
		t.Fatalf("probe calls = %d, want %d", got, 4*5)
	}
	calls := prober.snapshotCalls()
	for _, target := range calls {
		if target.Kind != ProbeTargetNodeAccessPath || target.NodeKey != "nk_l" || target.Tag == "" {
			t.Fatalf("unexpected probe target = %+v", target)
		}
	}
	if prober.lastOpts.IPURLs != nil {
		t.Fatalf("candidate probe IPURLs = %#v, want nil", prober.lastOpts.IPURLs)
	}
	if !reflect.DeepEqual(prober.lastOpts.LatencyURLs, []string{"https://global1.example/204"}) {
		t.Fatalf("candidate probe LatencyURLs = %#v, want only the first global target", prober.lastOpts.LatencyURLs)
	}
	idx, err := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cands {
		h := idx[c.Tag]
		wantCount := probedCounts[c.Tag]
		if h.SuccessCount != wantCount || h.SampleCount != wantCount || len(h.RecentSamples) != wantCount {
			t.Fatalf("path %s health = %+v, want %d samples (probed %d times)", c.Tag, h, wantCount, probedCounts[c.Tag])
		}
		if h.State != domain.HealthHealthy {
			t.Fatalf("path %s state = %q", c.Tag, h.State)
		}
		if h.EWMAms != float64(latencies[c.Tag]) {
			t.Fatalf("path %s EWMA = %v, want %d", c.Tag, h.EWMAms, latencies[c.Tag])
		}
		// P95 needs at least 5 successful samples.
		wantP95 := 0.0
		if wantCount >= 5 {
			wantP95 = float64(latencies[c.Tag])
		}
		if h.P95ms != wantP95 {
			t.Fatalf("path %s p95 = %v, want %v", c.Tag, h.P95ms, wantP95)
		}
	}
	// Probing never regenerates or removes paths and never bumps
	// paths_updated_at.
	after, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if len(after) != len(cands) {
		t.Fatalf("paths after probe = %d, want %d", len(after), len(cands))
	}
	for i := range after {
		if after[i].Tag != cands[i].Tag || after[i].ScanRank != cands[i].ScanRank {
			t.Fatalf("manual measurement changed path ranks: %+v", after)
		}
	}
	stored, _ := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if stored.PathsUpdatedAt == nil || !stored.PathsUpdatedAt.Equal(oldTime) {
		t.Fatalf("probe changed paths_updated_at: %v", stored.PathsUpdatedAt)
	}
}

func TestProbeNodeAccessPathFailureKeepsPathAndRecordsSample(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	engine := &currentPathEngine{fakeEngine: &fakeEngine{}, tag: "n:nk_l"}
	a, clock := newNodeProbeApp(t, store, prober, engine)
	landing := nodeProbeTestLanding(t, store)
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %+v, %v, want 4", cands, err)
	}
	// Fail the direct path on every manual measurement.
	failing := "n:nk_l"
	prober.outcomes[failing] = ProbeOutcome{OK: false, Error: "timeout"}

	before := len(prober.snapshotCalls())
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := tagsOf(prober.snapshotCalls()[before:]); !reflect.DeepEqual(got, []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}) {
		t.Fatalf("round 1 probed tags = %v", got)
	}
	listed, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if len(listed) != 4 {
		t.Fatalf("path removed after one failure: %d", len(listed))
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	h := idx[failing]
	if h.State != domain.HealthDegraded || h.ConsecutiveFailures != 1 || h.FailureCount != 1 || h.SampleCount != 1 {
		t.Fatalf("health after one failure = %+v", h)
	}
	if len(h.RecentSamples) != 1 || h.RecentSamples[0].OK {
		t.Fatalf("failure sample not recorded: %+v", h.RecentSamples)
	}
	if otherH := idx["p:nk_a/nk_l"]; otherH.State != domain.HealthHealthy || otherH.SuccessCount != 1 || otherH.SampleCount != 1 {
		t.Fatalf("relay path health after round 1 = %+v", otherH)
	}
	// Repeat within the failure cooldown: explicit manual measurement still
	// attempts all paths.
	for i := range 2 {
		clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
		before = len(prober.snapshotCalls())
		if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
			t.Fatalf("retry %d: %v", i, err)
		}
		if got := tagsOf(prober.snapshotCalls()[before:]); !reflect.DeepEqual(got, []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}) {
			t.Fatalf("retry %d probed tags = %v", i, got)
		}
	}
	idx, _ = store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	h = idx[failing]
	if h.State != domain.HealthDown || h.ConsecutiveFailures != 3 {
		t.Fatalf("health after three failures = %+v", h)
	}
	if listed, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey); len(listed) != 4 {
		t.Fatalf("path removed after down: %d", len(listed))
	}
	// Every relay was measured on every manual round.
	for _, tag := range []string{"p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"} {
		other := idx[tag]
		if other.SuccessCount != 3 || other.SampleCount != 3 || other.State != domain.HealthHealthy {
			t.Fatalf("relay path %s health = %+v", tag, other)
		}
	}
}

func TestProbeNodeAccessLandingUnavailableSkipsRound(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)

	// A down direct node does not prevent measuring end-to-end paths.
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatalf("landing down probe err = %v, want nil", err)
	}
	if prober.callCount() != 4 {
		t.Fatalf("landing down probe calls = %d, want 4", prober.callCount())
	}
	if got := tagsOf(prober.snapshotCalls()); !reflect.DeepEqual(got, []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}) {
		t.Fatalf("landing down probed tags = %v", got)
	}
	if idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey); len(idx) != 4 {
		t.Fatalf("landing down path health entries = %d, want 4", len(idx))
	}

	// Landing disabled: skip whole round with target_unavailable.
	clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
	callsBefore := prober.callCount()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	for i := range store.configs {
		if store.configs[i].Key == landing.LandingNodeKey {
			store.configs[i].Disabled = true
		}
	}
	_, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("landing disabled code = %q err=%v", code, err)
	}
	if prober.callCount() != callsBefore {
		t.Fatalf("probed paths with landing disabled: %d extra calls", prober.callCount()-callsBefore)
	}

	// Landing config missing: same skip.
	clock.now = clock.now.Add(nodeAccessProbeReuseWindow + time.Second)
	store.configs = store.configs[1:]
	_, _, err = a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey)
	if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("landing missing code = %q err=%v", code, err)
	}
	if prober.callCount() != callsBefore {
		t.Fatalf("probed paths with landing missing: %d extra calls", prober.callCount()-callsBefore)
	}
}

func TestProbeNodeAccessPathInfraErrorsSkipSamples(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	cands, err := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	if err != nil || len(cands) != 4 {
		t.Fatalf("paths = %+v, %v, want 4", cands, err)
	}
	tagInfra := "n:nk_l"
	tagOK := "p:nk_a/nk_l"
	prober.outcomes[tagInfra] = ProbeOutcome{
		OK:    false,
		Error: "Get latency: runtime: target unavailable: target_unavailable: outbound not available",
	}
	prober.outcomes[tagOK] = ProbeOutcome{OK: true, LatencyMS: 120}
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	if got := tagsOf(prober.snapshotCalls()); !reflect.DeepEqual(got, []string{tagInfra, tagOK, "p:nk_b/nk_l", "p:nk_c/nk_l"}) {
		t.Fatalf("round 1 probed tags = %v", got)
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if _, exists := idx[tagInfra]; exists {
		t.Fatalf("infra failure recorded as sample: %+v", idx[tagInfra])
	}
	h := idx[tagOK]
	if h.SuccessCount != 1 || h.SampleCount != 1 || len(h.RecentSamples) != 1 || !h.RecentSamples[0].OK {
		t.Fatalf("healthy path health = %+v", h)
	}

	// A Prober-level error is also infrastructure and records no failure.
	// Advance past the 5s reuse window so the second probe really runs.
	clock.now = clock.now.Add(6 * time.Second)
	prober.outcomes[tagOK] = ProbeOutcome{OK: true, LatencyMS: 120}
	prober.errs[tagOK] = context.DeadlineExceeded
	before := len(prober.snapshotCalls())
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	// Both manual rounds visit the same path set.
	if got := tagsOf(prober.snapshotCalls()[before:]); !reflect.DeepEqual(got, []string{tagInfra, tagOK, "p:nk_b/nk_l", "p:nk_c/nk_l"}) {
		t.Fatalf("round 2 probed tags = %v", got)
	}
	idx, _ = store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	if idx[tagOK].SampleCount != 1 || idx[tagOK].SuccessCount != 1 {
		t.Fatalf("prober error changed samples: %+v", idx[tagOK])
	}
	if _, exists := idx[tagInfra]; exists {
		t.Fatalf("second infra failure recorded as sample: %+v", idx[tagInfra])
	}
}

func TestProbeNodeAccessPathPreservesUnprobedSampleWithoutStale(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	engine := &currentPathEngine{fakeEngine: &fakeEngine{}, tag: "n:nk_l"}
	a, clock := newNodeProbeApp(t, store, prober, engine)
	landing := nodeProbeTestLanding(t, store)
	cands, _ := store.ListNodeAccessPaths(ctx, landing.LandingNodeKey)
	tagStale := "n:nk_l"
	tagOK := "p:nk_a/nk_l"
	oldChecked := clock.now.Add(-1000 * time.Second)
	lat := int64(90)
	if err := store.SetNodeAccessPathHealth(ctx, landing.LandingNodeKey, cands[0].Tag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 90, SampleCount: 1, SuccessCount: 1, CheckedAt: &oldChecked,
	}); err != nil {
		t.Fatal(err)
	}
	prober.outcomes[tagStale] = ProbeOutcome{OK: false, Error: "runtime: target unavailable: outbound not available", At: clock.now}
	prober.outcomes[tagOK] = ProbeOutcome{OK: true, LatencyMS: 100, At: clock.now}
	if _, _, err := a.Probes.ProbeNodeAccessLanding(ctx, landing.LandingNodeKey); err != nil {
		t.Fatal(err)
	}
	calls := prober.snapshotCalls()
	if got := tagsOf(calls); !reflect.DeepEqual(got, []string{tagStale, tagOK, "p:nk_b/nk_l", "p:nk_c/nk_l"}) {
		t.Fatalf("probed tags = %v, want all materialized paths", got)
	}
	idx, _ := store.GetNodeAccessPathHealth(ctx, landing.LandingNodeKey)
	stale := idx[tagStale]
	// Samples never expire by age: an infra-skipped path keeps its stored
	// healthy sample unmarked instead of being marked stale in storage.
	if stale.Stale || stale.CheckedAt == nil || !stale.CheckedAt.Equal(oldChecked) || stale.SampleCount != 1 {
		t.Fatalf("unprobed path health was altered or marked stale = %+v", stale)
	}
	ok := idx[tagOK]
	if ok.Stale || ok.SampleCount != 1 || !ok.RecentSamples[0].OK {
		t.Fatalf("probed path = %+v", ok)
	}
}

func TestProbeNodeAccessForTierFiltersTiers(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := nodeProbeTestLanding(t, store)
	if err := store.setPathsUpdatedAt(ctx, landing.LandingNodeKey, clock.now); err != nil {
		t.Fatal(err)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	t2Interval, t2Tick := domain.NodeAccessTierInterval(domain.NodeTierNormal), domain.NodeAccessTierTick(domain.NodeTierNormal)
	t1Interval, t1Tick := domain.NodeAccessTierInterval(domain.NodeTierHigh), domain.NodeAccessTierTick(domain.NodeTierHigh)

	advanceFixedClockToNodeAccessDue(clock, "nk_l", t2Interval, t2Tick, time.Time{})
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierHigh); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T1 job probed T2 landing: %d calls", prober.callCount())
	}
	// T3 job never probes.
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierBad); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T3 job probed landings: %d calls", prober.callCount())
	}
	// Matching tier verifies the due landing's primary and first standby (the
	// landing was never probed, so it is still due at the current slot time).
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("T2 job calls = %d, want 2", prober.callCount())
	}

	// A T3 landing still schedules at T2, so the T1 job never picks it up and
	// the T2 job skips it while it is not due.
	resetProberCalls(prober)
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierBad}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierHigh); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("not-due / wrong-tier landing probed by tier job: %d calls", prober.callCount())
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierHigh}
	advanceFixedClockToNodeAccessDue(clock, "nk_l", t1Interval, t1Tick, clock.now)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierHigh); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("T1 job redialed %d fresh paths", prober.callCount())
	}

	// Unknown quality state defaults to T2.
	resetProberCalls(prober)
	delete(store.quality, "nk_l")
	advanceFixedClockToNodeAccessDue(clock, "nk_l", t2Interval, t2Tick, clock.now)
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 2 {
		t.Fatalf("unknown-tier job calls = %d, want 2", prober.callCount())
	}
}

func TestProbeNodeAccessTierVerifiesRemainingBackups(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	prober := newNodeFakeProber()
	a, clock := newNodeProbeApp(t, store, prober, nil)
	landing := createNodeProbeLanding(t, store, clock, "nk_l")
	prober.outcomes["n:nk_l"] = ProbeOutcome{OK: false, Error: "timeout"}
	prober.outcomes["p:nk_a/nk_l"] = ProbeOutcome{OK: false, Error: "timeout"}
	prober.outcomes["p:nk_b/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 60}
	prober.outcomes["p:nk_c/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 30}
	if err := a.Probes.ProbeNodeAccessForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	want := []string{"n:nk_l", "p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"}
	if got := tagsOf(prober.snapshotCalls()); !slices.Equal(got, want) {
		t.Fatalf("keepalive probes = %v, want %v", got, want)
	}
	h, err := store.GetNodeAccessLanding(ctx, landing.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if h.Health.State != domain.HealthHealthy || h.Health.LatencyMS == nil || *h.Health.LatencyMS != 60 {
		t.Fatalf("aggregate must choose first ranked healthy backup, not faster fourth path: %+v", h.Health)
	}
}

type selectingFakeEngine struct {
	*fakeEngine
	mu    sync.Mutex
	queue []NodeAccessSelectionTransition
	calls int
}

func (e *selectingFakeEngine) EvaluateNodeAccessSelection(landing domain.NodeKey) (NodeAccessSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.calls++
	for i, tr := range e.queue {
		if tr.LandingNodeKey != landing {
			continue
		}
		e.queue = append(e.queue[:i], e.queue[i+1:]...)
		return tr, true
	}
	return NodeAccessSelectionTransition{}, false
}

func (e *selectingFakeEngine) evaluateCalls() int {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.calls
}

func TestCatalogPublishesNodeAccessSwitchEventBridge(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	engine := &selectingFakeEngine{fakeEngine: &fakeEngine{}}
	a, _ := newNodeProbeApp(t, store, nil, engine)
	_ = nodeProbeTestLanding(t, store)

	oldPath := domain.PathTerminalTag([]domain.NodeKey{"nk_a", "nk_l"})
	newPath := domain.PathTerminalTag([]domain.NodeKey{"nk_l"})
	engine.queue = append(engine.queue, NodeAccessSelectionTransition{
		LandingNodeKey: "nk_l",
		OldTag:         oldPath,
		NewTag:         newPath,
		OldHops:        []domain.NodeKey{"nk_a", "nk_l"},
		NewHops:        []domain.NodeKey{"nk_l"},
		OldState:       "unknown",
		NewState:       "healthy",
		Reason:         "faster",
	})
	if err := a.Catalog.PushPathHealth(ctx); err != nil {
		t.Fatal(err)
	}
	events := nodeAccessSwitchEvents(store)
	if len(events) != 1 {
		t.Fatalf("node.access_path_switched events = %d, want 1", len(events))
	}
	data := events[0].Data
	if data["landing_node_key"] != "nk_l" {
		t.Fatalf("event landing_node_key = %#v", data)
	}
	if data["old_tag"] != "p:nk_a/nk_l" || data["new_tag"] != "n:nk_l" {
		t.Fatalf("event content tags = %#v / %#v, want literal p:nk_a/nk_l and n:nk_l", data["old_tag"], data["new_tag"])
	}
	for _, forbidden := range []string{"chain_id", "managed", "old_path_key", "new_path_key", "path_key"} {
		if _, has := data[forbidden]; has {
			t.Fatalf("event must not carry %q: %#v", forbidden, data)
		}
	}
	if _, has := data["old_slot"]; has {
		t.Fatalf("event must not carry old_slot: %#v", data)
	}
	if _, has := data["new_slot"]; has {
		t.Fatalf("event must not carry new_slot: %#v", data)
	}
	if data["old_state"] != "unknown" || data["new_state"] != "healthy" {
		t.Fatalf("event states = %#v", data)
	}
	if data["reason"] != "faster" {
		t.Fatalf("event reason/tolerance = %#v", data)
	}
	oldHops, _ := data["old_hops"].([]string)
	newHops, _ := data["new_hops"].([]string)
	if len(oldHops) != 2 || oldHops[0] != "nk_a" || oldHops[1] != "nk_l" || len(newHops) != 1 || newHops[0] != "nk_l" {
		t.Fatalf("event hops = %#v %#v", data["old_hops"], data["new_hops"])
	}
	oldPrefix, _ := data["old_prefix"].([]string)
	newPrefix, _ := data["new_prefix"].([]string)
	if len(oldPrefix) != 1 || oldPrefix[0] != "nk_a" || len(newPrefix) != 0 {
		t.Fatalf("event prefixes = %#v %#v", data["old_prefix"], data["new_prefix"])
	}

	// No transition returned => no event.
	if err := a.Catalog.PushPathHealth(ctx); err != nil {
		t.Fatal(err)
	}
	if got := nodeAccessSwitchEvents(store); len(got) != 1 {
		t.Fatalf("events without transition = %d, want 1", len(got))
	}
	if engine.evaluateCalls() < 2 {
		t.Fatalf("evaluator calls = %d, want >=2", engine.evaluateCalls())
	}

	// Refresh evaluates after reconcile and publishes a real transition.
	engine.queue = append(engine.queue, NodeAccessSelectionTransition{
		LandingNodeKey: "nk_l",
		OldTag:         newPath,
		NewTag:         oldPath,
		OldHops:        []domain.NodeKey{"nk_l"},
		NewHops:        []domain.NodeKey{"nk_a", "nk_l"},
		OldState:       "healthy",
		NewState:       "healthy",
		Reason:         "faster",
	})
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if got := nodeAccessSwitchEvents(store); len(got) != 2 {
		t.Fatalf("events after Refresh = %d, want 2", len(got))
	}
}

func nodeAccessSwitchEvents(store *memStore) []domain.Event {
	store.mu.Lock()
	defer store.mu.Unlock()
	out := make([]domain.Event, 0)
	for _, e := range store.events {
		if e.Type == domain.EventNodeAccessPathSwitched {
			out = append(out, e)
		}
	}
	return out
}

func TestNodeAccessLandingProbeable(t *testing.T) {
	baseConfigs := map[domain.NodeKey]domain.NodeConfig{"nk_l": {Key: "nk_l"}}
	cases := []struct {
		name    string
		landing domain.NodeKey
		configs map[domain.NodeKey]domain.NodeConfig
		want    bool
	}{
		{"enabled landing", "nk_l", baseConfigs, true},
		{"missing landing config", "nk_l", nil, false},
		{"disabled landing config", "nk_l", map[domain.NodeKey]domain.NodeConfig{"nk_l": {Key: "nk_l", Disabled: true}}, false},
		{"blank landing key", " ", map[domain.NodeKey]domain.NodeConfig{" ": {Key: " "}}, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if got := nodeAccessLandingProbeable(tc.landing, tc.configs); got != tc.want {
				t.Fatalf("nodeAccessLandingProbeable = %v, want %v", got, tc.want)
			}
		})
	}
}

func TestNodeAccessPathHopsUsableLandingGate(t *testing.T) {
	configs := func() map[domain.NodeKey]domain.NodeConfig {
		return map[domain.NodeKey]domain.NodeConfig{
			"nk_r": {Key: "nk_r"},
			"nk_l": {Key: "nk_l"},
		}
	}
	cases := []struct {
		name   string
		hops   []domain.NodeKey
		mutate func(cfg map[domain.NodeKey]domain.NodeConfig, h domain.HealthIndex)
		want   bool
	}{
		{"1-hop landing down", []domain.NodeKey{"nk_l"}, func(_ map[domain.NodeKey]domain.NodeConfig, h domain.HealthIndex) {
			h["nk_l"] = domain.Health{State: domain.HealthDown}
		}, true},
		{"1-hop landing no health record", []domain.NodeKey{"nk_l"}, nil, true},
		{"1-hop landing disabled", []domain.NodeKey{"nk_l"}, func(c map[domain.NodeKey]domain.NodeConfig, _ domain.HealthIndex) {
			c["nk_l"] = domain.NodeConfig{Key: "nk_l", Disabled: true}
		}, false},
		{"1-hop landing missing config", []domain.NodeKey{"nk_l"}, func(c map[domain.NodeKey]domain.NodeConfig, _ domain.HealthIndex) {
			delete(c, "nk_l")
		}, false},
		{"2-hop relay healthy landing down", []domain.NodeKey{"nk_r", "nk_l"}, func(_ map[domain.NodeKey]domain.NodeConfig, h domain.HealthIndex) {
			h["nk_r"] = domain.Health{State: domain.HealthHealthy}
			h["nk_l"] = domain.Health{State: domain.HealthDown}
		}, true},
		{"2-hop relay healthy landing no health record", []domain.NodeKey{"nk_r", "nk_l"}, func(_ map[domain.NodeKey]domain.NodeConfig, h domain.HealthIndex) {
			h["nk_r"] = domain.Health{State: domain.HealthHealthy}
		}, true},
		{"2-hop relay down landing healthy", []domain.NodeKey{"nk_r", "nk_l"}, func(_ map[domain.NodeKey]domain.NodeConfig, h domain.HealthIndex) {
			h["nk_r"] = domain.Health{State: domain.HealthDown}
			h["nk_l"] = domain.Health{State: domain.HealthHealthy}
		}, false},
		{"2-hop relay degraded landing down", []domain.NodeKey{"nk_r", "nk_l"}, func(_ map[domain.NodeKey]domain.NodeConfig, h domain.HealthIndex) {
			h["nk_r"] = domain.Health{State: domain.HealthDegraded}
			h["nk_l"] = domain.Health{State: domain.HealthDown}
		}, true},
		{"2-hop relay disabled", []domain.NodeKey{"nk_r", "nk_l"}, func(c map[domain.NodeKey]domain.NodeConfig, _ domain.HealthIndex) {
			c["nk_r"] = domain.NodeConfig{Key: "nk_r", Disabled: true}
		}, false},
		{"2-hop relay missing config", []domain.NodeKey{"nk_r", "nk_l"}, func(c map[domain.NodeKey]domain.NodeConfig, _ domain.HealthIndex) {
			delete(c, "nk_r")
		}, false},
		{"empty hops", nil, nil, false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cfg := configs()
			h := domain.HealthIndex{}
			if tc.mutate != nil {
				tc.mutate(cfg, h)
			}
			snap := &nodeAccessProbeSnapshot{configByKey: cfg, health: h}
			if got := nodeAccessPathHopsUsable(tc.hops, snap); got != tc.want {
				t.Fatalf("nodeAccessPathHopsUsable(%v) = %v, want %v", tc.hops, got, tc.want)
			}
		})
	}
}
