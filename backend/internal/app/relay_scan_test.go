package app

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestRelayScheduleEveryIntervalSeedOnEmptyPoolAndFairness(t *testing.T) {
	now := time.Unix(10000, 0)
	settings := domain.DefaultSettings() // 4h interval
	last := now.Add(-4 * time.Hour)
	recent := now.Add(-time.Minute)
	checkedAt := func(key domain.NodeKey, at time.Time) relayScanTarget {
		return relayScanTarget{current: memSamplePath(testPath(key, key), 20, at)}
	}
	due := checkedAt("due", last)
	due.row = domain.NodeAccessLanding{LandingNodeKey: "due", PathsUpdatedAt: &last}
	fresh := checkedAt("fresh", recent)
	fresh.row = domain.NodeAccessLanding{LandingNodeKey: "fresh", PathsUpdatedAt: &last}
	snap := map[domain.NodeKey]relayScanTarget{
		"due":     due,
		"fresh":   fresh,
		"initial": {row: domain.NodeAccessLanding{LandingNodeKey: "initial"}},
	}
	q := newRelayScanner(nil)
	q.schedule(now, snap, settings)
	// Empty pool marks due jobs as seed (plain current-path tests first).
	batch := q.take()
	keys := []domain.NodeKey{batch[0].key, batch[1].key}
	slices.Sort(keys)
	if len(batch) != 2 || !batch[0].seed || !slices.Equal(keys, []domain.NodeKey{"due", "initial"}) {
		t.Fatalf("cold start batch = %+v", batch)
	}
	if !slices.Contains([]domain.NodeKey{batch[0].key, batch[1].key}, "initial") {
		t.Fatal("new initial landing must be scheduled immediately")
	}
	// Seed job finished (its current path CheckedAt advanced) and pool has members.
	for _, k := range []domain.NodeKey{"due", "initial"} {
		target := snap[k]
		target.current = memSamplePath(target.current, 20, now)
		snap[k] = target
	}
	q.finish(batch, now, false)
	q.pool.update([]domain.NodeConfig{relayPoolTestConfig("a")}, domain.HealthIndex{"a": relayPoolTestHealth(now, 15)}, nil, settings, now)
	q.schedule(now, snap, settings)
	// Seed-only job "initial" still needs its first non-seed cycle now that the
	// pool exists; "due" and "fresh" (already fully committed, recent cycle) do not.
	got := q.take()
	if len(got) != 1 || got[0].key != "initial" || got[0].seed {
		t.Fatalf("post-seed non-seed batch = %+v, want only initial", got)
	}
	initTarget := snap["initial"]
	initTarget.current = memSamplePath(initTarget.current, 20, now)
	snap["initial"] = initTarget
	q.finish(got, now, false)
	q.schedule(now, snap, settings)
	if got2 := q.take(); len(got2) != 0 {
		t.Fatalf("recently tested landings re-queued before interval: %v", got2)
	}
	// After another full interval they are due, non-seed, ordered by oldest cycle.
	later := now.Add(4 * time.Hour)
	dueTarget := snap["due"]
	dueTarget.current = memSamplePath(dueTarget.current, 20, last)
	snap["due"] = dueTarget
	for _, k := range []domain.NodeKey{"fresh", "initial"} {
		target := snap[k]
		target.current = memSamplePath(target.current, 20, later)
		snap[k] = target
	}
	q.schedule(later, snap, settings)
	got = q.take()
	if len(got) != 1 || got[0].key != "due" || got[0].seed {
		t.Fatalf("steady-state batch = %+v", got)
	}
	// Failure backoff blocks retry until the backoff expires.
	q.finish(got, later, true)
	q.schedule(later.Add(30*time.Second), snap, settings)
	if len(q.take()) != 0 {
		t.Fatal("failed batch retried before backoff")
	}
	q.schedule(later.Add(2*time.Minute), snap, settings)
	if len(q.take()) != 1 {
		t.Fatal("failed batch not retried after backoff")
	}
}

func TestRelayChainCandidatesAndProbeInput(t *testing.T) {
	members := []domain.NodeKey{"d", "b", "c", "e"}
	prefixes := map[domain.NodeKey][]domain.NodeKey{"d": {"x", "d"}, "b": {"b"}}
	chains := relayChainCandidates("c", members, prefixes)
	// Top-3 non-self pool relays for c are d, b, e (c skipped, e fills in).
	wantTags := []string{"p:x/d/c", "p:b/c", "p:e/c"}
	gotTags := make([]string, len(chains))
	for i, ch := range chains {
		gotTags[i] = ch.Tag
		if err := domain.ValidateNodeAccessPath("c", ch.RelayNodeKey, ch.Tag, ch.Hops); err != nil {
			t.Fatalf("chain %v invalid: %v", ch.Hops, err)
		}
	}
	if !slices.Equal(gotTags, wantTags) {
		t.Fatalf("chains = %v, want %v", gotTags, wantTags)
	}
	// Pool member d itself is not in candidates for its own optimization, and
	// even a relay in top 3 gets 3 non-self candidates.
	selfChains := relayChainCandidates("d", members, prefixes)
	if len(selfChains) != 3 || selfChains[0].Tag != "p:b/d" {
		t.Fatalf("self-excluded chains = %+v", selfChains)
	}
	// Overlong prefix falls back to one-hop [Q, L].
	long := relayChainCandidates("c", []domain.NodeKey{"z"}, map[domain.NodeKey][]domain.NodeKey{"z": {"z", "m", "n"}})
	if len(long) != 1 || !slices.Equal(long[0].Hops, []domain.NodeKey{"z", "c"}) {
		t.Fatalf("overlong prefix fallback = %+v", long)
	}

	settings := domain.DefaultSettings()
	configs := []domain.NodeConfig{relayPoolTestConfig("x"), relayPoolTestConfig("d"), relayPoolTestConfig("c")}
	input, rows := relayProbeInput([]relayScanJob{{key: "c"}}, [][]domain.NodeAccessPath{chains[:1]}, configs, settings)
	if len(rows) != 1 || len(input.Nodes) != 3 {
		t.Fatalf("probe input nodes=%v rows=%d", input.Nodes, len(rows))
	}

	now := time.Unix(40000, 0)
	p := newNodeFakeProber()
	p.outcomes["p:x/d/c"] = ProbeOutcome{OK: true, LatencyMS: 15}
	p.outcomes["p:b/c"] = ProbeOutcome{OK: true, LatencyMS: 20}
	p.outcomes["p:e/c"] = ProbeOutcome{OK: true, LatencyMS: 25}
	closed := 0
	factory := func(context.Context, EngineInput) (Prober, func(), error) { return p, func() { closed++ }, nil }
	q := newRelayScanner(&ProbeService{clock: &fixedClock{now: now}})
	inputAll, rowsAll := relayProbeInput([]relayScanJob{{key: "c"}}, [][]domain.NodeAccessPath{chains}, configs, settings)
	if err := q.measure(context.Background(), factory, inputAll, rowsAll); err != nil {
		t.Fatal(err)
	}
	// The new model writes back the single fastest successful path only.
	winners, err := rowsAll[0].winners()
	if err != nil || closed != 1 || !slices.Equal(winners, []int{0}) {
		t.Fatalf("winners=%v err=%v closed=%d, want [0] (fastest chain p:x/d/c)", winners, err, closed)
	}
	p.errs["p:x/d/c"] = errors.New("outbound not available")
	_, rowsErr := relayProbeInput([]relayScanJob{{key: "c"}}, [][]domain.NodeAccessPath{chains}, configs, settings)
	if err := q.measure(context.Background(), factory, inputAll, rowsErr); err != nil {
		t.Fatal(err)
	}
	if _, err := rowsErr[0].winners(); err == nil {
		t.Fatal("incomplete scan must not replace active paths")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := q.measure(ctx, factory, inputAll, rowsErr); !errors.Is(err, context.Canceled) || closed != 3 {
		t.Fatalf("cancellation=%v closes=%d", err, closed)
	}
}

// TestRelayScanWritesNodeHealthFromDirectRow pins scan-only node health: the
// single winning direct [L] row also writes the node-level latency/checked_at.
func TestRelayScanWritesNodeHealthFromDirectRow(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	l, _ := seedAccessLanding(t, store, "nk_l", now)
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	measurement := relayMeasurement{
		job:     relayScanJob{key: "nk_l", created: l.CreatedAt, updated: *l.PathsUpdatedAt},
		paths:   []domain.NodeAccessPath{directPath("nk_l")},
		results: []ProbeOutcome{{OK: true, LatencyMS: 40, At: now}},
	}
	changed, err := a.NodeAccess.commitRelayMeasurement(ctx, measurement, store.settings)
	if err != nil || !changed {
		t.Fatalf("commitRelayMeasurement = %v, %v", changed, err)
	}
	h := store.health["nk_l"]
	if h.LatencyMS == nil || *h.LatencyMS != 40 || h.CheckedAt == nil || !h.CheckedAt.Equal(now) || h.FailStreak != 0 || h.DisabledUntil != nil {
		t.Fatalf("node health after scan = %+v, want healthy 40ms", h)
	}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths) != 1 || paths[0].Tag != "n:nk_l" || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 40 || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(now) {
		t.Fatalf("direct path sample after scan = %+v", paths)
	}
}

// TestRelayScanDirectFailureLosesToTransitWinner: a comparison where the
// direct candidate fails but a transit candidate succeeds writes back only
// that transit winner and records its latency on node health.
func TestRelayScanDirectFailureLosesToTransitWinner(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	l, _ := seedAccessLanding(t, store, "nk_l", now)
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	measurement := relayMeasurement{
		job:   relayScanJob{key: "nk_l", created: l.CreatedAt, updated: *l.PathsUpdatedAt},
		paths: []domain.NodeAccessPath{directPath("nk_l"), testPath("nk_l", "nk_a", "nk_l")},
		results: []ProbeOutcome{
			{OK: false, Error: "timeout", At: now},
			{OK: true, LatencyMS: 45, At: now},
		},
	}
	changed, err := a.NodeAccess.commitRelayMeasurement(ctx, measurement, store.settings)
	if err != nil || !changed {
		t.Fatalf("commitRelayMeasurement = %v, %v", changed, err)
	}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths) != 1 || paths[0].Tag != "p:nk_a/nk_l" || paths[0].LatencyMS == nil || *paths[0].LatencyMS != 45 {
		t.Fatalf("winner paths = %+v, want the single fastest transit chain", paths)
	}
	h := store.health["nk_l"]
	if h.LatencyMS == nil || *h.LatencyMS != 45 || h.CheckedAt == nil || !h.CheckedAt.Equal(now) {
		t.Fatalf("node health after failed direct comparison = %+v, want transit winner latency", h)
	}
}

// cycleBatchFixture builds 4 fast pool relays (a, b, c, d) and one landing L.
func cycleBatchFixture(t *testing.T) (*memStore, *App, *fixedClock, domain.NodeAccessLanding) {
	t.Helper()
	store := newMemStore()
	clock := &fixedClock{now: time.Unix(90000, 0).UTC()}
	const landing domain.NodeKey = "nk_l"
	store.configs = append(store.configs, relayPoolTestConfig(landing))
	relays := []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"}
	configs := make([]domain.NodeConfig, 0, len(relays))
	health := domain.HealthIndex{}
	for i, key := range relays {
		store.configs = append(store.configs, relayPoolTestConfig(key))
		configs = append(configs, relayPoolTestConfig(key))
		store.health[key] = relayPoolTestHealth(clock.now, int64(15+i))
		health[key] = relayPoolTestHealth(clock.now, int64(15+i))
	}
	a, err := New(Deps{Clock: clock, Store: store, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	settings := store.settings
	prefixes := map[domain.NodeKey][]domain.NodeKey{"nk_a": {"nk_a"}, "nk_b": {"nk_b"}, "nk_c": {"nk_c"}, "nk_d": {"nk_d"}}
	a.NodeAccess.scans.pool.update(configs, health, prefixes, settings, clock.now)
	// Seed landing row without a full Reconcile removing catalog fixtures.
	row, err := store.CreateRelayLanding(context.Background(), landing, directPath(landing))
	if err != nil {
		t.Fatal(err)
	}
	return store, a, clock, row
}

func TestRelayCycleFastDirectSkipsRelayOptimization(t *testing.T) {
	store, a, clock, row := cycleBatchFixture(t)
	p := newNodeFakeProber()
	p.outcomes["n:nk_l"] = ProbeOutcome{OK: true, LatencyMS: 60}
	factory := func(context.Context, EngineInput) (Prober, func(), error) { return p, func() {}, nil }

	if err := a.NodeAccess.runRelayBatch(context.Background(), factory, []relayScanJob{{
		key: row.LandingNodeKey, created: row.CreatedAt, initial: true, current: directPath(row.LandingNodeKey),
	}}); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetNodeAccessLanding(context.Background(), row.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if got.PathsUpdatedAt != nil {
		t.Fatalf("fast direct keep advanced paths_updated_at: %+v", got)
	}
	paths := mustListNodeAccessPaths(t, store, row.LandingNodeKey)
	if len(paths) != 1 || paths[0].Tag != "n:nk_l" || p.callCount() != 1 {
		t.Fatalf("fast direct must not probe relays: paths=%+v calls=%d", paths, p.callCount())
	}
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != 60 || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(clock.Now()) {
		t.Fatalf("fast direct keep sample = %+v, want 60ms at %v", paths[0], clock.Now())
	}
	if h := store.health["nk_l"]; h.LatencyMS == nil || *h.LatencyMS != 60 || h.CheckedAt == nil || !h.CheckedAt.Equal(clock.Now()) {
		t.Fatalf("node health after keep = %+v", h)
	}
}

func TestRelayCycleOverThresholdOptimizesTopThreeAndDoubleRelayPrefix(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	clock := &fixedClock{now: time.Unix(91000, 0).UTC()}
	// Pool relays d (reached via upstream x!), b, e; landing L.
	for _, key := range []domain.NodeKey{"x", "d", "b", "e", "nk_l"} {
		store.configs = append(store.configs, relayPoolTestConfig(key))
		store.health[key] = relayPoolTestHealth(clock.now, 20)
	}
	a, err := New(Deps{Clock: clock, Store: store, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	prefixes := map[domain.NodeKey][]domain.NodeKey{"d": {"x", "d"}, "b": {"b"}, "e": {"e"}}
	// The pool is ordered by latency (ties by key), so members are [b, d, e].
	health := domain.HealthIndex{}
	for _, k := range []domain.NodeKey{"d", "b", "e"} {
		health[k] = relayPoolTestHealth(clock.now, 50)
	}
	a.NodeAccess.scans.pool.update([]domain.NodeConfig{relayPoolTestConfig("d"), relayPoolTestConfig("b"), relayPoolTestConfig("e")}, health, prefixes, store.settings, clock.now)

	p := newNodeFakeProber()
	p.outcomes["n:nk_l"] = ProbeOutcome{OK: true, LatencyMS: 900}
	p.outcomes["p:x/d/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 120}
	p.outcomes["p:b/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 150}
	p.outcomes["p:e/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 180}
	factory := func(context.Context, EngineInput) (Prober, func(), error) { return p, func() {}, nil }
	row, err := store.CreateRelayLanding(ctx, "nk_l", directPath("nk_l"))
	if err != nil {
		t.Fatal(err)
	}

	// Round 1: current direct is 900ms (>700) -> relay optimization across d, b, e.
	job := relayScanJob{key: row.LandingNodeKey, created: row.CreatedAt, initial: true, current: directPath("nk_l")}
	if err := a.NodeAccess.runRelayBatch(ctx, factory, []relayScanJob{job}); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetNodeAccessLanding(ctx, "nk_l")
	if err != nil || got.PathsUpdatedAt == nil || got.PathsUpdatedAt.IsZero() {
		t.Fatalf("optimized landing = %+v err=%v, want paths_updated_at advanced", got, err)
	}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths) != 1 {
		t.Fatalf("comparison must materialize the single winning path: %+v", paths)
	}
	winner := paths[0]
	if winner.Tag != "p:x/d/nk_l" || len(winner.Hops) != 3 || winner.LatencyMS == nil || *winner.LatencyMS != 120 || winner.CheckedAt == nil {
		t.Fatalf("winning double-relay path = %+v, want p:x/d/nk_l (3 hops) at 120ms", winner)
	}
	if h := store.health["nk_l"]; h.LatencyMS == nil || *h.LatencyMS != 120 {
		t.Fatalf("node health after optimize = %+v, want winning 120ms", h)
	}

	// Round 2: best path [x, d, nk_l] improved to 200ms (<=700): test only that
	// current best path and do NOT re-optimize or advance paths_updated_at.
	stamp := *got.PathsUpdatedAt
	p.calls = nil
	p.outcomes["p:x/d/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 200}
	clock.now = clock.now.Add(4 * time.Hour)
	nextJob := relayScanJob{key: "nk_l", created: row.CreatedAt, updated: stamp, lastCycle: clock.now.Add(-4 * time.Hour), current: winner}
	if err := a.NodeAccess.runRelayBatch(ctx, factory, []relayScanJob{nextJob}); err != nil {
		t.Fatal(err)
	}
	if p.callCount() != 1 || p.snapshotCalls()[0].Tag != "p:x/d/nk_l" {
		t.Fatalf("round 2 calls = %+v, want only current best path", p.snapshotCalls())
	}
	got2, _ := store.GetNodeAccessLanding(ctx, "nk_l")
	if got2.PathsUpdatedAt == nil || !got2.PathsUpdatedAt.Equal(stamp) {
		t.Fatalf("round 2 keep state = %+v (stamp %v want %v)", got2, got2.PathsUpdatedAt, stamp)
	}
	paths2 := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths2) != 1 || paths2[0].Tag != "p:x/d/nk_l" || paths2[0].LatencyMS == nil || *paths2[0].LatencyMS != 200 || paths2[0].CheckedAt == nil || !paths2[0].CheckedAt.Equal(clock.Now()) {
		t.Fatalf("keep round must refresh only the current path sample: %+v", paths2)
	}
	if h := store.health["nk_l"]; h.LatencyMS == nil || *h.LatencyMS != 200 {
		t.Fatalf("node health after keep = %+v, want refreshed 200ms", h)
	}
}

// TestRelayCycleIncompleteComparisonKeepsCurrentPath: when every candidate of
// the relay comparison fails (no successful timing), nothing is written back
// and paths_updated_at does not advance.
func TestRelayCycleIncompleteComparisonKeepsCurrentPath(t *testing.T) {
	store, a, clock, row := cycleBatchFixture(t)
	p := newNodeFakeProber()
	p.outcomes["n:nk_l"] = ProbeOutcome{OK: false, Error: "timeout", At: clock.now}
	for _, tag := range []string{"p:nk_a/nk_l", "p:nk_b/nk_l", "p:nk_c/nk_l"} {
		p.outcomes[tag] = ProbeOutcome{OK: false, Error: "timeout", At: clock.now}
	}
	factory := func(context.Context, EngineInput) (Prober, func(), error) { return p, func() {}, nil }
	if err := a.NodeAccess.runRelayBatch(context.Background(), factory, []relayScanJob{{
		key: row.LandingNodeKey, created: row.CreatedAt, initial: true, current: directPath(row.LandingNodeKey),
	}}); err != nil {
		t.Fatal(err)
	}
	got, err := store.GetNodeAccessLanding(context.Background(), row.LandingNodeKey)
	if err != nil {
		t.Fatal(err)
	}
	if got.PathsUpdatedAt != nil {
		t.Fatalf("failed comparison advanced paths_updated_at: %+v", got)
	}
	paths := mustListNodeAccessPaths(t, store, row.LandingNodeKey)
	if len(paths) != 1 || paths[0].Tag != "n:nk_l" {
		t.Fatalf("failed comparison changed the current path: %+v", paths)
	}
}
