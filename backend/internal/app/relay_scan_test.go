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
	snap := map[domain.NodeKey]relayScanTarget{
		"due":     {row: domain.NodeAccessLanding{LandingNodeKey: "due", PathsUpdatedAt: &last, Health: domain.Health{State: domain.HealthHealthy, CheckedAt: &last, LatencyMS: int64Ptr(20)}}},
		"fresh":   {row: domain.NodeAccessLanding{LandingNodeKey: "fresh", PathsUpdatedAt: &last, Health: domain.Health{State: domain.HealthHealthy, CheckedAt: &recent, LatencyMS: int64Ptr(20)}}},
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
	// Seed job finished (landing health CheckedAt advanced) and pool has members.
	for k, at := range map[domain.NodeKey]time.Time{"due": now, "initial": now} {
		h := snap[k].row
		h.Health.CheckedAt = &at
		h.Health.State = domain.HealthHealthy
		h.Health.LatencyMS = int64Ptr(20)
		snap[k] = relayScanTarget{row: h}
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
	initRow := snap["initial"].row
	initRow.Health.CheckedAt = &now
	initRow.Health.State = domain.HealthHealthy
	initRow.Health.LatencyMS = int64Ptr(20)
	snap["initial"] = relayScanTarget{row: initRow}
	q.finish(got, now, false)
	q.schedule(now, snap, settings)
	if got2 := q.take(); len(got2) != 0 {
		t.Fatalf("recently tested landings re-queued before interval: %v", got2)
	}
	// After another full interval they are due, non-seed, ordered by oldest cycle.
	later := now.Add(4 * time.Hour)
	dueRow := snap["due"].row
	dueRow.Health.CheckedAt = &last
	snap["due"] = relayScanTarget{row: dueRow}
	for _, k := range []domain.NodeKey{"fresh", "initial"} {
		r := snap[k].row
		r.Health.CheckedAt = &later
		snap[k] = relayScanTarget{row: r}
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
	winners, err := rowsAll[0].winners()
	if err != nil || closed != 1 {
		t.Fatalf("winners=%v err=%v closed=%d", winners, err, closed)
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
// direct [L] row of relay optimization also writes the node-level direct sample.
func TestRelayScanWritesNodeHealthFromDirectRow(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	l, _ := seedAccessLanding(t, store, "nk_l", now)
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	measurement := relayMeasurement{
		job:   relayScanJob{key: "nk_l", created: l.CreatedAt, updated: *l.PathsUpdatedAt},
		paths: measuredTestPaths("nk_l", "nk_a", "nk_b", "nk_c"),
		results: []ProbeOutcome{
			{OK: true, LatencyMS: 40, At: now}, {OK: true, LatencyMS: 45, At: now},
			{OK: true, LatencyMS: 50, At: now}, {OK: true, LatencyMS: 55, At: now},
		},
	}
	if _, err := a.NodeAccess.commitRelayMeasurement(ctx, measurement, store.settings, nodeRoutesFromConfigs(store.configs), store.health); err != nil {
		t.Fatal(err)
	}
	h := store.health["nk_l"]
	if h.State != domain.HealthHealthy || h.LatencyMS == nil || *h.LatencyMS != 40 || h.CheckedAt == nil || h.Source != domain.RelayScanSource {
		t.Fatalf("node health after scan = %+v, want healthy/40ms/%s", h, domain.RelayScanSource)
	}
}

func TestRelayScanMarksNodeDownAfterOneFailedDirectRow(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	l, _ := seedAccessLanding(t, store, "nk_l", now)
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	measurement := relayMeasurement{
		job:   relayScanJob{key: "nk_l", created: l.CreatedAt, updated: *l.PathsUpdatedAt},
		paths: measuredTestPaths("nk_l", "nk_a", "nk_b", "nk_c"),
		results: []ProbeOutcome{
			{OK: false, Error: "timeout", At: now}, {OK: true, LatencyMS: 45, At: now},
			{OK: true, LatencyMS: 50, At: now}, {OK: true, LatencyMS: 55, At: now},
		},
	}
	if _, err := a.NodeAccess.commitRelayMeasurement(ctx, measurement, store.settings, nodeRoutesFromConfigs(store.configs), store.health); err != nil {
		t.Fatal(err)
	}
	h := store.health["nk_l"]
	if h.State != domain.HealthDown || h.FailStreak != 1 {
		t.Fatalf("node health after failed scan = %+v, want down/failstreak 1", h)
	}
}

// cycleBatchFixture builds 4 fast pool relays (a, b, c, d) and one landing L.
func cycleBatchFixture(t *testing.T) (*memStore, *App, *fixedClock, domain.NodeAccessLanding) {
	t.Helper()
	store := newMemStore()
	clock := &fixedClock{now: time.Unix(90000, 0).UTC()}
	const landing domain.NodeKey = "nk_l"
	store.configs = append(store.configs, relayPoolTestConfig(landing))
	for i, key := range []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"} {
		store.configs = append(store.configs, relayPoolTestConfig(key))
		store.health[key] = relayPoolTestHealth(clock.now, int64(15+i))
	}
	a, err := New(Deps{Clock: clock, Store: store, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	pauseFailoverWake(a)
	settings := store.settings
	prefixes := map[domain.NodeKey][]domain.NodeKey{"nk_a": {"nk_a"}, "nk_b": {"nk_b"}, "nk_c": {"nk_c"}, "nk_d": {"nk_d"}}
	health := domain.HealthIndex{}
	for _, key := range []domain.NodeKey{"nk_a", "nk_b", "nk_c", "nk_d"} {
		health[key] = relayPoolTestHealth(clock.now, 20)
	}
	a.NodeAccess.scans.pool.update(nil, health, prefixes, settings, clock.now)
	// Seed landing row without a full Reconcile removing catalog fixtures.
	row, err := store.CreateRelayLanding(context.Background(), landing, directPath(landing))
	if err != nil {
		t.Fatal(err)
	}
	return store, a, clock, row
}

func TestRelayCycleFastDirectSkipsRelayOptimization(t *testing.T) {
	store, a, _, row := cycleBatchFixture(t)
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
	if got.PathsUpdatedAt != nil || got.Health.CheckedAt == nil || got.Health.LatencyMS == nil || *got.Health.LatencyMS != 60 {
		t.Fatalf("fast direct keep result = %+v", got)
	}
	paths := mustListNodeAccessPaths(t, store, row.LandingNodeKey)
	if len(paths) != 1 || paths[0].Tag != "n:nk_l" || p.callCount() != 1 {
		t.Fatalf("fast direct must not probe relays: paths=%+v calls=%d", paths, p.callCount())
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
	if err != nil || got.PathsUpdatedAt == nil || got.Health.LatencyMS == nil || *got.Health.LatencyMS != 120 {
		t.Fatalf("optimized landing = %+v err=%v", got, err)
	}
	want := map[string]int{"p:x/d/nk_l": 1, "p:b/nk_l": 2, "p:e/nk_l": 3, "n:nk_l": 4}
	paths := mustListNodeAccessPaths(t, store, "nk_l")
	if len(paths) != len(want) {
		t.Fatalf("measured paths = %+v", paths)
	}
	for _, path := range paths {
		if path.ScanRank != want[path.Tag] || path.Health.LatencyMS == nil {
			t.Fatalf("path %+v, want rank %v", path, want)
		}
		if path.Tag == "p:x/d/nk_l" && len(path.Hops) != 3 {
			t.Fatalf("double-relay path hops = %v", path.Hops)
		}
	}

	// Round 2: best path [x, d, nk_l] improved to 200ms (<=700): test only that
	// current best path and do NOT re-optimize or advance paths_updated_at.
	stamp := *got.PathsUpdatedAt
	p.calls = nil
	p.outcomes["p:x/d/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 200}
	clock.now = clock.now.Add(4 * time.Hour)
	cur := paths[0]
	for _, cp := range paths {
		if cp.Tag == "p:x/d/nk_l" {
			cur = cp
		}
	}
	nextJob := relayScanJob{key: "nk_l", created: row.CreatedAt, updated: stamp, lastCycle: clock.now.Add(-4 * time.Hour), current: cur}
	if err := a.NodeAccess.runRelayBatch(ctx, factory, []relayScanJob{nextJob}); err != nil {
		t.Fatal(err)
	}
	if p.callCount() != 1 || p.snapshotCalls()[0].Tag != "p:x/d/nk_l" {
		t.Fatalf("round 2 calls = %+v, want only current best path", p.snapshotCalls())
	}
	got2, _ := store.GetNodeAccessLanding(ctx, "nk_l")
	if got2.PathsUpdatedAt == nil || !got2.PathsUpdatedAt.Equal(stamp) || got2.Health.LatencyMS == nil || *got2.Health.LatencyMS != 200 {
		t.Fatalf("round 2 keep state = %+v (stamp %v want %v)", got2, got2.PathsUpdatedAt, stamp)
	}
	paths2 := mustListNodeAccessPaths(t, store, "nk_l")
	for _, path := range paths2 {
		if path.Tag == "p:x/d/nk_l" && path.ScanRank != 1 {
			t.Fatalf("keep round must not change scan_rank: %+v", path)
		}
	}

	// Pool member itself (e.g. b, whose best path exceeds threshold) is NEVER
	// re-optimized: only its current best path is measured.
	p.outcomes["p:relay-src/b"] = ProbeOutcome{OK: true, LatencyMS: 800}
	prefixB := domain.NodeAccessPath{LandingNodeKey: "b", RelayNodeKey: "relay-src", Hops: []domain.NodeKey{"relay-src", "b"}, Tag: "p:relay-src/b", Active: true}
	bRow, err := store.CreateRelayLanding(ctx, "b", directPath("b"))
	if err != nil {
		t.Fatal(err)
	}
	d := directPath("b")
	d.ScanRank = 1
	prefixB.ScanRank = 2
	if _, err := store.ReplaceNodeAccessPaths(ctx, "b", bRow.Revision, []domain.NodeAccessPath{d, prefixB}, nil); err != nil {
		t.Fatal(err)
	}
	p.calls = nil
	bJob := relayScanJob{key: "b", created: bRow.CreatedAt, current: prefixB}
	if err := a.NodeAccess.runRelayBatch(ctx, factory, []relayScanJob{bJob}); err != nil {
		t.Fatal(err)
	}
	if p.callCount() != 1 || p.snapshotCalls()[0].Tag != "p:relay-src/b" {
		t.Fatalf("pool member was re-optimized: %+v", p.snapshotCalls())
	}
}
