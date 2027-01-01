package app

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type relaySnapshotStore struct {
	*memStore
	clock *fixedClock
}

func (s *relaySnapshotStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.clock.now = s.clock.now.Add(time.Millisecond)
	s.health["nk_a"] = relayPoolTestHealth(s.clock.now, 30)
	return s.memStore.GetHealthIndex(ctx)
}

func TestRelaySnapshotTimeFollowsHealthRead(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = []domain.NodeConfig{relayPoolTestConfig("nk_a")}
	a, clock := newNodeProbeApp(t, base, newNodeFakeProber(), nil)
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	a.NodeAccess.store = &relaySnapshotStore{memStore: base, clock: clock}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	assertRelayPoolKeys(t, a.NodeAccess.relayMembers(), "nk_a")
}

func TestRelayScanScheduleAndRecovery(t *testing.T) {
	now := time.Unix(20000, 0).UTC()
	last := now.Add(-4 * time.Hour)
	almost := last.Add(time.Second)
	settings := domain.DefaultSettings()
	q := newRelayScanner(nil)
	snap := map[domain.NodeKey]relayScanTarget{
		"slow":   {row: domain.NodeAccessLanding{PathsUpdatedAt: &last}, directMS: 700},
		"fast":   {row: domain.NodeAccessLanding{PathsUpdatedAt: &last}, directMS: 699},
		"strict": {row: domain.NodeAccessLanding{PathsUpdatedAt: &last}, directMS: 125, limitMS: 100},
		"recent": {row: domain.NodeAccessLanding{PathsUpdatedAt: &almost}, directMS: 1000},
		"new":    {directMS: 20},
	}
	q.schedule(now, snap, nil, settings)
	if got := q.take(); len(got) != 0 {
		t.Fatalf("empty relay pool: %+v", got)
	}
	snap["new"] = relayScanTarget{directMS: 20, outbound: true}
	q.schedule(now, snap, nil, settings)
	seed := q.take()
	if len(seed) != 1 || !seed[0].seed || seed[0].key != "new" {
		t.Fatalf("cold start: %+v", seed)
	}
	q.finish(seed, now, false)
	q.pool.update([]domain.NodeConfig{relayPoolTestConfig("a")}, domain.HealthIndex{"a": relayPoolTestHealth(now, 15)}, settings, now)
	q.schedule(now, snap, nil, settings)
	batch := q.take()
	if len(batch) != 4 || batch[0].key != "new" || batch[1].key != "fast" || batch[2].key != "slow" || batch[3].key != "strict" {
		t.Fatalf("due at four hours: %+v", batch)
	}
	q.schedule(now.Add(time.Second), snap, nil, settings)
	next := q.take()
	if len(next) != 1 || next[0].key != "recent" {
		t.Fatalf("duplicate in-flight scan or late boundary: %+v", next)
	}
	q.finish(batch, now, true)
	q.schedule(now.Add(59*time.Second), snap, nil, settings)
	if len(q.take()) != 0 {
		t.Fatal("failed comparison retried without backoff")
	}
	q.schedule(now.Add(time.Minute), snap, nil, settings)
	if len(q.take()) != 4 {
		t.Fatal("incomplete scans should retry before the full period")
	}
}

func TestRelayScanCoversWholePoolExcludesSelfAndInfrastructureFailures(t *testing.T) {
	now := time.Unix(40000, 0)
	settings := domain.DefaultSettings()
	members := []domain.NodeKey{"a", "b", "c", "d", "e", "f"}
	var configs []domain.NodeConfig
	for _, key := range append(slices.Clone(members), "unused") {
		configs = append(configs, relayPoolTestConfig(key))
	}
	input, rows := relayProbeInput([]relayScanJob{{key: "c"}}, members, configs, settings)
	if len(rows) != 1 || len(rows[0].paths) != 6 || len(input.Nodes) != 6 {
		t.Fatalf("unexpected batch shape: %d rows, %d configs", len(rows), len(input.Nodes))
	}
	p := newNodeFakeProber()
	p.outcomes["p:a/c"] = ProbeOutcome{Error: "timeout"}
	p.outcomes["p:f/c"] = ProbeOutcome{OK: true, LatencyMS: 15}
	p.outcomes["p:e/c"] = ProbeOutcome{OK: true, LatencyMS: 17}
	p.outcomes["p:d/c"] = ProbeOutcome{OK: true, LatencyMS: 17}
	closed := 0
	factory := func(context.Context, EngineInput) (Prober, func(), error) { return p, func() { closed++ }, nil }
	q := newRelayScanner(&ProbeService{clock: &fixedClock{now: now}})
	if err := q.measure(context.Background(), factory, input, rows); err != nil {
		t.Fatal(err)
	}
	if p.callCount() != 6 || closed != 1 {
		t.Fatalf("calls=%d closes=%d", p.callCount(), closed)
	}
	for _, call := range p.snapshotCalls() {
		if call.Tag == "p:c/c" {
			t.Fatal("self used as relay")
		}
	}
	winners, err := rows[0].winners()
	if err != nil {
		t.Fatal(err)
	}
	var tags []string
	for _, idx := range winners {
		tags = append(tags, rows[0].paths[idx].Tag)
	}
	if !slices.Equal(tags, []string{"n:c", "p:f/c", "p:d/c", "p:e/c"}) {
		t.Fatalf("winners: %v", tags)
	}
	p.errs["p:f/c"] = errors.New("not configured")
	_, rows = relayProbeInput([]relayScanJob{{key: "c"}}, members, configs, settings)
	if err := q.measure(context.Background(), factory, input, rows); err != nil {
		t.Fatal(err)
	}
	if _, err := rows[0].winners(); err == nil {
		t.Fatal("incomplete scan must not replace active paths")
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := q.measure(ctx, factory, input, rows); !errors.Is(err, context.Canceled) || closed != 3 {
		t.Fatalf("cancellation=%v closes=%d", err, closed)
	}
}

// TestRelayScanWritesNodeHealthFromDirectRow pins scan-only node health: the
// direct [L] row of the full-pool comparison is the node-level direct sample,
// so the relay pool and direct-path bootstrap see the same 4h evidence.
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

func TestRelayScanMembersLimitsToFirstThree(t *testing.T) {
	members := []domain.NodeKey{"a", "b", "c", "d", "e"}
	if got := relayScanMembers(members); !slices.Equal(got, []domain.NodeKey{"a", "b", "c"}) {
		t.Fatalf("scan members = %v", got)
	}
	if got := relayScanMembers(members[:2]); !slices.Equal(got, []domain.NodeKey{"a", "b"}) {
		t.Fatalf("short scan members = %v", got)
	}
}

// TestRelayScanMarksNodeDownAfterOneFailedDirectRow pins the scan-only policy:
// with no faster retry, a failed 4h direct measurement is already confirmed
// down instead of waiting for three failures (12h).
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

func TestRelayScanPublishesMeasuredPathsAfterDirectOnlyCreation(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	clock := &fixedClock{now: time.Unix(90000, 0).UTC()}
	const landing domain.NodeKey = "nk_l"
	store.configs = append(store.configs, relayPoolTestConfig(landing))
	for i, key := range []domain.NodeKey{"nk_a", "nk_b", "nk_c"} {
		store.configs = append(store.configs, relayPoolTestConfig(key))
		store.health[key] = relayPoolTestHealth(clock.now, int64(15+i))
	}
	p := newNodeFakeProber()
	p.outcomes["n:nk_l"] = ProbeOutcome{OK: true, LatencyMS: 60}
	p.outcomes["p:nk_a/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 90}
	p.outcomes["p:nk_b/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 70}
	p.outcomes["p:nk_c/nk_l"] = ProbeOutcome{OK: true, LatencyMS: 80}
	factory := func(context.Context, EngineInput) (Prober, func(), error) { return p, func() {}, nil }
	a, err := New(Deps{Clock: clock, Store: store, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	row, err := store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	initial := mustListNodeAccessPaths(t, store, landing)
	if row.PathsUpdatedAt != nil || len(initial) != 1 || initial[0].Tag != "n:nk_l" || initial[0].ScanRank != 0 {
		t.Fatalf("unmeasured landing: stamp=%v paths=%+v", row.PathsUpdatedAt, initial)
	}
	if err := a.NodeAccess.runRelayBatch(ctx, factory, []relayScanJob{{key: landing, created: row.CreatedAt, tier: domain.NodeTierT1, initial: true}}); err != nil {
		t.Fatal(err)
	}
	row, err = store.GetNodeAccessLanding(ctx, landing)
	if err != nil || row.PathsUpdatedAt == nil || !row.PathsUpdatedAt.Equal(clock.now) || p.callCount() != 4 {
		t.Fatalf("comparison: stamp=%v probes=%d err=%v", row.PathsUpdatedAt, p.callCount(), err)
	}
	want := map[string]int{"n:nk_l": 1, "p:nk_b/nk_l": 2, "p:nk_c/nk_l": 3, "p:nk_a/nk_l": 4}
	paths := mustListNodeAccessPaths(t, store, landing)
	if len(paths) != len(want) {
		t.Fatalf("measured paths = %+v", paths)
	}
	for _, path := range paths {
		if path.ScanRank == 0 || path.ScanRank != want[path.Tag] || path.Health.LatencyMS == nil {
			t.Fatalf("incorrect measured rank or health: %+v; wanted ranks %v", path, want)
		}
	}
}
