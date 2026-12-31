package store

import (
	"context"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func atomicNodeAccessLanding(t *testing.T, st *Store, landing domain.NodeKey) domain.NodeAccessLanding {
	t.Helper()
	created, err := st.CreateNodeAccessLanding(context.Background(), domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding %s: %v", landing, err)
	}
	return created
}

// installStampWriteCounter counts writes to node_access_landings.paths_updated_at.
// The new table has landing_node_key as its primary key and NO id column, so
// the trigger records NEW.landing_node_key.
func installStampWriteCounter(t *testing.T, st *Store) {
	t.Helper()
	for _, stmt := range []string{
		`CREATE TABLE stamp_writes (landing_node_key TEXT)`,
		`CREATE TRIGGER count_stamp AFTER UPDATE OF paths_updated_at ON node_access_landings
		 BEGIN INSERT INTO stamp_writes (landing_node_key) VALUES (NEW.landing_node_key); END`,
	} {
		if _, err := st.writeDB.Exec(stmt); err != nil {
			t.Fatalf("install stamp counter: %v", err)
		}
	}
}

func stampWriteCount(t *testing.T, st *Store, landing domain.NodeKey) int {
	t.Helper()
	var n int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM stamp_writes WHERE landing_node_key = ?`, string(landing)).Scan(&n); err != nil {
		t.Fatalf("read stamp write count: %v", err)
	}
	return n
}

// naPathByTag finds one active path by its content tag.
func naPathByTag(paths []domain.NodeAccessPath, tag string) (domain.NodeAccessPath, bool) {
	for _, p := range paths {
		if p.Tag == tag {
			return p, true
		}
	}
	return domain.NodeAccessPath{}, false
}

// TestReplaceNodeAccessPathsStampsRefreshTimeAtomically covers first write,
// partial path replacement, identical set and empty set: every successful
// refresh with a non-nil refreshedAt commits exactly one timestamp write,
// while stable tags keep their health snapshot and the landing revision never
// moves. A nil refreshedAt writes paths without touching the refresh time.
func TestReplaceNodeAccessPathsStampsRefreshTimeAtomically(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_l")
	created := atomicNodeAccessLanding(t, st, landing)
	installStampWriteCounter(t, st)

	if got, _ := st.GetNodeAccessLanding(ctx, landing); got.PathsUpdatedAt != nil {
		t.Fatalf("new landing paths_updated_at = %v, want nil", got.PathsUpdatedAt)
	}
	t0 := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Minute)
	t2 := t1.Add(time.Minute)
	t3 := t2.Add(time.Minute)
	t4 := t3.Add(time.Minute)

	// First write: two relay paths (no direct path yet).
	a := naTestPath(landing, "nk_a")
	b := naTestPath(landing, "nk_b")
	changed, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, &t0)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	first, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(first) != 2 {
		t.Fatalf("first paths = %+v, %v", first, err)
	}
	if first[0].Tag != a.Tag || first[1].Tag != b.Tag {
		t.Fatalf("first paths tags = %q/%q, want %q/%q", first[0].Tag, first[1].Tag, a.Tag, b.Tag)
	}
	// Health rows for both paths.
	latA, latB := int64(80), int64(120)
	healthA := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80,
		SuccessCount: 2, SampleCount: 2, Source: "probe", UpdatedAt: t0,
	}
	healthB := domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, LatencyMS: &latB, EWMAms: 120,
		FailureCount: 1, ConsecutiveFailures: 1, SampleCount: 2, Source: "probe", UpdatedAt: t0,
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, a.Tag, healthA); err != nil {
		t.Fatal(err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, b.Tag, healthB); err != nil {
		t.Fatal(err)
	}
	mustStamp := func(want time.Time) {
		t.Helper()
		got, err := st.GetNodeAccessLanding(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		if got.Revision != created.Revision {
			t.Fatalf("refresh timestamp bumped landing revision: %q -> %q", created.Revision, got.Revision)
		}
		if got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(want) {
			t.Fatalf("paths_updated_at = %v, want %v", got.PathsUpdatedAt, want)
		}
	}
	mustStamp(t0)
	if got := stampWriteCount(t, st, landing); got != 1 {
		t.Fatalf("stamp writes after first replace = %d, want 1", got)
	}

	// Identical set: tags and health stay; the refresh time still moves.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, &t1)
	if err != nil || changed {
		t.Fatalf("same-set replace changed=%v err=%v; want changed=false", changed, err)
	}
	same, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(same) != 2 {
		t.Fatalf("same-set paths = %+v, %v", same, err)
	}
	if !reflect.DeepEqual(same[0].Health, healthA) || !reflect.DeepEqual(same[1].Health, healthB) {
		t.Fatalf("same-set replace changed health: %+v", same)
	}
	mustStamp(t1)
	if got := stampWriteCount(t, st, landing); got != 2 {
		t.Fatalf("stamp writes after same-set replace = %d, want 2", got)
	}

	// Partial replacement: a keeps health, c is new, b is soft-disabled.
	c := naTestPath(landing, "nk_c")
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, c}, &t2)
	if err != nil || !changed {
		t.Fatalf("partial replace changed=%v err=%v", changed, err)
	}
	partial, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(partial) != 2 {
		t.Fatalf("partial paths = %+v, %v", partial, err)
	}
	gotA, ok := naPathByTag(partial, a.Tag)
	if !ok || !reflect.DeepEqual(gotA.Health, healthA) {
		t.Fatalf("retained path a = %+v (present=%v), want preserved health %+v", gotA, ok, healthA)
	}
	if _, ok := naPathByTag(partial, c.Tag); !ok {
		t.Fatalf("new path c missing from %+v", partial)
	}
	if _, ok := idxOrEmpty(t, st, landing)[b.Tag]; ok {
		t.Fatal("removed path b still returned by GetNodeAccessPathHealth")
	}
	mustStamp(t2)
	if got := stampWriteCount(t, st, landing); got != 3 {
		t.Fatalf("stamp writes after partial replace = %d, want 3", got)
	}

	// nil refreshedAt: paths are written but the refresh time is untouched.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, c}, nil)
	if err != nil || changed {
		t.Fatalf("nil-time replace changed=%v err=%v", changed, err)
	}
	kept, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(kept) != 2 {
		t.Fatalf("nil-time paths = %+v, %v", kept, err)
	}
	if _, ok := naPathByTag(kept, a.Tag); !ok {
		t.Fatalf("nil-time replace lost retained path: %+v", kept)
	}
	mustStamp(t2)
	if got := stampWriteCount(t, st, landing); got != 3 {
		t.Fatalf("stamp writes after nil refreshedAt = %d, want 3", got)
	}

	// Empty set: still a successful refresh and still stamps the time.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, nil, &t3)
	if err != nil || !changed {
		t.Fatalf("empty replace changed=%v err=%v", changed, err)
	}
	if empty, err := st.ListNodeAccessPaths(ctx, landing); err != nil || len(empty) != 0 {
		t.Fatalf("empty paths = %+v, %v", empty, err)
	}
	mustStamp(t3)
	if got := stampWriteCount(t, st, landing); got != 4 {
		t.Fatalf("stamp writes after empty replace = %d, want 4", got)
	}

	// Re-adding the earlier paths from an empty set preserves their retained
	// health snapshots (active=0 rows kept the health rows).
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, &t4)
	if err != nil || !changed {
		t.Fatalf("re-add b changed=%v err=%v", changed, err)
	}
	readded, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(readded) != 2 {
		t.Fatalf("re-added paths = %+v, %v", readded, err)
	}
	gotA, okA := naPathByTag(readded, a.Tag)
	gotB, okB := naPathByTag(readded, b.Tag)
	if !okA || !okB {
		t.Fatalf("re-added paths missing a/b: %+v", readded)
	}
	if !reflect.DeepEqual(gotA.Health, healthA) || !reflect.DeepEqual(gotB.Health, healthB) {
		t.Fatalf("re-added health not preserved: a=%+v b=%+v", gotA.Health, gotB.Health)
	}
	mustStamp(t4)
	if got := stampWriteCount(t, st, landing); got != 5 {
		t.Fatalf("stamp writes after re-add = %d, want 5", got)
	}
}

func idxOrEmpty(t *testing.T, st *Store, landing domain.NodeKey) domain.PathHealthIndex {
	t.Helper()
	idx, err := st.GetNodeAccessPathHealth(context.Background(), landing)
	if err != nil {
		t.Fatal(err)
	}
	return idx
}

// TestReplaceNodeAccessPathsStampFailureRollsBackAtomically installs a SQLite
// BEFORE UPDATE OF paths_updated_at trigger that aborts the stamp write. The
// whole replacement must roll back: the previous path rows, health snapshots
// and refresh time stay intact, no timestamp write fires, and a retry after
// removing the trigger succeeds while retaining the unchanged path's health.
// The first write of a fresh landing behaves the same way.
func TestReplaceNodeAccessPathsStampFailureRollsBackAtomically(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_atomic_rollback")
	created := atomicNodeAccessLanding(t, st, landing)
	installStampWriteCounter(t, st)

	t0 := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t1.Add(time.Hour)
	a := naTestPath(landing, "nk_a")
	b := naTestPath(landing, "nk_b")
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, &t0); err != nil {
		t.Fatalf("baseline replace: %v", err)
	}
	latA, latB := int64(80), int64(120)
	healthA := domain.NodeAccessPathHealth{State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80, SuccessCount: 2, SampleCount: 2, Source: "probe", UpdatedAt: t0}
	healthB := domain.NodeAccessPathHealth{State: domain.HealthDegraded, LatencyMS: &latB, EWMAms: 120, FailureCount: 1, SampleCount: 1, Source: "probe", UpdatedAt: t0}
	if err := st.SetNodeAccessPathHealth(ctx, landing, a.Tag, healthA); err != nil {
		t.Fatal(err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, b.Tag, healthB); err != nil {
		t.Fatal(err)
	}
	before, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(before) != 2 {
		t.Fatalf("baseline paths = %+v, %v", before, err)
	}
	beforeHealth := idxOrEmpty(t, st, landing)
	beforeLanding, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	baselineWrites := stampWriteCount(t, st, landing)
	if baselineWrites != 1 {
		t.Fatalf("baseline stamp writes = %d, want 1", baselineWrites)
	}
	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_stamp BEFORE UPDATE OF paths_updated_at ON node_access_landings
		BEGIN SELECT RAISE(ABORT, 'stamp failure'); END`); err != nil {
		t.Fatalf("install failing trigger: %v", err)
	}

	c := naTestPath(landing, "nk_c")
	_, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, c}, &t1)
	if err == nil || !strings.Contains(err.Error(), "stamp failure") {
		t.Fatalf("replace with failing stamp err = %v, want stamp failure", err)
	}
	if got := stampWriteCount(t, st, landing); got != baselineWrites {
		t.Fatalf("stamp writes after aborted replacement = %d, want %d", got, baselineWrites)
	}
	after, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("paths escaped a rolled-back replacement:\n before=%+v\n after=%+v", before, after)
	}
	afterHealth := idxOrEmpty(t, st, landing)
	if !reflect.DeepEqual(beforeHealth, afterHealth) {
		t.Fatalf("path health escaped a rolled-back replacement:\n before=%+v\n after=%+v", beforeHealth, afterHealth)
	}
	afterLanding, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if afterLanding.PathsUpdatedAt == nil || !afterLanding.PathsUpdatedAt.Equal(t0) {
		t.Fatalf("refresh time advanced after aborted replacement: %v", afterLanding.PathsUpdatedAt)
	}
	if afterLanding.Revision != beforeLanding.Revision {
		t.Fatalf("revision changed after aborted replacement: %q -> %q", beforeLanding.Revision, afterLanding.Revision)
	}
	// Both health rows (including the path that was about to be removed) survive.
	var healthRows int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM node_access_path_health WHERE landing_node_key = ?`, string(landing)).Scan(&healthRows); err != nil {
		t.Fatal(err)
	}
	if healthRows != 2 {
		t.Fatalf("health rows after aborted replacement = %d, want 2", healthRows)
	}

	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_stamp`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, c}, &t1); err != nil {
		t.Fatalf("retry after dropping trigger: %v", err)
	}
	rows, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(rows) != 2 {
		t.Fatalf("retry paths = %+v, %v", rows, err)
	}
	gotA, okA := naPathByTag(rows, a.Tag)
	if !okA || !reflect.DeepEqual(gotA.Health, healthA) {
		t.Fatalf("retry changed retained path health: %+v, want %+v", gotA.Health, healthA)
	}
	if _, ok := naPathByTag(rows, c.Tag); !ok {
		t.Fatalf("retry new path c missing: %+v", rows)
	}
	if got, _ := st.GetNodeAccessLanding(ctx, landing); got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("retry refresh time = %v, want %v", got.PathsUpdatedAt, t1)
	}
	if got := stampWriteCount(t, st, landing); got != baselineWrites+1 {
		t.Fatalf("stamp writes after retry = %d, want %d", got, baselineWrites+1)
	}

	// Re-adding the removed path keeps its retained health.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, &t2); err != nil {
		t.Fatalf("re-add b: %v", err)
	}
	if got := idxOrEmpty(t, st, landing)[b.Tag]; !reflect.DeepEqual(got, healthB) {
		t.Fatalf("re-added b health = %+v, want %+v", got, healthB)
	}

	// First write of a fresh landing: an aborted stamp leaves no paths and no
	// refresh time; a retry commits both.
	freshLanding := domain.NodeKey("nk_atomic_first")
	fresh := atomicNodeAccessLanding(t, st, freshLanding)
	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_stamp BEFORE UPDATE OF paths_updated_at ON node_access_landings
		BEGIN SELECT RAISE(ABORT, 'stamp failure'); END`); err != nil {
		t.Fatalf("install failing trigger again: %v", err)
	}
	first := naTestPath(freshLanding, "nk_a")
	if _, err := st.ReplaceNodeAccessPaths(ctx, freshLanding, fresh.Revision, []domain.NodeAccessPath{first}, &t1); err == nil || !strings.Contains(err.Error(), "stamp failure") {
		t.Fatalf("fresh replace with failing stamp err = %v, want stamp failure", err)
	}
	if got, _ := st.ListNodeAccessPaths(ctx, freshLanding); len(got) != 0 {
		t.Fatalf("fresh landing paths escaped a failed first write: %+v", got)
	}
	if got, _ := st.GetNodeAccessLanding(ctx, freshLanding); got.PathsUpdatedAt != nil {
		t.Fatalf("fresh landing refresh time escaped a failed first write: %v", got.PathsUpdatedAt)
	}
	if got := stampWriteCount(t, st, freshLanding); got != 0 {
		t.Fatalf("fresh landing stamp writes after failure = %d, want 0", got)
	}
	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_stamp`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, freshLanding, fresh.Revision, []domain.NodeAccessPath{first}, &t1); err != nil {
		t.Fatalf("fresh retry: %v", err)
	}
	if got, _ := st.ListNodeAccessPaths(ctx, freshLanding); len(got) != 1 || got[0].Tag != first.Tag {
		t.Fatalf("fresh retry paths = %+v", got)
	}
	if got, _ := st.GetNodeAccessLanding(ctx, freshLanding); got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("fresh retry refresh time = %v, want %v", got.PathsUpdatedAt, t1)
	}
	if got := stampWriteCount(t, st, freshLanding); got != 1 {
		t.Fatalf("fresh retry stamp writes = %d, want 1", got)
	}
}
