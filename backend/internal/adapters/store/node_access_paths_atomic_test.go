package store

import (
	"context"
	"database/sql"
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

// sampleOf returns a copy of p carrying the given latency/checked_at sample.
func sampleOf(p domain.NodeAccessPath, latencyMS int64, at time.Time) domain.NodeAccessPath {
	p.LatencyMS = &latencyMS
	p.CheckedAt = &at
	return p
}

// softPathRow reads one raw path row (active flag, latency, checked_at) from SQL.
func softPathRow(t *testing.T, st *Store, landing domain.NodeKey, tag string) (active int, latency *int64, checkedAt *time.Time) {
	t.Helper()
	var shadow uint8
	var lat sql.NullInt64
	var checked sql.NullString
	if err := st.writeDB.QueryRow(`SELECT active, latency_ms, checked_at FROM node_access_paths WHERE landing_node_key = ? AND tag = ?`,
		string(landing), tag).Scan(&shadow, &lat, &checked); err != nil {
		t.Fatalf("read raw path row %s/%s: %v", landing, tag, err)
	}
	if lat.Valid {
		v := lat.Int64
		latency = &v
	}
	checkedAt = parseTimePtr(checked)
	return int(shadow), latency, checkedAt
}

// TestReplaceNodeAccessPathsStampsRefreshTimeAtomically covers first write,
// identical set, path switch and empty set: every successful refresh with a
// non-nil refreshedAt commits exactly one timestamp write, the landing holds
// one active path with its stored latency/checked_at, and the landing revision
// never moves. A nil refreshedAt writes paths without touching the refresh time.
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

	// First write: one relay path carrying its sample.
	a := sampleOf(naTestPath(landing, "nk_a"), 80, t0)
	changed, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, &t0)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	first, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(first) != 1 || first[0].Tag != a.Tag {
		t.Fatalf("first paths = %+v, %v", first, err)
	}
	if first[0].LatencyMS == nil || *first[0].LatencyMS != 80 || first[0].CheckedAt == nil || !first[0].CheckedAt.Equal(t0) {
		t.Fatalf("first path sample = %+v", first[0])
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

	// Identical path: tag and sample stay; the refresh time still moves.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, &t1)
	if err != nil || changed {
		t.Fatalf("same-path replace changed=%v err=%v; want changed=false", changed, err)
	}
	same, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(same) != 1 || same[0].Tag != a.Tag || same[0].LatencyMS == nil || *same[0].LatencyMS != 80 || same[0].CheckedAt == nil || !same[0].CheckedAt.Equal(t0) {
		t.Fatalf("same-path replace changed the path: %+v, %v", same, err)
	}
	mustStamp(t1)
	if got := stampWriteCount(t, st, landing); got != 2 {
		t.Fatalf("stamp writes after same-path replace = %d, want 2", got)
	}

	// Switch: c becomes the single active path, a is soft-disabled and keeps
	// its stored sample in SQL.
	c := sampleOf(naTestPath(landing, "nk_c"), 120, t2)
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{c}, &t2)
	if err != nil || !changed {
		t.Fatalf("switch replace changed=%v err=%v", changed, err)
	}
	switched, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(switched) != 1 || switched[0].Tag != c.Tag {
		t.Fatalf("switched paths = %+v, %v", switched, err)
	}
	if switched[0].LatencyMS == nil || *switched[0].LatencyMS != 120 || switched[0].CheckedAt == nil || !switched[0].CheckedAt.Equal(t2) {
		t.Fatalf("switched path sample = %+v", switched[0])
	}
	aActive, aLatency, aChecked := softPathRow(t, st, landing, a.Tag)
	if aActive != 0 || aLatency == nil || *aLatency != 80 || aChecked == nil || !aChecked.Equal(t0) {
		t.Fatalf("soft-disabled a row = active %d latency %v checked %v; want 0/80/%v", aActive, aLatency, aChecked, t0)
	}
	mustStamp(t2)
	if got := stampWriteCount(t, st, landing); got != 3 {
		t.Fatalf("stamp writes after switch = %d, want 3", got)
	}

	// nil refreshedAt: paths are written but the refresh time is untouched.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, nil)
	if err != nil || !changed {
		t.Fatalf("nil-time replace changed=%v err=%v", changed, err)
	}
	kept, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(kept) != 1 || kept[0].Tag != a.Tag {
		t.Fatalf("nil-time paths = %+v, %v", kept, err)
	}
	if kept[0].LatencyMS == nil || *kept[0].LatencyMS != 80 {
		t.Fatalf("nil-time replace lost a's supplied sample: %+v", kept[0])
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

	// Re-adding a path from an empty set persists the supplied sample.
	readd := sampleOf(naTestPath(landing, "nk_b"), 95, t4)
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{readd}, &t4)
	if err != nil || !changed {
		t.Fatalf("re-add changed=%v err=%v", changed, err)
	}
	readded, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(readded) != 1 || readded[0].Tag != readd.Tag {
		t.Fatalf("re-added paths = %+v, %v", readded, err)
	}
	if readded[0].LatencyMS == nil || *readded[0].LatencyMS != 95 || readded[0].CheckedAt == nil || !readded[0].CheckedAt.Equal(t4) {
		t.Fatalf("re-added path sample = %+v", readded[0])
	}
	mustStamp(t4)
	if got := stampWriteCount(t, st, landing); got != 5 {
		t.Fatalf("stamp writes after re-add = %d, want 5", got)
	}
}

// TestReplaceNodeAccessPathsStampFailureRollsBackAtomically installs a SQLite
// BEFORE UPDATE OF paths_updated_at trigger that aborts the stamp write. The
// whole replacement must roll back: the previous active path, its stored sample
// and the refresh time stay intact, no timestamp write fires, and a retry after
// removing the trigger succeeds. The first write of a fresh landing behaves the
// same way.
func TestReplaceNodeAccessPathsStampFailureRollsBackAtomically(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_atomic_rollback")
	created := atomicNodeAccessLanding(t, st, landing)
	installStampWriteCounter(t, st)

	t0 := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)
	t2 := t1.Add(time.Hour)
	a := sampleOf(naTestPath(landing, "nk_a"), 80, t0)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, &t0); err != nil {
		t.Fatalf("baseline replace: %v", err)
	}
	before, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(before) != 1 || before[0].Tag != a.Tag {
		t.Fatalf("baseline paths = %+v, %v", before, err)
	}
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

	c := sampleOf(naTestPath(landing, "nk_c"), 120, t1)
	_, err = st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{c}, &t1)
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
	// Only the baseline row exists in SQL and it is still the active one.
	var rowCount int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM node_access_paths WHERE landing_node_key = ?`, string(landing)).Scan(&rowCount); err != nil {
		t.Fatal(err)
	}
	if rowCount != 1 {
		t.Fatalf("path rows after aborted replacement = %d, want 1", rowCount)
	}
	aActive, aLatency, _ := softPathRow(t, st, landing, a.Tag)
	if aActive != 1 || aLatency == nil || *aLatency != 80 {
		t.Fatalf("a row after aborted replacement = active %d latency %v; want 1/80", aActive, aLatency)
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

	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_stamp`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{c}, &t1); err != nil {
		t.Fatalf("retry after dropping trigger: %v", err)
	}
	rows, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(rows) != 1 || rows[0].Tag != c.Tag {
		t.Fatalf("retry paths = %+v, %v", rows, err)
	}
	if rows[0].LatencyMS == nil || *rows[0].LatencyMS != 120 || rows[0].CheckedAt == nil || !rows[0].CheckedAt.Equal(t1) {
		t.Fatalf("retry path sample = %+v", rows[0])
	}
	if got, _ := st.GetNodeAccessLanding(ctx, landing); got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("retry refresh time = %v, want %v", got.PathsUpdatedAt, t1)
	}
	if got := stampWriteCount(t, st, landing); got != baselineWrites+1 {
		t.Fatalf("stamp writes after retry = %d, want %d", got, baselineWrites+1)
	}
	// The replaced baseline a stays soft-disabled with its sample retained.
	aActive, aLatency, _ = softPathRow(t, st, landing, a.Tag)
	if aActive != 0 || aLatency == nil || *aLatency != 80 {
		t.Fatalf("soft-disabled a row = active %d latency %v; want 0/80", aActive, aLatency)
	}

	// Re-adding a removed path writes the supplied sample of that path.
	readd := sampleOf(naTestPath(landing, "nk_b"), 95, t2)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{readd}, &t2); err != nil {
		t.Fatalf("re-add b: %v", err)
	}
	if got, _ := st.ListNodeAccessPaths(ctx, landing); len(got) != 1 || got[0].Tag != readd.Tag || got[0].LatencyMS == nil || *got[0].LatencyMS != 95 {
		t.Fatalf("re-added b path = %+v", got)
	}

	// First write of a fresh landing: an aborted stamp leaves no paths and no
	// refresh time; a retry commits both.
	freshLanding := domain.NodeKey("nk_atomic_first")
	fresh := atomicNodeAccessLanding(t, st, freshLanding)
	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_stamp BEFORE UPDATE OF paths_updated_at ON node_access_landings
		BEGIN SELECT RAISE(ABORT, 'stamp failure'); END`); err != nil {
		t.Fatalf("install failing trigger again: %v", err)
	}
	first := sampleOf(naTestPath(freshLanding, "nk_a"), 70, t1)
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
	if got, _ := st.ListNodeAccessPaths(ctx, freshLanding); len(got) != 1 || got[0].Tag != first.Tag || got[0].LatencyMS == nil || *got[0].LatencyMS != 70 {
		t.Fatalf("fresh retry paths = %+v", got)
	}
	if got, _ := st.GetNodeAccessLanding(ctx, freshLanding); got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("fresh retry refresh time = %v, want %v", got.PathsUpdatedAt, t1)
	}
	if got := stampWriteCount(t, st, freshLanding); got != 1 {
		t.Fatalf("fresh retry stamp writes = %d, want 1", got)
	}
}
