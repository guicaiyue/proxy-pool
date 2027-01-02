package store

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func naTestPath(landing domain.NodeKey, relays ...domain.NodeKey) domain.NodeAccessPath {
	hops := []domain.NodeKey{landing}
	relay := domain.NodeKey("")
	if len(relays) > 0 {
		relay = relays[0]
		hops = []domain.NodeKey{relays[0], landing}
	}
	return domain.NodeAccessPath{
		LandingNodeKey: landing, RelayNodeKey: relay, Hops: hops,
		Tag: domain.PathTerminalTag(hops), Active: true,
	}
}

// batchNodeAccessLanding creates one landing and its single active path: the
// direct baseline, or the [R, L] path when a relay is given.
func batchNodeAccessLanding(t *testing.T, st *Store, landing domain.NodeKey, relay ...domain.NodeKey) (domain.NodeAccessLanding, []domain.NodeAccessPath) {
	t.Helper()
	ctx := context.Background()
	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding %s: %v", landing, err)
	}
	path := naTestPath(landing)
	if len(relay) > 0 {
		path = naTestPath(landing, relay[0])
	}
	paths := []domain.NodeAccessPath{path}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, paths, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths %s: %v", landing, err)
	}
	return created, paths
}

func naTableColumns(t *testing.T, st *Store, table string) []string {
	t.Helper()
	rows, err := st.writeDB.Query(`PRAGMA table_info(` + table + `)`)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rows.Close() }()
	var cols []string
	for rows.Next() {
		var cid, notNull, pk int
		var name, ctype string
		var dflt sql.NullString
		if err := rows.Scan(&cid, &name, &ctype, &notNull, &dflt, &pk); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, name)
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return cols
}

func TestNodeAccessTableExactColumnSets(t *testing.T) {
	st, _ := openTestStore(t)

	wantLandings := []string{"landing_node_key", "hops", "paths_updated_at", "revision", "created_at", "updated_at"}
	if got := naTableColumns(t, st, "node_access_landings"); !reflect.DeepEqual(got, wantLandings) {
		t.Fatalf("node_access_landings columns = %v, want %v", got, wantLandings)
	}
	// Path latency is now carried by the path row itself.
	wantPaths := []string{
		"landing_node_key", "relay_node_key", "hops", "tag", "active",
		"latency_ms", "checked_at", "created_at", "updated_at",
	}
	gotPaths := naTableColumns(t, st, "node_access_paths")
	if !reflect.DeepEqual(gotPaths, wantPaths) {
		t.Fatalf("node_access_paths columns = %v, want %v", gotPaths, wantPaths)
	}
	for _, forbidden := range []string{"id", "slot", "chain_id", "path_key", "scan_rank"} {
		for _, c := range gotPaths {
			if c == forbidden {
				t.Fatalf("node_access_paths has forbidden column %s", forbidden)
			}
		}
	}
	// target_health is node-only with disabled_until replacing cooldown_until.
	wantTargetHealth := []string{
		"target_kind", "target_id", "latency_ms", "checked_at", "fail_streak",
		"last_error", "disabled_until", "updated_at",
	}
	gotTargetHealth := naTableColumns(t, st, "target_health")
	if !reflect.DeepEqual(gotTargetHealth, wantTargetHealth) {
		t.Fatalf("target_health columns = %v, want %v", gotTargetHealth, wantTargetHealth)
	}

	// The retired path-health table and legacy chain tables do not exist in the
	// baseline schema.
	for _, legacy := range []string{"node_access_path_health", "chains", "chain_candidates", "chain_candidate_health"} {
		var n int
		if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, legacy).Scan(&n); err != nil || n != 0 {
			t.Fatalf("legacy table %s present: %d, %v", legacy, n, err)
		}
	}
}

func TestCreateNodeAccessLanding(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_l")

	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding: %v", err)
	}
	if created.LandingNodeKey != landing || created.Revision != "1" ||
		created.PathsUpdatedAt != nil || created.Hops == nil || len(created.Hops) != 0 {
		t.Fatalf("created landing = %+v", created)
	}
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate landing err = %v, want ErrConflict", err)
	}
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty landing err = %v, want ErrInvalid", err)
	}
	if _, err := st.GetNodeAccessLanding(ctx, "missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing Get err = %v, want ErrNotFound", err)
	}

	// A malformed direct path must roll back creation, not leave an empty row.
	badBuildLanding := domain.NodeKey("nk_bad_build")
	p := naTestPath(badBuildLanding)
	p.Tag = "wrong-tag"
	_, err = st.CreateRelayLanding(ctx, badBuildLanding, p)
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid direct path err = %v, want ErrInvalid", err)
	}
	if _, err := st.GetNodeAccessLanding(ctx, badBuildLanding); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("half-created landing remained after invalid build: %v", err)
	}
	if _, err := st.CreateRelayLanding(ctx, landing, naTestPath(landing)); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate create err = %v, want ErrConflict", err)
	}
}

// seedPathRows creates a landing with one active path: the direct [L] baseline
// or, when a relay is given, the [R, L] path that replaces it. The new model
// stores at most one active path per landing.
func seedPathRows(ctx context.Context, st *Store, key domain.NodeKey, at time.Time, relay domain.NodeKey) (domain.NodeAccessLanding, error) {
	l, err := st.CreateRelayLanding(ctx, key, naTestPath(key))
	if err != nil {
		return l, err
	}
	if relay == "" {
		return st.GetNodeAccessLanding(ctx, key)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, key, l.Revision, []domain.NodeAccessPath{naTestPath(key, relay)}, &at); err != nil {
		return l, err
	}
	return st.GetNodeAccessLanding(ctx, key)
}

func TestReplaceNodeAccessPathsSingleActiveAndRevision(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_l")
	t0 := time.Date(2026, 12, 22, 3, 0, 0, 0, time.UTC)
	c, err := seedPathRows(ctx, st, landing, t0, "r2")
	if err != nil || c.LandingNodeKey != landing || c.PathsUpdatedAt == nil || !c.PathsUpdatedAt.Equal(t0) {
		t.Fatalf("seed landing: %+v %v", c, err)
	}
	rev := c.Revision
	directTag := domain.PathTerminalTag([]domain.NodeKey{landing})
	r2Tag := domain.PathTerminalTag([]domain.NodeKey{"r2", landing})

	// Record a sample on the active relay path. Latency lives on the path row.
	checked := t0.Add(time.Minute)
	relayLatency := int64(222)
	if ok, err := st.SetNodeAccessPathSample(ctx, landing, r2Tag, &relayLatency, checked); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample r2 = %t, %v", ok, err)
	}

	// Replace: switch the single active path to the direct baseline. r2 is
	// soft-disabled (active=0) and keeps its stored sample in SQL; readers hide it.
	t1 := t0.Add(time.Hour)
	directLatency := int64(60)
	in := []domain.NodeAccessPath{naTestPath(landing)}
	in[0].LatencyMS = &directLatency
	in[0].CheckedAt = &checked
	changed, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, in, &t1)
	if err != nil || !changed {
		t.Fatalf("replace changed=%v err=%v", changed, err)
	}
	after, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil || after.Revision != rev || after.PathsUpdatedAt == nil || !after.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("landing after replace revision/paths_updated_at = %q/%v, %v", after.Revision, after.PathsUpdatedAt, err)
	}
	active, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(active) != 1 {
		t.Fatalf("active paths after replace = %d, %v; want one active path", len(active), err)
	}
	if active[0].Tag != directTag || !active[0].Active {
		t.Fatalf("active path = %+v, want direct %s", active[0], directTag)
	}
	if active[0].LatencyMS == nil || *active[0].LatencyMS != directLatency || active[0].CheckedAt == nil || !active[0].CheckedAt.Equal(checked) {
		t.Fatalf("direct path sample = %+v", active[0])
	}

	// Soft row kept in SQL with its retained sample, but hidden from readers.
	var activeFlag int
	var keptLatency sql.NullInt64
	var keptChecked sql.NullString
	if err := st.writeDB.QueryRowContext(ctx, `SELECT active, latency_ms, checked_at FROM node_access_paths WHERE landing_node_key=? AND tag=?`, string(landing), r2Tag).Scan(&activeFlag, &keptLatency, &keptChecked); err != nil ||
		activeFlag != 0 || !keptLatency.Valid || keptLatency.Int64 != relayLatency || !keptChecked.Valid || keptChecked.String != fmtTime(checked) {
		t.Fatalf("soft-disabled r2 row = active %d latency %v checked %v err=%v; want 0/%d/%s", activeFlag, keptLatency, keptChecked, err, relayLatency, fmtTime(checked))
	}

	// Re-add r2 with a fresh sample: the soft row is reactivated in place and
	// the supplied latency/checked_at are persisted.
	t2 := t1.Add(time.Hour)
	readdLatency := int64(180)
	readdChecked := t2.Add(time.Minute)
	readd := naTestPath(landing, "r2")
	readd.LatencyMS = &readdLatency
	readd.CheckedAt = &readdChecked
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, []domain.NodeAccessPath{readd}, &t2)
	if err != nil || !changed {
		t.Fatalf("re-add r2 changed=%v err=%v", changed, err)
	}
	afterReadd, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(afterReadd) != 1 || afterReadd[0].Tag != r2Tag || !afterReadd[0].Active {
		t.Fatalf("after re-add active = %+v, %v", afterReadd, err)
	}
	if afterReadd[0].LatencyMS == nil || *afterReadd[0].LatencyMS != readdLatency || afterReadd[0].CheckedAt == nil || !afterReadd[0].CheckedAt.Equal(readdChecked) {
		t.Fatalf("re-added r2 sample = %+v", afterReadd[0])
	}

	// Same active tag set with a new refreshedAt -> changed=false, timestamp still stamped.
	t3 := t2.Add(time.Hour)
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, []domain.NodeAccessPath{readd}, &t3)
	if err != nil || changed {
		t.Fatalf("same-set replace changed=%v, err=%v; want changed=false", changed, err)
	}
	// nil refreshedAt -> timestamp unchanged even when set changes.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, []domain.NodeAccessPath{naTestPath(landing)}, nil)
	if err != nil || !changed {
		t.Fatalf("nil-time switch changed=%v err=%v", changed, err)
	}
	afterNil, _ := st.GetNodeAccessLanding(ctx, landing)
	if afterNil.PathsUpdatedAt == nil || !afterNil.PathsUpdatedAt.Equal(t3) {
		t.Fatalf("nil refreshedAt modified paths_updated_at: %v", afterNil.PathsUpdatedAt)
	}
	if afterNil.Revision != rev {
		t.Fatalf("revision bumped by ReplaceNodeAccessPaths: %q -> %q", rev, afterNil.Revision)
	}

	// Guards: stale revision, invalid inputs, non-existent landing.
	in = []domain.NodeAccessPath{naTestPath(landing)}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, "999", in, nil); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("stale revision err = %v, want ErrPrecondition", err)
	}
	var pre *domain.PreconditionError
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, "999", in, nil); !errors.As(err, &pre) || pre.Revision != rev {
		t.Fatalf("PreconditionError type/revision = %v (%v)", pre, err)
	}
	zeroTime := time.Time{}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, in, &zeroTime); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("zero refreshedAt err = %v, want ErrInvalid", err)
	}
	// A landing holds at most one active path.
	twoPaths := []domain.NodeAccessPath{naTestPath(landing), naTestPath(landing, "r1")}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, twoPaths, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("two active paths err = %v, want ErrInvalid", err)
	}
	dupTags := []domain.NodeAccessPath{naTestPath(landing), naTestPath(landing)}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, dupTags, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("duplicate tag err = %v, want ErrInvalid", err)
	}
	badTag := naTestPath(landing, "r1")
	badTag.Tag = "p:other/nk_l"
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, []domain.NodeAccessPath{badTag}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("tag mismatch err = %v, want ErrInvalid", err)
	}
	badRelay := naTestPath(landing, "r1")
	badRelay.RelayNodeKey = "other"
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, []domain.NodeAccessPath{badRelay}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("relay mismatch err = %v, want ErrInvalid", err)
	}
	wrongLanding := naTestPath("other_landing")
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, []domain.NodeAccessPath{wrongLanding}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("mismatched path landing err = %v, want ErrInvalid", err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "no_such_landing", rev, nil, nil); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing replace err = %v, want ErrNotFound", err)
	}
	// Empty set is valid and clears active paths.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, nil, &t3)
	if err != nil || !changed {
		t.Fatalf("empty set replace changed=%v err=%v", changed, err)
	}
	if empty, err := st.ListNodeAccessPaths(ctx, landing); err != nil || len(empty) != 0 {
		t.Fatalf("empty set active paths = %+v, %v", empty, err)
	}
}

func TestReplaceNodeAccessPathsTimestampFailureRollsBack(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_stamp")
	now := time.Date(2026, 12, 22, 4, 0, 0, 0, time.UTC)
	created, err := seedPathRows(ctx, st, landing, now, "")
	if err != nil {
		t.Fatal(err)
	}

	// New table has landing_node_key (NO id column) — trigger must reference NEW.landing_node_key.
	for _, stmt := range []string{
		`CREATE TABLE na_stamp_writes (landing_node_key TEXT)`,
		`CREATE TRIGGER count_na_stamp AFTER UPDATE OF paths_updated_at ON node_access_landings
		 BEGIN INSERT INTO na_stamp_writes (landing_node_key) VALUES (NEW.landing_node_key); END`,
	} {
		if _, err := st.writeDB.Exec(stmt); err != nil {
			t.Fatalf("install stamp counter: %v", err)
		}
	}
	stampCount := func() int {
		var n int
		if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM na_stamp_writes WHERE landing_node_key = ?`, string(landing)).Scan(&n); err != nil {
			t.Fatal(err)
		}
		return n
	}

	t1 := now.Add(time.Hour)
	a := naTestPath(landing)
	latA := int64(90)
	checkedA := now.Add(time.Minute)
	a.LatencyMS = &latA
	a.CheckedAt = &checkedA
	b := naTestPath(landing, "r1")
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, &t1); err != nil {
		t.Fatal(err)
	}
	if got := stampCount(); got != 1 {
		t.Fatalf("stamp count after baseline = %d, want 1", got)
	}
	beforePaths, _ := st.ListNodeAccessPaths(ctx, landing)

	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_na_stamp BEFORE UPDATE OF paths_updated_at ON node_access_landings
		BEGIN SELECT RAISE(ABORT, 'na stamp failure'); END`); err != nil {
		t.Fatal(err)
	}
	c := naTestPath(landing, "r2")
	t2 := now.Add(2 * time.Hour)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{c}, &t2); err == nil || !strings.Contains(err.Error(), "na stamp failure") {
		t.Fatalf("expected stamp failure, got %v", err)
	}
	if got := stampCount(); got != 1 {
		t.Fatalf("stamp count after aborted replace = %d, want 1", got)
	}
	afterPaths, _ := st.ListNodeAccessPaths(ctx, landing)
	afterLanding, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(beforePaths, afterPaths) {
		t.Fatalf("paths escaped rolled-back replacement: before=%+v after=%+v", beforePaths, afterPaths)
	}
	if afterLanding.PathsUpdatedAt == nil || !afterLanding.PathsUpdatedAt.Equal(t1) || afterLanding.Revision != created.Revision {
		t.Fatalf("landing timestamp/revision changed after aborted replace: %+v", afterLanding)
	}
	var aActive int
	if err := st.writeDB.QueryRow(`SELECT active FROM node_access_paths WHERE landing_node_key=? AND tag=?`, string(landing), a.Tag).Scan(&aActive); err != nil || aActive != 1 {
		t.Fatalf("a active flag after aborted replace = %d, %v; want 1", aActive, err)
	}
	if len(afterPaths) != 1 || afterPaths[0].Tag != a.Tag || afterPaths[0].LatencyMS == nil || *afterPaths[0].LatencyMS != latA {
		t.Fatalf("active path/sample after aborted replace = %+v", afterPaths)
	}

	// refreshedAt=nil skips the paths_updated_at write and succeeds even with trigger installed.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, nil); err != nil {
		t.Fatalf("nil refreshedAt replace with failing trigger: %v", err)
	}
	if got := stampCount(); got != 1 {
		t.Fatalf("stamp count after nil refreshedAt = %d, want 1", got)
	}
	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_na_stamp`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{c}, &t2); err != nil {
		t.Fatalf("retry after dropping trigger: %v", err)
	}
	finalLanding, _ := st.GetNodeAccessLanding(ctx, landing)
	if finalLanding.PathsUpdatedAt == nil || !finalLanding.PathsUpdatedAt.Equal(t2) || stampCount() != 2 {
		t.Fatalf("retry stamp = %v count=%d", finalLanding.PathsUpdatedAt, stampCount())
	}
	_ = b
}

func TestSetNodeAccessPathSampleGuards(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_h")
	created, err := seedPathRows(ctx, st, landing, time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC), "r1")
	if err != nil {
		t.Fatal(err)
	}
	direct := naTestPath(landing)
	relay1 := naTestPath(landing, "r1")
	// Switch the single active path to direct so relay1 is soft-inactive.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct}, nil); err != nil {
		t.Fatal(err)
	}

	checked := time.Date(2026, 12, 22, 5, 2, 0, 0, time.UTC)
	lat := int64(88)

	// Argument guards.
	if _, err := st.SetNodeAccessPathSample(ctx, "", direct.Tag, &lat, checked); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty landing err = %v, want ErrInvalid", err)
	}
	if _, err := st.SetNodeAccessPathSample(ctx, landing, "   ", &lat, checked); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("blank tag err = %v, want ErrInvalid", err)
	}
	if _, err := st.SetNodeAccessPathSample(ctx, landing, direct.Tag, &lat, time.Time{}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("zero checkedAt err = %v, want ErrInvalid", err)
	}

	// Only an active path of an existing landing matches; everything else is a
	// no-op reported as false, never an error and never a silent write.
	for _, tc := range []struct {
		name    string
		landing domain.NodeKey
		tag     string
	}{
		{"inactive path", landing, relay1.Tag},
		{"unknown tag", landing, "p:unknown/nk_h"},
		{"missing landing", "missing_l", direct.Tag},
	} {
		if ok, err := st.SetNodeAccessPathSample(ctx, tc.landing, tc.tag, &lat, checked); err != nil || ok {
			t.Fatalf("%s: sample = %t, %v; want false, nil", tc.name, ok, err)
		}
	}

	// A successful sample updates latency_ms/checked_at without advancing
	// paths_updated_at or changing the active tag set.
	before, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if ok, err := st.SetNodeAccessPathSample(ctx, landing, direct.Tag, &lat, checked); err != nil || !ok {
		t.Fatalf("active direct sample = %t, %v", ok, err)
	}
	after, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if fmtTimePtr(before.PathsUpdatedAt) != fmtTimePtr(after.PathsUpdatedAt) {
		t.Fatalf("sample advanced paths_updated_at: %v -> %v", before.PathsUpdatedAt, after.PathsUpdatedAt)
	}
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || list[0].Tag != direct.Tag {
		t.Fatalf("active paths after sample = %+v, %v", list, err)
	}
	if list[0].LatencyMS == nil || *list[0].LatencyMS != lat || list[0].CheckedAt == nil || !list[0].CheckedAt.Equal(checked) {
		t.Fatalf("path sample = %+v", list[0])
	}
	// The soft-inactive relay row kept its (empty) sample and stays inactive.
	var activeFlag int
	var relayLatency sql.NullInt64
	if err := st.writeDB.QueryRowContext(ctx, `SELECT active, latency_ms FROM node_access_paths WHERE landing_node_key=? AND tag=?`, string(landing), relay1.Tag).Scan(&activeFlag, &relayLatency); err != nil || activeFlag != 0 || relayLatency.Valid {
		t.Fatalf("inactive relay row = active %d latency %v err=%v; want 0/nil", activeFlag, relayLatency, err)
	}

	// A nil latency clears the stored sample (unmeasured), keeping the row.
	if ok, err := st.SetNodeAccessPathSample(ctx, landing, direct.Tag, nil, checked); err != nil || !ok {
		t.Fatalf("clear sample = %t, %v", ok, err)
	}
	list, err = st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || list[0].LatencyMS != nil || list[0].CheckedAt == nil {
		t.Fatalf("cleared sample = %+v, %v", list, err)
	}
}

// countingDBTX counts SQL queries issued on a dbtx handle.
type countingDBTX struct {
	inner dbtx
	n     int
}

func (c *countingDBTX) ExecContext(ctx context.Context, query string, args ...any) (sql.Result, error) {
	return c.inner.ExecContext(ctx, query, args...)
}

func (c *countingDBTX) QueryContext(ctx context.Context, query string, args ...any) (*sql.Rows, error) {
	c.n++
	return c.inner.QueryContext(ctx, query, args...)
}

func (c *countingDBTX) QueryRowContext(ctx context.Context, query string, args ...any) *sql.Row {
	c.n++
	return c.inner.QueryRowContext(ctx, query, args...)
}

func TestListAllNodeAccessPathsFixedTwoSQL(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	now := time.Date(2026, 12, 22, 6, 0, 0, 0, time.UTC)

	mkLanding := func(key domain.NodeKey, relay domain.NodeKey) {
		t.Helper()
		if _, err := seedPathRows(ctx, st, key, now, relay); err != nil {
			t.Fatal(err)
		}
	}
	mkLanding("l1", "r1")
	// Landing with zero paths and landing with only inactive paths are omitted from map.
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "empty_l"}); err != nil {
		t.Fatal(err)
	}
	mkLanding("inactive_l", "r9")
	if _, err := st.ReplaceNodeAccessPaths(ctx, "inactive_l", "1", nil, &now); err != nil {
		t.Fatal(err)
	}

	for _, extra := range []int{0, 5} {
		for i := 0; i < extra; i++ {
			mkLanding(domain.NodeKey("l_extra_"+strings.Repeat("x", i+1)), "")
		}
		counter := &countingDBTX{inner: st.r}
		st.r = counter
		all, err := st.ListAllNodeAccessPaths(ctx)
		st.r = counter.inner
		if err != nil {
			t.Fatal(err)
		}
		if counter.n != 1 {
			t.Fatalf("ListAllNodeAccessPaths issued %d SQL queries, want fixed 1", counter.n)
		}
		if _, ok := all["empty_l"]; ok {
			t.Fatal("landing with zero paths present in batch map")
		}
		if _, ok := all["inactive_l"]; ok {
			t.Fatal("landing with only inactive paths present in batch map")
		}
		for key, list := range all {
			want, err := st.ListNodeAccessPaths(ctx, key)
			if err != nil {
				t.Fatal(err)
			}
			if !reflect.DeepEqual(list, want) {
				t.Fatalf("ListAllNodeAccessPaths[%s] differs from ListNodeAccessPaths:\n got=%+v\nwant=%+v", key, list, want)
			}
		}
	}
}

func TestDeleteNodeAccessLandingIsolation(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_iso")
	now := time.Date(2026, 12, 22, 7, 0, 0, 0, time.UTC)
	checked := now.Add(-time.Minute)

	// Node health lives in target_health with target_kind='node' only; landing
	// rows never attach a health row.
	if _, err := st.writeDB.Exec(`INSERT INTO target_health (target_kind, target_id, latency_ms, checked_at, fail_streak, last_error, disabled_until, updated_at)
		VALUES ('node', ?, 77, ?, 0, '', NULL, ?)`, string(landing), fmtTime(checked), fmtTime(now)); err != nil {
		t.Fatal(err)
	}

	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}); err != nil {
		t.Fatal(err)
	}
	if _, err := seedPathRows(ctx, st, "nk_cascade", now, "r1"); err != nil {
		t.Fatal(err)
	}

	// Cascade delete removes landing and path rows, never node health.
	if err := st.DeleteNodeAccessLanding(ctx, "nk_cascade", "1"); err != nil {
		t.Fatalf("DeleteNodeAccessLanding: %v", err)
	}
	for _, tbl := range []string{"node_access_landings", "node_access_paths"} {
		var n int
		if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM ` + tbl + ` WHERE landing_node_key = 'nk_cascade'`).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s cascade rows left = %d, %v", tbl, n, err)
		}
	}
	var nodeLat int
	if err := st.writeDB.QueryRow(`SELECT latency_ms FROM target_health WHERE target_kind = 'node' AND target_id = ?`, string(landing)).Scan(&nodeLat); err != nil || nodeLat != 77 {
		t.Fatalf("node target_health was modified: lat=%d err=%v", nodeLat, err)
	}
	// No landing-scoped target_health row is ever written.
	var landingTHCount int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM target_health WHERE target_kind <> 'node'`).Scan(&landingTHCount); err != nil || landingTHCount != 0 {
		t.Fatalf("non-node target_health rows = %d, %v; want 0", landingTHCount, err)
	}

	if err := st.DeleteNodeAccessLanding(ctx, landing, "99"); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("DeleteNodeAccessLanding wrong revision err = %v", err)
	}
	if err := st.DeleteNodeAccessLanding(ctx, landing, "1"); err != nil {
		t.Fatalf("DeleteNodeAccessLanding nk_iso: %v", err)
	}
	// Node target_health survives landing deletion untouched.
	if err := st.writeDB.QueryRow(`SELECT latency_ms FROM target_health WHERE target_kind = 'node' AND target_id = ?`, string(landing)).Scan(&nodeLat); err != nil || nodeLat != 77 {
		t.Fatalf("node target_health deleted with landing: lat=%d err=%v", nodeLat, err)
	}

	if err := st.DeleteNodeAccessLanding(ctx, landing, "1"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("delete missing landing err = %v, want ErrNotFound", err)
	}
}
