package store

import (
	"context"
	"database/sql"
	"errors"
	"reflect"
	"strconv"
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
	wantPaths := []string{"landing_node_key", "relay_node_key", "hops", "tag", "active", "created_at", "updated_at"}
	gotPaths := naTableColumns(t, st, "node_access_paths")
	if !reflect.DeepEqual(gotPaths, wantPaths) || len(gotPaths) != 7 {
		t.Fatalf("node_access_paths columns = %v, want %v", gotPaths, wantPaths)
	}
	for _, forbidden := range []string{"id", "slot", "chain_id", "path_key"} {
		for _, c := range gotPaths {
			if c == forbidden {
				t.Fatalf("node_access_paths has forbidden column %s", forbidden)
			}
		}
	}
	wantHealth := []string{
		"landing_node_key", "tag", "state", "latency_ms", "ewma_ms", "p95_ms", "jitter_ms",
		"success_count", "failure_count", "consecutive_failures", "sample_count", "last_error",
		"checked_at", "stale", "source", "cooldown_until", "updated_at", "recent_samples",
	}
	if got := naTableColumns(t, st, "node_access_path_health"); !reflect.DeepEqual(got, wantHealth) || len(wantHealth) != 18 {
		t.Fatalf("node_access_path_health columns = %v, want %v (18 cols)", got, wantHealth)
	}

	// Legacy tables remain present and untouched.
	for _, legacy := range []string{"chains", "chain_candidates", "chain_candidate_health"} {
		var n int
		if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name=?`, legacy).Scan(&n); err != nil || n != 1 {
			t.Fatalf("legacy table %s missing: %d, %v", legacy, n, err)
		}
	}
}

func TestCreateNodeAccessLandingAndWithPathsAtomicity(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_l")

	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding: %v", err)
	}
	if created.LandingNodeKey != landing || created.Revision != "1" || created.Health.State != domain.HealthUnknown ||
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

	// CreateNodeAccessLandingWithPaths: invalid path in build rolls back the landing row.
	badBuildLanding := domain.NodeKey("nk_bad_build")
	_, err = st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: badBuildLanding},
		time.Date(2026, 12, 22, 1, 0, 0, 0, time.UTC), func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			p := naTestPath(l.LandingNodeKey, "r1")
			p.Tag = "wrong-tag"
			return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey), p}
		})
	if !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("WithPaths invalid build err = %v, want ErrInvalid", err)
	}
	if _, err := st.GetNodeAccessLanding(ctx, badBuildLanding); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("half-created landing remained after invalid build: %v", err)
	}

	// Mid-write failure via trigger also rolls back the landing row.
	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_na_path_insert BEFORE INSERT ON node_access_paths
		WHEN NEW.tag LIKE 'p:%'
		BEGIN SELECT RAISE(ABORT, 'forced path write failure'); END`); err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 22, 2, 0, 0, 0, time.UTC)
	atomicLanding := domain.NodeKey("nk_atomic_create")
	_, err = st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: atomicLanding}, now,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey), naTestPath(l.LandingNodeKey, "r1")}
		})
	if err == nil || !strings.Contains(err.Error(), "forced path write failure") {
		t.Fatalf("expected forced path write failure, got %v", err)
	}
	if _, err := st.GetNodeAccessLanding(ctx, atomicLanding); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("landing escaped failed WithPaths transaction: %v", err)
	}
	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_na_path_insert`); err != nil {
		t.Fatal(err)
	}
	got, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: atomicLanding}, now,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey, "r1"), naTestPath(l.LandingNodeKey)}
		})
	if err != nil {
		t.Fatalf("retry WithPaths: %v", err)
	}
	if got.Revision != "1" || got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(now) {
		t.Fatalf("WithPaths landing revision/paths_updated_at = %q/%v", got.Revision, got.PathsUpdatedAt)
	}
	list, err := st.ListNodeAccessPaths(ctx, atomicLanding)
	if err != nil || len(list) != 2 || list[0].Tag != "n:nk_atomic_create" || list[1].Tag != "p:r1/nk_atomic_create" {
		t.Fatalf("WithPaths active paths = %+v, %v", list, err)
	}
	if _, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: atomicLanding}, now, nil); !errors.Is(err, domain.ErrConflict) {
		t.Fatalf("duplicate WithPaths err = %v, want ErrConflict", err)
	}
	if _, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_zero_now"}, time.Time{}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("zero now err = %v, want ErrInvalid", err)
	}
}

func TestReplaceNodeAccessPathsSoftDeactivateReactivateAndRevision(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_l")
	l0 := domain.NodeKey("nk_l")
	t0 := time.Date(2026, 12, 22, 3, 0, 0, 0, time.UTC)
	c, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, t0,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{
				naTestPath(l.LandingNodeKey), naTestPath(l.LandingNodeKey, "r1"),
				naTestPath(l.LandingNodeKey, "r2"), naTestPath(l.LandingNodeKey, "r3"),
			}
		})
	if err != nil || c.LandingNodeKey != l0 {
		t.Fatalf("create landing: %+v %v", c, err)
	}
	rev := c.Revision
	directTag := domain.PathTerminalTag([]domain.NodeKey{landing})
	r2Tag := domain.PathTerminalTag([]domain.NodeKey{"r2", landing})

	checked := t0.Add(time.Minute)
	lat := int64(222)
	healthR2 := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 210, P95ms: 230,
		SuccessCount: 10, SampleCount: 10, CheckedAt: &checked, Source: "probe", UpdatedAt: checked,
		RecentSamples: []domain.NodeAccessPathSample{{At: checked, LatencyMS: lat, OK: true}},
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, r2Tag, healthR2); err != nil {
		t.Fatal(err)
	}
	healthDirect := domain.NodeAccessPathHealth{State: domain.HealthHealthy, EWMAms: 60, SampleCount: 4, UpdatedAt: checked}
	if err := st.SetNodeAccessPathHealth(ctx, landing, directTag, healthDirect); err != nil {
		t.Fatal(err)
	}

	// Replace: drop r2 (soft active=0), keep direct+r1+r3, add r4.
	t1 := t0.Add(time.Hour)
	in := []domain.NodeAccessPath{naTestPath(landing), naTestPath(landing, "r1"), naTestPath(landing, "r3"), naTestPath(landing, "r4")}
	changed, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, in, &t1)
	if err != nil || !changed {
		t.Fatalf("replace changed=%v err=%v", changed, err)
	}
	after, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil || after.Revision != rev || after.PathsUpdatedAt == nil || !after.PathsUpdatedAt.Equal(t1) {
		t.Fatalf("landing after replace revision/paths_updated_at = %q/%v, %v", after.Revision, after.PathsUpdatedAt, err)
	}
	active, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(active) != 4 {
		t.Fatalf("active paths after replace = %d, %v", len(active), err)
	}
	for _, p := range active {
		if p.Tag == r2Tag || !p.Active {
			t.Fatalf("removed r2 still active or inactive leaked: %+v", p)
		}
	}
	// Soft row kept in SQL, health kept in SQL, but hidden from readers.
	var activeFlag int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT active FROM node_access_paths WHERE landing_node_key=? AND tag=?`, string(landing), r2Tag).Scan(&activeFlag); err != nil || activeFlag != 0 {
		t.Fatalf("r2 row active flag = %d, %v; want 0", activeFlag, err)
	}
	var keptEWMA float64
	if err := st.writeDB.QueryRowContext(ctx, `SELECT ewma_ms FROM node_access_path_health WHERE landing_node_key=? AND tag=?`, string(landing), r2Tag).Scan(&keptEWMA); err != nil || keptEWMA != 210 {
		t.Fatalf("r2 health row not retained in SQL: ewma=%v err=%v", keptEWMA, err)
	}
	// GetNodeAccessPathHealth returns rows that HAVE health (inner join, like old
	// GetChainCandidateHealth); default unknown is attached on List paths instead.
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil || len(idx) != 1 {
		t.Fatalf("GetNodeAccessPathHealth len = %d, %v; want 1 (only direct has health among active)", len(idx), err)
	}
	if _, ok := idx[r2Tag]; ok {
		t.Fatalf("inactive r2 health returned by GetNodeAccessPathHealth")
	}
	if _, ok := idx[directTag]; !ok {
		t.Fatalf("direct tag missing from health map keys")
	}

	// Re-add r2 -> active=1 and historical health becomes visible again.
	t2 := t1.Add(time.Hour)
	inReadd := append(in, naTestPath(landing, "r2"))
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, inReadd, &t2)
	if err != nil || !changed {
		t.Fatalf("re-add r2 changed=%v err=%v", changed, err)
	}
	afterReadd, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(afterReadd) != 5 {
		t.Fatalf("after re-add active len = %d, %v", len(afterReadd), err)
	}
	foundR2 := false
	for _, p := range afterReadd {
		if p.Tag == r2Tag {
			foundR2 = true
			if !sameNodeAccessSamples(p.Health.RecentSamples, healthR2.RecentSamples) || p.Health.EWMAms != healthR2.EWMAms {
				t.Fatalf("re-added r2 health not restored: %+v, want %+v", p.Health, healthR2)
			}
		}
	}
	if !foundR2 {
		t.Fatal("re-added r2 missing from active list")
	}

	// Same active tag set with a new refreshedAt -> changed=false, timestamp still stamped.
	t3 := t2.Add(time.Hour)
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, inReadd, &t3)
	if err != nil || changed {
		t.Fatalf("same-set replace changed=%v, err=%v; want changed=false", changed, err)
	}
	// nil refreshedAt -> timestamp unchanged even when set changes.
	changed, err = st.ReplaceNodeAccessPaths(ctx, landing, rev, inReadd[:1], nil)
	if err != nil || !changed {
		t.Fatalf("nil-time clear changed=%v err=%v", changed, err)
	}
	afterNil, _ := st.GetNodeAccessLanding(ctx, landing)
	if afterNil.PathsUpdatedAt == nil || !afterNil.PathsUpdatedAt.Equal(t3) {
		t.Fatalf("nil refreshedAt modified paths_updated_at: %v", afterNil.PathsUpdatedAt)
	}
	if afterNil.Revision != rev {
		t.Fatalf("revision bumped by ReplaceNodeAccessPaths: %q -> %q", rev, afterNil.Revision)
	}

	// Guards: stale revision, invalid inputs, non-existent landing.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, "999", inReadd, nil); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("stale revision err = %v, want ErrPrecondition", err)
	}
	var pre *domain.PreconditionError
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, "999", inReadd, nil); !errors.As(err, &pre) || pre.Revision != rev {
		t.Fatalf("PreconditionError type/revision = %v (%v)", pre, err)
	}
	zeroTime := time.Time{}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, rev, inReadd, &zeroTime); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("zero refreshedAt err = %v, want ErrInvalid", err)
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
	created, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey), naTestPath(l.LandingNodeKey, "r1")}
		})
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
	b := naTestPath(landing, "r1")
	healthA := domain.NodeAccessPathHealth{State: domain.HealthHealthy, EWMAms: 90, SampleCount: 1, UpdatedAt: now}
	if err := st.SetNodeAccessPathHealth(ctx, landing, a.Tag, healthA); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, &t1); err != nil {
		t.Fatal(err)
	}
	if got := stampCount(); got != 1 {
		t.Fatalf("stamp count after baseline = %d, want 1", got)
	}
	beforePaths, _ := st.ListNodeAccessPaths(ctx, landing)
	beforeHealth, _ := st.GetNodeAccessPathHealth(ctx, landing)

	if _, err := st.writeDB.Exec(`CREATE TRIGGER fail_na_stamp BEFORE UPDATE OF paths_updated_at ON node_access_landings
		BEGIN SELECT RAISE(ABORT, 'na stamp failure'); END`); err != nil {
		t.Fatal(err)
	}
	c := naTestPath(landing, "r2")
	t2 := now.Add(2 * time.Hour)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, c}, &t2); err == nil || !strings.Contains(err.Error(), "na stamp failure") {
		t.Fatalf("expected stamp failure, got %v", err)
	}
	if got := stampCount(); got != 1 {
		t.Fatalf("stamp count after aborted replace = %d, want 1", got)
	}
	afterPaths, _ := st.ListNodeAccessPaths(ctx, landing)
	afterHealth, _ := st.GetNodeAccessPathHealth(ctx, landing)
	afterLanding, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(beforePaths, afterPaths) || !reflect.DeepEqual(beforeHealth, afterHealth) {
		t.Fatalf("paths/health escaped rolled-back replacement")
	}
	if afterLanding.PathsUpdatedAt == nil || !afterLanding.PathsUpdatedAt.Equal(t1) || afterLanding.Revision != created.Revision {
		t.Fatalf("landing timestamp/revision changed after aborted replace: %+v", afterLanding)
	}
	var bActive int
	if err := st.writeDB.QueryRow(`SELECT active FROM node_access_paths WHERE landing_node_key=? AND tag=?`, string(landing), b.Tag).Scan(&bActive); err != nil || bActive != 1 {
		t.Fatalf("b active flag after aborted replace = %d, %v; want 1", bActive, err)
	}

	// refreshedAt=nil skips the paths_updated_at write and succeeds even with trigger installed.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a}, nil); err != nil {
		t.Fatalf("nil refreshedAt replace with failing trigger: %v", err)
	}
	if got := stampCount(); got != 1 {
		t.Fatalf("stamp count after nil refreshedAt = %d, want 1", got)
	}
	// Reset and retry with timestamp succeeds.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, b}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.Exec(`DROP TRIGGER fail_na_stamp`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{a, c}, &t2); err != nil {
		t.Fatalf("retry after dropping trigger: %v", err)
	}
	finalLanding, _ := st.GetNodeAccessLanding(ctx, landing)
	if finalLanding.PathsUpdatedAt == nil || !finalLanding.PathsUpdatedAt.Equal(t2) || stampCount() != 2 {
		t.Fatalf("retry stamp = %v count=%d", finalLanding.PathsUpdatedAt, stampCount())
	}
}

func TestNodeAccessPathHealthSingleAndBatchGuards(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_h")
	created, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing},
		time.Date(2026, 12, 22, 5, 0, 0, 0, time.UTC), func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey), naTestPath(l.LandingNodeKey, "r1")}
		})
	if err != nil {
		t.Fatal(err)
	}
	direct := naTestPath(landing)
	relay1 := naTestPath(landing, "r1")
	inactive := naTestPath(landing, "old")
	// Add then remove an extra path so it is soft inactive with retained health.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, relay1, inactive}, nil); err != nil {
		t.Fatal(err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, inactive.Tag, domain.NodeAccessPathHealth{State: domain.HealthDown, SampleCount: 2, UpdatedAt: time.Now().UTC()}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, relay1}, nil); err != nil {
		t.Fatal(err)
	}

	// Single write guards.
	if err := st.SetNodeAccessPathHealth(ctx, landing, "", domain.NodeAccessPathHealth{}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty tag err = %v", err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, direct.Tag, domain.NodeAccessPathHealth{State: "bogus"}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid state err = %v, want ErrInvalid", err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, inactive.Tag, domain.NodeAccessPathHealth{State: domain.HealthHealthy}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("inactive path health err = %v, want ErrNotFound", err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, "missing_l", direct.Tag, domain.NodeAccessPathHealth{}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing single health err = %v, want ErrNotFound", err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, "p:unknown/nk_h", domain.NodeAccessPathHealth{}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("unknown tag health err = %v, want ErrNotFound", err)
	}

	// Normalization: empty state -> unknown, nil samples stored as '[]', UpdatedAt filled.
	if err := st.SetNodeAccessPathHealth(ctx, landing, direct.Tag, domain.NodeAccessPathHealth{}); err != nil {
		t.Fatal(err)
	}
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil || idx[direct.Tag].State != domain.HealthUnknown || idx[direct.Tag].UpdatedAt.IsZero() {
		t.Fatalf("normalized single health = %+v, %v", idx[direct.Tag], err)
	}
	var rawRecent string
	if err := st.writeDB.QueryRow(`SELECT recent_samples FROM node_access_path_health WHERE landing_node_key=? AND tag=?`, string(landing), direct.Tag).Scan(&rawRecent); err != nil || rawRecent != "[]" {
		t.Fatalf("stored empty recent_samples = %q, %v; want []", rawRecent, err)
	}

	// Batch: valid write for both active tags.
	h1 := domain.NodeAccessPathHealth{State: domain.HealthHealthy, EWMAms: 50, SampleCount: 5, UpdatedAt: time.Now().UTC()}
	h2 := domain.NodeAccessPathHealth{State: domain.HealthDegraded, EWMAms: 80, SampleCount: 5, UpdatedAt: time.Now().UTC()}
	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{direct.Tag: h1, relay1.Tag: h2}); err != nil {
		t.Fatalf("valid batch: %v", err)
	}

	// Batch atomicity: mixed valid + invalid/unknown/inactive tag writes NOTHING.
	updatedH1 := domain.NodeAccessPathHealth{State: domain.HealthDown, EWMAms: 999, SampleCount: 99}
	cases := []struct {
		name string
		m    map[string]domain.NodeAccessPathHealth
		want error
	}{
		{"unknown tag", map[string]domain.NodeAccessPathHealth{direct.Tag: updatedH1, "p:nope/nk_h": h2}, domain.ErrNotFound},
		{"inactive tag", map[string]domain.NodeAccessPathHealth{direct.Tag: updatedH1, inactive.Tag: h2}, domain.ErrNotFound},
		{"invalid state", map[string]domain.NodeAccessPathHealth{direct.Tag: updatedH1, relay1.Tag: {State: "bad"}}, domain.ErrInvalid},
	}
	for _, tc := range cases {
		if err := st.SetNodeAccessPathHealthBatch(ctx, landing, tc.m); !errors.Is(err, tc.want) {
			t.Fatalf("%s: err = %v, want %v", tc.name, err, tc.want)
		}
		gotIdx, err := st.GetNodeAccessPathHealth(ctx, landing)
		if err != nil {
			t.Fatal(err)
		}
		if gotIdx[direct.Tag].EWMAms != 50 || gotIdx[relay1.Tag].EWMAms != 80 {
			t.Fatalf("%s: partial batch write leaked: %+v", tc.name, gotIdx)
		}
	}

	// In-tx caller case: even inside a caller-owned transaction a failed batch guard
	// does not write its valid rows (guard checks run before any upsert).
	_ = st.Tx(ctx, func(tx *Store) error {
		err := tx.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{direct.Tag: updatedH1, "p:nope/nk_h": h2})
		if !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("tx batch err = %v", err)
		}
		txIdx, err := tx.GetNodeAccessPathHealth(ctx, landing)
		if err != nil || txIdx[direct.Tag].EWMAms != 50 {
			t.Fatalf("tx batch partial write visible inside tx: %+v, %v", txIdx, err)
		}
		return errors.New("rollback tx test")
	})

	// Empty map and missing landing rules.
	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, map[string]domain.NodeAccessPathHealth{}); err != nil {
		t.Fatalf("empty map on existing landing err = %v", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, landing, nil); err != nil {
		t.Fatalf("nil map on existing landing err = %v", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, "missing_l", nil); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("empty map on missing landing err = %v, want ErrNotFound", err)
	}
	if err := st.SetNodeAccessPathHealthBatch(ctx, "", map[string]domain.NodeAccessPathHealth{direct.Tag: h1}); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("empty landing batch err = %v, want ErrInvalid", err)
	}
	var healthRowCount int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM node_access_path_health WHERE landing_node_key=?`, string(landing)).Scan(&healthRowCount); err != nil || healthRowCount != 3 {
		// direct, relay1, plus retained health row of inactive path
		t.Fatalf("path health row count = %d, %v; want 3 (2 active + 1 retained inactive)", healthRowCount, err)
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

	mkLanding := func(key domain.NodeKey, relays ...domain.NodeKey) {
		t.Helper()
		_, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: key}, now,
			func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
				paths := []domain.NodeAccessPath{naTestPath(key)}
				for _, r := range relays {
					paths = append(paths, naTestPath(key, r))
				}
				return paths
			})
		if err != nil {
			t.Fatal(err)
		}
	}
	mkLanding("l1", "r1", "r2")
	if err := st.SetNodeAccessPathHealth(ctx, "l1", domain.PathTerminalTag([]domain.NodeKey{"l1"}), domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, EWMAms: 33, SampleCount: 3, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	// Landing with zero paths and landing with only inactive paths are omitted from map.
	if _, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: "empty_l"}); err != nil {
		t.Fatal(err)
	}
	mkLanding("inactive_l", "r9")
	inactiveTag := domain.PathTerminalTag([]domain.NodeKey{"r9", "inactive_l"})
	if _, err := st.ReplaceNodeAccessPaths(ctx, "inactive_l", "1", nil, &now); err != nil {
		t.Fatal(err)
	}
	// Give the inactive path a health row via SQL to verify JOIN p.active=1 filters it out.
	if _, err := st.writeDB.Exec(`INSERT INTO node_access_path_health (landing_node_key, tag, state, updated_at) VALUES ('inactive_l', ?, 'down', ?)`,
		inactiveTag, fmtTime(now)); err != nil {
		t.Fatal(err)
	}

	for _, extra := range []int{0, 5} {
		for i := 0; i < extra; i++ {
			mkLanding(domain.NodeKey("l_extra_" + strings.Repeat("x", i+1)))
		}
		counter := &countingDBTX{inner: st.r}
		st.r = counter
		all, err := st.ListAllNodeAccessPaths(ctx)
		st.r = counter.inner
		if err != nil {
			t.Fatal(err)
		}
		if counter.n != 2 {
			t.Fatalf("ListAllNodeAccessPaths issued %d SQL queries, want fixed 2", counter.n)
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

func TestSetNodeAccessLandingHealthAndDeleteLandingIsolation(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_iso")
	now := time.Date(2026, 12, 22, 7, 0, 0, 0, time.UTC)
	checked := now.Add(-time.Minute)

	// Legacy rows that must never be touched by new APIs.
	insertLegacyChain(t, st.writeDB, "legacy-chain-for-iso", "node", string(landing), 1, "[]", nil, 1)
	var legacyChainID int64
	if err := st.writeDB.QueryRow(`SELECT id FROM chains WHERE name = 'legacy-chain-for-iso'`).Scan(&legacyChainID); err != nil {
		t.Fatal(err)
	}
	legacyIDStr := strconv.FormatInt(legacyChainID, 10)
	if _, err := st.writeDB.Exec(`INSERT INTO target_health (target_kind, target_id, state, latency_ms, checked_at, updated_at)
		VALUES ('chain', ?, 'degraded', 111, ?, ?)`, legacyIDStr, fmtTime(checked), fmtTime(now)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.Exec(`INSERT INTO target_health (target_kind, target_id, state, latency_ms, checked_at, updated_at)
		VALUES ('node', ?, 'healthy', 77, ?, ?)`, string(landing), fmtTime(checked), fmtTime(now)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.Exec(`INSERT INTO chain_candidates (chain_id, slot, hops, path_key, active, created_at, updated_at)
		VALUES (?, 0, '["nk_iso"]', 'legacy-pk', 1, ?, ?)`, legacyChainID, fmtTime(now), fmtTime(now)); err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.Exec(`INSERT INTO chain_candidate_health (chain_id, path_key, state, updated_at)
		VALUES (?, 'legacy-pk', 'healthy', ?)`, legacyChainID, fmtTime(now)); err != nil {
		t.Fatal(err)
	}

	l, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: "nk_cascade"}, now,
		func(c domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{naTestPath(c.LandingNodeKey), naTestPath(c.LandingNodeKey, "r1")}
		}); err != nil {
		t.Fatal(err)
	}
	_ = l

	// Missing landing SetNodeAccessLandingHealth -> ErrNotFound, writes nothing.
	if err := st.SetNodeAccessLandingHealth(ctx, "no_landing", domain.Health{State: domain.HealthHealthy}); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("SetNodeAccessLandingHealth missing err = %v", err)
	}

	h := domain.Health{State: domain.HealthDegraded, LatencyMS: ptrInt64(456), CheckedAt: &checked, FailStreak: 2, Source: "probe"}
	if err := st.SetNodeAccessLandingHealth(ctx, landing, h); err != nil {
		t.Fatalf("SetNodeAccessLandingHealth: %v", err)
	}
	// Direct SQL verification of target_kind='landing' and no accidental 'node' overwrite.
	var gotKindState string
	var gotLat int
	if err := st.writeDB.QueryRow(`SELECT state, latency_ms FROM target_health WHERE target_kind = 'landing' AND target_id = ?`, string(landing)).Scan(&gotKindState, &gotLat); err != nil || gotKindState != "degraded" || gotLat != 456 {
		t.Fatalf("target_health('landing') row = %s/%d, %v", gotKindState, gotLat, err)
	}
	var nodeLat int
	if err := st.writeDB.QueryRow(`SELECT latency_ms FROM target_health WHERE target_kind = 'node' AND target_id = ?`, string(landing)).Scan(&nodeLat); err != nil || nodeLat != 77 {
		t.Fatalf("target_health('node') was modified: lat=%d err=%v", nodeLat, err)
	}
	gotL, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil || gotL.Health.State != domain.HealthDegraded || gotL.Health.LatencyMS == nil || *gotL.Health.LatencyMS != 456 {
		t.Fatalf("GetNodeAccessLanding health = %+v, %v", gotL.Health, err)
	}
	listL, err := st.ListNodeAccessLandings(ctx)
	if err != nil || len(listL) != 2 || listL[0].LandingNodeKey != "nk_cascade" || listL[1].Health.LatencyMS == nil || *listL[1].Health.LatencyMS != 456 {
		// ordered by landing_node_key: 'nk_cascade' < 'nk_iso'
		t.Fatalf("ListNodeAccessLandings health attach/order = %+v, %v", listL, err)
	}

	// Cascade + explicit 'landing' health cleanup on nk_cascade (paths + health).
	hc := domain.NodeAccessPathHealth{State: domain.HealthHealthy, EWMAms: 10, SampleCount: 1, UpdatedAt: now}
	for _, p := range []string{"n:nk_cascade", "p:r1/nk_cascade"} {
		if err := st.SetNodeAccessPathHealth(ctx, "nk_cascade", p, hc); err != nil {
			t.Fatal(err)
		}
	}
	if err := st.DeleteNodeAccessLanding(ctx, "nk_cascade", "1"); err != nil {
		t.Fatalf("DeleteNodeAccessLanding: %v", err)
	}
	for _, tbl := range []string{"node_access_landings", "node_access_paths", "node_access_path_health"} {
		var n int
		if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM ` + tbl + ` WHERE landing_node_key = 'nk_cascade'`).Scan(&n); err != nil || n != 0 {
			t.Fatalf("%s cascade rows left = %d, %v", tbl, n, err)
		}
	}
	// nk_cascade had no 'landing' target_health row; add one on nk_iso and test explicit delete + wrong rev.
	if err := st.SetNodeAccessLandingHealth(ctx, landing, h); err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteNodeAccessLanding(ctx, landing, "99"); !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("DeleteNodeAccessLanding wrong revision err = %v", err)
	}
	if err := st.DeleteNodeAccessLanding(ctx, landing, "1"); err != nil {
		t.Fatalf("DeleteNodeAccessLanding nk_iso: %v", err)
	}
	var landingTHCount int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM target_health WHERE target_kind = 'landing' AND target_id = ?`, string(landing)).Scan(&landingTHCount); err != nil || landingTHCount != 0 {
		t.Fatalf("explicit target_health('landing') delete failed: count=%d err=%v", landingTHCount, err)
	}

	// Legacy rows and health are 100% untouched.
	var legacyChainRows, legacyCandRows, legacyCandHealthRows, legacyChainTH, nodeTH int
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM chains WHERE id = ?`, legacyChainID).Scan(&legacyChainRows); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM chain_candidates WHERE chain_id = ?`, legacyChainID).Scan(&legacyCandRows); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM chain_candidate_health WHERE chain_id = ?`, legacyChainID).Scan(&legacyCandHealthRows); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM target_health WHERE target_kind = 'chain' AND target_id = ?`, legacyIDStr).Scan(&legacyChainTH); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRow(`SELECT COUNT(*) FROM target_health WHERE target_kind = 'node' AND target_id = ?`, string(landing)).Scan(&nodeTH); err != nil {
		t.Fatal(err)
	}
	if legacyChainRows != 1 || legacyCandRows != 1 || legacyCandHealthRows != 1 || legacyChainTH != 1 || nodeTH != 1 {
		t.Fatalf("legacy data touched: chains=%d cands=%d chealth=%d chainTH=%d nodeTH=%d",
			legacyChainRows, legacyCandRows, legacyCandHealthRows, legacyChainTH, nodeTH)
	}
	if err := st.DeleteNodeAccessLanding(ctx, landing, "1"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("delete missing landing err = %v, want ErrNotFound", err)
	}
}

func ptrInt64(v int64) *int64 { return &v }

func sameNodeAccessSamples(a, b []domain.NodeAccessPathSample) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if !a[i].At.Equal(b[i].At) || a[i].LatencyMS != b[i].LatencyMS || a[i].OK != b[i].OK {
			return false
		}
	}
	return true
}
