package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// openV9RawDB builds a fresh database migrated only through version 9 (with
// ensureColumns applied, matching a real database right after the previous
// release's Open) and returns the open raw handle. Callers close it before
// calling Open(dir).
func openV9RawDB(t *testing.T, dir string) (*sql.DB, string) {
	t.Helper()
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	dbPath := filepath.Join(dir, DBFileName)
	db, err := sql.Open("sqlite", sqliteDSN(dbPath, writeParam))
	if err != nil {
		t.Fatal(err)
	}
	db.SetMaxOpenConns(1)
	ctx := context.Background()
	if err := migrate(ctx, db, legacyChainRemovalCutoff); err != nil {
		_ = db.Close()
		t.Fatalf("migrate to 8: %v", err)
	}
	if err := ensureColumns(ctx, db); err != nil {
		_ = db.Close()
		t.Fatalf("ensureColumns: %v", err)
	}
	if err := migrate(ctx, db, 9); err != nil {
		_ = db.Close()
		t.Fatalf("migrate to 9: %v", err)
	}
	var userVersion int
	if err := db.QueryRow(`PRAGMA user_version`).Scan(&userVersion); err != nil || userVersion != 9 {
		_ = db.Close()
		t.Fatalf("user_version = %d, %v; want 9", userVersion, err)
	}
	var maxMig int
	if err := db.QueryRow(`SELECT COALESCE(MAX(version), 0) FROM schema_migrations`).Scan(&maxMig); err != nil || maxMig != 9 {
		_ = db.Close()
		t.Fatalf("max schema_migrations = %d, %v; want 9", maxMig, err)
	}
	return db, dbPath
}

func insertLegacyChain(t *testing.T, db *sql.DB, name string, mode string, landing string, managed int, hops string, pathsUpdatedAt any, rev int64) int64 {
	t.Helper()
	ts := "2026-12-20T00:00:00.000000000Z"
	res, err := db.Exec(`INSERT INTO chains
		(name, enabled, hops, mode, landing_node_key, managed, candidates_updated_at, created_at, updated_at, revision)
		VALUES (?, 1, ?, ?, ?, ?, ?, ?, ?, ?)`,
		name, hops, mode, landing, managed, pathsUpdatedAt, ts, ts, rev)
	if err != nil {
		t.Fatalf("insert legacy chain %s: %v", name, err)
	}
	id, err := res.LastInsertId()
	if err != nil {
		t.Fatal(err)
	}
	return id
}

func insertLegacyCandidate(t *testing.T, db *sql.DB, chainID int64, slot int, pathKey, hops string, active int) {
	t.Helper()
	ts := "2026-12-20T01:00:00.000000000Z"
	if _, err := db.Exec(`INSERT INTO chain_candidates
		(chain_id, slot, hops, path_key, active, created_at, updated_at)
		VALUES (?, ?, ?, ?, ?, ?, ?)`, chainID, slot, hops, pathKey, active, ts, ts); err != nil {
		t.Fatalf("insert legacy candidate %s: %v", pathKey, err)
	}
}

func insertLegacyCandidateHealth(t *testing.T, db *sql.DB, chainID int64, pathKey, state, checkedAt, recentSamples string) {
	t.Helper()
	if _, err := db.Exec(`INSERT INTO chain_candidate_health
		(chain_id, path_key, state, latency_ms, ewma_ms, p95_ms, jitter_ms, success_count, failure_count,
		 consecutive_failures, sample_count, last_error, checked_at, stale, source, cooldown_until, updated_at, recent_samples)
		VALUES (?, ?, ?, 110, 105.5, 120.5, 3.5, 9, 1, 0, 10, '', ?, 0, 'probe', NULL, ?, ?)`,
		chainID, pathKey, state, checkedAt, checkedAt, recentSamples); err != nil {
		t.Fatalf("insert legacy candidate health %s: %v", pathKey, err)
	}
}

func dumpLegacyTable(t *testing.T, db *sql.DB, query string) []string {
	t.Helper()
	rows, err := db.Query(query)
	if err != nil {
		t.Fatalf("dump query: %v", err)
	}
	defer func() { _ = rows.Close() }()
	cols, err := rows.Columns()
	if err != nil {
		t.Fatal(err)
	}
	var out []string
	for rows.Next() {
		vals := make([]any, len(cols))
		ptrs := make([]any, len(cols))
		for i := range vals {
			ptrs[i] = &vals[i]
		}
		if err := rows.Scan(ptrs...); err != nil {
			t.Fatal(err)
		}
		b, err := json.Marshal(vals)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, string(b))
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	return out
}

func readMigrationSummary(t *testing.T, q dbtx, ctx context.Context) (string, nodeAccessMigrationSummary) {
	t.Helper()
	var raw string
	if err := q.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, nodeAccessMigrationMarkerKey).Scan(&raw); err != nil {
		t.Fatalf("read migration marker: %v", err)
	}
	var sum nodeAccessMigrationSummary
	if err := json.Unmarshal([]byte(raw), &sum); err != nil {
		t.Fatalf("unmarshal migration marker %q: %v", raw, err)
	}
	return raw, sum
}

func assertForeignKeyCheckClean(t *testing.T, q dbtx) {
	t.Helper()
	rows, err := q.QueryContext(context.Background(), `PRAGMA foreign_key_check`)
	if err != nil {
		t.Fatalf("foreign_key_check: %v", err)
	}
	defer func() { _ = rows.Close() }()
	if rows.Next() {
		t.Fatalf("foreign_key_check returned a violation row")
	}
}

func TestMigrateNodeAccessFromV9Database(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	db, _ := openV9RawDB(t, dir)
	ctx := context.Background()

	const checkAt = "2026-12-20T03:04:05.123456789Z"
	c1 := insertLegacyChain(t, db, "node-access:nk_l1", "node", "nk_l1", 1, "[]", checkAt, 3)
	c2 := insertLegacyChain(t, db, "node-access:nk_l2", "node", "nk_l2", 1, "[]", nil, 1)
	cFixed := insertLegacyChain(t, db, "fixed-kept", "fixed", "", 1, `["nk_f"]`, nil, 1)

	samples3 := `[{"at":"2026-12-20T02:00:01.000000000Z","latency_ms":100,"ok":true},{"at":"2026-12-20T02:00:02.000000000Z","latency_ms":110,"ok":true},{"at":"2026-12-20T02:00:03.000000000Z","latency_ms":120,"ok":true}]`
	insertLegacyCandidate(t, db, c1, 0, "pk-direct-1", `["nk_l1"]`, 1)
	insertLegacyCandidate(t, db, c1, 1, "pk-relay-1", `["nk_r1","nk_l1"]`, 1)
	insertLegacyCandidate(t, db, c1, 2, "pk-inactive-1", `["nk_old","nk_l1"]`, 0)
	insertLegacyCandidateHealth(t, db, c1, "pk-direct-1", "healthy", checkAt, samples3)
	insertLegacyCandidateHealth(t, db, c1, "pk-relay-1", "degraded", checkAt, samples3)
	insertLegacyCandidateHealth(t, db, c1, "pk-inactive-1", "down", checkAt, samples3)

	insertLegacyCandidate(t, db, c2, 0, "pk-direct-2", `["nk_l2"]`, 1)
	insertLegacyCandidateHealth(t, db, c2, "pk-direct-2", "unknown", checkAt, "[]")

	// fixed-mode chain is not migrated.
	insertLegacyCandidate(t, db, cFixed, 0, "pk-fixed", `["nk_f"]`, 1)

	if _, err := db.Exec(`INSERT INTO target_health
		(target_kind, target_id, state, latency_ms, checked_at, success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at)
		VALUES ('chain', ?, 'healthy', 123, ?, 4, 0, '', 0, 'probe', NULL, ?)`, strconv.FormatInt(c1, 10), checkAt, checkAt); err != nil {
		t.Fatalf("insert chain target health: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO target_health
		(target_kind, target_id, state, latency_ms, checked_at, success_streak, fail_streak, last_error, stale, source, cooldown_until, updated_at)
		VALUES ('node', 'nk_l1', 'degraded', 999, ?, 1, 2, 'slow', 0, 'sweep', NULL, ?)`, checkAt, checkAt); err != nil {
		t.Fatalf("insert node target health: %v", err)
	}

	// Snapshot legacy tables to verify byte-for-byte logical preservation.
	beforeChains := dumpLegacyTable(t, db, `SELECT * FROM chains ORDER BY id`)
	beforeCands := dumpLegacyTable(t, db, `SELECT * FROM chain_candidates ORDER BY id`)
	beforeHealth := dumpLegacyTable(t, db, `SELECT * FROM chain_candidate_health ORDER BY chain_id, path_key`)
	assertForeignKeyCheckClean(t, db)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open v9 database: %v", err)
	}
	defer func() { _ = st.Close() }()

	var userVersion int
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&userVersion); err != nil || userVersion != schemaVersion(t) || schemaVersion(t) != 10 {
		t.Fatalf("user_version = %d (%v), schemaVersion = %d, want 10", userVersion, err, schemaVersion(t))
	}
	var mig10 int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM schema_migrations WHERE version = 10`).Scan(&mig10); err != nil || mig10 != 1 {
		t.Fatalf("schema_migrations version 10 count = %d, %v", mig10, err)
	}

	landings, err := st.ListNodeAccessLandings(ctx)
	if err != nil || len(landings) != 2 {
		t.Fatalf("ListNodeAccessLandings = %+v, %v; want 2", landings, err)
	}
	if landings[0].LandingNodeKey != "nk_l1" || landings[1].LandingNodeKey != "nk_l2" {
		t.Fatalf("landings order = %q, %q; want nk_l1, nk_l2", landings[0].LandingNodeKey, landings[1].LandingNodeKey)
	}
	l1 := landings[0]
	if l1.Revision != "3" || l1.PathsUpdatedAt == nil || !l1.PathsUpdatedAt.Equal(parseTime(checkAt)) {
		t.Fatalf("l1 revision/paths_updated_at = %q/%v, want 3/%s", l1.Revision, l1.PathsUpdatedAt, checkAt)
	}
	if l1.Health.State != domain.HealthHealthy || l1.Health.LatencyMS == nil || *l1.Health.LatencyMS != 123 ||
		l1.Health.CheckedAt == nil || !l1.Health.CheckedAt.Equal(parseTime(checkAt)) {
		t.Fatalf("l1 aggregate health = %+v, want healthy lat 123 checked %s", l1.Health, checkAt)
	}
	if len(l1.Paths) != 0 {
		t.Fatalf("ListNodeAccessLandings should not attach paths: %+v", l1.Paths)
	}

	// Legacy 'chain' and 'node' health rows are preserved; 'landing' checked_at matches.
	var chainHealthChecked, landingHealthChecked string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT checked_at FROM target_health WHERE target_kind = 'chain' AND target_id = ?`,
		strconv.FormatInt(c1, 10)).Scan(&chainHealthChecked); err != nil || chainHealthChecked != checkAt {
		t.Fatalf("legacy chain target_health checked_at = %q, %v", chainHealthChecked, err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT checked_at FROM target_health WHERE target_kind = 'landing' AND target_id = 'nk_l1'`).Scan(&landingHealthChecked); err != nil || landingHealthChecked != chainHealthChecked {
		t.Fatalf("landing target_health checked_at = %q, %v; want %q", landingHealthChecked, err, chainHealthChecked)
	}
	var nodeState string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT state FROM target_health WHERE target_kind = 'node' AND target_id = 'nk_l1'`).Scan(&nodeState); err != nil || nodeState != "degraded" {
		t.Fatalf("node target_health state = %q, %v; want degraded", nodeState, err)
	}
	var l2LandingHealthCount int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM target_health WHERE target_kind = 'landing' AND target_id = 'nk_l2'`).Scan(&l2LandingHealthCount); err != nil || l2LandingHealthCount != 0 {
		// l2 has no target_health('chain') row so none seeded; migration does not fabricate aggregate rows.
		t.Fatalf("l2 landing aggregate rows = %d, %v", l2LandingHealthCount, err)
	}

	paths1, err := st.ListNodeAccessPaths(ctx, "nk_l1")
	if err != nil || len(paths1) != 2 {
		t.Fatalf("ListNodeAccessPaths(nk_l1) = %+v, %v; want 2 active", paths1, err)
	}
	wantTags := []string{"n:nk_l1", "p:nk_r1/nk_l1"}
	for i, p := range paths1 {
		if p.Tag != wantTags[i] || !p.Active || p.LandingNodeKey != "nk_l1" || domain.PathTerminalTag(p.Hops) != p.Tag {
			t.Fatalf("path[%d] = %+v, want tag %s", i, p, wantTags[i])
		}
	}
	if paths1[0].RelayNodeKey != "" || paths1[1].RelayNodeKey != "nk_r1" {
		t.Fatalf("relay_node_key mapping = %q / %q", paths1[0].RelayNodeKey, paths1[1].RelayNodeKey)
	}
	if len(paths1[0].Health.RecentSamples) != 3 || paths1[0].Health.P95ms != 120.5 || paths1[1].Health.State != domain.HealthDegraded {
		t.Fatalf("migrated health/recent_samples mismatch: %+v / %+v", paths1[0].Health, paths1[1].Health)
	}

	// active=0 rows exist in SQL and their health is copied, but invisible to readers.
	var inactiveRowCount, totalNewPathRows, totalNewHealthRows int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE landing_node_key = 'nk_l1' AND tag = 'p:nk_old/nk_l1' AND active = 0`).Scan(&inactiveRowCount); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths`).Scan(&totalNewPathRows); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_path_health`).Scan(&totalNewHealthRows); err != nil {
		t.Fatal(err)
	}
	if inactiveRowCount != 1 || totalNewPathRows != 4 || totalNewHealthRows != 4 {
		t.Fatalf("SQL row counts inactive=%d paths=%d health=%d, want 1/4/4", inactiveRowCount, totalNewPathRows, totalNewHealthRows)
	}

	idx1, err := st.GetNodeAccessPathHealth(ctx, "nk_l1")
	if err != nil {
		t.Fatal(err)
	}
	if len(idx1) != 2 || idx1["n:nk_l1"].State != domain.HealthHealthy {
		t.Fatalf("GetNodeAccessPathHealth keys = %v", idx1)
	}
	allPaths, err := st.ListAllNodeAccessPaths(ctx)
	if err != nil || len(allPaths) != 2 || len(allPaths["nk_l1"]) != 2 || len(allPaths["nk_l2"]) != 1 {
		t.Fatalf("ListAllNodeAccessPaths = %+v, %v", allPaths, err)
	}

	// Legacy tables completely unchanged.
	if got := dumpLegacyTable(t, st.writeDB, `SELECT * FROM chains ORDER BY id`); !reflect.DeepEqual(got, beforeChains) {
		t.Fatalf("chains changed:\n got=%v\nwant=%v", got, beforeChains)
	}
	if got := dumpLegacyTable(t, st.writeDB, `SELECT * FROM chain_candidates ORDER BY id`); !reflect.DeepEqual(got, beforeCands) {
		t.Fatalf("chain_candidates changed:\n got=%v\nwant=%v", got, beforeCands)
	}
	if got := dumpLegacyTable(t, st.writeDB, `SELECT * FROM chain_candidate_health ORDER BY chain_id, path_key`); !reflect.DeepEqual(got, beforeHealth) {
		t.Fatalf("chain_candidate_health changed:\n got=%v\nwant=%v", got, beforeHealth)
	}
	assertForeignKeyCheckClean(t, st.writeDB)

	_, sum := readMigrationSummary(t, st.writeDB, ctx)
	wantSum := nodeAccessMigrationSummary{Landings: 2, Paths: 4, PathHealth: 4, SkippedOrphanPaths: 1}
	if sum != wantSum {
		t.Fatalf("migration summary = %+v, want %+v", sum, wantSum)
	}

	// Reopen is a no-op (marker unchanged).
	markerBefore, _ := readMigrationSummary(t, st.writeDB, ctx)
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("second Open: %v", err)
	}
	defer func() { _ = st2.Close() }()
	markerAfter, _ := readMigrationSummary(t, st2.writeDB, ctx)
	if markerAfter != markerBefore {
		t.Fatalf("marker changed on reopen: %q -> %q", markerBefore, markerAfter)
	}
}

func TestMigrateNodeAccessRestartDoesNotResurrect(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	db, _ := openV9RawDB(t, dir)
	ctx := context.Background()

	c1 := insertLegacyChain(t, db, "node-access:nk_l1", "node", "nk_l1", 1, "[]", nil, 1)
	c2 := insertLegacyChain(t, db, "node-access:nk_l2", "node", "nk_l2", 1, "[]", nil, 1)
	insertLegacyCandidate(t, db, c1, 0, "pk1-a", `["nk_l1"]`, 1)
	insertLegacyCandidate(t, db, c1, 1, "pk1-b", `["r1","nk_l1"]`, 1)
	insertLegacyCandidate(t, db, c2, 0, "pk2-a", `["nk_l2"]`, 1)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	if err := st.DeleteNodeAccessLanding(ctx, "nk_l1", "1"); err != nil {
		t.Fatalf("DeleteNodeAccessLanding: %v", err)
	}
	now := time.Date(2026, 12, 21, 0, 0, 0, 0, time.UTC)
	newTag := domain.PathTerminalTag([]domain.NodeKey{"r9", "nk_l2"})
	changed, err := st.ReplaceNodeAccessPaths(ctx, "nk_l2", "1", []domain.NodeAccessPath{
		{RelayNodeKey: "r9", Hops: []domain.NodeKey{"r9", "nk_l2"}, Tag: newTag, Active: true},
	}, &now)
	if err != nil || !changed {
		t.Fatalf("ReplaceNodeAccessPaths changed=%v err=%v", changed, err)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}

	// Reopen twice: legacy chains/chain_candidates rows are still present in old
	// tables, but marker prevents any resurrection.
	for i := 0; i < 2; i++ {
		reopened, err := Open(dir)
		if err != nil {
			t.Fatalf("reopen %d: %v", i, err)
		}
		landings, err := reopened.ListNodeAccessLandings(ctx)
		if err != nil || len(landings) != 1 || landings[0].LandingNodeKey != "nk_l2" {
			t.Fatalf("reopen %d landings = %+v, %v; want only nk_l2", i, landings, err)
		}
		if _, err := reopened.GetNodeAccessLanding(ctx, "nk_l1"); !errors.Is(err, domain.ErrNotFound) {
			t.Fatalf("deleted landing nk_l1 resurrected: %v", err)
		}
		paths2, err := reopened.ListNodeAccessPaths(ctx, "nk_l2")
		if err != nil || len(paths2) != 1 || paths2[0].Tag != newTag {
			t.Fatalf("nk_l2 active paths after reopen = %+v, %v; want only %s", paths2, err, newTag)
		}
		var legacyChains, legacyCands int
		if err := reopened.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chains`).Scan(&legacyChains); err != nil {
			t.Fatal(err)
		}
		if err := reopened.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates`).Scan(&legacyCands); err != nil {
			t.Fatal(err)
		}
		if legacyChains != 2 || legacyCands != 3 {
			t.Fatalf("legacy rows were modified: chains=%d cands=%d", legacyChains, legacyCands)
		}
		if err := reopened.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

func TestMigrateNodeAccessSkipsInvalidAndOrphans(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	db, _ := openV9RawDB(t, dir)
	ctx := context.Background()
	now := "2026-12-20T00:00:00.000000000Z"

	// Duplicate landing rows. idx_chains_managed_landing is recreated by
	// ensureIndexes on every Open, so the loser row uses managed=0 (partial
	// unique index only covers managed=1); both have mode='node' and are read by
	// the migration's mode='node' filter to exercise winner selection.
	dupWin := insertLegacyChain(t, db, "dup-1", "node", "nk_dup", 1, "[]", nil, 1)
	dupLose := insertLegacyChain(t, db, "dup-2", "node", "nk_dup", 0, "[]", nil, 1)
	if dupWin >= dupLose {
		t.Fatalf("expected dupWin id < dupLose id: %d vs %d", dupWin, dupLose)
	}

	insertLegacyCandidate(t, db, dupWin, 0, "pk-dup-direct", `["nk_dup"]`, 1)
	insertLegacyCandidateHealth(t, db, dupWin, "pk-dup-direct", "healthy", now, "[]")

	// Invalid hops variants on the winner chain (distinct slots to satisfy UNIQUE(chain_id, slot)).
	insertLegacyCandidate(t, db, dupWin, 1, "pk-bad-json", `not-json`, 1)
	insertLegacyCandidateHealth(t, db, dupWin, "pk-bad-json", "healthy", now, "[]")
	insertLegacyCandidate(t, db, dupWin, 2, "pk-3hop", `["r1","r2","nk_dup"]`, 1)
	insertLegacyCandidate(t, db, dupWin, 3, "pk-wrong-last", `["r1","other_landing"]`, 1)
	insertLegacyCandidate(t, db, dupWin, 4, "pk-hop-slash", `["r/1","nk_dup"]`, 1)

	// Same content tag under two different legacy path_keys -> deduplicated to 1.
	insertLegacyCandidate(t, db, dupWin, 5, "pk-dup-a", `["r1","nk_dup"]`, 1)
	insertLegacyCandidate(t, db, dupWin, 6, "pk-dup-b", `["r1","nk_dup"]`, 1)
	insertLegacyCandidateHealth(t, db, dupWin, "pk-dup-b", "healthy", now, "[]")

	// Loser duplicate chain: candidate & health not migrated.
	insertLegacyCandidate(t, db, dupLose, 0, "pk-loser-cand", `["r2","nk_dup"]`, 1)
	insertLegacyCandidateHealth(t, db, dupLose, "pk-loser-cand", "healthy", now, "[]")

	// Clean landing: samples truncation and invalid recent_samples fallback.
	clean := insertLegacyChain(t, db, "clean", "node", "nk_clean", 1, "[]", nil, 1)
	insertLegacyCandidate(t, db, clean, 0, "pk-clean-direct", `["nk_clean"]`, 1)
	insertLegacyCandidateHealth(t, db, clean, "pk-clean-direct", "healthy", now, "[]")
	insertLegacyCandidate(t, db, clean, 1, "pk-clean-trim", `["r9","nk_clean"]`, 1)
	var b strings.Builder
	b.WriteByte('[')
	for i := 0; i < 25; i++ {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(`{"at":"2026-12-20T02:00:00.000000000Z","latency_ms":`)
		b.WriteString(strconv.Itoa(100 + i))
		b.WriteString(`,"ok":true}`)
	}
	b.WriteByte(']')
	insertLegacyCandidateHealth(t, db, clean, "pk-clean-trim", "healthy", now, b.String())
	insertLegacyCandidate(t, db, clean, 2, "pk-clean-badsamples", `["r8","nk_clean"]`, 1)
	insertLegacyCandidateHealth(t, db, clean, "pk-clean-badsamples", "healthy", now, "not-json")

	// Orphan health: candidate row absent (FK allows since FK is on chains only).
	insertLegacyCandidateHealth(t, db, clean, "pk-gone-health", "healthy", now, "[]")

	// Candidate on non-node chain (exists in chains, but not a migrated winner).
	// Note: true dangling chain_id FK orphans cannot survive Open because the
	// pre-existing migrateSourcesKindSchema (which runs before our migration)
	// enforces a global PRAGMA foreign_key_check. Non-winner-chain candidates
	// exercise the exact same "not in winnerByID" skip branch.
	fixedID := insertLegacyChain(t, db, "fixed-chain", "fixed", "", 1, `["nk_f"]`, nil, 1)
	insertLegacyCandidate(t, db, fixedID, 0, "pk-fixed-cand", `["nk_f"]`, 1)
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open with dirty legacy rows must succeed: %v", err)
	}
	defer func() { _ = st.Close() }()

	_, sum := readMigrationSummary(t, st.writeDB, ctx)
	// Landings: nk_dup winner + nk_clean = 2 (nk_fixed mode=fixed ignored).
	// Paths: nk_dup {n:nk_dup, p:r1/nk_dup} = 2; nk_clean {n:nk_clean, p:r9/nk_clean, p:r8/nk_clean} = 3 -> 5.
	// SkippedPathsInvalid: bad-json, 3hop, wrong-last, slash = 4.
	// SkippedPathsDup: pk-dup-b = 1.
	// SkippedLandingRows: dup-2 = 1.
	// SkippedOrphanPaths: loser cand, fixed-chain cand = 2.
	// Health migrated: nk_dup direct (1) + nk_clean 3 = 4.
	// SkippedOrphanHealth: bad-json health, pk-dup-b health, loser health,
	//   pk-gone-health = 4.
	want := nodeAccessMigrationSummary{
		Landings: 2, Paths: 5, PathHealth: 4,
		SkippedLandingRows: 1, SkippedPathsInvalid: 4, SkippedPathsDup: 1,
		SkippedOrphanPaths: 2, SkippedOrphanHealth: 4,
	}
	if sum != want {
		t.Fatalf("summary = %+v\nwant    = %+v", sum, want)
	}

	// Invalid samples sanitized; >20 samples trimmed to 20.
	var trimRecent string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT recent_samples FROM node_access_path_health WHERE landing_node_key='nk_clean' AND tag='p:r9/nk_clean'`).Scan(&trimRecent); err != nil {
		t.Fatal(err)
	}
	var trimList []domain.NodeAccessPathSample
	if err := json.Unmarshal([]byte(trimRecent), &trimList); err != nil || len(trimList) != domain.NodeAccessPathSampleWindow || trimList[0].LatencyMS != 105 {
		t.Fatalf("trimmed recent_samples len=%d first=%+v err=%v", len(trimList), trimList, err)
	}
	var badRecent string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT recent_samples FROM node_access_path_health WHERE landing_node_key='nk_clean' AND tag='p:r8/nk_clean'`).Scan(&badRecent); err != nil || badRecent != "[]" {
		t.Fatalf("sanitized bad recent_samples = %q, %v; want []", badRecent, err)
	}
	badIdx, err := st.GetNodeAccessPathHealth(ctx, "nk_clean")
	if err != nil || len(badIdx) != 3 || len(badIdx["p:r8/nk_clean"].RecentSamples) != 0 {
		t.Fatalf("GetNodeAccessPathHealth(nk_clean) = %+v, %v", badIdx, err)
	}

	// Legacy orphan/unmigrated rows are left untouched in the old tables.
	var orphanHealthKept, loserCandKept int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidate_health WHERE path_key = 'pk-gone-health'`).Scan(&orphanHealthKept); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates WHERE path_key = 'pk-loser-cand'`).Scan(&loserCandKept); err != nil {
		t.Fatal(err)
	}
	if orphanHealthKept != 1 || loserCandKept != 1 {
		t.Fatalf("legacy orphan rows removed: health=%d loserCand=%d", orphanHealthKept, loserCandKept)
	}
	assertForeignKeyCheckClean(t, st.writeDB)
}

func TestNodeAccessSettingsDualKeyCompatibility(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()

	// Persist via UpdateSettings -> disk must contain ONLY the new keys.
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.NodeAccessToleranceMS = 75
		s.NodeAccessProbeIntervalS = 600
		return s.Validate()
	})
	if err != nil {
		t.Fatal(err)
	}
	rawNew := readControlRaw(t, ctx, st)
	var newMap map[string]any
	if err := json.Unmarshal([]byte(rawNew), &newMap); err != nil {
		t.Fatal(err)
	}
	if v, ok := newMap["node_access_tolerance_ms"].(float64); !ok || int(v) != 75 {
		t.Fatalf("disk node_access_tolerance_ms = %v", newMap["node_access_tolerance_ms"])
	}
	if v, ok := newMap["node_access_probe_interval_s"].(float64); !ok || int(v) != 600 {
		t.Fatalf("disk node_access_probe_interval_s = %v", newMap["node_access_probe_interval_s"])
	}
	if _, ok := newMap["auto_chain_tolerance_ms"]; ok {
		t.Fatal("disk contains legacy auto_chain_tolerance_ms after update")
	}
	if _, ok := newMap["auto_chain_probe_interval_s"]; ok {
		t.Fatal("disk contains legacy auto_chain_probe_interval_s after update")
	}

	for _, vals := range []struct{ tol, interval int }{{0, 0}, {75, 600}} {
		// Compute reference revision from pure new-key JSON of the same values.
		m := cloneSettingsMap(t, rawNew)
		delete(m, "node_access_tolerance_ms")
		delete(m, "node_access_probe_interval_s")
		m["node_access_tolerance_ms"] = vals.tol
		m["node_access_probe_interval_s"] = vals.interval
		newOnlyRaw := marshalMap(t, m)
		writeControlRaw(t, ctx, st, newOnlyRaw)
		stNew, err := st.GetSettings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if stNew.NodeAccessToleranceMS != vals.tol || stNew.NodeAccessProbeIntervalS != vals.interval {
			t.Fatalf("new-key read = (%d, %d), want (%d, %d)", stNew.NodeAccessToleranceMS, stNew.NodeAccessProbeIntervalS, vals.tol, vals.interval)
		}

		// Legacy-only JSON of the same values -> identical values AND identical revision.
		lm := cloneSettingsMap(t, rawNew)
		delete(lm, "node_access_tolerance_ms")
		delete(lm, "node_access_probe_interval_s")
		lm["auto_chain_tolerance_ms"] = vals.tol
		lm["auto_chain_probe_interval_s"] = vals.interval
		legacyOnlyRaw := marshalMap(t, lm)
		writeControlRaw(t, ctx, st, legacyOnlyRaw)
		stLegacy, err := st.GetSettings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if stLegacy.NodeAccessToleranceMS != vals.tol || stLegacy.NodeAccessProbeIntervalS != vals.interval {
			t.Fatalf("legacy-key read = (%d, %d), want (%d, %d) (0 must not fall back to default)",
				stLegacy.NodeAccessToleranceMS, stLegacy.NodeAccessProbeIntervalS, vals.tol, vals.interval)
		}
		if stLegacy.Revision != stNew.Revision {
			t.Fatalf("revision differs between legacy/new keys: %q vs %q", stLegacy.Revision, stNew.Revision)
		}
		// Read does NOT force a disk rewrite.
		if onDisk := readControlRaw(t, ctx, st); onDisk != legacyOnlyRaw {
			t.Fatalf("read rewrote legacy JSON on disk")
		}

		// Both keys present: new key wins, including when new value is 0 and legacy non-zero.
		both := cloneSettingsMap(t, legacyOnlyRaw)
		both["node_access_tolerance_ms"] = 0
		both["node_access_probe_interval_s"] = 0
		writeControlRaw(t, ctx, st, marshalMap(t, both))
		stBoth, err := st.GetSettings(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if stBoth.NodeAccessToleranceMS != 0 || stBoth.NodeAccessProbeIntervalS != 0 {
			t.Fatalf("new key did not win over legacy key: (%d, %d)", stBoth.NodeAccessToleranceMS, stBoth.NodeAccessProbeIntervalS)
		}
	}

	// UpdateSettings writes only new keys and drops legacy keys from disk.
	writeControlRaw(t, ctx, st, `{"auto_chain_tolerance_ms":75,"auto_chain_probe_interval_s":600}`)
	got, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	saved, err := st.UpdateSettings(ctx, got.Revision, func(s *domain.Settings) error {
		s.ProbeTimeoutMS = 4321
		return s.Validate()
	})
	if err != nil || saved.NodeAccessToleranceMS != 75 || saved.NodeAccessProbeIntervalS != 600 {
		t.Fatalf("UpdateSettings after legacy read = %+v, %v", saved, err)
	}
	afterRaw := readControlRaw(t, ctx, st)
	if strings.Contains(afterRaw, "auto_chain_") {
		t.Fatalf("disk still contains auto_chain_ keys after update: %s", afterRaw)
	}
	var afterMap map[string]any
	if err := json.Unmarshal([]byte(afterRaw), &afterMap); err != nil {
		t.Fatal(err)
	}
	if afterMap["node_access_tolerance_ms"] != float64(75) || afterMap["node_access_probe_interval_s"] != float64(600) || afterMap["probe_timeout_ms"] != float64(4321) {
		t.Fatalf("persisted new-key values wrong: %v", afterMap)
	}
	_ = updated
}

func TestMigrateNodeAccessFreshDBAndNoLegacyTables(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "fresh")
	st, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	m1, sum1 := readMigrationSummary(t, st.writeDB, ctx)
	if sum1 != (nodeAccessMigrationSummary{}) {
		t.Fatalf("fresh DB summary = %+v, want zero counts", sum1)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st2.Close() }()
	m2, _ := readMigrationSummary(t, st2.writeDB, ctx)
	if m1 != m2 {
		t.Fatalf("marker changed across reopen: %q -> %q", m1, m2)
	}

	// sqlite_master fallback: no chains table -> stamps marker and returns nil.
	rawDB, err := sql.Open("sqlite", sqliteDSN(filepath.Join(t.TempDir(), "bare.db"), writeParam))
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = rawDB.Close() }()
	if _, err := rawDB.Exec(`CREATE TABLE settings (key TEXT PRIMARY KEY, value TEXT NOT NULL, updated_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if err := migrateNodeAccessTables(ctx, rawDB); err != nil {
		t.Fatalf("migrateNodeAccessTables without chains table: %v", err)
	}
	var markerCount int
	if err := rawDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM settings WHERE key = ?`, nodeAccessMigrationMarkerKey).Scan(&markerCount); err != nil || markerCount != 1 {
		t.Fatalf("marker count = %d, %v; want 1", markerCount, err)
	}
}

func readControlRaw(t *testing.T, ctx context.Context, st *Store) string {
	t.Helper()
	var raw string
	if err := st.writeDB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	return raw
}

func writeControlRaw(t *testing.T, ctx context.Context, st *Store, raw string) {
	t.Helper()
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, raw, settingsKey); err != nil {
		t.Fatal(err)
	}
}

func cloneSettingsMap(t *testing.T, raw string) map[string]any {
	t.Helper()
	var m map[string]any
	if err := json.Unmarshal([]byte(raw), &m); err != nil {
		t.Fatal(err)
	}
	return m
}

func marshalMap(t *testing.T, m map[string]any) string {
	t.Helper()
	b, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
