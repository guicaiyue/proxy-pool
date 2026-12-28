package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func storeNodeCandidate(chainID int64, slot int, landing domain.NodeKey, hops ...domain.NodeKey) domain.ChainCandidate {
	if len(hops) == 0 {
		hops = []domain.NodeKey{landing}
	}
	return domain.ChainCandidate{
		ChainID: chainID, Slot: slot, Hops: hops,
		PathKey: domain.NodeChainPathKey(chainID, landing, hops), Active: true,
	}
}

func TestManagedChainCandidatesAndHealth(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_b")

	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_b", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: landing,
		Managed: true,
	})
	if err != nil {
		t.Fatalf("CreateChain node: %v", err)
	}
	if chain.Mode != domain.ChainModeNode || chain.LandingNodeKey != landing || !chain.Managed ||
		chain.MinHops != 1 || chain.MaxHops != 2 || chain.CandidateLimit != 8 {
		t.Fatalf("node chain defaults = %+v", chain)
	}
	if len(chain.Hops) != 0 {
		t.Fatalf("new chain hops = %v, want empty", chain.Hops)
	}

	candA := storeNodeCandidate(chain.ID, 0, landing, landing)
	candB := storeNodeCandidate(chain.ID, 1, landing, "nk_a", landing)
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{candA, candB}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates: %v", err)
	}
	list, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatalf("ListChainCandidates: %v", err)
	}
	if len(list) != 2 || list[0].PathKey != candA.PathKey || list[1].PathKey != candB.PathKey {
		t.Fatalf("candidate list = %+v", list)
	}
	if list[0].Health.State != domain.HealthUnknown || !list[0].Active || list[0].ID == 0 {
		t.Fatalf("new candidate = %+v", list[0])
	}
	originalAID := list[0].ID

	checked := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	updatedAt := checked.Add(time.Second)
	lat := int64(123)
	healthA := domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 120.5, P95ms: 150.5,
		JitterMS: 12.5, SuccessCount: 8, FailureCount: 1, ConsecutiveFailures: 0,
		SampleCount: 9, LastError: "", CheckedAt: &checked, Stale: false,
		Source: "probe", UpdatedAt: updatedAt,
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, candA.PathKey, healthA); err != nil {
		t.Fatalf("SetChainCandidateHealth: %v", err)
	}
	healthB := domain.ChainCandidateHealth{
		State: domain.HealthDegraded, EWMAms: 250, P95ms: 300, SuccessCount: 1, FailureCount: 2,
		ConsecutiveFailures: 2, SampleCount: 3, LastError: "timeout", Source: "probe", UpdatedAt: updatedAt,
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, candB.PathKey, healthB); err != nil {
		t.Fatalf("SetChainCandidateHealth pb: %v", err)
	}
	idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth: %v", err)
	}
	if got := idx[candA.PathKey]; !reflect.DeepEqual(got, healthA) {
		t.Fatalf("health pa = %+v, want %+v", got, healthA)
	}
	if got := idx[candB.PathKey]; !reflect.DeepEqual(got, healthB) {
		t.Fatalf("health pb = %+v, want %+v", got, healthB)
	}

	// Replace: pa stays (slot moves), pb is removed, pc is new. Health for pa
	// must survive; pb's health is retained for a later re-add but is not
	// returned while pb is inactive.
	candA2 := storeNodeCandidate(chain.ID, 2, landing, landing)
	candC := storeNodeCandidate(chain.ID, 0, landing, "nk_c", landing)
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{candC, candA2}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates second: %v", err)
	}
	list, err = st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatalf("ListChainCandidates second: %v", err)
	}
	if len(list) != 2 || list[0].PathKey != candC.PathKey || list[1].PathKey != candA.PathKey || list[1].Slot != 2 {
		t.Fatalf("candidate list after replace = %+v", list)
	}
	if list[1].ID != originalAID {
		t.Fatalf("candidate ID changed on replace: %d -> %d", originalAID, list[1].ID)
	}
	if !reflect.DeepEqual(list[1].Health, healthA) {
		t.Fatalf("health not preserved for pa: %+v", list[1].Health)
	}
	idx, err = st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth second: %v", err)
	}
	if _, ok := idx[candB.PathKey]; ok {
		t.Fatalf("removed candidate pb still returned")
	}
	if _, ok := idx[candC.PathKey]; ok {
		t.Fatalf("unmeasured candidate pc returned health")
	}

	// Re-adding pb preserves its old health snapshot.
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{candA2, candB}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates re-add: %v", err)
	}
	idx, err = st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth re-add: %v", err)
	}
	if got := idx[candB.PathKey]; !reflect.DeepEqual(got, healthB) {
		t.Fatalf("re-added health pb = %+v, want %+v", got, healthB)
	}

	// Invalid candidate sets.
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{
		storeNodeCandidate(chain.ID, 0, landing, landing),
		storeNodeCandidate(chain.ID, 0, landing, "nk_a", landing),
	}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("duplicate slot err = %v", err)
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{{
		ChainID: chain.ID, Slot: 0, Hops: []domain.NodeKey{landing}, PathKey: "", Active: true,
	}}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("missing path key err = %v", err)
	}
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{
		storeNodeCandidate(chain.ID, 0, landing, "nk_a", "nk_a", landing),
	}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid hops err = %v", err)
	}
	if err := st.ReplaceChainCandidates(ctx, 9999, []domain.ChainCandidate{}, nil); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing chain replace err = %v", err)
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, "missing", healthA); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing candidate health err = %v", err)
	}
	if _, err := st.GetChainCandidateHealth(ctx, 9999); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing chain health err = %v", err)
	}

	// Deleting the chain cascades candidates and candidate health.
	if err := st.DeleteChain(ctx, chain.ID, chain.Revision); err != nil {
		t.Fatalf("DeleteChain: %v", err)
	}
	var candidates, healthCount int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidates WHERE chain_id = ?`, chain.ID).Scan(&candidates); err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM chain_candidate_health WHERE chain_id = ?`, chain.ID).Scan(&healthCount); err != nil {
		t.Fatal(err)
	}
	if candidates != 0 || healthCount != 0 {
		t.Fatalf("cascade left candidates=%d health=%d", candidates, healthCount)
	}
	if _, err := st.ListChainCandidates(ctx, chain.ID); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("list deleted chain err = %v", err)
	}
}

func TestOldDatabaseMigrationRemovesManualChain(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqliteDSN(filepath.Join(dir, DBFileName), writeParam))
	if err != nil {
		t.Fatal(err)
	}
	body, err := migrationFS.ReadFile("migrations/0001_init.sql")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := db.Exec(string(body)); err != nil {
		t.Fatalf("apply old 0001: %v", err)
	}
	if _, err := db.Exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	now := "2026-12-18T00:00:00.000000000Z"
	for _, m := range []struct {
		version int
		name    string
	}{{1, "0001_init.sql"}, {2, "0002_dns_geo.sql"}} {
		if _, err := db.Exec(`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`, m.version, m.name, now); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := db.Exec(`INSERT INTO chains (name, enabled, hops, created_at, updated_at, revision) VALUES ('old', 1, '["nk_old"]', ?, ?, 1)`, now, now); err != nil {
		t.Fatal(err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open old database: %v", err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()
	if _, err := st.GetChain(ctx, 1); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("legacy manual chain not removed: %v", err)
	}
	var version int
	if err := st.writeDB.QueryRowContext(ctx, `PRAGMA user_version`).Scan(&version); err != nil || version != schemaVersion(t) {
		t.Fatalf("user_version = %d, %v", version, err)
	}
	var tables int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM sqlite_master WHERE type='table' AND name IN ('chain_candidates','chain_candidate_health','node_quality_state')`).Scan(&tables); err != nil || tables != 3 {
		t.Fatalf("chain tables = %d, %v", tables, err)
	}
	// A managed chain can still be created and given candidates after upgrade.
	managed, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_old", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_old", Managed: true,
	})
	if err != nil {
		t.Fatalf("create managed chain on upgraded DB: %v", err)
	}
	if err := st.ReplaceChainCandidates(ctx, managed.ID, []domain.ChainCandidate{
		storeNodeCandidate(managed.ID, 0, "nk_old", "nk_old"),
	}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates on upgraded DB: %v", err)
	}
}

func TestSettingsAutoChainTolerancePersistence(t *testing.T) {
	st, dir := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cur.AutoChainToleranceMS != 50 {
		t.Fatalf("default auto_chain_tolerance_ms = %d", cur.AutoChainToleranceMS)
	}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.AutoChainToleranceMS = 123
		return s.Validate()
	})
	if err != nil {
		t.Fatalf("update tolerance: %v", err)
	}
	if updated.AutoChainToleranceMS != 123 {
		t.Fatalf("updated tolerance = %d", updated.AutoChainToleranceMS)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()
	got, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.AutoChainToleranceMS != 123 {
		t.Fatalf("persisted tolerance = %d", got.AutoChainToleranceMS)
	}

	// Simulate an old settings document without the new field; decode must
	// fill the documented default.
	var raw string
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatal(err)
	}
	delete(doc, "auto_chain_tolerance_ms")
	oldRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(oldRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	legacy, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatalf("read legacy settings: %v", err)
	}
	if legacy.AutoChainToleranceMS != 50 {
		t.Fatalf("legacy settings tolerance = %d, want 50", legacy.AutoChainToleranceMS)
	}
}

func sameCandidateSamples(a, b []domain.ChainCandidateSample) bool {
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

func TestChainCandidateRecentSamplesPersistenceAndTruncation(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	chain, err := st.CreateChain(ctx, domain.Chain{
		Name: "node-access:nk_b", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_b", Managed: true,
	})
	if err != nil {
		t.Fatalf("CreateChain: %v", err)
	}
	cand := storeNodeCandidate(chain.ID, 0, "nk_b", "nk_b")
	if err := st.ReplaceChainCandidates(ctx, chain.ID, []domain.ChainCandidate{cand}, nil); err != nil {
		t.Fatalf("ReplaceChainCandidates: %v", err)
	}

	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	samples := make([]domain.ChainCandidateSample, 0, 25)
	for i := 0; i < 25; i++ {
		samples = append(samples, domain.ChainCandidateSample{
			At:        base.Add(time.Duration(i) * time.Second),
			LatencyMS: int64(50 + i),
			OK:        i%3 != 0,
		})
	}
	health := domain.ChainCandidateHealth{
		State: domain.HealthHealthy, EWMAms: 60, P95ms: 70,
		SuccessCount: 17, FailureCount: 8, SampleCount: 25,
		Source: "active", UpdatedAt: base.Add(25 * time.Second),
		RecentSamples: samples,
	}
	if err := st.SetChainCandidateHealth(ctx, chain.ID, cand.PathKey, health); err != nil {
		t.Fatalf("SetChainCandidateHealth: %v", err)
	}
	want := samples[len(samples)-domain.ChainCandidateSampleWindow:]
	idx, err := st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth: %v", err)
	}
	if got := idx[cand.PathKey]; !sameCandidateSamples(got.RecentSamples, want) {
		t.Fatalf("recent samples = %+v, want last 20 of %+v", got.RecentSamples, samples)
	}
	list, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(list) != 1 || !sameCandidateSamples(list[0].Health.RecentSamples, want) {
		t.Fatalf("ListChainCandidates recent samples = %+v, %v", list, err)
	}

	var raw string
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT recent_samples FROM chain_candidate_health WHERE chain_id = ? AND path_key = ?`,
		chain.ID, cand.PathKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var decoded []domain.ChainCandidateSample
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || len(decoded) != 20 {
		t.Fatalf("stored recent_samples = %q err=%v", raw, err)
	}

	// Empty samples persist as an empty JSON array and read back as empty.
	health.RecentSamples = nil
	if err := st.SetChainCandidateHealth(ctx, chain.ID, cand.PathKey, health); err != nil {
		t.Fatalf("SetChainCandidateHealth empty: %v", err)
	}
	idx, err = st.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth empty: %v", err)
	}
	if got := idx[cand.PathKey]; len(got.RecentSamples) != 0 {
		t.Fatalf("cleared recent samples = %+v", got.RecentSamples)
	}
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT recent_samples FROM chain_candidate_health WHERE chain_id = ? AND path_key = ?`,
		chain.ID, cand.PathKey).Scan(&raw); err != nil || raw != "[]" {
		t.Fatalf("stored empty recent_samples = %q, %v", raw, err)
	}

	// Malformed persisted JSON must surface an explicit error.
	if _, err := st.writeDB.ExecContext(ctx,
		`UPDATE chain_candidate_health SET recent_samples = 'not-json' WHERE chain_id = ? AND path_key = ?`,
		chain.ID, cand.PathKey); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetChainCandidateHealth(ctx, chain.ID); err == nil || !strings.Contains(err.Error(), "recent_samples") {
		t.Fatalf("malformed recent_samples err = %v, want error naming recent_samples", err)
	}
}

func TestChainCandidateHealthRecentSamplesMigration(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "data")
	if err := os.MkdirAll(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("sqlite", sqliteDSN(filepath.Join(dir, DBFileName), writeParam))
	if err != nil {
		t.Fatal(err)
	}
	names := []string{"migrations/0001_init.sql", "migrations/0002_dns_geo.sql", "migrations/0003_auto_chain.sql"}
	for _, name := range names {
		body, err := migrationFS.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := db.Exec(string(body)); err != nil {
			t.Fatalf("apply %s: %v", name, err)
		}
	}
	if _, err := db.Exec(`CREATE TABLE schema_migrations (version INTEGER PRIMARY KEY, name TEXT NOT NULL, applied_at TEXT NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	now := "2026-12-18T00:00:00.000000000Z"
	for i, name := range names {
		if _, err := db.Exec(`INSERT INTO schema_migrations (version, name, applied_at) VALUES (?, ?, ?)`, i+1, filepath.Base(name), now); err != nil {
			t.Fatal(err)
		}
	}
	// Simulate a database already upgraded with the managed column: the
	// legacy chain is managed so migration 0009 keeps it and its health rows.
	if _, err := db.Exec(`ALTER TABLE chains ADD COLUMN managed INTEGER NOT NULL DEFAULT 0`); err != nil {
		t.Fatalf("add managed column: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO chains (id, name, enabled, hops, managed, created_at, updated_at, revision) VALUES (1, 'legacy-auto', 1, '[]', 1, ?, ?, 1)`, now, now); err != nil {
		t.Fatalf("insert legacy chain: %v", err)
	}
	if _, err := db.Exec(`INSERT INTO chain_candidates (chain_id, slot, hops, path_key, active, created_at, updated_at) VALUES (1, 0, '["nk_a"]', 'pa', 1, ?, ?)`, now, now); err != nil {
		t.Fatalf("insert legacy candidate: %v", err)
	}
	// Legacy health row written before recent_samples existed.
	if _, err := db.Exec(`INSERT INTO chain_candidate_health (chain_id, path_key, state, ewma_ms, p95_ms, updated_at) VALUES (1, 'pa', 'healthy', 42.5, 55.5, ?)`, now); err != nil {
		t.Fatalf("insert legacy candidate health: %v", err)
	}
	if err := db.Close(); err != nil {
		t.Fatal(err)
	}

	st, err := Open(dir)
	if err != nil {
		t.Fatalf("Open legacy database: %v", err)
	}
	defer func() { _ = st.Close() }()
	ctx := context.Background()
	has, err := tableHasColumn(ctx, st.writeDB, "chain_candidate_health", "recent_samples")
	if err != nil || !has {
		t.Fatalf("recent_samples column present = %v, %v", has, err)
	}
	if err := ensureColumns(ctx, st.writeDB); err != nil {
		t.Fatalf("ensureColumns not idempotent: %v", err)
	}
	idx, err := st.GetChainCandidateHealth(ctx, 1)
	if err != nil {
		t.Fatalf("GetChainCandidateHealth legacy: %v", err)
	}
	h := idx["pa"]
	if h.EWMAms != 42.5 || h.P95ms != 55.5 || h.State != domain.HealthHealthy || len(h.RecentSamples) != 0 {
		t.Fatalf("legacy health not preserved: %+v", h)
	}
	sampleAt := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	h.RecentSamples = []domain.ChainCandidateSample{{At: sampleAt, LatencyMS: 77, OK: true}}
	h.UpdatedAt = sampleAt
	if err := st.SetChainCandidateHealth(ctx, 1, "pa", h); err != nil {
		t.Fatalf("SetChainCandidateHealth after migration: %v", err)
	}
	idx, err = st.GetChainCandidateHealth(ctx, 1)
	if err != nil || !sameCandidateSamples(idx["pa"].RecentSamples, h.RecentSamples) {
		t.Fatalf("recent samples after migration = %+v, %v", idx["pa"].RecentSamples, err)
	}
}

func TestSettingsAutoChainProbeIntervalPersistence(t *testing.T) {
	st, dir := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cur.AutoChainProbeIntervalS != 0 {
		t.Fatalf("default auto_chain_probe_interval_s = %d, want 0", cur.AutoChainProbeIntervalS)
	}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.AutoChainProbeIntervalS = 600
		return s.Validate()
	})
	if err != nil {
		t.Fatalf("update auto_chain_probe_interval_s: %v", err)
	}
	if updated.AutoChainProbeIntervalS != 600 {
		t.Fatalf("updated auto_chain_probe_interval_s = %d", updated.AutoChainProbeIntervalS)
	}
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st2, err := Open(dir)
	if err != nil {
		t.Fatalf("reopen: %v", err)
	}
	defer func() { _ = st2.Close() }()
	got, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if got.AutoChainProbeIntervalS != 600 {
		t.Fatalf("persisted auto_chain_probe_interval_s = %d", got.AutoChainProbeIntervalS)
	}

	// Simulate an old settings document without the new field; decode fills 0.
	var raw string
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatal(err)
	}
	delete(doc, "auto_chain_probe_interval_s")
	oldRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(oldRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	legacy, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatalf("read legacy settings: %v", err)
	}
	if legacy.AutoChainProbeIntervalS != 0 {
		t.Fatalf("legacy auto_chain_probe_interval_s = %d, want 0", legacy.AutoChainProbeIntervalS)
	}
}
