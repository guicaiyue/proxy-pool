package store

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestNodeAccessLandingPathsAndHealth(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_b")

	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding: %v", err)
	}
	if created.LandingNodeKey != landing || created.Revision != "1" || created.Health.State != domain.HealthUnknown || created.PathsUpdatedAt != nil {
		t.Fatalf("new landing defaults = %+v", created)
	}
	if len(created.Hops) != 0 {
		t.Fatalf("new landing hops = %v, want empty", created.Hops)
	}

	direct := naTestPath(landing)
	relayA := naTestPath(landing, "nk_a")
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, relayA}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths: %v", err)
	}
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	if len(list) != 2 || list[0].Tag != direct.Tag || list[1].Tag != relayA.Tag {
		t.Fatalf("path list = %+v", list)
	}
	if list[0].Health.State != domain.HealthUnknown || !list[0].Active {
		t.Fatalf("new path = %+v", list[0])
	}

	checked := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	updatedAt := checked.Add(time.Second)
	lat := int64(123)
	healthA := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 120.5, P95ms: 150.5,
		JitterMS: 12.5, SuccessCount: 8, FailureCount: 1, ConsecutiveFailures: 0,
		SampleCount: 9, LastError: "", CheckedAt: &checked, Stale: false,
		Source: "probe", UpdatedAt: updatedAt,
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, direct.Tag, healthA); err != nil {
		t.Fatalf("SetNodeAccessPathHealth: %v", err)
	}
	healthB := domain.NodeAccessPathHealth{
		State: domain.HealthDegraded, EWMAms: 250, P95ms: 300, SuccessCount: 1, FailureCount: 2,
		ConsecutiveFailures: 2, SampleCount: 3, LastError: "timeout", Source: "probe", UpdatedAt: updatedAt,
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, relayA.Tag, healthB); err != nil {
		t.Fatalf("SetNodeAccessPathHealth relay: %v", err)
	}
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth: %v", err)
	}
	if got := idx[direct.Tag]; !reflect.DeepEqual(got, healthA) {
		t.Fatalf("health direct = %+v, want %+v", got, healthA)
	}
	if got := idx[relayA.Tag]; !reflect.DeepEqual(got, healthB) {
		t.Fatalf("health relay = %+v, want %+v", got, healthB)
	}

	// Replace: direct stays, relayA is soft-disabled, relayC is new. Health
	// for direct must survive; relayA's health is retained for a later re-add
	// but is not returned while relayA is inactive.
	relayC := naTestPath(landing, "nk_c")
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, relayC}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths second: %v", err)
	}
	list, err = st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths second: %v", err)
	}
	if len(list) != 2 || list[0].Tag != direct.Tag || list[1].Tag != relayC.Tag {
		t.Fatalf("path list after replace = %+v", list)
	}
	if !reflect.DeepEqual(list[0].Health, healthA) {
		t.Fatalf("health not preserved for direct: %+v", list[0].Health)
	}
	idx, err = st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth second: %v", err)
	}
	if _, ok := idx[relayA.Tag]; ok {
		t.Fatalf("removed relay path still returned")
	}
	if _, ok := idx[relayC.Tag]; ok {
		t.Fatalf("unmeasured relay path returned health")
	}

	// Re-adding relayA preserves its old health snapshot.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, relayC, relayA}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths re-add: %v", err)
	}
	idx, err = st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth re-add: %v", err)
	}
	if got := idx[relayA.Tag]; !reflect.DeepEqual(got, healthB) {
		t.Fatalf("re-added health = %+v, want %+v", got, healthB)
	}

	// Invalid path sets.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, direct}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("duplicate tag err = %v", err)
	}
	noTag := direct
	noTag.Tag = ""
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{noTag}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("missing tag err = %v", err)
	}
	tooLong := naTestPath(landing, "nk_a")
	tooLong.Hops = []domain.NodeKey{"nk_a", "nk_a", landing}
	tooLong.Tag = domain.PathTerminalTag(tooLong.Hops)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{tooLong}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("invalid hops err = %v", err)
	}
	if _, err := st.ReplaceNodeAccessPaths(ctx, "nk_missing", created.Revision, nil, nil); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing replace err = %v", err)
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, "p:missing/nk_b", healthA); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing path health err = %v", err)
	}
	if _, err := st.GetNodeAccessPathHealth(ctx, "nk_missing"); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("missing landing health err = %v", err)
	}

	// Deleting the landing cascades paths and path health.
	if err := st.DeleteNodeAccessLanding(ctx, landing, created.Revision); err != nil {
		t.Fatalf("DeleteNodeAccessLanding: %v", err)
	}
	for _, table := range []string{"node_access_paths", "node_access_path_health"} {
		var rows int
		if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM `+table+` WHERE landing_node_key = ?`, string(landing)).Scan(&rows); err != nil {
			t.Fatal(err)
		}
		if rows != 0 {
			t.Fatalf("%s cascade left %d rows", table, rows)
		}
	}
	if _, err := st.ListNodeAccessPaths(ctx, landing); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("list paths after delete err = %v", err)
	}
}

func TestSettingsNodeAccessTolerancePersistence(t *testing.T) {
	st, dir := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cur.NodeAccessToleranceMS != 50 {
		t.Fatalf("default node_access_tolerance_ms = %d", cur.NodeAccessToleranceMS)
	}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.NodeAccessToleranceMS = 123
		return s.Validate()
	})
	if err != nil {
		t.Fatalf("update tolerance: %v", err)
	}
	if updated.NodeAccessToleranceMS != 123 {
		t.Fatalf("updated tolerance = %d", updated.NodeAccessToleranceMS)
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
	if got.NodeAccessToleranceMS != 123 {
		t.Fatalf("persisted tolerance = %d", got.NodeAccessToleranceMS)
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
	if _, ok := doc["node_access_tolerance_ms"]; !ok {
		t.Fatalf("persisted settings missing node_access_tolerance_ms key: %v", doc)
	}
	if _, ok := doc["auto_chain_tolerance_ms"]; ok {
		t.Fatalf("persisted settings still has legacy auto_chain_tolerance_ms key: %v", doc)
	}
	delete(doc, "node_access_tolerance_ms")
	// With neither new nor legacy key, default 50 applies.
	oldRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(oldRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	legacy, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatalf("read settings without tolerance key: %v", err)
	}
	if legacy.NodeAccessToleranceMS != 50 {
		t.Fatalf("settings without tolerance key = %d, want 50", legacy.NodeAccessToleranceMS)
	}
	// Legacy auto_chain_* keys are no longer read by decodeSettings.
	doc["auto_chain_tolerance_ms"] = 75
	legacyRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(legacyRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	ignored, err := st2.GetSettings(ctx)
	if err != nil || ignored.NodeAccessToleranceMS != 50 {
		t.Fatalf("settings with ignored auto_chain_tolerance_ms = %+v, %v; want default 50", ignored.NodeAccessToleranceMS, err)
	}
}

func TestNodeAccessPathHealthRecentSamplesPersistenceAndTruncation(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	landing := domain.NodeKey("nk_b")
	created, err := st.CreateNodeAccessLanding(ctx, domain.NodeAccessLanding{LandingNodeKey: landing})
	if err != nil {
		t.Fatalf("CreateNodeAccessLanding: %v", err)
	}
	path := naTestPath(landing)
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{path}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths: %v", err)
	}

	base := time.Date(2026, 12, 19, 0, 0, 0, 0, time.UTC)
	samples := make([]domain.NodeAccessPathSample, 0, 25)
	for i := 0; i < 25; i++ {
		samples = append(samples, domain.NodeAccessPathSample{
			At:        base.Add(time.Duration(i) * time.Second),
			LatencyMS: int64(50 + i),
			OK:        i%3 != 0,
		})
	}
	health := domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, EWMAms: 60, P95ms: 70,
		SuccessCount: 17, FailureCount: 8, SampleCount: 25,
		Source: "active", UpdatedAt: base.Add(25 * time.Second),
		RecentSamples: samples,
	}
	if err := st.SetNodeAccessPathHealth(ctx, landing, path.Tag, health); err != nil {
		t.Fatalf("SetNodeAccessPathHealth: %v", err)
	}
	want := samples[len(samples)-domain.NodeAccessPathSampleWindow:]
	idx, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth: %v", err)
	}
	if got := idx[path.Tag]; !sameNodeAccessSamples(got.RecentSamples, want) {
		t.Fatalf("recent samples = %+v, want last 20 of %+v", got.RecentSamples, samples)
	}
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || !sameNodeAccessSamples(list[0].Health.RecentSamples, want) {
		t.Fatalf("ListNodeAccessPaths recent samples = %+v, %v", list, err)
	}

	var raw string
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT recent_samples FROM node_access_path_health WHERE landing_node_key = ? AND tag = ?`,
		string(landing), path.Tag).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var decoded []domain.NodeAccessPathSample
	if err := json.Unmarshal([]byte(raw), &decoded); err != nil || len(decoded) != 20 {
		t.Fatalf("stored recent_samples = %q err=%v", raw, err)
	}

	// Empty samples persist as an empty JSON array and read back as empty.
	health.RecentSamples = nil
	if err := st.SetNodeAccessPathHealth(ctx, landing, path.Tag, health); err != nil {
		t.Fatalf("SetNodeAccessPathHealth empty: %v", err)
	}
	idx, err = st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatalf("GetNodeAccessPathHealth empty: %v", err)
	}
	if got := idx[path.Tag]; len(got.RecentSamples) != 0 {
		t.Fatalf("cleared recent samples = %+v", got.RecentSamples)
	}
	if err := st.writeDB.QueryRowContext(ctx,
		`SELECT recent_samples FROM node_access_path_health WHERE landing_node_key = ? AND tag = ?`,
		string(landing), path.Tag).Scan(&raw); err != nil || raw != "[]" {
		t.Fatalf("stored empty recent_samples = %q, %v", raw, err)
	}

	// Malformed persisted JSON must surface an explicit error.
	if _, err := st.writeDB.ExecContext(ctx,
		`UPDATE node_access_path_health SET recent_samples = 'not-json' WHERE landing_node_key = ? AND tag = ?`,
		string(landing), path.Tag); err != nil {
		t.Fatal(err)
	}
	if _, err := st.GetNodeAccessPathHealth(ctx, landing); err == nil || !strings.Contains(err.Error(), "recent_samples") {
		t.Fatalf("malformed recent_samples err = %v, want error naming recent_samples", err)
	}
}

func TestSettingsNodeAccessProbeIntervalPersistence(t *testing.T) {
	st, dir := openTestStore(t)
	ctx := context.Background()
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if cur.NodeAccessProbeIntervalS != 0 {
		t.Fatalf("default node_access_probe_interval_s = %d, want 0", cur.NodeAccessProbeIntervalS)
	}
	updated, err := st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.NodeAccessProbeIntervalS = 600
		return s.Validate()
	})
	if err != nil {
		t.Fatalf("update node_access_probe_interval_s: %v", err)
	}
	if updated.NodeAccessProbeIntervalS != 600 {
		t.Fatalf("updated node_access_probe_interval_s = %d", updated.NodeAccessProbeIntervalS)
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
	if got.NodeAccessProbeIntervalS != 600 {
		t.Fatalf("persisted node_access_probe_interval_s = %d", got.NodeAccessProbeIntervalS)
	}

	// Simulate a settings document without the new key; decode fills default 0.
	var raw string
	if err := st2.writeDB.QueryRowContext(ctx, `SELECT value FROM settings WHERE key = ?`, settingsKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatal(err)
	}
	if _, ok := doc["node_access_probe_interval_s"]; !ok {
		t.Fatalf("persisted settings missing node_access_probe_interval_s key")
	}
	delete(doc, "node_access_probe_interval_s")
	oldRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(oldRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	legacy, err := st2.GetSettings(ctx)
	if err != nil {
		t.Fatalf("read settings without interval key: %v", err)
	}
	if legacy.NodeAccessProbeIntervalS != 0 {
		t.Fatalf("settings without interval key = %d, want 0", legacy.NodeAccessProbeIntervalS)
	}
	// Legacy auto_chain_probe_interval_s is no longer read when the new key is absent.
	doc["auto_chain_probe_interval_s"] = 300
	legacyRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st2.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(legacyRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	ignored, err := st2.GetSettings(ctx)
	if err != nil || ignored.NodeAccessProbeIntervalS != 0 {
		t.Fatalf("settings with ignored auto_chain_probe_interval_s = %+v, %v; want default 0", ignored.NodeAccessProbeIntervalS, err)
	}
}
