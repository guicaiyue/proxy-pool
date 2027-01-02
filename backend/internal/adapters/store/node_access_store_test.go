package store

import (
	"context"
	"database/sql"
	"encoding/json"
	"errors"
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
	if created.LandingNodeKey != landing || created.Revision != "1" || created.PathsUpdatedAt != nil {
		t.Fatalf("new landing defaults = %+v", created)
	}
	if len(created.Hops) != 0 {
		t.Fatalf("new landing hops = %v, want empty", created.Hops)
	}

	// The landing holds one active path and its latest latency/checked_at.
	checked := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	lat := int64(123)
	direct := naTestPath(landing)
	direct.LatencyMS = &lat
	direct.CheckedAt = &checked
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths: %v", err)
	}
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths: %v", err)
	}
	if len(list) != 1 || list[0].Tag != direct.Tag || !list[0].Active {
		t.Fatalf("path list = %+v", list)
	}
	if list[0].LatencyMS == nil || *list[0].LatencyMS != lat || list[0].CheckedAt == nil || !list[0].CheckedAt.Equal(checked) {
		t.Fatalf("path sample = %+v", list[0])
	}

	// Switch: the relay becomes the single active path; direct is soft-disabled
	// and keeps its stored sample in SQL, hidden from readers.
	relayA := naTestPath(landing, "nk_a")
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{relayA}, nil); err != nil {
		t.Fatalf("ReplaceNodeAccessPaths second: %v", err)
	}
	list, err = st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatalf("ListNodeAccessPaths second: %v", err)
	}
	if len(list) != 1 || list[0].Tag != relayA.Tag || list[0].LatencyMS != nil {
		t.Fatalf("path list after replace = %+v, want unmeasured relay only", list)
	}
	var softActive int
	var softLat sql.NullInt64
	if err := st.writeDB.QueryRowContext(ctx, `SELECT active, latency_ms FROM node_access_paths WHERE landing_node_key = ? AND tag = ?`, string(landing), direct.Tag).Scan(&softActive, &softLat); err != nil || softActive != 0 || !softLat.Valid || softLat.Int64 != lat {
		t.Fatalf("soft-disabled direct row = active %d latency %v err=%v; want 0/%d", softActive, softLat, err, lat)
	}

	// Invalid path sets: at most one active path, valid tag/hops, existing landing.
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, created.Revision, []domain.NodeAccessPath{direct, relayA}, nil); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("two active paths err = %v", err)
	}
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

	// Deleting the landing cascades its path rows.
	if err := st.DeleteNodeAccessLanding(ctx, landing, created.Revision); err != nil {
		t.Fatalf("DeleteNodeAccessLanding: %v", err)
	}
	var rows int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE landing_node_key = ?`, string(landing)).Scan(&rows); err != nil {
		t.Fatal(err)
	}
	if rows != 0 {
		t.Fatalf("node_access_paths cascade left %d rows", rows)
	}
	if _, err := st.ListNodeAccessPaths(ctx, landing); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("list paths after delete err = %v", err)
	}
}

// TestNodeAccessPathSamplePersistence pins that the path sample survives a
// store restart and is stored in the path row's latency_ms/checked_at columns.
func TestNodeAccessPathSamplePersistence(t *testing.T) {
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

	checked := time.Date(2026, 12, 19, 1, 2, 3, 0, time.UTC)
	lat := int64(75)
	if ok, err := st.SetNodeAccessPathSample(ctx, landing, path.Tag, &lat, checked); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample = %v, %v", ok, err)
	}
	var storedLat sql.NullInt64
	var storedChecked sql.NullString
	if err := st.writeDB.QueryRowContext(ctx, `SELECT latency_ms, checked_at FROM node_access_paths WHERE landing_node_key = ? AND tag = ?`,
		string(landing), path.Tag).Scan(&storedLat, &storedChecked); err != nil || !storedLat.Valid || storedLat.Int64 != lat || !storedChecked.Valid || storedChecked.String != fmtTime(checked) {
		t.Fatalf("stored sample = %v/%v err=%v; want %d/%s", storedLat, storedChecked, err, lat, fmtTime(checked))
	}

	dir := st.dir
	if err := st.Close(); err != nil {
		t.Fatal(err)
	}
	st, err = Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = st.Close() }()
	list, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil || len(list) != 1 || list[0].Tag != path.Tag {
		t.Fatalf("paths after restart = %+v, %v", list, err)
	}
	if list[0].LatencyMS == nil || *list[0].LatencyMS != lat || list[0].CheckedAt == nil || !list[0].CheckedAt.Equal(checked) {
		t.Fatalf("sample after restart = %+v", list[0])
	}
}

func TestSettingsRetiredNodeAccessKeysIgnoredAndNotPersisted(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	var raw string
	query := `SELECT value FROM settings WHERE key = ?`
	if err := st.writeDB.QueryRowContext(ctx, query, settingsKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var doc map[string]any
	if err := json.Unmarshal([]byte(raw), &doc); err != nil {
		t.Fatal(err)
	}
	keys := []string{"node_access_tolerance_ms", "node_access_probe_interval_s"}
	for _, key := range keys {
		if _, found := doc[key]; found {
			t.Fatalf("initial settings contain retired key %s", key)
		}
		doc[key] = "intentionally invalid for the retired schema"
	}
	retiredRaw, err := json.Marshal(doc)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.writeDB.ExecContext(ctx, `UPDATE settings SET value = ? WHERE key = ?`, string(retiredRaw), settingsKey); err != nil {
		t.Fatal(err)
	}
	cur, err := st.GetSettings(ctx)
	if err != nil {
		t.Fatalf("retired keys must be ignored when reading: %v", err)
	}
	_, err = st.UpdateSettings(ctx, cur.Revision, func(s *domain.Settings) error {
		s.RelayPoolSize = 8
		return s.Validate()
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := st.writeDB.QueryRowContext(ctx, query, settingsKey).Scan(&raw); err != nil {
		t.Fatal(err)
	}
	var updated map[string]any
	if err := json.Unmarshal([]byte(raw), &updated); err != nil {
		t.Fatal(err)
	}
	for _, key := range keys {
		if _, found := updated[key]; found {
			t.Fatalf("updated settings contain retired key %s", key)
		}
	}
	if updated["relay_pool_size"] != float64(8) {
		t.Fatalf("relay settings not persisted: %v", updated["relay_pool_size"])
	}
}
