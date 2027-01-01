package store

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestRelayScanRankChangesWithoutTagChanges(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	landing, paths := batchNodeAccessLanding(t, st, key, "nk_relay")
	at := landing.CreatedAt.Add(time.Minute)
	health := domain.PathHealthIndex{paths[0].Tag: {}, paths[1].Tag: {}}
	landing.Paths = paths
	for _, ranks := range [][2]int{{0, 1}, {1, 1}, {1, 3}} {
		paths[0].ScanRank, paths[1].ScanRank = ranks[0], ranks[1]
		if changed, err := st.CommitRelayScan(ctx, landing, health, domain.Health{State: domain.HealthHealthy}, at); !errors.Is(err, domain.ErrInvalid) || changed {
			t.Fatalf("commit invalid ranks %v = %v, %v", ranks, changed, err)
		}
	}
	paths[0].ScanRank, paths[1].ScanRank = 2, 1
	if changed, err := st.CommitRelayScan(ctx, landing, health, domain.Health{State: domain.HealthHealthy}, at); err != nil || !changed {
		t.Fatalf("commit scan = %v, %v", changed, err)
	}
	paths[0].ScanRank, paths[1].ScanRank = 1, 2
	if changed, err := st.ReplaceNodeAccessPaths(ctx, key, landing.Revision, paths, nil); err != nil || !changed {
		t.Fatalf("rank-only replacement = %v, %v", changed, err)
	}
	if changed, err := st.ReplaceNodeAccessPaths(ctx, key, landing.Revision, paths, nil); err != nil || changed {
		t.Fatalf("identical replacement = %v, %v", changed, err)
	}
	lists := map[string]func() ([]domain.NodeAccessPath, error){
		"single": func() ([]domain.NodeAccessPath, error) { return st.ListNodeAccessPaths(ctx, key) },
		"all": func() ([]domain.NodeAccessPath, error) {
			all, err := st.ListAllNodeAccessPaths(ctx)
			return all[key], err
		},
	}
	for name, list := range lists {
		got, err := list()
		if err != nil || len(got) != 2 || got[0].ScanRank != 1 || got[1].ScanRank != 2 {
			t.Fatalf("%s paths = %+v, %v", name, got, err)
		}
	}
	landing.PathsUpdatedAt = &at
	if changed, err := st.CommitRelayScan(ctx, landing, health, domain.Health{State: domain.HealthHealthy}, at); err != nil || changed {
		t.Fatalf("same ranks and scan time = %v, %v", changed, err)
	}
	if changed, err := st.ReplaceNodeAccessPaths(ctx, key, landing.Revision, paths[:1], nil); err != nil || !changed {
		t.Fatalf("prune = %v, %v", changed, err)
	}
	got, err := st.GetNodeAccessLanding(ctx, key)
	if err != nil || got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(at) {
		t.Fatalf("prune advanced scan time: %+v, %v", got, err)
	}
}

func TestUnrankedPathCacheResetOnOpen(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	key := domain.NodeKey("nk_l")
	withStore := func(run func(*Store)) {
		t.Helper()
		st, err := Open(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := st.Close(); err != nil {
				t.Error(err)
			}
		}()
		run(st)
	}
	var at time.Time
	withStore(func(st *Store) {
		landing, paths := batchNodeAccessLanding(t, st, key, "nk_relay")
		at = landing.CreatedAt.Add(time.Minute)
		if _, err := st.ReplaceNodeAccessPaths(ctx, key, landing.Revision, paths, &at); err != nil {
			t.Fatal(err)
		}
		for _, stmt := range []string{
			`ALTER TABLE node_access_paths DROP COLUMN scan_rank`,
			`INSERT INTO node_access_path_health (landing_node_key, tag, updated_at) VALUES ('nk_l', 'n:nk_l', 'stamp')`,
			`INSERT INTO target_health (target_kind, target_id, state, updated_at) VALUES ('landing', 'nk_l', 'healthy', 'stamp'), ('node', 'nk_l', 'healthy', 'stamp')`,
			`UPDATE settings SET value = json_set(value, '$.node_access_tolerance_ms', 50, '$.node_access_probe_interval_s', 60, '$.keep', json('{"nested":[1,true]}')) WHERE key = 'control'`,
		} {
			if _, err := st.w.ExecContext(ctx, stmt); err != nil {
				t.Fatal(err)
			}
		}
	})
	withStore(func(st *Store) {
		landing, err := st.GetNodeAccessLanding(ctx, key)
		if err != nil || landing.PathsUpdatedAt != nil || landing.Revision != "1" || !landing.CreatedAt.Equal(at.Add(-time.Minute)) {
			t.Fatalf("landing after upgrade = %+v, %v", landing, err)
		}
		for query, want := range map[string]int{
			`SELECT count(*) FROM node_access_paths`:                           0,
			`SELECT count(*) FROM node_access_path_health`:                     0,
			`SELECT count(*) FROM target_health WHERE target_kind = 'landing'`: 0,
			`SELECT count(*) FROM target_health WHERE target_kind = 'node'`:    1,
			`SELECT count(*) FROM schema_migrations`:                           1,
		} {
			var n int
			if err := st.r.QueryRowContext(ctx, query).Scan(&n); err != nil || n != want {
				t.Fatalf("%s = %d, %v; want %d", query, n, err, want)
			}
		}
		var settingsClean bool
		if err := st.r.QueryRowContext(ctx, `SELECT json_type(value, '$.node_access_tolerance_ms') IS NULL
			AND json_type(value, '$.node_access_probe_interval_s') IS NULL
			AND json_extract(value, '$.keep') = '{"nested":[1,true]}' FROM settings WHERE key = 'control'`).Scan(&settingsClean); err != nil || !settingsClean {
			t.Fatalf("settings cleaned with unrelated key retained = %v, %v", settingsClean, err)
		}
		path := naTestPath(key)
		path.ScanRank = 1
		landing.Paths = []domain.NodeAccessPath{path}
		if changed, err := st.CommitRelayScan(ctx, landing, domain.PathHealthIndex{path.Tag: {}}, domain.Health{State: domain.HealthHealthy}, at); err != nil || !changed {
			t.Fatalf("first scan after upgrade = %v, %v", changed, err)
		}
	})
	withStore(func(st *Store) {
		landing, err := st.GetNodeAccessLanding(ctx, key)
		if err != nil || landing.PathsUpdatedAt == nil || !landing.PathsUpdatedAt.Equal(at) {
			t.Fatalf("restart reset scan time: %+v, %v", landing, err)
		}
		paths, err := st.ListNodeAccessPaths(ctx, key)
		if err != nil || len(paths) != 1 || paths[0].ScanRank != 1 {
			t.Fatalf("restart reset ranked paths: %+v, %v", paths, err)
		}
	})
}
