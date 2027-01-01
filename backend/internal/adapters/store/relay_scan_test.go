package store

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func TestCreateRelayLanding(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	direct := naTestPath(key)
	if _, err := st.CreateRelayLanding(ctx, key, naTestPath(key, "nk_r")); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("create with relay path: %v", err)
	}
	ranked := direct
	ranked.ScanRank = 1
	if _, err := st.CreateRelayLanding(ctx, key, ranked); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("create with unmeasured rank: %v", err)
	}
	if _, err := st.w.ExecContext(ctx, `CREATE TRIGGER reject_initial_relay_path BEFORE INSERT ON node_access_paths
		BEGIN SELECT RAISE(ABORT, 'test direct path failure'); END;`); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateRelayLanding(ctx, key, direct); err == nil || !strings.Contains(err.Error(), "test direct path failure") {
		t.Fatalf("creation should fail on direct path write: %v", err)
	}
	if _, err := st.GetNodeAccessLanding(ctx, key); !errors.Is(err, domain.ErrNotFound) {
		t.Fatalf("landing after failed creation: %v", err)
	}
	if _, err := st.w.ExecContext(ctx, `DROP TRIGGER reject_initial_relay_path`); err != nil {
		t.Fatal(err)
	}
	created, err := st.CreateRelayLanding(ctx, key, direct)
	if err != nil || created.LandingNodeKey != key || created.PathsUpdatedAt != nil || created.CreatedAt.IsZero() {
		t.Fatalf("created landing = %+v, %v", created, err)
	}
	var pending bool
	if err := st.r.QueryRowContext(ctx, `SELECT paths_updated_at IS NULL FROM node_access_landings WHERE landing_node_key = ?`, key).Scan(&pending); err != nil || !pending {
		t.Fatalf("paths_updated_at IS NULL = %v, %v", pending, err)
	}
	paths, err := st.ListNodeAccessPaths(ctx, key)
	if err != nil || len(paths) != 1 || paths[0].Tag != direct.Tag || !paths[0].Active {
		t.Fatalf("initial active paths = %+v, %v", paths, err)
	}
}

func TestCommitRelayScan(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	snapshot, old := batchNodeAccessLanding(t, st, key, "nk_old")
	oldHealth := domain.NodeAccessPathHealth{State: domain.HealthHealthy, SampleCount: 5}
	if err := st.SetNodeAccessPathHealth(ctx, key, old[1].Tag, oldHealth); err != nil {
		t.Fatal(err)
	}
	snapshot.Paths = []domain.NodeAccessPath{old[0], naTestPath(key, "nk_new")}
	snapshot.Paths[0].ScanRank, snapshot.Paths[1].ScanRank = 2, 1
	at := snapshot.CreatedAt.Add(time.Minute)
	health := domain.PathHealthIndex{
		snapshot.Paths[0].Tag: {State: domain.HealthHealthy, SampleCount: 10},
		snapshot.Paths[1].Tag: {State: domain.HealthHealthy, SampleCount: 11},
		old[1].Tag:            {State: domain.HealthHealthy, SampleCount: 99},
	}
	aggregate := domain.Health{State: domain.HealthHealthy, CheckedAt: &at}
	if changed, err := st.CommitRelayScan(ctx, snapshot, health, aggregate, at); err != nil || !changed {
		t.Fatalf("CommitRelayScan = %v, %v", changed, err)
	}
	got, err := st.GetNodeAccessLanding(ctx, key)
	if err != nil || got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(at) || got.Health.State != aggregate.State || got.Revision != snapshot.Revision {
		t.Fatalf("landing after scan: %+v, %v", got, err)
	}
	paths, err := st.ListNodeAccessPaths(ctx, key)
	if err != nil || len(paths) != 2 || paths[0].Tag != snapshot.Paths[0].Tag || paths[1].Tag != snapshot.Paths[1].Tag {
		t.Fatalf("active paths = %+v, %v", paths, err)
	}
	idx, err := st.GetNodeAccessPathHealth(ctx, key)
	if err != nil || len(idx) != 2 || idx[paths[0].Tag].SampleCount != 10 || idx[paths[1].Tag].SampleCount != 11 {
		t.Fatalf("health after scan: %+v, %v", idx, err)
	}
	var inactiveSamples int
	if err := st.r.QueryRowContext(ctx, `SELECT sample_count FROM node_access_path_health WHERE landing_node_key = ? AND tag = ?`, key, old[1].Tag).Scan(&inactiveSamples); err != nil || inactiveSamples != oldHealth.SampleCount {
		t.Fatalf("inactive health after scan: samples=%d, %v", inactiveSamples, err)
	}
	if changed, err := st.CommitRelayScan(ctx, snapshot, health, aggregate, at.Add(time.Second)); !isRelayScanPrecondition(err) || changed {
		t.Fatalf("stale refresh = %v, %v", changed, err)
	}
	got.Paths = []domain.NodeAccessPath{paths[1], paths[0]}
	if changed, err := st.CommitRelayScan(ctx, got, health, aggregate, at.Add(time.Second)); err != nil || !changed {
		t.Fatalf("same active tags at new scan time = %v, %v", changed, err)
	}
}

func TestCommitRelayScanRollsBackOnAggregateFailure(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	snapshot, old := batchNodeAccessLanding(t, st, key, "nk_old")
	if err := st.SetNodeAccessPathHealth(ctx, key, old[0].Tag, domain.NodeAccessPathHealth{SampleCount: 5}); err != nil {
		t.Fatal(err)
	}
	if _, err := st.w.ExecContext(ctx, `CREATE TRIGGER reject_relay_scan_aggregate BEFORE INSERT ON target_health
		WHEN NEW.target_kind = 'landing' BEGIN SELECT RAISE(ABORT, 'test aggregate failure'); END;`); err != nil {
		t.Fatal(err)
	}
	snapshot.Paths = []domain.NodeAccessPath{old[0], naTestPath(key, "nk_new")}
	snapshot.Paths[0].ScanRank, snapshot.Paths[1].ScanRank = 2, 1
	health := domain.PathHealthIndex{snapshot.Paths[0].Tag: {SampleCount: 10}, snapshot.Paths[1].Tag: {SampleCount: 11}}
	if changed, err := st.CommitRelayScan(ctx, snapshot, health, domain.Health{State: domain.HealthHealthy}, snapshot.CreatedAt.Add(time.Minute)); err == nil || !strings.Contains(err.Error(), "test aggregate failure") || changed {
		t.Fatalf("failed scan = %v, %v", changed, err)
	}
	got, err := st.GetNodeAccessLanding(ctx, key)
	if err != nil || got.PathsUpdatedAt != nil || got.Health.State != domain.HealthUnknown {
		t.Fatalf("landing after rollback: %+v, %v", got, err)
	}
	paths, err := st.ListNodeAccessPaths(ctx, key)
	if err != nil || len(paths) != 2 || paths[0].Tag != old[0].Tag || paths[1].Tag != old[1].Tag || paths[0].ScanRank != 0 || paths[1].ScanRank != 0 {
		t.Fatalf("paths after rollback: %+v, %v", paths, err)
	}
	idx, err := st.GetNodeAccessPathHealth(ctx, key)
	if err != nil || len(idx) != 1 || idx[old[0].Tag].SampleCount != 5 {
		t.Fatalf("health after rollback: %+v, %v", idx, err)
	}
}

func TestCommitRelayScanRejectsRecreatedLandingAndStaleRevision(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	snapshot, paths := batchNodeAccessLanding(t, st, key)
	paths[0].ScanRank = 1
	snapshot.Paths = paths
	health := domain.PathHealthIndex{paths[0].Tag: {SampleCount: 10}}
	aggregate := domain.Health{State: domain.HealthHealthy}
	at := snapshot.CreatedAt.Add(time.Minute)
	badRevision := snapshot
	badRevision.Revision = "0"
	if changed, err := st.CommitRelayScan(ctx, badRevision, health, aggregate, at); !isRelayScanPrecondition(err) || changed {
		t.Fatalf("stale revision = %v, %v", changed, err)
	}
	if err := st.DeleteNodeAccessLanding(ctx, key, snapshot.Revision); err != nil {
		t.Fatal(err)
	}
	if changed, err := st.CommitRelayScan(ctx, snapshot, health, aggregate, at); !errors.Is(err, domain.ErrNotFound) || changed {
		t.Fatalf("missing landing = %v, %v", changed, err)
	}
	recreated, _ := batchNodeAccessLanding(t, st, key, "nk_r")
	if recreated.Revision != snapshot.Revision || recreated.CreatedAt.Equal(snapshot.CreatedAt) {
		t.Fatalf("test setup did not recreate the same revision: %+v vs %+v", recreated, snapshot)
	}
	if changed, err := st.CommitRelayScan(ctx, snapshot, health, aggregate, at); !isRelayScanPrecondition(err) || changed {
		t.Fatalf("stale incarnation = %v, %v", changed, err)
	}
}

func isRelayScanPrecondition(err error) bool {
	var precondition *domain.PreconditionError
	return errors.As(err, &precondition)
}
