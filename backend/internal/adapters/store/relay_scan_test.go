package store

import (
	"context"
	"database/sql"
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
	wrongDirect := direct
	wrongDirect.Hops = []domain.NodeKey{"nk_other"}
	if _, err := st.CreateRelayLanding(ctx, key, wrongDirect); !errors.Is(err, domain.ErrInvalid) {
		t.Fatalf("create with mismatched direct hops: %v", err)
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
	oldLatency := int64(120)
	oldChecked := snapshot.CreatedAt.Add(time.Minute)
	old[0].LatencyMS = &oldLatency
	old[0].CheckedAt = &oldChecked
	if _, err := st.ReplaceNodeAccessPaths(ctx, key, snapshot.Revision, old, nil); err != nil {
		t.Fatal(err)
	}

	// The scan commits the landing's single new active path with its own
	// latency/checked_at and advances paths_updated_at.
	newLatency := int64(42)
	newChecked := snapshot.CreatedAt.Add(2 * time.Minute)
	newPath := naTestPath(key, "nk_new")
	newPath.LatencyMS = &newLatency
	newPath.CheckedAt = &newChecked
	snapshot.Paths = []domain.NodeAccessPath{newPath}
	at := snapshot.CreatedAt.Add(3 * time.Minute)
	if changed, err := st.CommitRelayScan(ctx, snapshot, at); err != nil || !changed {
		t.Fatalf("CommitRelayScan = %v, %v", changed, err)
	}
	got, err := st.GetNodeAccessLanding(ctx, key)
	if err != nil || got.PathsUpdatedAt == nil || !got.PathsUpdatedAt.Equal(at) || got.Revision != snapshot.Revision {
		t.Fatalf("landing after scan: %+v, %v", got, err)
	}
	paths, err := st.ListNodeAccessPaths(ctx, key)
	if err != nil || len(paths) != 1 || paths[0].Tag != newPath.Tag || !paths[0].Active {
		t.Fatalf("active paths = %+v, %v", paths, err)
	}
	if paths[0].LatencyMS == nil || *paths[0].LatencyMS != newLatency || paths[0].CheckedAt == nil || !paths[0].CheckedAt.Equal(newChecked) {
		t.Fatalf("committed path sample = %+v", paths[0])
	}
	// The superseded path is soft-disabled but retains its stored sample in SQL.
	var oldActive int
	var oldLat sql.NullInt64
	if err := st.r.QueryRowContext(ctx, `SELECT active, latency_ms FROM node_access_paths WHERE landing_node_key = ? AND tag = ?`, key, old[0].Tag).Scan(&oldActive, &oldLat); err != nil || oldActive != 0 || !oldLat.Valid || oldLat.Int64 != oldLatency {
		t.Fatalf("superseded path = active %d latency %v err=%v; want 0/%d", oldActive, oldLat, err, oldLatency)
	}

	// A stale refresh timestamp is a precondition failure, not a silent rewrite.
	if changed, err := st.CommitRelayScan(ctx, snapshot, at.Add(time.Second)); !isRelayScanPrecondition(err) || changed {
		t.Fatalf("stale refresh = %v, %v", changed, err)
	}
	// Committing the same active tag at a new scan time still advances the stamp.
	got.Paths = []domain.NodeAccessPath{newPath}
	if changed, err := st.CommitRelayScan(ctx, got, at.Add(time.Second)); err != nil || !changed {
		t.Fatalf("same active tag at new scan time = %v, %v", changed, err)
	}
}

func TestCommitRelayScanRollsBackOnStampFailure(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	snapshot, old := batchNodeAccessLanding(t, st, key, "nk_old")
	oldLatency := int64(120)
	old[0].LatencyMS = &oldLatency
	if _, err := st.ReplaceNodeAccessPaths(ctx, key, snapshot.Revision, old, nil); err != nil {
		t.Fatal(err)
	}
	// Fail the landing timestamp update, which the scan performs after staging
	// the path swap. The whole transaction must roll back.
	if _, err := st.w.ExecContext(ctx, `CREATE TRIGGER reject_relay_scan_stamp BEFORE UPDATE OF paths_updated_at ON node_access_landings
		BEGIN SELECT RAISE(ABORT, 'test stamp failure'); END;`); err != nil {
		t.Fatal(err)
	}
	newPath := naTestPath(key, "nk_new")
	snapshot.Paths = []domain.NodeAccessPath{newPath}
	if changed, err := st.CommitRelayScan(ctx, snapshot, snapshot.CreatedAt.Add(time.Minute)); err == nil || !strings.Contains(err.Error(), "test stamp failure") || changed {
		t.Fatalf("failed scan = %v, %v", changed, err)
	}
	got, err := st.GetNodeAccessLanding(ctx, key)
	if err != nil || got.PathsUpdatedAt != nil {
		t.Fatalf("landing after rollback: %+v, %v", got, err)
	}
	paths, err := st.ListNodeAccessPaths(ctx, key)
	if err != nil || len(paths) != 1 || paths[0].Tag != old[0].Tag || paths[0].LatencyMS == nil || *paths[0].LatencyMS != oldLatency {
		t.Fatalf("paths after rollback: %+v, %v", paths, err)
	}
}

func TestCommitRelayScanRejectsRecreatedLandingAndStaleRevision(t *testing.T) {
	st, _ := openTestStore(t)
	ctx := context.Background()
	key := domain.NodeKey("nk_l")
	snapshot, paths := batchNodeAccessLanding(t, st, key)
	snapshot.Paths = []domain.NodeAccessPath{paths[0]}
	at := snapshot.CreatedAt.Add(time.Minute)
	badRevision := snapshot
	badRevision.Revision = "0"
	if changed, err := st.CommitRelayScan(ctx, badRevision, at); !isRelayScanPrecondition(err) || changed {
		t.Fatalf("stale revision = %v, %v", changed, err)
	}
	if err := st.DeleteNodeAccessLanding(ctx, key, snapshot.Revision); err != nil {
		t.Fatal(err)
	}
	if changed, err := st.CommitRelayScan(ctx, snapshot, at); !errors.Is(err, domain.ErrNotFound) || changed {
		t.Fatalf("missing landing = %v, %v", changed, err)
	}
	recreated, _ := batchNodeAccessLanding(t, st, key, "nk_r")
	if recreated.Revision != snapshot.Revision || recreated.CreatedAt.Equal(snapshot.CreatedAt) {
		t.Fatalf("test setup did not recreate the same revision: %+v vs %+v", recreated, snapshot)
	}
	if changed, err := st.CommitRelayScan(ctx, snapshot, at); !isRelayScanPrecondition(err) || changed {
		t.Fatalf("stale incarnation = %v, %v", changed, err)
	}
	// A scan may carry at most one path.
	two := recreated
	two.Paths = []domain.NodeAccessPath{naTestPath(key), naTestPath(key, "nk_r")}
	if changed, err := st.CommitRelayScan(ctx, two, at); !errors.Is(err, domain.ErrInvalid) || changed {
		t.Fatalf("two paths = %v, %v; want ErrInvalid", changed, err)
	}
}

func isRelayScanPrecondition(err error) bool {
	var precondition *domain.PreconditionError
	return errors.As(err, &precondition)
}
