package store

import (
	"context"
	"errors"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// TestReplaceNodeAccessPathsRejectsStaleRevision: path replacement is guarded
// by the landing revision the paths were built from. A stale snapshot must get
// a precondition conflict, leaving the newer path, its sample and refresh time
// untouched; the current revision can still write.
func TestReplaceNodeAccessPathsRejectsStaleRevision(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_land")
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	created, err := seedPathRows(ctx, st, landing, now, "nk_r")
	if err != nil {
		t.Fatal(err)
	}
	before, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if before.PathsUpdatedAt == nil {
		t.Fatal("seed landing has no paths_updated_at")
	}
	oldPaths, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if len(oldPaths) != 1 {
		t.Fatalf("seed paths = %d, want 1", len(oldPaths))
	}
	seedTag := oldPaths[0].Tag
	seedLatency := int64(55)
	seedChecked := now.Add(time.Minute)
	if ok, err := st.SetNodeAccessPathSample(ctx, landing, seedTag, &seedLatency, seedChecked); err != nil || !ok {
		t.Fatalf("SetNodeAccessPathSample seed = %t, %v", ok, err)
	}
	beforePaths, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if beforePaths[0].LatencyMS == nil || *beforePaths[0].LatencyMS != seedLatency || beforePaths[0].CheckedAt == nil || !beforePaths[0].CheckedAt.Equal(seedChecked) {
		t.Fatalf("seed path sample = %+v", beforePaths[0])
	}
	var rowsBefore int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE landing_node_key = ?`, string(landing)).Scan(&rowsBefore); err != nil {
		t.Fatal(err)
	}
	committedStamp := *before.PathsUpdatedAt
	staleStamp := committedStamp.Add(time.Minute)
	newPaths := []domain.NodeAccessPath{naTestPath(landing, "nk_a")}
	_, err = st.ReplaceNodeAccessPaths(ctx, landing, "stale-revision", newPaths, &staleStamp)
	if err == nil {
		t.Fatal("stale path replacement succeeded")
	}
	if !errors.Is(err, domain.ErrPrecondition) {
		t.Fatalf("stale path replacement err = %v, want ErrPrecondition", err)
	}
	var pe *domain.PreconditionError
	if !errors.As(err, &pe) {
		t.Fatalf("stale path replacement err = %v, want PreconditionError", err)
	}
	if pe.Revision != created.Revision {
		t.Fatalf("stale path replacement PreconditionError revision = %q, want %q", pe.Revision, created.Revision)
	}
	gotPaths, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotPaths, beforePaths) {
		t.Fatalf("stale replacement overwrote paths:\n got=%+v\nwant=%+v", gotPaths, beforePaths)
	}
	// The row set is unchanged: the conflicting path was never inserted.
	var pathRows int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_paths WHERE landing_node_key = ?`, string(landing)).Scan(&pathRows); err != nil || pathRows != rowsBefore {
		t.Fatalf("path rows after stale replacement = %d, %v; want %d", pathRows, err, rowsBefore)
	}
	gotLanding, err := st.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if gotLanding.PathsUpdatedAt == nil || !gotLanding.PathsUpdatedAt.Equal(committedStamp) {
		t.Fatalf("stale replacement changed refresh time: got %v, want %v", gotLanding.PathsUpdatedAt, committedStamp)
	}
	if gotLanding.Revision != before.Revision {
		t.Fatalf("stale replacement changed revision: %q -> %q", before.Revision, gotLanding.Revision)
	}
	// The current revision can write (the retry path after a conflict).
	if _, err := st.ReplaceNodeAccessPaths(ctx, landing, before.Revision, newPaths, &staleStamp); err != nil {
		t.Fatalf("current-revision path replacement: %v", err)
	}
}

// staleCatalogEngine is a minimal app.EngineRuntime so Catalog.Refresh runs
// its node-candidate refresh and policy publish without importing the real
// runtime into this adapter test (archtest keeps adapters store below runtime).
type staleCatalogEngine struct {
	mu     sync.Mutex
	status app.EngineStatus
}

func (e *staleCatalogEngine) BuildSpec(in app.EngineInput) (domain.EngineSpec, error) {
	spec := domain.EngineSpec{BuilderVersion: "test", SingBoxVersion: "1.14.9", Outbounds: []domain.OutboundSpec{}}
	for _, n := range in.Nodes {
		if n.Disabled {
			continue
		}
		spec.Outbounds = append(spec.Outbounds, domain.OutboundSpec{
			Tag: "n:" + string(n.Key), Type: n.Protocol, Server: n.Server, ServerPort: uint16(n.Port),
		})
	}
	return spec, nil
}

func (e *staleCatalogEngine) Apply(_ context.Context, spec domain.EngineSpec) (app.EngineStatus, error) {
	hash, err := domain.EngineHash(spec)
	if err != nil {
		return app.EngineStatus{}, err
	}
	e.mu.Lock()
	defer e.mu.Unlock()
	e.status = app.EngineStatus{Hash: hash, State: app.EngineStateReady, Generation: e.status.Generation + 1, Outbounds: len(spec.Outbounds)}
	return e.status, nil
}

func (e *staleCatalogEngine) SetPolicy(domain.PolicySnapshot) {}
func (e *staleCatalogEngine) SetHealth(domain.HealthIndex)    {}
func (e *staleCatalogEngine) Status() app.EngineStatus {
	e.mu.Lock()
	defer e.mu.Unlock()
	return e.status
}
func (e *staleCatalogEngine) Close() error { return nil }

// TestNodeAccessLandingCreateFailureRollsBackAndRetrySucceeds: a landing create
// commits the landing row and the unranked direct path in one
// transaction. A failed path insert leaves no landing row behind, so a retry
// for the same landing key succeeds.
func TestNodeAccessLandingCreateFailureRollsBackAndRetrySucceeds(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_land")
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_insert BEFORE INSERT ON node_access_paths BEGIN SELECT RAISE(ABORT,'forced insert failure'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateRelayLanding(ctx, landing, naTestPath(landing)); err == nil {
		t.Fatal("fault did not fire")
	}
	rows, err := st.ListNodeAccessLandings(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range rows {
		if l.LandingNodeKey == landing {
			t.Fatalf("failed create left landing row behind: %+v", l)
		}
	}
	if _, err := st.writeDB.ExecContext(ctx, "DROP TRIGGER fail_insert"); err != nil {
		t.Fatal(err)
	}
	created, err := st.CreateRelayLanding(ctx, landing, naTestPath(landing))
	if err != nil {
		t.Fatalf("same-landing retry after failed create: %v", err)
	}
	if created.Revision != "1" || created.PathsUpdatedAt != nil {
		t.Fatalf("retried landing = %+v, want revision 1 without a scan time", created)
	}
	paths, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) != 1 || paths[0].RelayNodeKey != "" {
		t.Fatalf("retried landing paths = %+v, want direct only", paths)
	}
}
