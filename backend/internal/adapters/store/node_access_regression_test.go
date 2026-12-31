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
// a precondition conflict, leaving the newer paths, health and refresh time
// untouched; the current revision can still write.
func TestReplaceNodeAccessPathsRejectsStaleRevision(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	landing := domain.NodeKey("nk_land")
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	created, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now,
		func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
			return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey)}
		})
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
	if err := st.SetNodeAccessPathHealth(ctx, landing, seedTag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, EWMAms: 55, SampleCount: 5, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	beforeHealth, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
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
	if len(gotPaths) != 1 || gotPaths[0].Tag != oldPaths[0].Tag {
		t.Fatalf("stale replacement overwrote paths: got %+v", gotPaths)
	}
	gotHealth, err := st.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(gotHealth, beforeHealth) {
		t.Fatalf("stale replacement changed path health:\n got=%+v\nwant=%+v", gotHealth, beforeHealth)
	}
	var healthRows int
	if err := st.writeDB.QueryRowContext(ctx, `SELECT COUNT(*) FROM node_access_path_health WHERE landing_node_key = ?`, string(landing)).Scan(&healthRows); err != nil || healthRows != 1 {
		t.Fatalf("health rows after stale replacement = %d, %v; want 1", healthRows, err)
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
// commits the landing row, initial paths and the refresh time in one
// transaction. A failed path insert leaves no landing row behind, so a retry
// for the same landing key succeeds.
func TestNodeAccessLandingCreateFailureRollsBackAndRetrySucceeds(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	now := time.Date(2026, 12, 26, 10, 0, 0, 0, time.UTC)
	landing := domain.NodeKey("nk_land")
	build := func(l domain.NodeAccessLanding) []domain.NodeAccessPath {
		return []domain.NodeAccessPath{naTestPath(l.LandingNodeKey)}
	}
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_insert BEFORE INSERT ON node_access_paths BEGIN SELECT RAISE(ABORT,'forced insert failure'); END"); err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, build); err == nil {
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
	created, err := st.CreateNodeAccessLandingWithPaths(ctx, domain.NodeAccessLanding{LandingNodeKey: landing}, now, build)
	if err != nil {
		t.Fatalf("same-landing retry after failed create: %v", err)
	}
	if created.Revision != "1" || created.PathsUpdatedAt == nil || !created.PathsUpdatedAt.Equal(now) {
		t.Fatalf("retried landing = %+v, want revision 1 and paths_updated_at %v", created, now)
	}
	paths, err := st.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		t.Fatal(err)
	}
	if len(paths) == 0 {
		t.Fatalf("retried landing has %d paths, want initial paths", len(paths))
	}
}
