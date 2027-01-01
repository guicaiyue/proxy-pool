package store

import (
	"context"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

type restartReviewClock struct{}

func (restartReviewClock) Now() time.Time { return time.Now().UTC() }

func newRestartReviewApp(t *testing.T, st *Store) *app.App {
	t.Helper()
	ctx := context.Background()
	// Discovery is a no-op without a runtime (managed chains have to route
	// through the engine), so this fixture needs a minimal EngineRuntime.
	a, err := app.New(app.Deps{Store: st, Clock: restartReviewClock{}, Engine: &staleCatalogEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	// Use a system specify port: this fixture exercises node-access demand and
	// budget accounting, not the custom-port admission gate.
	// Seed the entry/account through the store so the fixture does not queue a
	// background discovery wake before the test runs its own explicit passes.
	e, err := st.CreateEntry(ctx, domain.Entry{
		Name: "spec", ListenHost: "127.0.0.1", Port: 1080, Enabled: true,
		Strategy: domain.StrategyRotate, SystemSlot: domain.SystemSlotJapan,
		Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateAccount(ctx, domain.Account{
		EntryID: e.ID, Username: "alice", Enabled: true,
		Target: &domain.AccountTarget{NodeKey: "nk_land"},
	}, "pass"); err != nil {
		t.Fatal(err)
	}
	return a
}

// TestNodeAccessRestartAgedTransitRemainsUsable covers the persisted restart
// case: a 7-day-old successful transit sample is still stored with Stale=false
// and remains the current path after a process restart (samples do not expire
// by age); a newer measurement replaces it in place.
func TestNodeAccessRestartAgedTransitRemainsUsable(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	src := mustCreateSource(t, st, tsrc("test", 1))
	land := trec("nk_land", "Land", "land.example", 443, "pass")
	hop := trec("nk_a", "A", "a.example", 443, "pass")
	land.SourceIDs = []int64{src.ID}
	hop.SourceIDs = []int64{src.ID}
	applySnapshot(t, st, src.ID, []domain.NodeRecord{land, hop}, domain.SourceRunApplied)
	// The transit stays materialized after restart only if its first hop is
	// eligible for the reconstructed relay pool.
	relayCheckedAt := time.Now().UTC()
	lat := int64(30)
	if _, err := st.UpdateNodeHealth(ctx, hop.Key, func(h *domain.Health) error {
		h.State, h.LatencyMS, h.CheckedAt = domain.HealthHealthy, &lat, &relayCheckedAt
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	a := newRestartReviewApp(t, st)
	_, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	landing, err := st.GetNodeAccessLanding(ctx, land.Key)
	if err != nil {
		t.Fatal(err)
	}
	direct, transit := naTestPath(land.Key), naTestPath(land.Key, hop.Key)
	direct.ScanRank, transit.ScanRank = 2, 1
	landing.Paths = []domain.NodeAccessPath{direct, transit}
	scanAt := time.Now().UTC()
	past := scanAt.Add(-7 * 24 * time.Hour)
	if changed, err := st.CommitRelayScan(ctx, landing, domain.PathHealthIndex{
		direct.Tag: {State: domain.HealthDown, CheckedAt: &scanAt},
		transit.Tag: {State: domain.HealthHealthy, SuccessCount: 2, SampleCount: 2,
			EWMAms: 30, LatencyMS: &lat, CheckedAt: &past, UpdatedAt: past},
	}, domain.Health{State: domain.HealthHealthy, CheckedAt: &past}, scanAt); err != nil || !changed {
		t.Fatalf("seed ranked relay scan: changed=%v err=%v", changed, err)
	}
	if _, err := st.UpdateNodeHealth(ctx, "nk_land", func(h *domain.Health) error {
		h.State = domain.HealthDown
		return nil
	}); err != nil {
		t.Fatal(err)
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
	a, err = app.New(app.Deps{Store: st, Clock: restartReviewClock{}, Engine: &staleCatalogEngine{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := a.NodeAccess.Reconcile(ctx); err != nil {
		t.Fatal(err)
	}
	paths, err := st.ListNodeAccessPaths(ctx, land.Key)
	if err != nil || len(paths) != 2 || paths[0].Tag != direct.Tag || paths[0].ScanRank != 2 || paths[1].Tag != transit.Tag || paths[1].ScanRank != 1 {
		t.Fatalf("ranked paths after restart = %+v, %v", paths, err)
	}
	view, err := a.NodeAccess.View(ctx, "nk_land")
	if err != nil {
		t.Fatal(err)
	}
	// Path samples never expire by age: the stored transit sample stays usable
	// across restart until a newer measurement replaces it.
	if view.Current == nil || view.Current.Tag != transit.Tag || view.Current.Stale {
		t.Fatalf("last-good sample after restart current=%+v state=%s reason=%s, want non-stale transit current", view.Current, view.State, view.ReasonCode)
	}
	// Control: writing a fresh successful sample updates the current path sample.
	now := time.Now().UTC()
	if err := st.SetNodeAccessPathHealth(ctx, "nk_land", transit.Tag, domain.NodeAccessPathHealth{
		State: domain.HealthHealthy, SuccessCount: 3, SampleCount: 3,
		EWMAms: 30, LatencyMS: &lat, CheckedAt: &now, UpdatedAt: now,
	}); err != nil {
		t.Fatal(err)
	}
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	view, err = a.NodeAccess.View(ctx, "nk_land")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.Tag != transit.Tag || view.State != app.NodeAccessStateOptimized {
		t.Fatalf("fresh sample after restart current=%+v state=%s reason=%s want optimized transit", view.Current, view.State, view.ReasonCode)
	}
}
