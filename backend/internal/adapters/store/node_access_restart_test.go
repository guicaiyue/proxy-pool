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
		Mode: domain.EntryModeSpecify, SystemSlot: domain.SystemSlotJapan,
		Listener: domain.ListenerStatus{State: domain.ListenerStopped},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := st.CreateAccount(ctx, domain.Account{
		EntryID: e.ID, Username: "alice", Enabled: true,
		Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_land"},
	}, "pass"); err != nil {
		t.Fatal(err)
	}
	return a
}

// TestNodeAccessRestartAgedTransitUnavailable covers the persisted restart
// case: a 7-day-old successful transit sample is still stored with Stale=false,
// but after the process restarts and the landing's direct probe is down it
// cannot prove the landing reachable. The view shows no current path and an
// unavailable state; a fresh successful sample restores the path.
func TestNodeAccessRestartAgedTransitUnavailable(t *testing.T) {
	ctx := context.Background()
	st, _ := openTestStore(t)
	src := mustCreateSource(t, st, tsrc("test", 1))
	land := trec("nk_land", "Land", "land.example", 443, "pass")
	hop := trec("nk_a", "A", "a.example", 443, "pass")
	land.SourceIDs = []int64{src.ID}
	hop.SourceIDs = []int64{src.ID}
	applySnapshot(t, st, src.ID, []domain.NodeRecord{land, hop}, domain.SourceRunApplied)
	a := newRestartReviewApp(t, st)
	_, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	chains, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var chain domain.Chain
	for _, c := range chains {
		// Discovery now creates a managed chain for every eligible landing;
		// this test is about the landing under the fixed specify account.
		if c.Managed && c.LandingNodeKey == "nk_land" {
			chain = c
		}
	}
	if chain.ID == 0 {
		t.Fatalf("reconcile did not create a managed chain: %+v", chains)
	}
	cands, err := st.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	past := time.Now().UTC().Add(-7 * 24 * time.Hour)
	lat := int64(30)
	var transitKey string
	for _, c := range cands {
		if len(c.Hops) == 2 {
			transitKey = c.PathKey
			if err := st.SetChainCandidateHealth(ctx, chain.ID, c.PathKey, domain.ChainCandidateHealth{
				State: domain.HealthHealthy, SuccessCount: 2, SampleCount: 2,
				EWMAms: 30, LatencyMS: &lat, CheckedAt: &past, UpdatedAt: past,
			}); err != nil {
				t.Fatal(err)
			}
		}
	}
	if transitKey == "" {
		t.Fatal("managed chain has no transit candidate")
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
	view, err := a.NodeAccess.View(ctx, "nk_land")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current != nil || view.State != app.NodeAccessStateUnavailable {
		t.Fatalf("aged sample after restart current=%+v state=%s reason=%s, want unavailable", view.Current, view.State, view.ReasonCode)
	}
	// Control: writing a fresh successful sample lets the same stored chain
	// recover the down landing.
	now := time.Now().UTC()
	if err := st.SetChainCandidateHealth(ctx, chain.ID, transitKey, domain.ChainCandidateHealth{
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
	if view.Current == nil || view.Current.PathKey != transitKey || view.State != app.NodeAccessStateOptimized {
		t.Fatalf("fresh sample after restart current=%+v state=%s reason=%s want optimized transit", view.Current, view.State, view.ReasonCode)
	}
}
