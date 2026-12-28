package store

import (
	"context"
	"testing"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func recheckApp(t *testing.T, keys ...string) (*app.App, *Store) {
	t.Helper()
	st, _ := openTestStore(t)
	src := mustCreateSource(t, st, tsrc("test", 1))
	records := make([]domain.NodeRecord, 0, len(keys))
	for _, k := range keys {
		rec := trec("nk_"+k, k, k+".example", 443, "pass")
		// Discovery only optimizes landings that still have a present source;
		// attach the source ID the way a real source apply does.
		rec.SourceIDs = []int64{src.ID}
		records = append(records, rec)
	}
	applySnapshot(t, st, src.ID, records, domain.SourceRunApplied)
	return newRestartReviewApp(t, st), st
}

func recheckChainCostTotal(t *testing.T, st *Store) int {
	t.Helper()
	rows, err := st.ListChains(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	total := 0
	for _, c := range rows {
		total += domain.NodeChainOutboundCost(c)
	}
	return total
}

// TestNodeAccessReconcileDeleteFailureConverges covers the delete-failure
// contract: a managed chain whose delete fails keeps its row instead of being
// silently dropped, and the next pass after the fault disappears removes it
// and converges. Entries and accounts no longer reference explicit chains
// after the entry-mode removal, so explicit chains no longer consume the
// shared node-access budget; the old budget-pressure setup (64 referenced
// chains leaving room for exactly one managed chain) is replaced by disabling
// the landing, which makes its chain a structural delete.
func TestNodeAccessReconcileDeleteFailureConverges(t *testing.T) {
	ctx := context.Background()
	a, st := recheckApp(t, "land", "a")
	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil || first.Managed != 2 || len(first.Created) != 2 {
		t.Fatalf("first reconcile = %+v err=%v, want managed=2", first, err)
	}
	if got := recheckChainCostTotal(t, st); got > app.NodeChainOutboundBudget {
		t.Fatalf("seed total cost = %d > budget %d", got, app.NodeChainOutboundBudget)
	}

	// Disable the landing so its managed chain becomes a structural delete
	// while the other landing's chain stays usable.
	if _, err := st.UpdateNode(ctx, "nk_land", func(n *domain.Node) error { n.Disabled = true; return nil }); err != nil {
		t.Fatalf("disable landing: %v", err)
	}
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_delete BEFORE DELETE ON chains BEGIN SELECT RAISE(ABORT,'forced delete failure'); END"); err != nil {
		t.Fatal(err)
	}
	sync, reconcileErr := a.NodeAccess.Reconcile(ctx)
	if reconcileErr == nil {
		t.Fatal("reconcile with failing delete returned nil error")
	}
	if len(sync.Created) != 0 || sync.Managed != 2 || len(sync.Removed) != 0 {
		t.Fatalf("failed-delete reconcile = %+v, want no create/remove and actual managed=2", sync)
	}
	if got := recheckChainCostTotal(t, st); got > app.NodeChainOutboundBudget {
		t.Fatalf("reserved cost after failed delete = %d > budget %d", got, app.NodeChainOutboundBudget)
	}

	// Remove the fault: the next pass deletes the stale landing chain and
	// converges on the remaining managed chain.
	if _, err := st.writeDB.ExecContext(ctx, "DROP TRIGGER fail_delete"); err != nil {
		t.Fatal(err)
	}
	final, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile after fault removed: %v", err)
	}
	if final.Managed != 1 || len(final.Created) != 0 || len(final.Removed) != 1 || final.Removed[0] != "nk_land" {
		t.Fatalf("recovery reconcile = %+v, want remove nk_land / managed=1", final)
	}
	rows, err := st.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	var managedLanding domain.NodeKey
	managedCount := 0
	for _, c := range rows {
		if c.Managed && c.Mode == domain.ChainModeNode {
			managedCount++
			managedLanding = c.LandingNodeKey
		}
	}
	if managedCount != 1 || managedLanding != "nk_a" {
		t.Fatalf("managed after recovery count=%d landing=%q, want 1/nk_a", managedCount, managedLanding)
	}
	if got := recheckChainCostTotal(t, st); got > app.NodeChainOutboundBudget {
		t.Fatalf("reserved cost after recovery = %d > budget %d", got, app.NodeChainOutboundBudget)
	}
}
