package store

import (
	"context"
	"fmt"
	"reflect"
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

// TestNodeAccessReconcileDeleteFailureKeepsBudgetAndConverges injects a delete
// failure while a replacement managed chain is planned. The plan must not
// create the new chain with capacity the failed delete did not release; once
// the fault disappears the next Reconcile removes the old landing chain,
// creates the new one, and converges within the budget.
func TestNodeAccessReconcileDeleteFailureKeepsBudgetAndConverges(t *testing.T) {
	ctx := context.Background()
	a, st := recheckApp(t, "land", "a")
	// Explicit reservations leave exactly 8 outbounds for one managed chain.
	for i := 0; i < app.NodeChainOutboundBudget/64; i++ {
		limit := 16
		if i == 0 {
			limit = 14 // 56 + 63*64 = 4088, leaving 8 for one managed chain
		}
		c, err := a.Chains.Create(ctx, app.ChainInput{
			Name: fmt.Sprintf("c%d", i), Mode: domain.ChainModeNode, Enabled: true,
			LandingNodeKey: "nk_land", CandidateLimit: limit, MinHops: 4, MaxHops: 4,
		})
		if err != nil {
			t.Fatalf("create chain %d: %v", i, err)
		}
		id := c.ID
		// Seed the reference directly: the app entry API queues a background
		// discovery wake that would race the explicit budget assertions.
		if _, err := st.CreateEntry(ctx, domain.Entry{
			Name: fmt.Sprintf("port%d", i), Port: 20000 + i, Mode: domain.EntryModeChain,
			Enabled: true, ChainID: &id,
			ListenHost: "127.0.0.1",
			Listener:   domain.ListenerStatus{State: domain.ListenerStopped},
		}); err != nil {
			t.Fatalf("reference chain %d: %v", i, err)
		}
	}
	first, err := a.NodeAccess.Reconcile(ctx)
	if err != nil || first.Managed != 1 || len(first.Created) != 1 {
		t.Fatalf("first reconcile = %+v err=%v, want managed=1", first, err)
	}
	if got := recheckChainCostTotal(t, st); got != app.NodeChainOutboundBudget {
		t.Fatalf("seed total cost = %d, want %d", got, app.NodeChainOutboundBudget)
	}

	// Move the specify account to another landing: Reconcile plans to replace
	// the managed chain under the 8-outbound headroom.
	entries, err := st.ListEntries(ctx)
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range entries {
		if e.Mode != domain.EntryModeSpecify {
			continue
		}
		users, err := st.ListAccounts(ctx, e.ID)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := st.UpdateAccount(ctx, users[0].EntryID, users[0].ID, users[0].Revision, func(acc *domain.Account) error {
			acc.Target = &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_a"}
			return nil
		}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_delete BEFORE DELETE ON chains BEGIN SELECT RAISE(ABORT,'forced delete failure'); END"); err != nil {
		t.Fatal(err)
	}
	sync, reconcileErr := a.NodeAccess.Reconcile(ctx)
	if reconcileErr == nil {
		t.Fatal("reconcile with failing delete returned nil error")
	}
	if len(sync.Created) != 0 || sync.Managed != 1 || len(sync.Removed) != 0 {
		t.Fatalf("failed-delete reconcile = %+v, want no create/remove and actual managed=1", sync)
	}
	if got := recheckChainCostTotal(t, st); got > app.NodeChainOutboundBudget {
		t.Fatalf("reserved cost after failed delete = %d > budget %d", got, app.NodeChainOutboundBudget)
	}

	// Remove the fault: the next pass deletes the old landing chain, creates
	// the new one and stays within the budget.
	if _, err := st.writeDB.ExecContext(ctx, "DROP TRIGGER fail_delete"); err != nil {
		t.Fatal(err)
	}
	final, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile after fault removed: %v", err)
	}
	if final.Managed != 1 || len(final.Created) != 1 || final.Created[0] != "nk_a" || len(final.Removed) != 1 || final.Removed[0] != "nk_land" {
		t.Fatalf("recovery reconcile = %+v, want create nk_a / remove nk_land / managed=1", final)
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

// TestNodeChainShrinkFailurePreservesConfigCandidatesAndBudget: explicit node
// chain configuration and candidate replacement commit atomically under the
// budget gate. A failed shrink leaves the stored limit, revision, candidates,
// refresh time and reserved budget untouched; a later retry succeeds and only
// then can the freed capacity admit a managed chain.
func TestNodeChainShrinkFailurePreservesConfigCandidatesAndBudget(t *testing.T) {
	ctx := context.Background()
	a, st := recheckApp(t, "land", "a", "b", "c", "d")
	var first domain.Chain
	for i := 0; i < app.NodeChainOutboundBudget/64; i++ {
		c, err := a.Chains.Create(ctx, app.ChainInput{
			Name: fmt.Sprintf("chain-%d", i), Mode: domain.ChainModeNode, Enabled: true,
			LandingNodeKey: "nk_land", MinHops: 4, MaxHops: 4, CandidateLimit: 16,
		})
		if err != nil {
			t.Fatalf("create chain %d: %v", i, err)
		}
		if i == 0 {
			first = c
		}
		id := c.ID
		if _, err := st.CreateEntry(ctx, domain.Entry{
			Name: fmt.Sprintf("port-%d", i), Port: 20000 + i, Mode: domain.EntryModeChain,
			Enabled: true, ChainID: &id,
			ListenHost: "127.0.0.1",
			Listener:   domain.ListenerStatus{State: domain.ListenerStopped},
		}); err != nil {
			t.Fatalf("reference chain %d: %v", i, err)
		}
	}
	before, err := st.GetChain(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	beforeCands, err := st.ListChainCandidates(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(beforeCands) != 16 || before.CandidateLimit != 16 {
		t.Fatalf("seed chain = limit %d candidates %d, want 16/16", before.CandidateLimit, len(beforeCands))
	}
	if got := recheckChainCostTotal(t, st); got != app.NodeChainOutboundBudget {
		t.Fatalf("seed reserved cost = %d, want %d", got, app.NodeChainOutboundBudget)
	}
	if _, err := st.writeDB.ExecContext(ctx, "CREATE TRIGGER fail_shrink BEFORE DELETE ON chain_candidates BEGIN SELECT RAISE(ABORT,'forced shrink failure'); END"); err != nil {
		t.Fatal(err)
	}
	newLimit := 2
	if _, err := a.Chains.Update(ctx, first.ID, before.Revision, app.ChainPatch{CandidateLimit: &newLimit}); err == nil {
		t.Fatal("shrink with failing candidate replacement succeeded")
	} else {
		t.Logf("shrink err=%v", err)
	}
	after, err := st.GetChain(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.CandidateLimit != before.CandidateLimit || after.Revision != before.Revision || after.Enabled != before.Enabled || after.Name != before.Name {
		t.Fatalf("failed shrink changed config/revision: before=%+v after=%+v", before, after)
	}
	if after.CandidatesUpdatedAt == nil || before.CandidatesUpdatedAt == nil || !after.CandidatesUpdatedAt.Equal(*before.CandidatesUpdatedAt) {
		t.Fatalf("failed shrink changed candidates_updated_at: before=%v after=%v", before.CandidatesUpdatedAt, after.CandidatesUpdatedAt)
	}
	afterCands, err := st.ListChainCandidates(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(beforeCands, afterCands) {
		t.Fatalf("failed shrink changed candidates:\nbefore=%+v\nafter=%+v", beforeCands, afterCands)
	}
	if got := recheckChainCostTotal(t, st); got != app.NodeChainOutboundBudget {
		t.Fatalf("reserved cost after failed shrink = %d, want %d", got, app.NodeChainOutboundBudget)
	}
	// The budget was not released by the failed shrink: Reconcile cannot add a
	// managed chain yet.
	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Created) != 0 || res.Managed != 0 || len(res.OverBudget) != 5 {
		t.Fatalf("reconcile after failed shrink = %+v, want no created managed chain and 5 over-budget landings", res)
	}
	hasOverBudget := false
	for _, k := range res.OverBudget {
		if k == "nk_land" {
			hasOverBudget = true
		}
	}
	if !hasOverBudget {
		t.Fatalf("reconcile after failed shrink over_budget = %v, want nk_land among waiting landings", res.OverBudget)
	}

	// Remove the fault: retry succeeds, the limit shrinks, and only now can the
	// freed budget admit one managed chain.
	if _, err := st.writeDB.ExecContext(ctx, "DROP TRIGGER fail_shrink"); err != nil {
		t.Fatal(err)
	}
	retried, err := a.Chains.Update(ctx, first.ID, before.Revision, app.ChainPatch{CandidateLimit: &newLimit})
	if err != nil {
		t.Fatalf("retry shrink: %v", err)
	}
	if retried.CandidateLimit != 2 || retried.Revision == before.Revision {
		t.Fatalf("retry result = limit %d revision %q (before %q), want limit 2 and a new revision", retried.CandidateLimit, retried.Revision, before.Revision)
	}
	retriedCands, err := st.ListChainCandidates(ctx, first.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(retriedCands) == 0 || len(retriedCands) > 2 {
		t.Fatalf("retried candidates = %d, want 1..2 for candidate_limit=2", len(retriedCands))
	}
	if got := recheckChainCostTotal(t, st); got != 64*64-56 {
		t.Fatalf("reserved cost after shrink = %d, want %d", got, 64*64-56)
	}
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatalf("reconcile after shrink: %v", err)
	}
	if res.Managed != 5 || len(res.Created) != 5 {
		t.Fatalf("reconcile after successful shrink = %+v, want all five eligible landings managed", res)
	}
	hasCreated := false
	for _, k := range res.Created {
		if k == "nk_land" {
			hasCreated = true
		}
	}
	if !hasCreated {
		t.Fatalf("reconcile after successful shrink created = %v, want nk_land among them", res.Created)
	}
	if got := recheckChainCostTotal(t, st); got != 4080 || got > app.NodeChainOutboundBudget {
		t.Fatalf("reserved cost after managed creation = %d, want 4080 <= %d", got, app.NodeChainOutboundBudget)
	}
}
