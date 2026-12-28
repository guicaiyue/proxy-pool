package app

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// --- minimal account/entry writes used by the budget regression test ------
// memStore intentionally embeds Store and implements only what earlier tests
// exercised; these additions keep the test self-contained and in-memory.

func (s *memStore) CreateEntry(ctx context.Context, e domain.Entry) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	var maxID int64
	for _, row := range s.entries {
		if row.ID > maxID {
			maxID = row.ID
		}
	}
	e.ID = maxID + 1
	e.Revision = "1"
	s.entries = append(s.entries, e)
	return e, nil
}

func (s *memStore) UpdateEntry(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Entry) error) (domain.Entry, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	for i := range s.entries {
		if s.entries[i].ID != id {
			continue
		}
		if expectRevision != "" && expectRevision != s.entries[i].Revision {
			return domain.Entry{}, &domain.PreconditionError{Revision: s.entries[i].Revision}
		}
		e := s.entries[i]
		if err := mutate(&e); err != nil {
			return domain.Entry{}, err
		}
		if err := e.Validate(); err != nil {
			return domain.Entry{}, err
		}
		s.entries[i] = e
		return e, nil
	}
	return domain.Entry{}, domain.ErrNotFound
}

func (s *memStore) GetAccount(ctx context.Context, entryID, id int64) (domain.Account, error) {
	for _, a := range s.accounts[entryID] {
		if a.ID == id {
			return a, nil
		}
	}
	return domain.Account{}, domain.ErrNotFound
}

func (s *memStore) CreateAccount(ctx context.Context, a domain.Account, password string) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.accounts[a.EntryID]
	var maxID int64
	for _, row := range list {
		if row.ID > maxID {
			maxID = row.ID
		}
	}
	a.ID = maxID + 1
	a.Revision = "1"
	s.accounts[a.EntryID] = append(list, a)
	return a, nil
}

func (s *memStore) UpdateAccount(ctx context.Context, entryID, id int64, expectRevision string, mutate func(*domain.Account) error) (domain.Account, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	list := s.accounts[entryID]
	for i := range list {
		if list[i].ID != id {
			continue
		}
		if expectRevision != "" && expectRevision != list[i].Revision {
			return domain.Account{}, &domain.PreconditionError{Revision: list[i].Revision}
		}
		a := list[i]
		if err := mutate(&a); err != nil {
			return domain.Account{}, err
		}
		if err := a.Validate(); err != nil {
			return domain.Account{}, err
		}
		list[i] = a
		s.accounts[entryID] = list
		return a, nil
	}
	return domain.Account{}, domain.ErrNotFound
}

// TestNodeAccessGainRequiresFreshSuccessfulSides covers the node-detail gain:
// only two recent successful samples from the same validity rule are
// comparable. A failed direct probe (even with an old EWMA), an explicitly
// stale direct sample, an aged direct sample and an aged transit sample all
// produce null gain, while a fresh direct vs fresh transit produces the
// expected difference. Stale/aged reasons explain why the gain is absent.
func TestNodeAccessGainRequiresFreshSuccessfulSides(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_c"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", clock.now)
	directKey, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directKey == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit: direct=%q transit=%v", directKey, transits)
	}
	transitKey := transits[0]
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	_ = clock
	// newNodeProbeApp uses its own fixed clock (2026-12-19 02:00 UTC).
	appClock := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	now := appClock
	policy := domain.DefaultProbePolicy()

	successAt := func(at time.Time) domain.ChainCandidateHealth {
		return applyChainCandidateProbe(domain.ChainCandidateHealth{}, ProbeOutcome{OK: true, LatencyMS: 280}, at, policy)
	}
	failed := applyChainCandidateProbe(successAt(now.Add(-time.Hour)), ProbeOutcome{OK: false, Error: "timeout"}, now, policy)
	if failed.State != domain.HealthDegraded || failed.EWMAms == 0 {
		t.Fatalf("failed fixture state=%s EWMA=%v, want degraded with old EWMA", failed.State, failed.EWMAms)
	}
	stale := successAt(now.Add(-time.Hour))
	stale = markNodeCandidateStale(stale, now, 5*time.Minute)
	if !stale.Stale {
		t.Fatal("stale fixture not marked stale")
	}
	old := now.Add(-7 * 24 * time.Hour)
	aged := domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: func() *int64 { v := int64(280); return &v }(),
		EWMAms: 280, P95ms: 280, SampleCount: 2, SuccessCount: 2, CheckedAt: &old, UpdatedAt: old,
	}
	freshTransit := nodeAccessHealth(40, now)

	cases := []struct {
		name       string
		direct     domain.ChainCandidateHealth
		transit    domain.ChainCandidateHealth
		wantGain   *float64
		wantReason string
		wantDetail string
		wantStale  string
	}{
		{"fresh both", successAt(now), freshTransit, floatPtr(240), NodeAccessReasonTransitFaster, "", ""},
		{"failed direct", failed, freshTransit, nil, NodeAccessReasonDirectUnavailable, "直连不可用", ""},
		{"stale direct", stale, freshTransit, nil, NodeAccessReasonDirectUnmeasured, "过期", "direct"},
		{"aged direct", aged, freshTransit, nil, NodeAccessReasonDirectUnmeasured, "过期", "direct"},
		{"aged transit", successAt(now), aged, nil, NodeAccessReasonDirectFaster, "", "transit"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store.candidateHealth[chain.ID] = domain.PathHealthIndex{directKey: tc.direct, transitKey: tc.transit}
			view, err := a.NodeAccess.View(ctx, "nk_l")
			if err != nil {
				t.Fatal(err)
			}
			if tc.wantGain == nil {
				if view.GainMS != nil || view.GainPercent != nil {
					t.Fatalf("gain = %v/%v, want null/null", view.GainMS, view.GainPercent)
				}
			} else if view.GainMS == nil || *view.GainMS != *tc.wantGain {
				t.Fatalf("gain = %v, want %v", view.GainMS, *tc.wantGain)
			}
			if view.ReasonCode != tc.wantReason {
				t.Fatalf("reason = %s, want %s", view.ReasonCode, tc.wantReason)
			}
			if tc.wantDetail != "" && !strings.Contains(view.Detail, tc.wantDetail) {
				t.Fatalf("detail = %q, want substring %q", view.Detail, tc.wantDetail)
			}
			if tc.wantStale == "direct" {
				if view.Direct == nil || !view.Direct.Stale {
					t.Fatalf("direct stale flag = %+v, want stale", view.Direct)
				}
			}
			if tc.wantStale == "transit" {
				found := false
				for _, c := range view.Candidates {
					if c.PathKey == transitKey {
						found = true
						if !c.Health.Stale {
							t.Fatalf("transit candidate not marked stale: %+v", c)
						}
					}
				}
				if !found {
					t.Fatalf("transit candidate missing from view: %+v", view.Candidates)
				}
			}
		})
	}
}

func floatPtr(v float64) *float64 { return &v }

// TestNodeAccessViewRejectsAgedTransitPathWhenLandingDown: the view shares the
// sample freshness window. An aged transit sample (not flagged stale) cannot
// keep or prove a down landing reachable, including when the runtime reports it
// as the current path key.
func TestNodeAccessViewRejectsAgedTransitPathWhenLandingDown(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	clock := &fixedClock{now: time.Date(2026, 12, 25, 12, 0, 0, 0, time.UTC)}
	chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", clock.now)
	directKey, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directKey == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit")
	}
	transitKey := transits[0]
	rtEngine := &nodeAccessViewEngine{fakeEngine: &fakeEngine{}, chainID: chain.ID, currentPathKey: transitKey, ready: map[string]bool{directKey: true, transitKey: true}}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), rtEngine)
	now := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	old := now.Add(-7 * 24 * time.Hour)
	aged := nodeAccessHealth(40, old)
	aged.Stale = false
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3},
		transitKey: aged,
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current != nil || view.State != NodeAccessStateUnavailable {
		t.Fatalf("aged transit current=%+v state=%s, want unavailable", view.Current, view.State)
	}
	if len(view.Candidates) == 0 {
		t.Fatal("candidates missing")
	}
	for _, c := range view.Candidates {
		if c.PathKey == transitKey && !c.Health.Stale {
			t.Fatalf("aged transit candidate not shown stale: %+v", c)
		}
	}
	// A fresh successful transit sample restores the path (control).
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{
		directKey:  {State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3},
		transitKey: nodeAccessHealth(40, now),
	}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.PathKey != transitKey || view.State != NodeAccessStateOptimized {
		t.Fatalf("fresh transit current=%+v state=%s, want optimized transit", view.Current, view.State)
	}
}

// TestNodeAccessManagedNameIsolationAndActualCount: a user chain named
// "node-access:<landing>" must not block managed-chain creation, managed rows
// use a reserved internal key while API reads keep the product name, user
// chains are never overwritten/deleted, and Reconcile reports the managed
// chains that actually exist after pruning.
func TestNodeAccessManagedNameIsolationAndActualCount(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	for i := range store.configs {
		if store.configs[i].Key != "nk_l" {
			store.configs[i].SourceIDs = nil
		}
	}
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	a := newTestApp(t, store, &fakeEngine{})

	user, err := a.Chains.Create(ctx, ChainInput{Name: "node-access:nk_l", Enabled: true, Mode: domain.ChainModeFixed, Hops: []domain.NodeKey{"nk_a"}})
	if err != nil {
		t.Fatalf("create user chain with matching display name: %v", err)
	}
	// Reserved internal namespace is rejected for user-created chains.
	if _, err := a.Chains.Create(ctx, ChainInput{Name: nodeAccessInternalName("nk_evil"), Enabled: true, Mode: domain.ChainModeFixed, Hops: []domain.NodeKey{"nk_a"}}); err == nil || !hasErrorCode(err, CodeValidationFailed) {
		t.Fatalf("reserved internal name create err = %v, want validation error", err)
	}

	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(res.Created) != 1 || res.Created[0] != "nk_l" || res.Managed != 1 {
		t.Fatalf("first reconcile = %+v, want created nk_l and managed=1", res)
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if !view.Managed || view.ChainID == nil {
		t.Fatalf("view managed=%v chain=%v, want managed chain", view.Managed, view.ChainID)
	}
	// The user chain is untouched and still visible; the managed row uses its
	// own internal name but displays the product name.
	afterUser, err := store.GetChain(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterUser.Managed || afterUser.Name != "node-access:nk_l" || afterUser.Mode != domain.ChainModeFixed || afterUser.ID != user.ID {
		t.Fatalf("user chain changed: %+v", afterUser)
	}
	managed, err := store.GetChain(ctx, *view.ChainID)
	if err != nil {
		t.Fatal(err)
	}
	if !managed.Managed || managed.ID == user.ID {
		t.Fatalf("managed row = %+v, want distinct managed chain", managed)
	}
	if managed.Name != nodeAccessInternalName("nk_l") || ChainDisplayName(managed) != "node-access:nk_l" {
		t.Fatalf("managed name internal=%q display=%q", managed.Name, ChainDisplayName(managed))
	}
	if ChainDisplayName(user) != "node-access:nk_l" {
		t.Fatalf("user display name = %q", ChainDisplayName(user))
	}

	// A second reconcile keeps the managed chain and counts it once.
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Managed != 1 || len(res.Created) != 0 || len(res.Failed) != 0 {
		t.Fatalf("second reconcile = %+v, want stable managed=1", res)
	}

	// Disabling the landing prunes the managed chain; Managed counts actual
	// rows after pruning (0), and the user's same-named chain is never touched.
	for i := range store.configs {
		if store.configs[i].Key == "nk_l" {
			store.configs[i].Disabled = true
		}
	}
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Managed != 0 {
		t.Fatalf("reconcile after landing disabled managed=%d, want 0 actual managed chains", res.Managed)
	}
	if _, err := store.GetChain(ctx, *view.ChainID); err == nil {
		t.Fatalf("managed chain was not pruned after landing disabled")
	}
	if after, err := store.GetChain(ctx, user.ID); err != nil || after.Name != "node-access:nk_l" {
		t.Fatalf("user chain removed/altered during pruning: %+v err=%v", after, err)
	}
}

// TestNodeChainReferenceWritesShareBudget: every write that adds an explicit
// node-chain reference is checked under the shared budget gate, duplicates
// count once, and a rejected write is not committed. The fixture keeps one
// managed chain (cost 8) plus 63 referenced explicit chains (63*64) at
// 4040/4096, so any new distinct reference exceeds the cap.
func TestNodeChainReferenceWritesShareBudget(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	for i := range store.configs {
		if store.configs[i].Key != "nk_l" {
			store.configs[i].SourceIDs = nil
		}
	}
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Port: 1080, Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	a := newTestApp(t, store, &fakeEngine{})
	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil || res.Managed != 1 {
		t.Fatalf("seed reconcile = %+v err=%v, want one managed chain", res, err)
	}

	const perChainCost = 64
	maxRefs := (NodeChainOutboundBudget - 8) / perChainCost // 63 explicit refs with managed
	chains := make([]domain.Chain, 0, maxRefs+2)
	for i := 0; i < maxRefs+2; i++ {
		c, err := store.CreateChain(ctx, domain.Chain{
			Name: fmt.Sprintf("explicit-%d", i), Enabled: true, Mode: domain.ChainModeNode,
			LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 4, CandidateLimit: 16,
		})
		if err != nil {
			t.Fatal(err)
		}
		chains = append(chains, c)
	}
	for i := 0; i < maxRefs; i++ {
		id := chains[i].ID
		if _, err := a.Entries.Create(ctx, EntryInput{Name: fmt.Sprintf("port-%d", i), Port: 20000 + i, Mode: domain.EntryModeChain, Enabled: true, ChainID: &id}); err != nil {
			t.Fatalf("reference %d within budget: %v", i, err)
		}
	}
	// The next distinct reference exceeds the shared budget and is not
	// committed.
	beforeEntries := len(store.entries)
	over := chains[maxRefs].ID
	_, err = a.Entries.Create(ctx, EntryInput{Name: "over-budget", Port: 21000, Mode: domain.EntryModeChain, Enabled: true, ChainID: &over})
	if err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("over-budget reference err = %v, want conflict", err)
	}
	if got := len(store.entries); got != beforeEntries {
		t.Fatalf("rejected entry commit changed entries: %d -> %d", beforeEntries, got)
	}
	// A duplicate reference to an already referenced chain is free.
	dupID := chains[0].ID
	dupEntry, err := a.Entries.Create(ctx, EntryInput{Name: "duplicate-ref", Port: 21001, Mode: domain.EntryModeChain, Enabled: true, ChainID: &dupID})
	if err != nil {
		t.Fatalf("duplicate reference rejected: %v", err)
	}
	// Updating an entry so it adds a new distinct reference is also rejected;
	// the duplicate keeps chain[0] referenced, so the old reference is not freed.
	curDup, err := store.GetEntry(ctx, dupEntry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Entries.Update(ctx, dupEntry.ID, curDup.Revision, EntryPatch{ChainID: &over}); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("over-budget entry update err = %v, want conflict", err)
	}
	afterDup, err := store.GetEntry(ctx, dupEntry.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterDup.ChainID == nil || *afterDup.ChainID != dupID {
		t.Fatalf("rejected entry update was committed: %+v", afterDup)
	}

	// Account writes follow the same budget rule.
	randomEntry, err := a.Entries.Create(ctx, EntryInput{Name: "random", Port: 21002, Mode: domain.EntryModeRandom, Enabled: true})
	if err != nil {
		t.Fatal(err)
	}
	targetFor := func(id int64) *domain.AccountTarget {
		return &domain.AccountTarget{Kind: domain.TargetKindChain, ChainID: &id}
	}
	// Duplicate reference (chain[1] is already referenced) is free.
	acc, err := a.Accounts.Create(ctx, randomEntry.ID, AccountInput{Username: "u1", Enabled: true, Target: targetFor(chains[1].ID)})
	if err != nil {
		t.Fatalf("duplicate account reference rejected: %v", err)
	}
	// New distinct reference exceeds the budget.
	if _, err := a.Accounts.Create(ctx, randomEntry.ID, AccountInput{Username: "u2", Enabled: true, Target: targetFor(over)}); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("over-budget account create err = %v, want conflict", err)
	}
	// Account update from a duplicate reference to a new distinct chain is
	// rejected because chain[1] stays referenced by the entry entries.
	if _, err := a.Accounts.Update(ctx, randomEntry.ID, acc.ID, acc.Revision, AccountPatch{Target: targetFor(over)}); err == nil || !hasErrorCode(err, CodeConflict) {
		t.Fatalf("over-budget account update err = %v, want conflict", err)
	}
	afterAcc, err := a.Accounts.Get(ctx, randomEntry.ID, acc.ID)
	if err != nil {
		t.Fatal(err)
	}
	if afterAcc.Target == nil || afterAcc.Target.ChainID == nil || *afterAcc.Target.ChainID != chains[1].ID {
		t.Fatalf("rejected account update was committed: %+v", afterAcc)
	}

	// Reconcile keeps the managed chain within the shared budget and reports
	// the actual managed count.
	res, err = a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Managed != 1 || len(res.Removed) != 0 || len(res.OverBudget) != 0 {
		t.Fatalf("reconcile at budget = %+v, want managed=1 kept within budget", res)
	}
}

// TestNodeAccessReservedNameExistingUserChainAvoided models an older database
// that already contains a user chain in the reserved managed namespace. That
// record must remain disableable/editable without renaming, new user chains
// still cannot enter the namespace, and Reconcile stably falls back to a
// suffixed internal key without overwriting, deleting, or renaming the user
// chain.
func TestNodeAccessReservedNameExistingUserChainAvoided(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	// Only nk_l is an eligible landing in this fixture; the other nodes keep
	// their roles as transit candidates but carry no source.
	for i := range store.configs {
		if store.configs[i].Key != "nk_l" {
			store.configs[i].SourceIDs = nil
		}
	}
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Port: 1080, Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	oldReserved := "__node_access__:nk_l"
	user, err := store.CreateChain(ctx, domain.Chain{Name: oldReserved, Enabled: true, Mode: domain.ChainModeFixed, Hops: []domain.NodeKey{"nk_a"}})
	if err != nil {
		t.Fatalf("seed prior-version user chain: %v", err)
	}
	a := newTestApp(t, store, &fakeEngine{})
	if _, err := a.Chains.Create(ctx, ChainInput{Name: oldReserved, Mode: domain.ChainModeFixed, Enabled: true, Hops: []domain.NodeKey{"nk_a"}}); err == nil || !hasErrorCode(err, CodeValidationFailed) {
		t.Fatalf("new reserved user chain err = %v, want validation", err)
	}
	var managedID int64
	for round := 0; round < 2; round++ {
		res, err := a.NodeAccess.Reconcile(ctx)
		if err != nil {
			t.Fatalf("round %d reconcile: %v", round, err)
		}
		if res.Managed != 1 {
			t.Fatalf("round %d managed = %d (created=%v failed=%v), want 1", round, res.Managed, res.Created, res.Failed)
		}
		afterUser, err := store.GetChain(ctx, user.ID)
		if err != nil {
			t.Fatalf("round %d user chain missing: %v", round, err)
		}
		if afterUser.Name != oldReserved || afterUser.Mode != domain.ChainModeFixed || afterUser.Managed {
			t.Fatalf("round %d user chain changed: %+v", round, afterUser)
		}
		chains, err := store.ListChains(ctx)
		if err != nil {
			t.Fatal(err)
		}
		var managed *domain.Chain
		for i := range chains {
			if chains[i].Managed && chains[i].LandingNodeKey == "nk_l" {
				c := chains[i]
				managed = &c
			}
		}
		if managed == nil {
			t.Fatalf("round %d managed chain missing: %+v", round, chains)
		}
		if managed.ID == user.ID {
			t.Fatalf("round %d managed reused the user chain row", round)
		}
		if managed.Name != nodeAccessInternalName("nk_l")+"#2" {
			t.Fatalf("round %d managed internal name = %q, want stable #2 fallback", round, managed.Name)
		}
		if ChainDisplayName(*managed) != "node-access:nk_l" {
			t.Fatalf("round %d managed display name = %q", round, ChainDisplayName(*managed))
		}
		managedID = managed.ID
	}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if !view.Managed || view.ChainID == nil || *view.ChainID != managedID {
		t.Fatalf("view managed=%v chain=%v, want managed id %d", view.Managed, view.ChainID, managedID)
	}

	// Existing reserved-name record can be disabled without renaming.
	cur, err := store.GetChain(ctx, user.ID)
	if err != nil {
		t.Fatal(err)
	}
	disabled := false
	if _, err := a.Chains.Update(ctx, user.ID, cur.Revision, ChainPatch{Enabled: &disabled}); err != nil {
		t.Fatalf("disable existing reserved-name record: %v", err)
	}
	// Renaming into the reserved namespace is still rejected; renaming out is
	// allowed and does not disturb the managed chain's stable internal key.
	otherReserved := "__node_access__:elsewhere"
	if _, err := a.Chains.Update(ctx, user.ID, cur.Revision, ChainPatch{Name: &otherReserved}); err == nil || !hasErrorCode(err, CodeValidationFailed) {
		t.Fatalf("rename existing record into reserved namespace err = %v, want validation", err)
	}
	normal := "renamed-user-chain"
	renamed, err := a.Chains.Update(ctx, user.ID, cur.Revision, ChainPatch{Name: &normal})
	if err != nil {
		t.Fatalf("rename existing record out of reserved namespace: %v", err)
	}
	if renamed.Name != normal {
		t.Fatalf("renamed chain name = %q, want %q", renamed.Name, normal)
	}
	res, err := a.NodeAccess.Reconcile(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Managed != 1 {
		t.Fatalf("managed after user rename = %d, want 1", res.Managed)
	}
	afterManaged, err := store.GetChain(ctx, managedID)
	if err != nil {
		t.Fatal(err)
	}
	if afterManaged.Name != nodeAccessInternalName("nk_l")+"#2" {
		t.Fatalf("managed internal name drifted after user rename: %q", afterManaged.Name)
	}
}

// TestNodeAccessViewSampleTTLFollowsLandingTier: the detail view uses the
// tier-derived candidate lifetime (T1 180s, T2 900s) rather than the global
// settings probe interval. A 200s-old transit sample is expired for a T1
// landing but still fresh for a T2 landing; a down landing is rejected in the
// first case and recovered in the second.
func TestNodeAccessViewSampleTTLFollowsLandingTier(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthDown}
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
	store.entries = []domain.Entry{{ID: 1, Name: "spec", Enabled: true, Mode: domain.EntryModeSpecify}}
	store.accounts[1] = []domain.Account{{ID: 1, EntryID: 1, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
	// newNodeProbeApp uses this fixed clock; seed and sample times follow it.
	appNow := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", appNow)
	directKey, transits := nodeAccessCandidateKeys(cands, "nk_l")
	if directKey == "" || len(transits) == 0 {
		t.Fatalf("candidate shape missing direct/transit")
	}
	// Sample is 200s old: inside T2's 900s window, outside T1's 180s window.
	checked := appNow.Add(-200 * time.Second)
	lat := int64(30)
	transit := domain.ChainCandidateHealth{State: domain.HealthHealthy, SuccessCount: 2, SampleCount: 2, EWMAms: 30, LatencyMS: &lat, CheckedAt: &checked, UpdatedAt: checked}
	directDown := domain.ChainCandidateHealth{State: domain.HealthDown, FailureCount: 3, ConsecutiveFailures: 3, CheckedAt: &appNow, UpdatedAt: appNow}
	store.candidateHealth[chain.ID] = domain.PathHealthIndex{directKey: directDown, transits[0]: transit}
	a, _ := newNodeProbeApp(t, store, newNodeFakeProber(), &fakeEngine{})
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierHigh}
	view, err := a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current != nil || view.State != NodeAccessStateUnavailable {
		t.Fatalf("T1 200s-old sample current=%+v state=%s, want unavailable (TTL 180s)", view.Current, view.State)
	}
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	view, err = a.NodeAccess.View(ctx, "nk_l")
	if err != nil {
		t.Fatal(err)
	}
	if view.Current == nil || view.Current.PathKey != transits[0] || view.State != NodeAccessStateOptimized {
		t.Fatalf("T2 200s-old sample current=%+v state=%s, want optimized transit (TTL 900s)", view.Current, view.State)
	}
}

// TestNodeAccessProbeRecoveryFollowsTierSchedule runs continuous production
// tier probes (short and default probe interval settings) for T1, T2 and a
// managed T3 landing scheduled at T2. The down landing stays recovered through
// every scheduled round, and after scheduling stops beyond the tier sample TTL
// the old success evidence is rejected again.
func TestNodeAccessProbeRecoveryFollowsTierSchedule(t *testing.T) {
	ctx := context.Background()
	base := time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)
	cases := []struct {
		name     string
		tier     domain.NodeTier
		sched    domain.NodeTier
		probeSec int
		ttl      time.Duration
	}{
		{"T1 short", domain.NodeTierHigh, domain.NodeTierHigh, 60, 180 * time.Second},
		{"T2 short", domain.NodeTierNormal, domain.NodeTierNormal, 60, 900 * time.Second},
		{"managed T3 short", domain.NodeTierBad, domain.NodeTierNormal, 60, 900 * time.Second},
		{"T1 default", domain.NodeTierHigh, domain.NodeTierHigh, 300, 180 * time.Second},
		{"T2 default", domain.NodeTierNormal, domain.NodeTierNormal, 300, 900 * time.Second},
		{"managed T3 default", domain.NodeTierBad, domain.NodeTierNormal, 300, 900 * time.Second},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			store := newMemStore()
			store.settings.ProbeIntervalS = tc.probeSec
			store.settings.AutoChainProbeIntervalS = 0
			store.configs = nodeTestConfigs()
			store.health["nk_l"] = domain.Health{State: domain.HealthDown}
			store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
			store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: tc.tier}
			prober := newNodeFakeProber()
			chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", nodeChainTestRefreshAt)
			var direct domain.ChainCandidate
			transitCount := 0
			for _, c := range cands {
				if len(c.Hops) == 1 {
					direct = c
				} else {
					transitCount++
				}
			}
			if direct.PathKey == "" || transitCount == 0 {
				t.Fatalf("candidate shape missing direct/transit: %+v", cands)
			}
			directTag := domain.AutoChainTerminalTag(chain.ID, direct.Slot, len(direct.Hops))
			a, clock := newNodeProbeApp(t, store, prober, &fakeEngine{})
			pauseNodeAccessWake(a)
			if a.Probes == nil {
				t.Fatal("ProbeService missing")
			}
			clock.now = base
			interval := domain.NodeChainTierInterval(tc.sched)
			tick := domain.NodeChainTierTick(tc.sched)
			stepsPerRound := int(interval / tick)
			if stepsPerRound < 1 {
				stepsPerRound = 1
			}
			for round := 0; round < 3; round++ {
				for i := 0; i < stepsPerRound; i++ {
					clock.now = clock.now.Add(tick)
					prober.outcomes[directTag] = ProbeOutcome{OK: false, Error: "timeout", At: clock.now}
					for _, c := range cands {
						if len(c.Hops) > 1 {
							prober.outcomes[domain.AutoChainTerminalTag(chain.ID, c.Slot, len(c.Hops))] = ProbeOutcome{OK: true, LatencyMS: 40, At: clock.now}
						}
					}
					if err := a.Probes.ProbeNodeChainsForTier(ctx, tc.sched); err != nil {
						t.Fatalf("round %d tick %d: %v", round, i, err)
					}
				}
				view, err := a.NodeAccess.View(ctx, "nk_l")
				if err != nil {
					t.Fatal(err)
				}
				if view.State != NodeAccessStateOptimized || view.Current == nil {
					t.Fatalf("round %d view = %s current=%+v, want optimized transit", round, view.State, view.Current)
				}
			}
			// Confirm scheduling actually refreshed successful transit samples
			// across multiple rounds (the probes rotate among the transit
			// candidates).
			health, err := store.GetChainCandidateHealth(ctx, chain.ID)
			if err != nil {
				t.Fatal(err)
			}
			totalSuccess := 0
			var latest time.Time
			for _, c := range cands {
				if len(c.Hops) == 1 {
					continue
				}
				h := health[c.PathKey]
				totalSuccess += h.SuccessCount
				if h.CheckedAt != nil && h.CheckedAt.After(latest) {
					latest = *h.CheckedAt
				}
			}
			if totalSuccess < 3 || latest.IsZero() {
				t.Fatalf("continuous probes did not refresh transit samples: successes=%d latest=%v", totalSuccess, latest)
			}
			// Stop scheduling: once every transit sample is older than the
			// tier TTL the down landing must no longer be recovered by old
			// success evidence.
			clock.now = latest.Add(tc.ttl + 10*time.Second)
			view, err := a.NodeAccess.View(ctx, "nk_l")
			if err != nil {
				t.Fatal(err)
			}
			if view.Current != nil || view.State != NodeAccessStateUnavailable {
				t.Fatalf("after scheduling stopped view current=%+v state=%s, want unavailable", view.Current, view.State)
			}
		})
	}
}

// TestNodeAccessProbeSlotsExcludeUnreferencedChains: unreferenced explicit
// chains have no probe time and sort ahead of real work; they must be filtered
// out after the reference snapshot is loaded, before the per-tick cap is
// applied, or a crowded slot starves the managed chain until its TTL expires.
func TestNodeAccessProbeSlotsExcludeUnreferencedChains(t *testing.T) {
	for _, idleCount := range []int{31, 32} {
		t.Run(fmt.Sprint(idleCount), func(t *testing.T) {
			ctx := context.Background()
			store := newMemStore()
			store.configs = nodeTestConfigs()
			store.health["nk_l"] = domain.Health{State: domain.HealthDown}
			store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
			store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierBad}
			prober := newNodeFakeProber()
			a, clock := newNodeProbeApp(t, store, prober, &fakeEngine{})
			pauseNodeAccessWake(a)
			tier := domain.NodeTierNormal
			interval := domain.NodeChainTierInterval(tier)
			tick := domain.NodeChainTierTick(tier)
			ids := nodeChainIDsSameSlot(t, interval, tick, nodeChainMaxDuePerTick+1)
			for i := 0; i < idleCount; i++ {
				createNodeProbeChainWithID(t, store, clock, ids[i], fmt.Sprintf("idle-%d", i), 1, 2, 2)
				store.chains[i].LandingNodeKey = "nk_b"
				if _, err := replaceNodeChainCandidates(ctx, store, store.chains[i], clock.now); err != nil {
					t.Fatal(err)
				}
			}
			store.chainSeq = ids[nodeChainMaxDuePerTick] - 1
			chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", nodeChainTestRefreshAt)
			if chain.ID != ids[nodeChainMaxDuePerTick] {
				t.Fatalf("unexpected managed id %d", chain.ID)
			}
			for _, c := range cands {
				if len(c.Hops) == 1 {
					prober.outcomes[domain.AutoChainTerminalTag(chain.ID, c.Slot, 1)] = ProbeOutcome{OK: false, Error: "timeout"}
				}
			}
			advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, time.Time{})
			for i := 0; i <= 120; i++ {
				if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
					t.Fatal(err)
				}
				view, err := a.NodeAccess.View(ctx, "nk_l")
				if err != nil {
					t.Fatal(err)
				}
				if i == 120 && view.State != NodeAccessStateOptimized {
					t.Fatalf("continuous T2 tick with %d unreferenced same-slot chains starved managed transit: state=%s", idleCount, view.State)
				}
				clock.now = clock.now.Add(tick)
			}
		})
	}
}

// TestNodeChainTierProbeCapPrioritizesOldestMeasured: when real referenced
// demand in one tick exceeds nodeChainMaxDuePerTick, the oldest measured (or
// never-measured) chains are processed first, so repeated ticks cannot starve
// one chain behind fresher ones.
func TestNodeChainTierProbeCapPrioritizesOldestMeasured(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	tier := domain.NodeTierNormal
	interval := domain.NodeChainTierInterval(tier)
	tick := domain.NodeChainTierTick(tier)
	ids := nodeChainIDsSameSlot(t, interval, tick, nodeChainMaxDuePerTick+5)
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for i, id := range ids {
		createNodeProbeChainWithID(t, store, clock, id, fmt.Sprintf("due-%d", i), 1, 2, 2)
		chainID := id
		store.entries = append(store.entries, domain.Entry{ID: int64(i + 1), Name: fmt.Sprintf("e%d", i), Mode: domain.EntryModeChain, ChainID: &chainID})
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: store}, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	advanceFixedClockToNodeChainDue(clock, ids[0], interval, tick, time.Time{})
	oldTimes := make(map[int64]time.Time, len(ids))
	for i, id := range ids {
		old := clock.now.Add(-time.Duration(600+i*10) * time.Second)
		if err := store.SetChainHealth(ctx, id, domain.Health{State: domain.HealthHealthy, CheckedAt: &old}); err != nil {
			t.Fatal(err)
		}
		oldTimes[id] = old
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
		t.Fatal(err)
	}
	// The 32 oldest are indices 5..36 (i=36 is 960s old, i=0 is 600s old).
	expectedProbed := make(map[int64]bool, nodeChainMaxDuePerTick)
	for i := len(ids) - nodeChainMaxDuePerTick; i < len(ids); i++ {
		expectedProbed[ids[i]] = true
	}
	probed := 0
	for i, id := range ids {
		stored, err := store.GetChain(ctx, id)
		if err != nil {
			t.Fatal(err)
		}
		if stored.Health.CheckedAt == nil {
			t.Fatalf("chain %d has no checked_at", id)
		}
		if expectedProbed[id] {
			probed++
			if !stored.Health.CheckedAt.After(oldTimes[id]) {
				t.Fatalf("oldest chain %d was not probed: checked_at=%v old=%v", id, stored.Health.CheckedAt, oldTimes[id])
			}
		} else {
			if !stored.Health.CheckedAt.Equal(oldTimes[id]) {
				t.Fatalf("newer chain %d was probed ahead of an older one (i=%d checked_at=%v old=%v)", id, i, stored.Health.CheckedAt, oldTimes[id])
			}
		}
	}
	if probed != nodeChainMaxDuePerTick {
		t.Fatalf("probed chains = %d, want %d", probed, nodeChainMaxDuePerTick)
	}
	if got := prober.callCount(); got != nodeChainMaxDuePerTick*2 {
		t.Fatalf("prober calls = %d, want %d", got, nodeChainMaxDuePerTick*2)
	}
}

// newLegacyOverBudgetStore seeds an old-database state directly through the
// store: 66 enabled referenced node chains (66 x 64 = 4224 > 4096). The
// budget gate is intentionally bypassed because the state predates it.
func newLegacyOverBudgetStore(t *testing.T) (*memStore, []domain.Chain, []domain.Entry) {
	t.Helper()
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chains := make([]domain.Chain, 0, 66)
	entries := make([]domain.Entry, 0, 66)
	for i := 0; i < 66; i++ {
		c, err := store.CreateChain(ctx, domain.Chain{
			Name: fmt.Sprintf("legacy-%d", i), Enabled: true, Mode: domain.ChainModeNode,
			LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 4, CandidateLimit: 16,
		})
		if err != nil {
			t.Fatal(err)
		}
		id := c.ID
		chains = append(chains, c)
		entries = append(entries, domain.Entry{
			ID: int64(i + 1), Name: fmt.Sprintf("legacy-entry-%d", i), ListenHost: "127.0.0.1",
			Port: 21000 + i, Enabled: true, Mode: domain.EntryModeChain, ChainID: &id, Revision: "1",
		})
	}
	store.entries = append(store.entries, entries...)
	return store, chains, entries
}

func nodeChainBudgetStoreTotal(t *testing.T, store Store) int {
	t.Helper()
	ctx := context.Background()
	chains, err := store.ListChains(ctx)
	if err != nil {
		t.Fatal(err)
	}
	full, _, err := referenceChainSets(ctx, store, referenceExclusion{})
	if err != nil {
		t.Fatal(err)
	}
	return nodeChainBudgetTotal(chains, full, nil, nil)
}

// TestNodeChainBudgetAllowsDisablingLegacyOverLimitChains: a database already
// over the cap (legacy data) may disable a chain (net decrease), but any
// increase remains rejected; once the total is back within the cap the normal
// absolute limit applies again.
func TestNodeChainBudgetAllowsDisablingLegacyOverLimitChains(t *testing.T) {
	ctx := context.Background()
	store, chains, _ := newLegacyOverBudgetStore(t)
	a := newTestApp(t, store, &fakeEngine{})
	if got := nodeChainBudgetStoreTotal(t, store); got != 4224 {
		t.Fatalf("seed budget = %d, want 4224", got)
	}
	off := false
	on := true
	updated, err := a.Chains.Update(ctx, chains[0].ID, chains[0].Revision, ChainPatch{Enabled: &off})
	if err != nil {
		t.Fatalf("disable chain while over limit: %v", err)
	}
	if updated.Enabled {
		t.Fatal("chain still enabled after disabling update")
	}
	if got := nodeChainBudgetStoreTotal(t, store); got != 4160 {
		t.Fatalf("budget after one disable = %d, want 4160", got)
	}
	// Still over the cap (4160 > 4096): re-enabling would increase the total.
	if _, err := a.Chains.Update(ctx, chains[0].ID, updated.Revision, ChainPatch{Enabled: &on}); err == nil {
		t.Fatal("re-enabling while over limit was accepted")
	} else if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("re-enable over-limit code = %q, want conflict (err=%v)", code, err)
	}
	// A second disable decreases the total back to the cap.
	if _, err := a.Chains.Update(ctx, chains[1].ID, chains[1].Revision, ChainPatch{Enabled: &off}); err != nil {
		t.Fatalf("second disable while over limit: %v", err)
	}
	if got := nodeChainBudgetStoreTotal(t, store); got != 4096 {
		t.Fatalf("budget after two disables = %d, want 4096", got)
	}
	// Back within the cap: normal absolute validation rejects re-enabling and
	// creating another chain.
	if _, err := a.Chains.Update(ctx, chains[0].ID, updated.Revision, ChainPatch{Enabled: &on}); err == nil {
		t.Fatal("re-enabling at the budget cap was accepted")
	} else if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("re-enable at cap code = %q, want conflict (err=%v)", code, err)
	}
	if _, err := a.Chains.Create(ctx, ChainInput{
		Name: "new-over", Mode: domain.ChainModeNode, Enabled: true, LandingNodeKey: "nk_l",
		MinHops: 1, MaxHops: 4, CandidateLimit: 16,
	}); err == nil {
		t.Fatal("creating a chain at the budget cap was accepted")
	} else if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("create at cap code = %q, want conflict (err=%v)", code, err)
	}
	// Disabling another chain is still allowed inside the cap.
	if _, err := a.Chains.Update(ctx, chains[2].ID, chains[2].Revision, ChainPatch{Enabled: &off}); err != nil {
		t.Fatalf("disable at cap: %v", err)
	}
}

// TestNodeChainBudgetAllowsNetDecreaseReferenceWritesOnLegacyOverLimit: the
// same old/new-total rule governs entry and account reference writes. While a
// legacy database is over the cap, a duplicate reference (no budget change)
// and a move that drops an expensive reference are allowed; adding a new
// distinct reference that increases the total is rejected.
func TestNodeChainBudgetAllowsNetDecreaseReferenceWritesOnLegacyOverLimit(t *testing.T) {
	ctx := context.Background()
	store, chains, entries := newLegacyOverBudgetStore(t)
	cheap, err := store.CreateChain(ctx, domain.Chain{
		Name: "cheap", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 4, CandidateLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	cheapID := cheap.ID
	cheapEntry := domain.Entry{
		ID: 100, Name: "cheap-entry", ListenHost: "127.0.0.1", Port: 22000,
		Enabled: true, Mode: domain.EntryModeChain, ChainID: &cheapID, Revision: "1",
	}
	store.entries = append(store.entries, cheapEntry)
	a := newTestApp(t, store, &fakeEngine{})
	if got := nodeChainBudgetStoreTotal(t, store); got != 4232 {
		t.Fatalf("seed budget = %d, want 4232 (66 x 64 + 8)", got)
	}

	// Duplicate reference adds no budget: allowed even while over the cap.
	dupID := chains[0].ID
	if _, err := a.Entries.Create(ctx, EntryInput{
		Name: "duplicate-ref", Port: 22001, Mode: domain.EntryModeChain, Enabled: true, ChainID: &dupID,
	}); err != nil {
		t.Fatalf("duplicate reference while over limit: %v", err)
	}
	if got := nodeChainBudgetStoreTotal(t, store); got != 4232 {
		t.Fatalf("budget after duplicate reference = %d, want 4232", got)
	}

	// Move one expensive entry to the already-referenced cheap chain: the old
	// expensive chain becomes unreferenced and the total drops by 64.
	last := entries[65]
	if _, err := a.Entries.Update(ctx, last.ID, last.Revision, EntryPatch{ChainID: &cheapID}); err != nil {
		t.Fatalf("net-decrease entry update while over limit: %v", err)
	}
	totalAfterMove := nodeChainBudgetStoreTotal(t, store)
	if totalAfterMove != 4168 {
		t.Fatalf("budget after net-decrease move = %d, want 4168", totalAfterMove)
	}

	// The now-unreferenced expensive chain would add 64 again while the total
	// is still over the cap: rejected, and the entry is not created.
	freedID := chains[65].ID
	if _, err := a.Entries.Create(ctx, EntryInput{
		Name: "increase-ref", Port: 22002, Mode: domain.EntryModeChain, Enabled: true, ChainID: &freedID,
	}); err == nil {
		t.Fatal("increasing reference write while over limit was accepted")
	} else if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("increase reference code = %q, want conflict (err=%v)", code, err)
	}
	if got := nodeChainBudgetStoreTotal(t, store); got != totalAfterMove {
		t.Fatalf("budget after rejected increase = %d, want %d", got, totalAfterMove)
	}
}

// TestNodeChainTierProbeExcludesDisabledLandingBeforeCap: a disabled landing
// must not let its still-referenced chains occupy per-tick slots. Those chains
// are filtered (using the round snapshot and the same landing gate as the
// in-lock check) before the 32-chain cap, so a crowded slot still serves the
// managed chain whose landing down is probeable through transit.
func TestNodeChainTierProbeExcludesDisabledLandingBeforeCap(t *testing.T) {
	for _, n := range []int{31, 32} {
		t.Run(fmt.Sprint(n), func(t *testing.T) {
			ctx := context.Background()
			store := newMemStore()
			store.configs = nodeTestConfigs()
			store.health["nk_l"] = domain.Health{State: domain.HealthDown}
			store.health["nk_a"] = domain.Health{State: domain.HealthHealthy}
			store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierT3}
			prober := newNodeFakeProber()
			clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
			a, err := New(Deps{Clock: clock, Store: &lockedMemStore{memStore: store}, Prober: prober, Engine: &fakeEngine{}})
			if err != nil {
				t.Fatal(err)
			}
			pauseNodeAccessWake(a)
			tier := domain.NodeTierT2
			interval := domain.NodeChainTierInterval(tier)
			tick := domain.NodeChainTierTick(tier)
			ids := nodeChainIDsSameSlot(t, interval, tick, 33)
			for i := 0; i < n; i++ {
				createNodeProbeChainWithID(t, store, clock, ids[i], fmt.Sprintf("idle-%d", i), 1, 2, 2)
				store.chains[i].LandingNodeKey = "nk_b"
				id := ids[i]
				store.entries = append(store.entries, domain.Entry{ID: int64(i + 1), Enabled: true, Mode: domain.EntryModeChain, ChainID: &id})
				if _, err := replaceNodeChainCandidates(ctx, store, store.chains[i], clock.now); err != nil {
					t.Fatal(err)
				}
			}
			store.entries = append(store.entries, domain.Entry{ID: 100, Enabled: true, Mode: domain.EntryModeSpecify})
			store.accounts[100] = []domain.Account{{ID: 1, EntryID: 100, Username: "alice", Enabled: true, Target: &domain.AccountTarget{Kind: domain.TargetKindNode, NodeKey: "nk_l"}}}
			store.chainSeq = ids[32] - 1
			chain, cands := nodeAccessSeedManagedChain(t, store, "nk_l", nodeChainTestRefreshAt)
			for _, c := range cands {
				if len(c.Hops) == 1 {
					prober.outcomes[domain.AutoChainTerminalTag(chain.ID, c.Slot, 1)] = ProbeOutcome{OK: false, Error: "timeout"}
				}
			}
			advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, time.Time{})
			for i := 0; i <= 120; i++ {
				if i == 2 {
					store.configs[2].Disabled = true
				}
				if err := a.Probes.ProbeNodeChainsForTier(ctx, tier); err != nil {
					t.Fatal(err)
				}
				view, err := a.NodeAccess.View(ctx, "nk_l")
				if err != nil {
					t.Fatal(err)
				}
				if (i == 60 || i == 96 || i == 120) && view.State != NodeAccessStateOptimized {
					t.Fatalf("disabled landing chains starved managed transit at %ds: state=%s", 10*i, view.State)
				}
				clock.now = clock.now.Add(tick)
			}
		})
	}
}
