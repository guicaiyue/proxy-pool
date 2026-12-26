package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func nodeChainTestService(store *memStore, clk *fixedClock) *ChainService {
	return &ChainService{clock: clk, store: store}
}

func TestChainCreateNodeValidationAndDefaults(t *testing.T) {
	store := newMemStore()
	store.configs = nodeTestConfigs()
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	svc := nodeChainTestService(store, clk)
	ctx := context.Background()

	created, err := svc.Create(ctx, ChainInput{
		Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
		MinHops: 1, MaxHops: 2, CandidateLimit: 8,
	})
	if err != nil {
		t.Fatalf("Create node chain: %v", err)
	}
	if created.Mode != domain.ChainModeNode || created.LandingNodeKey != "nk_l" {
		t.Fatalf("created = %+v", created)
	}
	if created.CandidatesUpdatedAt == nil || !created.CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("candidates_updated_at = %v, want %v", created.CandidatesUpdatedAt, clk.now)
	}
	if len(created.Candidates) == 0 || len(created.Hops) == 0 {
		t.Fatalf("node candidates/hops not populated: %+v", created)
	}
	if created.Hops[len(created.Hops)-1] != "nk_l" {
		t.Fatalf("selected hops = %v, want landing last", created.Hops)
	}
	for _, c := range created.Candidates {
		if err := domain.ValidateNodeChainHops(c.Hops, "nk_l"); err != nil {
			t.Fatalf("candidate hops %v: %v", c.Hops, err)
		}
		if c.PathKey != domain.NodeChainPathKey(created.ID, "nk_l", c.Hops) {
			t.Fatalf("candidate path_key = %s", c.PathKey)
		}
	}

	// Missing landing node is validation_failed.
	_, err = svc.Create(ctx, ChainInput{Name: "missing", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_nope"})
	if code, _ := CodeOf(err); code != CodeValidationFailed {
		t.Fatalf("missing landing code = %q err=%v", code, err)
	}
	// Disabled landing node is target_unavailable.
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_off", Protocol: "vless", Server: "off.example", Port: 443, Disabled: true})
	_, err = svc.Create(ctx, ChainInput{Name: "disabled", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_off"})
	if code, _ := CodeOf(err); code != CodeTargetUnavailable {
		t.Fatalf("disabled landing code = %q err=%v", code, err)
	}
	// Node candidate_limit is 2..16.
	for _, limit := range []int{1, 17} {
		_, err = svc.Create(ctx, ChainInput{Name: "bad", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l", CandidateLimit: limit})
		if code, _ := CodeOf(err); code != CodeValidationFailed {
			t.Fatalf("candidate_limit %d code = %q err=%v", limit, code, err)
		}
	}
	// Missing landing field is validation_failed.
	_, err = svc.Create(ctx, ChainInput{Name: "noln", Enabled: true, Mode: domain.ChainModeNode})
	if code, _ := CodeOf(err); code != CodeValidationFailed {
		t.Fatalf("missing landing field code = %q err=%v", code, err)
	}
	// Fixed/auto creation is unchanged.
	fixed, err := svc.Create(ctx, ChainInput{Name: "fixed", Enabled: true, Hops: []domain.NodeKey{"nk_a"}})
	if err != nil || fixed.Mode != domain.ChainModeFixed || fixed.LandingNodeKey != "" {
		t.Fatalf("fixed chain = %+v err=%v", fixed, err)
	}
}

func TestChainUpdateNodeImmutabilityAndModeConflict(t *testing.T) {
	store := newMemStore()
	store.configs = nodeTestConfigs()
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	svc := nodeChainTestService(store, clk)
	ctx := context.Background()

	created, err := svc.Create(ctx, ChainInput{Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l"})
	if err != nil {
		t.Fatal(err)
	}
	name := "renamed"
	maxHops := 3
	updated, err := svc.Update(ctx, created.ID, created.Revision, ChainPatch{Name: &name, MaxHops: &maxHops})
	if err != nil {
		t.Fatalf("Update node chain: %v", err)
	}
	if updated.Name != "renamed" || updated.LandingNodeKey != "nk_l" || updated.MaxHops != 3 {
		t.Fatalf("updated = %+v", updated)
	}
	// node -> auto is a conflict.
	mode := domain.ChainModeAuto
	_, err = svc.Update(ctx, created.ID, created.Revision, ChainPatch{Mode: &mode})
	if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("node->auto code = %q err=%v", code, err)
	}
	// node -> fixed is a conflict.
	mode = domain.ChainModeFixed
	_, err = svc.Update(ctx, created.ID, created.Revision, ChainPatch{Mode: &mode})
	if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("node->fixed code = %q err=%v", code, err)
	}
	// auto/fixed -> node is a conflict.
	auto, err := svc.Create(ctx, ChainInput{Name: "auto", Enabled: true, Mode: domain.ChainModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	mode = domain.ChainModeNode
	_, err = svc.Update(ctx, auto.ID, auto.Revision, ChainPatch{Mode: &mode})
	if code, _ := CodeOf(err); code != CodeConflict {
		t.Fatalf("auto->node code = %q err=%v", code, err)
	}
	// auto -> fixed still works (existing behavior unchanged).
	mode = domain.ChainModeFixed
	fixedHops := []domain.NodeKey{"nk_a"}
	fixed, err := svc.Update(ctx, auto.ID, auto.Revision, ChainPatch{Mode: &mode, Hops: &fixedHops})
	if err != nil || fixed.Mode != domain.ChainModeFixed {
		t.Fatalf("auto->fixed = %+v err=%v", fixed, err)
	}
	// Disabled landing node does not block updating an existing chain.
	for i := range store.configs {
		if store.configs[i].Key == "nk_l" {
			store.configs[i].Disabled = true
		}
	}
	name = "still-editable"
	if _, err := svc.Update(ctx, created.ID, created.Revision, ChainPatch{Name: &name}); err != nil {
		t.Fatalf("update with disabled landing: %v", err)
	}
}

func TestChainListFilteredAndRefreshNodeCandidates(t *testing.T) {
	store := newMemStore()
	store.configs = nodeTestConfigs()
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	svc := nodeChainTestService(store, clk)
	ctx := context.Background()

	fixed, err := svc.Create(ctx, ChainInput{Name: "fixed", Enabled: true, Hops: []domain.NodeKey{"nk_a"}})
	if err != nil {
		t.Fatal(err)
	}
	auto, err := svc.Create(ctx, ChainInput{Name: "auto", Enabled: true, Mode: domain.ChainModeAuto})
	if err != nil {
		t.Fatal(err)
	}
	node, err := svc.Create(ctx, ChainInput{Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l"})
	if err != nil {
		t.Fatal(err)
	}
	_ = auto

	onlyNode, err := svc.ListFiltered(ctx, domain.ChainModeNode, "", false)
	if err != nil || len(onlyNode) != 1 || onlyNode[0].ID != node.ID || len(onlyNode[0].Candidates) == 0 {
		t.Fatalf("ListFiltered mode=node = %+v err=%v", onlyNode, err)
	}
	byLanding, err := svc.ListFiltered(ctx, "", "nk_l", false)
	if err != nil || len(byLanding) != 1 || byLanding[0].ID != node.ID {
		t.Fatalf("ListFiltered landing = %+v err=%v", byLanding, err)
	}
	none, err := svc.ListFiltered(ctx, domain.ChainModeNode, "nk_other", false)
	if err != nil || len(none) != 0 {
		t.Fatalf("ListFiltered mismatch = %+v err=%v", none, err)
	}
	onlyFixed, err := svc.ListFiltered(ctx, domain.ChainModeFixed, "", false)
	if err != nil || len(onlyFixed) != 1 || onlyFixed[0].ID != fixed.ID {
		t.Fatalf("ListFiltered mode=fixed = %+v err=%v", onlyFixed, err)
	}
	if _, err := svc.ListFiltered(ctx, domain.ChainMode("bogus"), "", false); err == nil {
		t.Fatal("invalid mode filter accepted")
	}

	// Refresh node candidates after a node catalog change.
	before := len(node.Candidates)
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_new", Name: "new", Protocol: "vless", Server: "new.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	clk.now = clk.now.Add(2 * time.Minute)
	changed, err := svc.RefreshCandidates(ctx, node.ID)
	if err != nil {
		t.Fatalf("RefreshCandidates node: %v", err)
	}
	if !changed {
		t.Fatal("refresh after catalog change did not report changed")
	}
	got, err := svc.Get(ctx, node.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Candidates) <= before {
		t.Fatalf("candidates after refresh = %d, before = %d", len(got.Candidates), before)
	}
	if got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("refresh timestamp = %v, want %v", got.CandidatesUpdatedAt, clk.now)
	}
	for _, c := range got.Candidates {
		if err := domain.ValidateNodeChainHops(c.Hops, "nk_l"); err != nil {
			t.Fatalf("refreshed candidate hops %v: %v", c.Hops, err)
		}
	}
	// second refresh with no changes reports changed=false.
	changed, err = svc.RefreshCandidates(ctx, node.ID)
	if err != nil || changed {
		t.Fatalf("second refresh changed=%v err=%v", changed, err)
	}
	// fixed chain refresh remains rejected.
	if _, err := svc.RefreshCandidates(ctx, fixed.ID); err == nil {
		t.Fatal("fixed chain refresh accepted")
	}
	if _, err := svc.RefreshCandidates(ctx, auto.ID); err != nil {
		t.Fatalf("auto chain refresh: %v", err)
	}
}

func TestChainNodeOutboundBudgetConflictAndSelfReplacement(t *testing.T) {
	store := newMemStore()
	store.configs = []domain.NodeConfig{{Key: "nk_l", Name: "l", Protocol: "vless", Server: "l.example", Port: 443}}
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	svc := nodeChainTestService(store, clk)
	ctx := context.Background()

	// Each chain contributes candidate_limit(16) x max_hops(4) = 64.
	// NodeChainOutboundBudget/64 referenced chains reach the budget exactly.
	exactChains := NodeChainOutboundBudget / 64
	ids := make([]int64, 0, exactChains)
	for i := 0; i < exactChains; i++ {
		created, err := svc.Create(ctx, ChainInput{
			Name: "n", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
			MinHops: 1, MaxHops: 4, CandidateLimit: 16,
		})
		if err != nil {
			t.Fatalf("create chain %d: %v", i, err)
		}
		ids = append(ids, created.ID)
		id := created.ID
		store.entries = append(store.entries, domain.Entry{
			ID: int64(i + 1), Name: "e", Mode: domain.EntryModeChain, ChainID: &id,
		})
	}
	// One more chain would exceed the budget: explicit 409 conflict.
	_, err := svc.Create(ctx, ChainInput{
		Name: "over", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
		MinHops: 1, MaxHops: 4, CandidateLimit: 16,
	})
	if code, detail := CodeOf(err); code != CodeConflict || detail == "" {
		t.Fatalf("budget conflict code=%q detail=%q err=%v", code, detail, err)
	}
	// Updating a referenced chain replaces its old contribution rather than
	// adding to it, so a same-size update at the limit must pass.
	lastID := ids[len(ids)-1]
	cur, err := svc.Get(ctx, lastID)
	if err != nil {
		t.Fatal(err)
	}
	updated, err := svc.Update(ctx, lastID, cur.Revision, ChainPatch{})
	if err != nil {
		t.Fatalf("same-size update at budget limit: %v", err)
	}
	if updated.CandidateLimit != 16 {
		t.Fatalf("updated candidate_limit = %d", updated.CandidateLimit)
	}
	// Disabling the updated chain frees budget so a new chain fits.
	disabled := false
	if _, err := svc.Update(ctx, lastID, cur.Revision, ChainPatch{Enabled: &disabled}); err != nil {
		t.Fatalf("disable chain: %v", err)
	}
	if _, err := svc.Create(ctx, ChainInput{
		Name: "fits", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
		MinHops: 1, MaxHops: 4, CandidateLimit: 16,
	}); err != nil {
		t.Fatalf("create after freeing budget: %v", err)
	}
}

// entryCountingStore counts catalog reads (ListEntries) so the test can tell
// whether a manual candidate refresh reached CatalogService.Refresh.
type entryCountingStore struct {
	*memStore
	mu      sync.Mutex
	entries int
}

func (s *entryCountingStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.mu.Lock()
	s.entries++
	s.mu.Unlock()
	return s.memStore.ListEntries(ctx)
}

func (s *entryCountingStore) entryReads() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.entries
}

// TestRefreshCandidatesKeepsOuterRulesAtTheEntry pins the manual-refresh
// contract: the business clock is written together with the candidates on
// every successful manual refresh (even when the active path_key set did not
// change), while the catalog/engine refresh only runs when the set DID change.
// The timestamp is part of the shared candidate transaction; the entry decides
// which clock time to pass and whether a change still needs a catalog refresh.
func TestRefreshCandidatesKeepsOuterRulesAtTheEntry(t *testing.T) {
	store := newMemStore()
	store.configs = nodeTestConfigs()
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	counted := &entryCountingStore{memStore: store}
	a, err := New(Deps{Clock: clk, Store: counted, Engine: &fakeEngine{}})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	ctx := context.Background()
	created, err := a.Chains.Create(ctx, ChainInput{
		Name: "node", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
		MinHops: 1, MaxHops: 2, CandidateLimit: 8,
	})
	if err != nil {
		t.Fatalf("Create: %v", err)
	}

	// Unchanged catalog: the clock still moves, the catalog is not refreshed.
	clk.now = clk.now.Add(3 * time.Minute)
	before := counted.entryReads()
	changed, err := a.Chains.RefreshCandidates(ctx, created.ID)
	if err != nil {
		t.Fatalf("RefreshCandidates (unchanged): %v", err)
	}
	if changed {
		t.Fatal("refresh without a path_key change reported changed")
	}
	if got := counted.entryReads(); got != before {
		t.Fatalf("catalog reads = %d, want %d: an unchanged refresh must not refresh the catalog", got, before)
	}
	stamped, err := a.Chains.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if stamped.CandidatesUpdatedAt == nil || !stamped.CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("candidates_updated_at = %v, want the business clock %v", stamped.CandidatesUpdatedAt, clk.now)
	}

	// New eligible node: the path_key set changes, so the catalog refreshes.
	store.configs = append(store.configs, domain.NodeConfig{
		Key: "nk_new", Name: "new", Protocol: "vless", Server: "new.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	clk.now = clk.now.Add(3 * time.Minute)
	before = counted.entryReads()
	changed, err = a.Chains.RefreshCandidates(ctx, created.ID)
	if err != nil {
		t.Fatalf("RefreshCandidates (changed): %v", err)
	}
	if !changed {
		t.Fatal("refresh after a catalog change reported unchanged")
	}
	if got := counted.entryReads(); got <= before {
		t.Fatalf("catalog reads = %d, want more than %d: a changed refresh must refresh the catalog", got, before)
	}
}

// TestNodeChainEmptyCandidateSetStillStampsRefresh pins that a node refresh
// producing an empty candidate list is still a successful refresh: the clock
// time is committed together with the (empty) set, not inferred from candidate
// length.
func TestNodeChainEmptyCandidateSetStillStampsRefresh(t *testing.T) {
	store := newMemStore()
	// Only the landing node exists, so min_hops=2 can never build a path.
	store.configs = []domain.NodeConfig{{Key: "nk_l", Name: "landing", Protocol: "vless", Server: "l.example", Port: 443, Country: "US", SourceIDs: []int64{1}}}
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	svc := nodeChainTestService(store, clk)
	ctx := context.Background()

	created, err := svc.Create(ctx, ChainInput{
		Name: "node-empty", Enabled: true, Mode: domain.ChainModeNode, LandingNodeKey: "nk_l",
		MinHops: 2, MaxHops: 2, CandidateLimit: 8,
	})
	if err != nil {
		t.Fatalf("Create node chain with no transit nodes: %v", err)
	}
	if len(created.Candidates) != 0 {
		t.Fatalf("candidates = %d, want 0", len(created.Candidates))
	}
	if created.CandidatesUpdatedAt == nil || !created.CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("empty candidate refresh timestamp = %v, want %v", created.CandidatesUpdatedAt, clk.now)
	}

	clk.now = clk.now.Add(7 * time.Minute)
	changed, err := svc.RefreshCandidates(ctx, created.ID)
	if err != nil {
		t.Fatalf("RefreshCandidates: %v", err)
	}
	if changed {
		t.Fatal("empty-set refresh reported a path_key change")
	}
	got, err := svc.Get(ctx, created.ID)
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	if got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(clk.now) {
		t.Fatalf("empty-set refresh timestamp = %v, want %v", got.CandidatesUpdatedAt, clk.now)
	}
}

// TestAutoChainAndFixedClearNeverStampRefreshTime pins that auto candidate
// refreshes and the auto->fixed candidate clear never advance the node refresh
// time.
func TestAutoChainAndFixedClearNeverStampRefreshTime(t *testing.T) {
	store := newMemStore()
	store.configs = nodeTestConfigs()
	clk := &fixedClock{now: time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)}
	svc := nodeChainTestService(store, clk)
	ctx := context.Background()

	auto, err := svc.Create(ctx, ChainInput{Name: "auto", Enabled: true, Mode: domain.ChainModeAuto})
	if err != nil {
		t.Fatalf("Create auto: %v", err)
	}
	if auto.CandidatesUpdatedAt != nil {
		t.Fatalf("auto chain create stamped candidates_updated_at = %v", auto.CandidatesUpdatedAt)
	}
	clk.now = clk.now.Add(5 * time.Minute)
	if _, err := svc.RefreshCandidates(ctx, auto.ID); err != nil {
		t.Fatalf("RefreshCandidates auto: %v", err)
	}
	got, err := svc.Get(ctx, auto.ID)
	if err != nil {
		t.Fatalf("Get auto: %v", err)
	}
	if got.CandidatesUpdatedAt != nil {
		t.Fatalf("auto candidate refresh stamped candidates_updated_at = %v", got.CandidatesUpdatedAt)
	}

	// auto -> fixed clears the candidate rows without stamping a time.
	mode := domain.ChainModeFixed
	hops := []domain.NodeKey{"nk_a"}
	cleared, err := svc.Update(ctx, auto.ID, got.Revision, ChainPatch{Mode: &mode, Hops: &hops})
	if err != nil {
		t.Fatalf("Update auto->fixed: %v", err)
	}
	if cleared.CandidatesUpdatedAt != nil {
		t.Fatalf("auto->fixed clear stamped candidates_updated_at = %v", cleared.CandidatesUpdatedAt)
	}
	if cands, err := store.ListChainCandidates(ctx, auto.ID); err != nil || len(cands) != 0 {
		t.Fatalf("candidates after auto->fixed clear = %+v, %v", cands, err)
	}
}
