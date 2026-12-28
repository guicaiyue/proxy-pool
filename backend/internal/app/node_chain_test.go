package app

import (
	"context"
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func nodeTestConfigs() []domain.NodeConfig {
	return []domain.NodeConfig{
		{Key: "nk_l", Name: "landing", Protocol: "vless", Server: "l.example", Port: 443, Country: "US", SourceIDs: []int64{1}, Tags: []string{"landing"}},
		{Key: "nk_a", Name: "a", Protocol: "vless", Server: "a.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_b", Name: "b", Protocol: "vless", Server: "b.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}},
		{Key: "nk_c", Name: "c", Protocol: "trojan", Server: "c.example", Port: 443, Country: "JP", SourceIDs: []int64{2}, Tags: []string{"other"}},
	}
}

func nodeTestChain() domain.Chain {
	return domain.Chain{
		ID:             1,
		Name:           "node-access:nk_l",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		Managed:        true,
		MinHops:        1,
		MaxHops:        2,
		CandidateLimit: 8,
	}
}

func TestBuildNodeChainCandidatesInvariantsAndDeterminism(t *testing.T) {
	configs := nodeTestConfigs()
	health := domain.HealthIndex{
		"nk_a": {State: domain.HealthHealthy, LatencyMS: int64Ptr(80)},
		"nk_b": {State: domain.HealthHealthy, LatencyMS: int64Ptr(120)},
	}
	chain := nodeTestChain()
	cands := buildNodeChainCandidates(chain, configs, health)
	if len(cands) == 0 {
		t.Fatal("no node-chain candidates")
	}
	// min_hops=1 includes the direct [landing] baseline and prior ordering
	// puts it first (no extra hop penalty).
	if len(cands[0].Hops) != 1 || cands[0].Hops[0] != "nk_l" {
		t.Fatalf("first candidate = %v, want direct [nk_l]", cands[0].Hops)
	}
	for i, c := range cands {
		if !c.Active || c.Slot != i {
			t.Fatalf("candidate %d metadata = %+v", i, c)
		}
		if len(c.Hops) < 1 || len(c.Hops) > 2 {
			t.Fatalf("candidate hops = %v", c.Hops)
		}
		if c.Hops[len(c.Hops)-1] != "nk_l" {
			t.Fatalf("candidate last hop = %v, want landing", c.Hops)
		}
		for _, h := range c.Hops[:len(c.Hops)-1] {
			if h == "nk_l" {
				t.Fatalf("prefix contains landing: %v", c.Hops)
			}
		}
		if err := domain.ValidateNodeChainHops(c.Hops, "nk_l"); err != nil {
			t.Fatalf("invalid candidate hops %v: %v", c.Hops, err)
		}
		if want := domain.NodeChainPathKey(chain.ID, "nk_l", c.Hops); c.PathKey != want {
			t.Fatalf("path key = %s, want %s", c.PathKey, want)
		}
	}

	// Input config order must not change the deterministic result.
	rev := append([]domain.NodeConfig(nil), configs...)
	for i, j := 0, len(rev)-1; i < j; i, j = i+1, j-1 {
		rev[i], rev[j] = rev[j], rev[i]
	}
	cands2 := buildNodeChainCandidates(chain, rev, health)
	if len(cands2) != len(cands) {
		t.Fatalf("reversed candidates = %d, want %d", len(cands2), len(cands))
	}
	for i := range cands {
		if cands[i].PathKey != cands2[i].PathKey || !sameNodeChainHops(cands[i].Hops, cands2[i].Hops) {
			t.Fatalf("candidate %d not deterministic: %v vs %v", i, cands[i].Hops, cands2[i].Hops)
		}
	}

	// Filter applies to transit nodes only: landing is never filtered out and
	// never replaced.
	filtered := chain
	filtered.Filter = domain.Filter{Countries: []string{"jp"}}
	filteredCands := buildNodeChainCandidates(filtered, configs, health)
	if len(filteredCands) == 0 {
		t.Fatal("filtered candidates empty")
	}
	for _, c := range filteredCands {
		if c.Hops[len(c.Hops)-1] != "nk_l" {
			t.Fatalf("filtered candidate lost landing: %v", c.Hops)
		}
		for _, h := range c.Hops[:len(c.Hops)-1] {
			if h != "nk_a" && h != "nk_b" && h != "nk_c" {
				t.Fatalf("filtered candidate contains non-transit node: %v", c.Hops)
			}
		}
	}

	// min_hops/max_hops count total hops including landing.
	twoHop := chain
	twoHop.MinHops = 2
	twoHop.MaxHops = 2
	twoHop.Filter = domain.Filter{Countries: []string{"jp"}}
	twoCands := buildNodeChainCandidates(twoHop, configs, health)
	if len(twoCands) != 3 {
		t.Fatalf("two-hop candidates = %d, want 3", len(twoCands))
	}
	for _, c := range twoCands {
		if len(c.Hops) != 2 || c.Hops[0] == "nk_l" || c.Hops[1] != "nk_l" {
			t.Fatalf("two-hop candidate = %v", c.Hops)
		}
	}

	// max_hops=3 produces prefixes of length 2 with distinct nodes.
	threeHop := chain
	threeHop.MinHops = 1
	threeHop.MaxHops = 3
	threeHop.CandidateLimit = 16
	threeHop.Filter = domain.Filter{Countries: []string{"jp"}}
	threeCands := buildNodeChainCandidates(threeHop, configs, health)
	sawThree := false
	for _, c := range threeCands {
		if len(c.Hops) == 3 {
			sawThree = true
		}
		if err := domain.ValidateNodeChainHops(c.Hops, "nk_l"); err != nil {
			t.Fatalf("three-hop candidate invalid: %v", err)
		}
	}
	if !sawThree {
		t.Fatalf("no 3-hop candidate generated: %+v", threeCands)
	}

	// candidate_limit bounds the result; 16 is the node-chain maximum.
	limited := chain
	limited.MinHops = 1
	limited.MaxHops = 2
	limited.CandidateLimit = 2
	if got := buildNodeChainCandidates(limited, configs, health); len(got) != 2 {
		t.Fatalf("limited candidates = %d, want 2", len(got))
	}
	overflow := threeHop
	overflow.CandidateLimit = 32
	manyConfigs := append([]domain.NodeConfig(nil), configs...)
	for _, k := range []string{"nk_d", "nk_e", "nk_f"} {
		manyConfigs = append(manyConfigs, domain.NodeConfig{Key: domain.NodeKey(k), Protocol: "vless", Server: k + ".example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	}
	if got := buildNodeChainCandidates(overflow, manyConfigs, health); len(got) != 16 {
		t.Fatalf("clamped candidates = %d, want 16", len(got))
	}

	// No transit nodes: direct path remains valid when min_hops=1; min_hops=2
	// yields no candidates.
	emptyPool := chain
	emptyPool.Filter = domain.Filter{Countries: []string{"zz"}}
	got := buildNodeChainCandidates(emptyPool, configs, health)
	if len(got) != 1 || len(got[0].Hops) != 1 || got[0].Hops[0] != "nk_l" {
		t.Fatalf("empty pool min_hops=1 = %+v", got)
	}
	emptyPool.MinHops = 2
	if got := buildNodeChainCandidates(emptyPool, configs, health); len(got) != 0 {
		t.Fatalf("empty pool min_hops=2 = %+v", got)
	}

	// A non-node chain never generates candidates.
	other := chain
	other.Mode = domain.ChainMode("legacy")
	if got := buildNodeChainCandidates(other, configs, health); len(got) != 0 {
		t.Fatalf("non-node chain generated node candidates: %+v", got)
	}
}

func TestReplaceNodeChainCandidatesStableSlots(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name:           "node-access:nk_l",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		Managed:        true,
		MinHops:        2,
		MaxHops:        2,
		CandidateLimit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	changed, err := replaceNodeChainCandidates(ctx, store, chain, t0)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	if stored, _ := store.GetChain(ctx, chain.ID); stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t0) {
		t.Fatalf("first refresh timestamp = %v, want %v", stored.CandidatesUpdatedAt, t0)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 3 {
		t.Fatalf("candidates = %d, want 3", len(cands))
	}
	slots := map[string]int{}
	for _, c := range cands {
		slots[c.PathKey] = c.Slot
	}
	if slots[domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_a", "nk_l"})] != 0 ||
		slots[domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_b", "nk_l"})] != 1 ||
		slots[domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_c", "nk_l"})] != 2 {
		t.Fatalf("initial slots = %v", slots)
	}

	// A prior-only reorder (health latency changes) keeps the same path set,
	// preserves slots and reports no change; the successful refresh still
	// records the caller's clock time as the last refresh time.
	t1 := t0.Add(time.Hour)
	store.health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(500)}
	store.health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100)}
	store.health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(300)}
	changed, err = replaceNodeChainCandidates(ctx, store, chain, t1)
	if err != nil || changed {
		t.Fatalf("prior reorder changed=%v err=%v, want false", changed, err)
	}
	cands, _ = store.ListChainCandidates(ctx, chain.ID)
	if len(cands) != 3 {
		t.Fatalf("candidates after reorder = %d", len(cands))
	}
	for _, c := range cands {
		if slots[c.PathKey] != c.Slot {
			t.Fatalf("slot changed for %s: %d -> %d", c.PathKey, slots[c.PathKey], c.Slot)
		}
	}
	stored, _ := store.GetChain(ctx, chain.ID)
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t1) {
		t.Fatalf("refresh timestamp after unchanged set = %v, want %v", stored.CandidatesUpdatedAt, t1)
	}

	// Removing a node removes its path but never compacts the remaining slots.
	t2 := t1.Add(time.Hour)
	store.configs = []domain.NodeConfig{nodeTestConfigs()[0], nodeTestConfigs()[1], nodeTestConfigs()[3]}
	changed, err = replaceNodeChainCandidates(ctx, store, chain, t2)
	if err != nil || !changed {
		t.Fatalf("removal changed=%v err=%v", changed, err)
	}
	cands, _ = store.ListChainCandidates(ctx, chain.ID)
	if len(cands) != 2 {
		t.Fatalf("candidates after removal = %d", len(cands))
	}
	for _, c := range cands {
		if c.Slot != slots[c.PathKey] {
			t.Fatalf("remaining candidate slot compacted: %s %d -> %d", c.PathKey, slots[c.PathKey], c.Slot)
		}
	}
	if cands[0].Slot != 0 || cands[1].Slot != 2 {
		t.Fatalf("remaining slots = %d,%d, want 0,2", cands[0].Slot, cands[1].Slot)
	}
	stored, _ = store.GetChain(ctx, chain.ID)
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t2) {
		t.Fatalf("refresh timestamp after candidate set change = %v, want %v", stored.CandidatesUpdatedAt, t2)
	}

	// A new path takes the smallest free slot (the gap left by nk_b).
	t3 := t2.Add(time.Hour)
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	changed, err = replaceNodeChainCandidates(ctx, store, chain, t3)
	if err != nil || !changed {
		t.Fatalf("addition changed=%v err=%v", changed, err)
	}
	cands, _ = store.ListChainCandidates(ctx, chain.ID)
	newPath := domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_d", "nk_l"})
	foundNew := false
	for _, c := range cands {
		if c.PathKey == newPath {
			foundNew = true
			if c.Slot != 1 {
				t.Fatalf("new candidate slot = %d, want smallest free slot 1", c.Slot)
			}
		}
	}
	if !foundNew {
		t.Fatal("new candidate nk_d not present")
	}
	for _, c := range cands {
		if p := slots[c.PathKey]; p != 0 && p != c.Slot {
			t.Fatalf("retained candidate moved: %s %d -> %d", c.PathKey, p, c.Slot)
		}
	}
	if stored, _ = store.GetChain(ctx, chain.ID); stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t3) {
		t.Fatalf("refresh timestamp after addition = %v, want %v", stored.CandidatesUpdatedAt, t3)
	}
}

// nodeChainWriteFaultStore records and can fail the shared candidate write
// path so slot, timestamp and rollback ordering can be observed without a
// database. It records the refreshedAt pointer passed by the app so tests can
// assert node callers always pass their injected clock time.
type nodeChainWriteFaultStore struct {
	*memStore
	listCandidatesErr   error
	replaceErr          error
	listCandidatesCalls int
	replaceCalls        int
	refreshTimes        []*time.Time
}

func (s *nodeChainWriteFaultStore) ListChainCandidates(ctx context.Context, chainID int64) ([]domain.ChainCandidate, error) {
	s.listCandidatesCalls++
	if s.listCandidatesErr != nil {
		return nil, s.listCandidatesErr
	}
	return s.memStore.ListChainCandidates(ctx, chainID)
}

func (s *nodeChainWriteFaultStore) ReplaceNodeChainCandidates(ctx context.Context, chainID int64, expectRevision string, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	s.replaceCalls++
	if refreshedAt == nil {
		s.refreshTimes = append(s.refreshTimes, nil)
	} else {
		v := *refreshedAt
		s.refreshTimes = append(s.refreshTimes, &v)
	}
	if s.replaceErr != nil {
		return s.replaceErr
	}
	return s.memStore.ReplaceNodeChainCandidates(ctx, chainID, expectRevision, candidates, refreshedAt)
}

func (s *nodeChainWriteFaultStore) ReplaceChainCandidates(ctx context.Context, chainID int64, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	s.replaceCalls++
	if refreshedAt == nil {
		s.refreshTimes = append(s.refreshTimes, nil)
	} else {
		v := *refreshedAt
		s.refreshTimes = append(s.refreshTimes, &v)
	}
	if s.replaceErr != nil {
		return s.replaceErr
	}
	return s.memStore.ReplaceChainCandidates(ctx, chainID, candidates, refreshedAt)
}

// nodeChainReadCountingStore counts and can fail the node catalog/health reads
// made by the ordinary candidate-refresh entry.
type nodeChainReadCountingStore struct {
	*memStore
	listConfigsErr   error
	getHealthErr     error
	listConfigsCalls int
	getHealthCalls   int
}

func (s *nodeChainReadCountingStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.listConfigsCalls++
	if s.listConfigsErr != nil {
		return nil, s.listConfigsErr
	}
	return s.memStore.ListNodeConfigs(ctx)
}

func (s *nodeChainReadCountingStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.getHealthCalls++
	if s.getHealthErr != nil {
		return nil, s.getHealthErr
	}
	return s.memStore.GetHealthIndex(ctx)
}

func newNodeChainTestChain(t *testing.T, store *memStore) domain.Chain {
	t.Helper()
	chain, err := store.CreateChain(context.Background(), domain.Chain{
		Name:           "node-access:nk_l",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		Managed:        true,
		MinHops:        2,
		MaxHops:        2,
		CandidateLimit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	return chain
}

// TestReplaceNodeChainCandidatesSnapshotSlotAndTimestampRules drives the
// shared write path directly with injected configs/health: a prior-only order
// change keeps slots and reports no change, path removal never compacts
// slots, a new path takes the smallest free slot, and the automatic timestamp
// advances to the caller's clock time on every successful refresh even when
// the active path_key set is unchanged, while candidates are written every
// time.
func TestReplaceNodeChainCandidatesSnapshotSlotAndTimestampRules(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	chain := newNodeChainTestChain(t, base)
	store := &nodeChainWriteFaultStore{memStore: base}
	t0 := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)

	configs := nodeTestConfigs()
	health := domain.HealthIndex{"nk_l": {State: domain.HealthHealthy}}
	changed, err := replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, configs, health, t0)
	if err != nil || !changed {
		t.Fatalf("first replace changed=%v err=%v", changed, err)
	}
	if store.replaceCalls != 1 || len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(t0) {
		t.Fatalf("first replace calls: replace=%d refreshTimes=%v, want one call stamped %v", store.replaceCalls, store.refreshTimes, t0)
	}
	slots := map[string]int{}
	for _, c := range mustListNodeChainCandidates(t, base, chain.ID) {
		slots[c.PathKey] = c.Slot
	}
	stored, err := base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t0) {
		t.Fatalf("first refresh timestamp = %v, want %v", stored.CandidatesUpdatedAt, t0)
	}

	// Prior-only reorder: same active path_key set, so candidates are written
	// again and slots stay; changed is false, but the successful refresh still
	// records the new clock time as the last refresh time.
	t1 := t0.Add(time.Hour)
	health["nk_a"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(500)}
	health["nk_b"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(100)}
	health["nk_c"] = domain.Health{State: domain.HealthHealthy, LatencyMS: int64Ptr(300)}
	changed, err = replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, configs, health, t1)
	if err != nil || changed {
		t.Fatalf("prior reorder changed=%v err=%v, want false", changed, err)
	}
	if store.replaceCalls != 2 {
		t.Fatalf("candidate write skipped when the path set is unchanged: replace calls = %d, want 2", store.replaceCalls)
	}
	if len(store.refreshTimes) != 2 || store.refreshTimes[1] == nil || !store.refreshTimes[1].Equal(t1) {
		t.Fatalf("unchanged-set refresh times = %v, want the second call stamped %v", store.refreshTimes, t1)
	}
	stored, err = base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t1) {
		t.Fatalf("refresh timestamp after unchanged set = %v, want %v", stored.CandidatesUpdatedAt, t1)
	}
	for _, c := range mustListNodeChainCandidates(t, base, chain.ID) {
		if got, ok := slots[c.PathKey]; !ok || got != c.Slot {
			t.Fatalf("slot changed for %s: %d -> %d (known=%v)", c.PathKey, got, c.Slot, ok)
		}
	}

	// Removing a node removes its path but never compacts the remaining slots.
	t2 := t1.Add(time.Hour)
	removed := []domain.NodeConfig{nodeTestConfigs()[0], nodeTestConfigs()[1], nodeTestConfigs()[3]}
	changed, err = replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, removed, health, t2)
	if err != nil || !changed {
		t.Fatalf("removal changed=%v err=%v", changed, err)
	}
	if stored, _ = base.GetChain(ctx, chain.ID); stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t2) {
		t.Fatalf("refresh timestamp after removal = %v, want %v", stored.CandidatesUpdatedAt, t2)
	}
	cands := mustListNodeChainCandidates(t, base, chain.ID)
	if len(cands) != 2 || cands[0].Slot != 0 || cands[1].Slot != 2 {
		t.Fatalf("remaining candidates after removal = %+v, want slots 0 and 2", cands)
	}
	for _, c := range cands {
		if got := slots[c.PathKey]; got != c.Slot {
			t.Fatalf("remaining candidate slot compacted: %s %d -> %d", c.PathKey, got, c.Slot)
		}
	}

	// A new path takes the smallest free slot (the gap left by nk_b).
	t3 := t2.Add(time.Hour)
	added := append(append([]domain.NodeConfig(nil), removed...), domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	changed, err = replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, added, health, t3)
	if err != nil || !changed {
		t.Fatalf("addition changed=%v err=%v", changed, err)
	}
	if stored, _ = base.GetChain(ctx, chain.ID); stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t3) {
		t.Fatalf("refresh timestamp after addition = %v, want %v", stored.CandidatesUpdatedAt, t3)
	}
	newPath := domain.NodeChainPathKey(chain.ID, "nk_l", []domain.NodeKey{"nk_d", "nk_l"})
	foundNew := false
	for _, c := range mustListNodeChainCandidates(t, base, chain.ID) {
		if c.PathKey == newPath {
			foundNew = true
			if c.Slot != 1 {
				t.Fatalf("new candidate slot = %d, want smallest free slot 1", c.Slot)
			}
		}
	}
	if !foundNew {
		t.Fatal("new candidate nk_d not present")
	}
}

func mustListNodeChainCandidates(t *testing.T, store *memStore, chainID int64) []domain.ChainCandidate {
	t.Helper()
	cands, err := store.ListChainCandidates(context.Background(), chainID)
	if err != nil {
		t.Fatal(err)
	}
	return cands
}

// TestReplaceNodeChainCandidatesSnapshotErrors covers the error returns of the
// shared write path: read, write and timestamp failures surface as errors with
// changed=false, a failed replacement leaves the previous candidates, refresh
// time and candidate health untouched (the store commits candidates and time
// atomically), and a non-node chain touches nothing.
func TestReplaceNodeChainCandidatesSnapshotErrors(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	chain := newNodeChainTestChain(t, base)
	configs := nodeTestConfigs()
	health := domain.HealthIndex{"nk_l": {State: domain.HealthHealthy}}
	t0 := time.Date(2020, 1, 1, 0, 0, 0, 0, time.UTC)
	t1 := t0.Add(time.Hour)

	// Candidate read failure: nothing is written.
	store := &nodeChainWriteFaultStore{memStore: base, listCandidatesErr: errors.New("list candidates failed")}
	if changed, err := replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, configs, health, t0); err == nil || changed {
		t.Fatalf("read failure changed=%v err=%v, want false and an error", changed, err)
	}
	if store.replaceCalls != 0 || len(store.refreshTimes) != 0 {
		t.Fatalf("read failure still wrote: replace=%d refreshTimes=%v", store.replaceCalls, store.refreshTimes)
	}

	// Candidate write failure: changed is false, the caller's clock time was
	// passed but never committed, no timestamp is advanced and no candidate is
	// persisted.
	if err := base.setChainCandidatesUpdatedAt(ctx, chain.ID, t0); err != nil {
		t.Fatal(err)
	}
	store = &nodeChainWriteFaultStore{memStore: base, replaceErr: errors.New("replace candidates failed")}
	if changed, err := replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, configs, health, t1); err == nil || changed {
		t.Fatalf("write failure changed=%v err=%v, want false and an error", changed, err)
	}
	if len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(t1) {
		t.Fatalf("write failure refresh times = %v, want one call stamped %v", store.refreshTimes, t1)
	}
	stored, err := base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t0) {
		t.Fatalf("updated_at advanced despite write failure: %v", stored.CandidatesUpdatedAt)
	}
	if cands := mustListNodeChainCandidates(t, base, chain.ID); len(cands) != 0 {
		t.Fatalf("candidates persisted despite write failure: %+v", cands)
	}

	// Establish a committed candidate set with health, then fail the combined
	// replacement: the whole transaction rolls back.
	if changed, err := replaceNodeChainCandidatesWithSnapshot(ctx, &nodeChainWriteFaultStore{memStore: base}, chain, configs, health, t0); err != nil || !changed {
		t.Fatalf("baseline replace changed=%v err=%v, want true and nil", changed, err)
	}
	before := mustListNodeChainCandidates(t, base, chain.ID)
	if len(before) != 3 {
		t.Fatalf("baseline candidates = %d, want 3", len(before))
	}
	lat := int64(90)
	if err := base.SetChainCandidateHealth(ctx, chain.ID, before[0].PathKey, domain.ChainCandidateHealth{
		State: domain.HealthHealthy, LatencyMS: &lat, EWMAms: 90, SuccessCount: 1, SampleCount: 1,
	}); err != nil {
		t.Fatal(err)
	}
	before = mustListNodeChainCandidates(t, base, chain.ID)
	store = &nodeChainWriteFaultStore{memStore: base, replaceErr: errors.New("stamp updated_at failed")}
	changed, err := replaceNodeChainCandidatesWithSnapshot(ctx, store, chain, configs, health, t1)
	if err == nil || changed {
		t.Fatalf("timestamp failure changed=%v err=%v, want false and an error", changed, err)
	}
	if len(store.refreshTimes) != 1 || store.refreshTimes[0] == nil || !store.refreshTimes[0].Equal(t1) {
		t.Fatalf("timestamp failure refresh times = %v, want one call stamped %v", store.refreshTimes, t1)
	}
	after := mustListNodeChainCandidates(t, base, chain.ID)
	if !reflect.DeepEqual(before, after) {
		t.Fatalf("candidates changed after rolled-back timestamp failure:\n before=%+v\n after=%+v", before, after)
	}
	if stored, _ := base.GetChain(ctx, chain.ID); stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(t0) {
		t.Fatalf("refresh time advanced after rolled-back stamp failure: %v", stored.CandidatesUpdatedAt)
	}
	idx, err := base.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got := idx[before[0].PathKey]; got.SuccessCount != 1 || got.SampleCount != 1 {
		t.Fatalf("candidate health after rolled-back stamp failure = %+v", got)
	}

	// A non-node chain returns before any candidate read or write.
	other := chain
	other.Mode = domain.ChainMode("legacy")
	store = &nodeChainWriteFaultStore{memStore: base}
	if changed, err := replaceNodeChainCandidatesWithSnapshot(ctx, store, other, configs, health, t1); err != nil || changed {
		t.Fatalf("non-node chain changed=%v err=%v, want false and nil", changed, err)
	}
	if store.listCandidatesCalls != 0 || store.replaceCalls != 0 || len(store.refreshTimes) != 0 {
		t.Fatalf("non-node chain touched the store: list=%d replace=%d refreshTimes=%v",
			store.listCandidatesCalls, store.replaceCalls, store.refreshTimes)
	}
}

// TestReplaceNodeChainCandidatesEntryReadsAndErrors pins the ordinary entry's
// own behavior: it reads configs/health once and delegates to the shared write
// path with the caller's clock time, exits before any read for non-node chains,
// and surfaces read errors.
func TestReplaceNodeChainCandidatesEntryReadsAndErrors(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := newNodeChainTestChain(t, base)
	store := &nodeChainReadCountingStore{memStore: base}
	now := time.Date(2026, 12, 19, 4, 5, 6, 0, time.UTC)

	changed, err := replaceNodeChainCandidates(ctx, store, chain, now)
	if err != nil || !changed {
		t.Fatalf("ordinary entry changed=%v err=%v", changed, err)
	}
	if store.listConfigsCalls != 1 || store.getHealthCalls != 1 {
		t.Fatalf("ordinary entry reads: configs=%d health=%d, want 1/1", store.listConfigsCalls, store.getHealthCalls)
	}
	if cands := mustListNodeChainCandidates(t, base, chain.ID); len(cands) != 3 {
		t.Fatalf("candidates after ordinary entry = %d, want 3", len(cands))
	}
	if stored, _ := base.GetChain(ctx, chain.ID); stored.CandidatesUpdatedAt == nil || !stored.CandidatesUpdatedAt.Equal(now) {
		t.Fatalf("ordinary entry refresh time = %v, want %v", stored.CandidatesUpdatedAt, now)
	}

	// Non-node mode returns before any store read.
	other := chain
	other.Mode = domain.ChainMode("legacy")
	if changed, err := replaceNodeChainCandidates(ctx, store, other, now); err != nil || changed {
		t.Fatalf("non-node entry changed=%v err=%v, want false and nil", changed, err)
	}
	if store.listConfigsCalls != 1 || store.getHealthCalls != 1 {
		t.Fatalf("non-node entry read the store: configs=%d health=%d", store.listConfigsCalls, store.getHealthCalls)
	}

	// Config read failure surfaces and skips the health read.
	store.listConfigsErr = errors.New("configs failed")
	if _, err := replaceNodeChainCandidates(ctx, store, chain, now); err == nil {
		t.Fatal("config read failure was not returned")
	}
	if store.getHealthCalls != 1 {
		t.Fatalf("health read after config failure = %d calls, want 1", store.getHealthCalls)
	}
	store.listConfigsErr = nil

	// Health read failure surfaces.
	store.getHealthErr = errors.New("health failed")
	if _, err := replaceNodeChainCandidates(ctx, store, chain, now); err == nil {
		t.Fatal("health read failure was not returned")
	}
}

func TestSelectNodeAccessHops(t *testing.T) {
	configs := nodeTestConfigs()
	routes := nodeRoutesFromConfigs(configs)
	chain := nodeTestChain()
	chain.MaxHops = 2
	health := domain.HealthIndex{
		"nk_l": {State: domain.HealthHealthy},
		"nk_a": {State: domain.HealthHealthy},
		"nk_b": {State: domain.HealthHealthy},
		"nk_c": {State: domain.HealthUnknown},
	}
	cands := buildNodeChainCandidates(chain, configs, health)
	byHops := func(hops ...domain.NodeKey) domain.ChainCandidate {
		for _, c := range cands {
			if sameNodeChainHops(c.Hops, hops) {
				return c
			}
		}
		t.Fatalf("candidate %v not found in %+v", hops, cands)
		return domain.ChainCandidate{}
	}
	latA, latB, latL := int64(80), int64(200), int64(300)
	pathHealth := domain.PathHealthIndex{
		byHops("nk_a", "nk_l").PathKey: {State: domain.HealthHealthy, LatencyMS: &latA, EWMAms: 80, SampleCount: 1},
		byHops("nk_b", "nk_l").PathKey: {State: domain.HealthHealthy, LatencyMS: &latB, EWMAms: 200, SampleCount: 1},
		byHops("nk_l").PathKey:         {State: domain.HealthHealthy, LatencyMS: &latL, EWMAms: 300, SampleCount: 1},
	}
	now := time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)
	selectHops := func(cands []domain.ChainCandidate, ph domain.PathHealthIndex, h domain.HealthIndex) []domain.NodeKey {
		return selectNodeAccessHopsAt(cands, ph, routes, h, now, 50, 0)
	}
	hops := selectHops(cands, pathHealth, health)
	want := []domain.NodeKey{"nk_a", "nk_l"}
	if !sameNodeChainHops(hops, want) {
		t.Fatalf("selected hops = %v, want %v", hops, want)
	}

	// A down transit node is never selected even if its path health is fastest.
	health["nk_b"] = domain.Health{State: domain.HealthDown}
	fast := int64(10)
	pathHealth[byHops("nk_b", "nk_l").PathKey] = domain.ChainCandidateHealth{State: domain.HealthHealthy, LatencyMS: &fast, EWMAms: 10, SampleCount: 1}
	if got := selectHops(cands, pathHealth, health); !sameNodeChainHops(got, want) {
		t.Fatalf("selected down-transit hops = %v, want %v", got, want)
	}

	// Unmeasured candidates rank behind measured ones.
	delete(pathHealth, byHops("nk_a", "nk_l").PathKey)
	got := selectHops(cands, pathHealth, health)
	if !sameNodeChainHops(got, []domain.NodeKey{"nk_l"}) {
		t.Fatalf("selected with unmeasured fast path = %v, want direct", got)
	}

	// Landing down without a fresh end-to-end sample means nothing is
	// selectable.
	downHealth := domain.HealthIndex{"nk_l": {State: domain.HealthDown}}
	if got := selectHops(cands, pathHealth, downHealth); len(got) != 0 {
		t.Fatalf("selected hops with down landing = %v", got)
	}

	// Mixed landings are rejected rather than silently picking one.
	mixed := append([]domain.ChainCandidate(nil), cands...)
	mixed = append(mixed, domain.ChainCandidate{
		ChainID: chain.ID, Slot: 99, Active: true,
		Hops:    []domain.NodeKey{"nk_a", "nk_b"},
		PathKey: domain.NodeChainPathKey(chain.ID, "nk_b", []domain.NodeKey{"nk_a", "nk_b"}),
	})
	if got := selectHops(mixed, pathHealth, health); len(got) != 0 {
		t.Fatalf("mixed landing selection = %v", got)
	}
}

func TestCatalogNodeChainViewAndCatalogRefresh(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name:           "node-access:nk_l",
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		Managed:        true,
		MinHops:        2,
		MaxHops:        2,
		CandidateLimit: 8,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := replaceNodeChainCandidates(ctx, store, chain, time.Date(2026, 12, 19, 1, 0, 0, 0, time.UTC)); err != nil {
		t.Fatal(err)
	}
	chain, _ = store.GetChain(ctx, chain.ID)
	engine := &fakeEngine{}
	clock := &fixedClock{now: time.Date(2026, 12, 18, 12, 0, 0, 0, time.UTC)}
	a, err := New(Deps{Clock: clock, Store: store, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}

	policy, err := a.Catalog.BuildPolicy(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(policy.Chains) != 1 || len(policy.Chains[0].Candidates) != 3 {
		t.Fatalf("policy node candidates = %+v", policy.Chains)
	}
	view, err := a.Catalog.Snapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(view.Chains) != 1 || len(view.Chains[0].Hops) != 2 || view.Chains[0].Hops[1] != "nk_l" {
		t.Fatalf("snapshot node hops = %+v", view.Chains)
	}
	hops, ok := a.Catalog.NodeChainHops(ctx, chain.ID)
	if !ok || len(hops) != 2 || hops[1] != "nk_l" {
		t.Fatalf("NodeChainHops = %v, %v", hops, ok)
	}

	// First Refresh records the node catalog fingerprint.
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	if got, _ := store.GetChain(ctx, chain.ID); got.CandidatesUpdatedAt == nil || !got.CandidatesUpdatedAt.Equal(clock.now) {
		t.Fatalf("catalog refresh timestamp = %v, want %v", got.CandidatesUpdatedAt, clock.now)
	}
	// Catalog change adds a node: Refresh regenerates enabled node candidates
	// without any recursive Refresh call.
	store.configs = append(store.configs, domain.NodeConfig{Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443, Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"}})
	if err := a.Catalog.Refresh(ctx); err != nil {
		t.Fatal(err)
	}
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(cands) != 4 {
		t.Fatalf("candidates after catalog refresh = %d, want 4", len(cands))
	}
}
