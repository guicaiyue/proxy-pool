package app

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

func createNodeProbeChain(t *testing.T, store *memStore, clock *fixedClock, name string, minHops, maxHops, limit int) domain.Chain {
	t.Helper()
	ctx := context.Background()
	chain, err := store.CreateChain(ctx, domain.Chain{
		Name:           name,
		Enabled:        true,
		Mode:           domain.ChainModeNode,
		LandingNodeKey: "nk_l",
		MinHops:        minHops,
		MaxHops:        maxHops,
		CandidateLimit: limit,
	})
	if err != nil {
		t.Fatal(err)
	}
	changed, err := replaceNodeChainCandidates(ctx, store, chain, clock.now)
	if err != nil || !changed {
		t.Fatalf("replace candidates changed=%v err=%v", changed, err)
	}
	return chain
}

func createNodeProbeChainWithID(t *testing.T, store *memStore, clock *fixedClock, id int64, name string, minHops, maxHops, limit int) domain.Chain {
	t.Helper()
	store.chainSeq = id - 1
	chain := createNodeProbeChain(t, store, clock, name, minHops, maxHops, limit)
	if chain.ID != id {
		t.Fatalf("created chain id = %d, want %d", chain.ID, id)
	}
	return chain
}

func nodeChainIDsSameSlot(t *testing.T, interval, tick time.Duration, count int) []int64 {
	t.Helper()
	bySlot := map[int][]int64{}
	for id := int64(1000); id < 100000; id++ {
		slot := domain.NodeChainProbeSlot(id, interval, tick)
		bySlot[slot] = append(bySlot[slot], id)
		if len(bySlot[slot]) >= count {
			return bySlot[slot][:count]
		}
	}
	t.Fatal("could not find chain ids sharing a slot")
	return nil
}

func resetProberCalls(p *nodeFakeProber) {
	p.mu.Lock()
	p.calls = nil
	p.mu.Unlock()
}

func TestProbeNodeChainDegradedLandingStillProbed(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	// Degraded landing with FailStreak/Stale must still be probed: only down is
	// unusable for routing. A degraded transit hop is also still probed.
	store.health["nk_l"] = domain.Health{State: domain.HealthDegraded, FailStreak: 2, Stale: true}
	store.health["nk_a"] = domain.Health{State: domain.HealthDegraded, FailStreak: 1}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	chain := createNodeProbeChain(t, store, clock, "degraded-landing", 1, 2, 4)
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 4 {
		t.Fatalf("candidates = %d, %v, want 4", len(cands), err)
	}
	manualStart := clock.now
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatalf("ProbeNodeChain with degraded landing: %v", err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls with degraded landing = %d, want 2 (budget 2)", got)
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	sampled := 0
	for _, c := range cands {
		h, ok := idx[c.PathKey]
		if !ok {
			continue
		}
		sampled++
		if h.SampleCount != 1 || h.SuccessCount != 1 || h.State != domain.HealthHealthy {
			t.Fatalf("candidate %s health after degraded round = %+v", c.PathKey, h)
		}
	}
	if sampled != 2 {
		t.Fatalf("sampled candidates = %d, want 2", sampled)
	}

	// The tier job also probes a chain whose landing is degraded once due.
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for i := range store.chains {
		if store.chains[i].ID == chain.ID {
			store.chains[i].Managed = true
		}
	}
	resetProberCalls(prober)
	advanceFixedClockToNodeChainDue(clock, chain.ID, domain.NodeChainTierInterval(domain.NodeTierNormal), domain.NodeChainTierTick(domain.NodeTierNormal), manualStart)
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("tier probe with degraded landing: %v", err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("tier probe calls with degraded landing = %d, want 2 (budget 2)", got)
	}
}

func TestProbeNodeChainSkipsDownDisabledOrMissingTransitHops(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	store.health["nk_a"] = domain.Health{State: domain.HealthDown}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	chain := createNodeProbeChain(t, store, clock, "skip-transit", 2, 2, 8)
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 3 {
		t.Fatalf("candidates = %d, %v, want 3", len(cands), err)
	}
	skippedPath := ""
	expectedTags := map[string]bool{}
	for _, c := range cands {
		tag := domain.ChainCandidateTerminalTag(chain.ID, c.Slot, len(c.Hops))
		if c.Hops[0] == "nk_a" {
			skippedPath = c.PathKey
			continue
		}
		expectedTags[tag] = true
	}
	if skippedPath == "" {
		t.Fatal("no candidate routed through nk_a")
	}
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatalf("ProbeNodeChain: %v", err)
	}
	calls := prober.snapshotCalls()
	if len(calls) != len(expectedTags) {
		t.Fatalf("probe calls = %d, want %d (down transit candidate skipped)", len(calls), len(expectedTags))
	}
	for _, call := range calls {
		if !expectedTags[call.Tag] {
			t.Fatalf("probed a candidate with a down transit hop: %+v", call)
		}
	}
	idx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if _, ok := idx[skippedPath]; ok {
		t.Fatalf("down transit candidate received health: %+v", idx[skippedPath])
	}
	for _, c := range cands {
		if c.PathKey == skippedPath {
			continue
		}
		if h, ok := idx[c.PathKey]; !ok || h.SampleCount != 1 {
			t.Fatalf("healthy transit candidate %s health = %+v ok=%v", c.PathKey, h, ok)
		}
	}

	// Disabled and missing transit nodes are skipped too: all candidates are
	// now unusable, so no probe runs. Advance past the reuse window first so
	// the second manual probe really executes.
	clock.now = clock.now.Add(6 * time.Second)
	before := prober.callCount()
	for i := range store.configs {
		if store.configs[i].Key == "nk_b" {
			store.configs[i].Disabled = true
		}
	}
	kept := make([]domain.NodeConfig, 0, len(store.configs))
	for _, cfg := range store.configs {
		if cfg.Key == "nk_c" {
			continue
		}
		kept = append(kept, cfg)
	}
	store.configs = kept
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatalf("ProbeNodeChain with all candidates skipped: %v", err)
	}
	if got := prober.callCount(); got != before {
		t.Fatalf("probe calls with disabled/missing transit = %d, want unchanged %d", got, before)
	}
	stored, err := store.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Health.State != domain.HealthDown {
		t.Fatalf("chain health with all candidates unavailable = %q, want down", stored.Health.State)
	}
}

type countingNodeProbeStore struct {
	*memStore
	listConfigs   atomic.Int32
	getHealth     atomic.Int32
	getSettings   atomic.Int32
	listChains    atomic.Int32
	listQuality   atomic.Int32
	listEntries   atomic.Int32
	listAccounts  atomic.Int32
	singleWrites  atomic.Int32
	batchWrites   atomic.Int32
	batchMu       sync.Mutex
	batchLandings []domain.NodeKey
	batchSizes    []int
}

func (s *countingNodeProbeStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	s.getSettings.Add(1)
	return s.memStore.GetSettings(ctx)
}
func (s *countingNodeProbeStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.listConfigs.Add(1)
	return s.memStore.ListNodeConfigs(ctx)
}
func (s *countingNodeProbeStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.getHealth.Add(1)
	return s.memStore.GetHealthIndex(ctx)
}
func (s *countingNodeProbeStore) ListChains(ctx context.Context) ([]domain.Chain, error) {
	s.listChains.Add(1)
	return s.memStore.ListChains(ctx)
}
func (s *countingNodeProbeStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.listQuality.Add(1)
	return s.memStore.ListNodeQualityStates(ctx)
}
func (s *countingNodeProbeStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.listEntries.Add(1)
	return s.memStore.ListEntries(ctx)
}
func (s *countingNodeProbeStore) ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error) {
	s.listAccounts.Add(1)
	return s.memStore.ListAccounts(ctx, entryID)
}
func (s *countingNodeProbeStore) SetChainCandidateHealth(ctx context.Context, chainID int64, pathKey string, health domain.ChainCandidateHealth) error {
	s.singleWrites.Add(1)
	return s.memStore.SetChainCandidateHealth(ctx, chainID, pathKey, health)
}
func (s *countingNodeProbeStore) SetChainCandidateHealthBatch(ctx context.Context, chainID int64, landing domain.NodeKey, health map[string]domain.ChainCandidateHealth) error {
	s.batchWrites.Add(1)
	s.batchMu.Lock()
	s.batchLandings = append(s.batchLandings, landing)
	s.batchSizes = append(s.batchSizes, len(health))
	s.batchMu.Unlock()
	return s.memStore.SetChainCandidateHealthBatch(ctx, chainID, landing, health)
}

func TestProbeNodeChainsForTierLoadsSnapshotOnceAndBatchesHealth(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	base.settings.ProbeConcurrency = 1
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	ids := nodeChainIDsSameSlot(t, interval, tick, 3)
	createNodeProbeChainWithID(t, base, clock, ids[0], "snap-1", 1, 2, 4)
	createNodeProbeChainWithID(t, base, clock, ids[1], "snap-2", 1, 2, 4)
	createNodeProbeChainWithID(t, base, clock, ids[2], "snap-3", 1, 2, 4)
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	// Only managed node-access chains are implicitly referenced now that
	// entries no longer point at chains.
	for i := range base.chains {
		base.chains[i].Managed = true
	}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeChainDue(clock, ids[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	if got := store.getSettings.Load(); got != 1 {
		t.Fatalf("GetSettings calls = %d, want 1 per round", got)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls = %d, want 1 per round", got)
	}
	// One snapshot read plus one landing-availability re-read per leader.
	if got := store.getHealth.Load(); got != 4 {
		t.Fatalf("GetHealthIndex calls = %d, want 4 (snapshot + 3 leader re-reads)", got)
	}
	if got := store.listChains.Load(); got != 1 {
		t.Fatalf("ListChains calls = %d, want 1 per round", got)
	}
	if got := store.listQuality.Load(); got != 1 {
		t.Fatalf("ListNodeQualityStates calls = %d, want 1 per round", got)
	}
	if got := store.listEntries.Load(); got != 0 {
		t.Fatalf("ListEntries calls = %d, want 0 (chain references no longer read entries)", got)
	}
	if got := store.listAccounts.Load(); got != 0 {
		t.Fatalf("ListAccounts calls = %d, want 0 (chain references no longer read accounts)", got)
	}
	if got := store.singleWrites.Load(); got != 0 {
		t.Fatalf("single candidate health writes = %d, want 0 (batch only)", got)
	}
	if got := store.batchWrites.Load(); got != 3 {
		t.Fatalf("batch candidate health writes = %d, want 3 (one per chain)", got)
	}
	store.batchMu.Lock()
	defer store.batchMu.Unlock()
	for i, landing := range store.batchLandings {
		if landing != "nk_l" {
			t.Fatalf("batch %d landing = %q, want nk_l", i, landing)
		}
		if store.batchSizes[i] != 2 {
			t.Fatalf("batch %d size = %d, want 2 (budget 2)", i, store.batchSizes[i])
		}
	}
	if got := prober.callCount(); got != 6 {
		t.Fatalf("probe calls = %d, want 6 (3 chains x budget 2)", got)
	}
}

func TestProbeNodeChainsForTierSlowRefreshUsesSnapshot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, base, clock, "slow-refresh-snapshot", 2, 2, 8)
	if err := base.setChainCandidatesUpdatedAt(ctx, chain.ID, clock.now.Add(-2*time.Hour)); err != nil {
		t.Fatal(err)
	}
	// A new transit node makes the slow refresh change the candidate set.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for i := range base.chains {
		if base.chains[i].ID == chain.ID {
			base.chains[i].Managed = true
		}
	}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeChainDue(clock, chain.ID, domain.NodeChainTierInterval(domain.NodeTierNormal), domain.NodeChainTierTick(domain.NodeTierNormal), time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls with slow refresh = %d, want 1 (snapshot reused)", got)
	}
	// One snapshot read plus one landing-availability re-read by the leader.
	if got := store.getHealth.Load(); got != 2 {
		t.Fatalf("GetHealthIndex calls with slow refresh = %d, want 2 (snapshot + leader re-read)", got)
	}
	cands, err := base.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 4 {
		t.Fatalf("candidates after slow refresh = %d, %v, want 4", len(cands), err)
	}
	if got := prober.callCount(); got != 2 {
		t.Fatalf("probe calls after slow refresh = %d, want 2 (budget 2)", got)
	}
	if got := store.batchWrites.Load(); got != 1 {
		t.Fatalf("batch writes after slow refresh = %d, want 1", got)
	}
}

// TestProbeNodeChainsForTierSlowRefreshMultipleChainsReuseSnapshot verifies a
// tier round that expires several chains' candidates still reads the node
// catalog once and regenerates every chain through the shared snapshot write
// path.
func TestProbeNodeChainsForTierSlowRefreshMultipleChainsReuseSnapshot(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	// Serial leaders keep the in-memory store helper's unsynchronized chain
	// reads/writes on one goroutine; the snapshot reuse assertion is unaffected.
	base.settings.ProbeConcurrency = 1
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	ids := nodeChainIDsSameSlot(t, interval, tick, 3)
	chains := make([]domain.Chain, 0, len(ids))
	for i, id := range ids {
		chains = append(chains, createNodeProbeChainWithID(t, base, clock, id, fmt.Sprintf("slow-snap-%d", i), 2, 2, 8))
	}
	for i := range base.chains {
		base.chains[i].Managed = true
	}
	// A new transit node makes every expired chain's slow refresh change its
	// candidate set.
	base.configs = append(base.configs, domain.NodeConfig{
		Key: "nk_d", Name: "d", Protocol: "vless", Server: "d.example", Port: 443,
		Country: "JP", SourceIDs: []int64{1}, Tags: []string{"edge"},
	})
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for _, ch := range chains {
		if err := base.setChainCandidatesUpdatedAt(ctx, ch.ID, clock.now.Add(-2*time.Hour)); err != nil {
			t.Fatal(err)
		}
	}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	advanceFixedClockToNodeChainDue(clock, ids[0], interval, tick, time.Time{})
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatalf("ProbeNodeChainsForTier: %v", err)
	}
	if got := store.listConfigs.Load(); got != 1 {
		t.Fatalf("ListNodeConfigs calls with %d expired chains = %d, want 1 (snapshot reused)", len(chains), got)
	}
	for _, ch := range chains {
		cands, err := base.ListChainCandidates(ctx, ch.ID)
		if err != nil || len(cands) != 4 {
			t.Fatalf("chain %d candidates after slow refresh = %d, %v, want 4", ch.ID, len(cands), err)
		}
	}
}

type batchGuardStore struct {
	*memStore
	mu          sync.Mutex
	calls       int
	ret         error
	lastLanding domain.NodeKey
	lastSize    int
}

func (s *batchGuardStore) SetChainCandidateHealthBatch(ctx context.Context, chainID int64, landing domain.NodeKey, health map[string]domain.ChainCandidateHealth) error {
	s.mu.Lock()
	s.calls++
	s.lastLanding = landing
	s.lastSize = len(health)
	ret := s.ret
	s.mu.Unlock()
	if ret != nil {
		return ret
	}
	return s.memStore.SetChainCandidateHealthBatch(ctx, chainID, landing, health)
}

func (s *batchGuardStore) setRet(err error) {
	s.mu.Lock()
	s.ret = err
	s.mu.Unlock()
}

func (s *batchGuardStore) snapshot() (int, domain.NodeKey, int) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.calls, s.lastLanding, s.lastSize
}

func TestProbeNodeChainBatchGuardDiscardAndError(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, base, clock, "batch-guard", 1, 2, 2)
	store := &batchGuardStore{memStore: base}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)

	// A concurrent candidate/chain change makes the guarded batch discard the
	// writes; the round is not treated as a failure.
	for _, guardErr := range []error{
		fmt.Errorf("%w: candidate removed", domain.ErrNotFound),
		fmt.Errorf("%w: chain changed", domain.ErrConflict),
	} {
		store.setRet(guardErr)
		clock.now = clock.now.Add(6 * time.Second)
		if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
			t.Fatalf("ProbeNodeChain with guard error %v: %v", guardErr, err)
		}
		calls, landing, size := store.snapshot()
		if landing != "nk_l" || size != 2 {
			t.Fatalf("batch call landing/size = %q/%d, want nk_l/2", landing, size)
		}
		if calls == 0 {
			t.Fatal("batch write was never attempted")
		}
	}
	idx, err := base.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(idx) != 0 {
		t.Fatalf("guarded batch still wrote candidate health: %+v", idx)
	}
	stored, err := base.GetChain(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if stored.Health.CheckedAt == nil {
		t.Fatal("chain aggregate health not stored after discarded batch")
	}

	// A real store failure still fails the round.
	store.setRet(errors.New("disk failure"))
	clock.now = clock.now.Add(6 * time.Second)
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err == nil {
		t.Fatal("ProbeNodeChain succeeded despite store batch failure")
	}
}

type incrementalProbeEngine struct {
	*fakeEngine
	mu       sync.Mutex
	updates  []domain.PathHealthIndex
	evaluted []int64
}

func (e *incrementalProbeEngine) UpdatePathHealth(index domain.PathHealthIndex) {
	e.mu.Lock()
	defer e.mu.Unlock()
	cp := domain.PathHealthIndex{}
	for k, v := range index {
		cp[k] = v
	}
	e.updates = append(e.updates, cp)
}

func (e *incrementalProbeEngine) EvaluateNodeChainSelection(chainID int64) (NodeChainSelectionTransition, bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.evaluted = append(e.evaluted, chainID)
	return NodeChainSelectionTransition{}, false
}

func (e *incrementalProbeEngine) snapshot() (updates []domain.PathHealthIndex, evaluated []int64) {
	e.mu.Lock()
	defer e.mu.Unlock()
	return append([]domain.PathHealthIndex(nil), e.updates...), append([]int64(nil), e.evaluted...)
}

func TestProbeNodeChainPushesOnlyPerChainPathHealth(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, store, clock, "incremental-1", 1, 2, 4)
	other := createNodeProbeChain(t, store, clock, "incremental-2", 1, 2, 4)
	cands, err := store.ListChainCandidates(ctx, chain.ID)
	if err != nil || len(cands) != 4 {
		t.Fatalf("candidates = %d, %v, want 4", len(cands), err)
	}
	otherCands, err := store.ListChainCandidates(ctx, other.ID)
	if err != nil || len(otherCands) != 4 {
		t.Fatalf("other candidates = %d, %v, want 4", len(otherCands), err)
	}
	engine := &incrementalProbeEngine{fakeEngine: &fakeEngine{}}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Engine: engine})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	if _, err := a.Probes.ProbeNodeChain(ctx, chain.ID); err != nil {
		t.Fatalf("ProbeNodeChain: %v", err)
	}
	if engine.setPolicy != 0 {
		t.Fatalf("SetPolicy calls = %d, want 0 (PublishPolicy must be removed from probe)", engine.setPolicy)
	}
	if engine.applyCalls != 0 {
		t.Fatalf("Apply calls = %d, want 0 (no engine rebuild from probe)", engine.applyCalls)
	}
	updates, evaluated := engine.snapshot()
	if len(updates) != 1 {
		t.Fatalf("incremental path-health updates = %d, want 1", len(updates))
	}
	wantKeys := map[string]bool{}
	for _, c := range cands {
		wantKeys[c.PathKey] = true
	}
	probedIdx, err := store.GetChainCandidateHealth(ctx, chain.ID)
	if err != nil {
		t.Fatal(err)
	}
	if len(probedIdx) != 2 {
		t.Fatalf("store candidate health entries = %d, want 2 (budget 2)", len(probedIdx))
	}
	if len(updates[0]) != len(probedIdx) {
		t.Fatalf("updated path keys = %d, want %d (probed paths only)", len(updates[0]), len(probedIdx))
	}
	for key := range updates[0] {
		if !wantKeys[key] {
			t.Fatalf("incremental update included foreign path key %q", key)
		}
	}
	for _, c := range otherCands {
		if _, ok := updates[0][c.PathKey]; ok {
			t.Fatalf("incremental update included other chain path %q", c.PathKey)
		}
	}
	if len(evaluated) != 1 || evaluated[0] != chain.ID {
		t.Fatalf("selection evaluations = %v, want [%d]", evaluated, chain.ID)
	}

	// A chain with no candidates still pushes/evaluates only itself and never
	// rebuilds the policy.
	empty, err := store.CreateChain(ctx, domain.Chain{
		Name: "incremental-empty", Enabled: true, Mode: domain.ChainModeNode,
		LandingNodeKey: "nk_l", MinHops: 1, MaxHops: 2, CandidateLimit: 2,
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.Probes.ProbeNodeChain(ctx, empty.ID); err != nil {
		t.Fatalf("ProbeNodeChain empty: %v", err)
	}
	updates, evaluated = engine.snapshot()
	if len(updates) != 1 {
		t.Fatalf("empty chain triggered path-health update: %d updates", len(updates))
	}
	if len(evaluated) != 2 || evaluated[1] != empty.ID {
		t.Fatalf("selection evaluations = %v, want chain then empty chain", evaluated)
	}
	if engine.setPolicy != 0 {
		t.Fatalf("SetPolicy calls after empty probe = %d, want 0", engine.setPolicy)
	}
}

func TestProbeNodeChainsForTierLogsRoundSummary(t *testing.T) {
	ctx := context.Background()
	store := newMemStore()
	store.configs = nodeTestConfigs()
	store.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, store, clock, "summary", 1, 2, 4)
	store.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	for i := range store.chains {
		if store.chains[i].ID == chain.ID {
			store.chains[i].Managed = true
		}
	}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, time.Time{})
	firstStart := clock.now
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	logs := func() []domain.LogEntry {
		store.mu.Lock()
		defer store.mu.Unlock()
		return append([]domain.LogEntry(nil), store.logs...)
	}
	findSummary := func() map[string]any {
		t.Helper()
		all := logs()
		for i := len(all) - 1; i >= 0; i-- {
			if all[i].Message == "node chain tier probe round finished" {
				return all[i].Attrs
			}
		}
		t.Fatal("tier round summary log not found")
		return nil
	}
	attrs := findSummary()
	if attrs["tier"] != int(domain.NodeTierNormal) {
		t.Fatalf("log tier = %#v, want %d", attrs["tier"], int(domain.NodeTierNormal))
	}
	if attrs["chains"] != 1 || attrs["probed_chains"] != int64(1) || attrs["due_chains"] != 1 {
		t.Fatalf("log chain counts = %#v", attrs)
	}
	if attrs["skipped_landing_chains"] != int64(0) || attrs["skipped_candidate_chains"] != int64(0) {
		t.Fatalf("log skipped chains = %#v", attrs)
	}
	if attrs["probed_candidates"] != int64(2) || attrs["skipped_candidates"] != int64(0) {
		t.Fatalf("log candidate counts = %#v", attrs)
	}
	if attrs["skipped_budget_candidates"] != int64(2) || attrs["skipped_cooldown_candidates"] != int64(0) {
		t.Fatalf("log skipped candidate reasons = %#v", attrs)
	}
	if attrs["skipped_inflight_chains"] != int64(0) || attrs["skipped_not_due_chains"] != int64(0) {
		t.Fatalf("log due filter counts = %#v", attrs)
	}
	if _, ok := attrs["duration_ms"].(int64); !ok {
		t.Fatalf("log duration_ms missing or wrong type: %#v", attrs["duration_ms"])
	}
	if _, ok := attrs["refreshed_chains"].(int64); !ok {
		t.Fatalf("log refreshed_chains missing: %#v", attrs)
	}

	// Landing disabled: advance to the next due slot; the chain is counted as
	// skipped (landing) and not probed. A managed chain keeps exploring transit
	// while its landing direct probe is down, so the landing gate is triggered
	// by a disabled/missing landing config instead.
	advanceFixedClockToNodeChainDue(clock, chain.ID, interval, tick, firstStart)
	for i := range store.configs {
		if store.configs[i].Key == "nk_l" {
			store.configs[i].Disabled = true
		}
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	attrs = findSummary()
	if attrs["chains"] != 1 || attrs["probed_chains"] != int64(0) || attrs["skipped_landing_chains"] != int64(1) || attrs["due_chains"] != 1 {
		t.Fatalf("log counts with down landing = %#v", attrs)
	}
	if attrs["probed_candidates"] != int64(0) {
		t.Fatalf("log probed candidates with down landing = %#v", attrs)
	}
}

// TestProbeNodeChainsForTierEmptyRoundSkipsSnapshotLoad verifies that an
// empty tier tick (no due chains) reads only chains and landing tiers and
// never loads settings, configs, health or entry/account references.
func TestProbeNodeChainsForTierEmptyRoundSkipsSnapshotLoad(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	chain := createNodeProbeChain(t, base, clock, "empty-round", 1, 2, 4)
	base.quality["nk_l"] = domain.NodeQualityState{NodeKey: "nk_l", Tier: domain.NodeTierNormal}
	store := &countingNodeProbeStore{memStore: base}
	prober := newNodeFakeProber()
	logger, debugLog := newDebugLogCapture()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober, Logger: logger})
	if err != nil {
		t.Fatal(err)
	}
	pauseNodeAccessWake(a)
	// Pick a clock time that is NOT the chain's T2 slot.
	interval := domain.NodeChainTierInterval(domain.NodeTierNormal)
	tick := domain.NodeChainTierTick(domain.NodeTierNormal)
	for i := 0; i < 64 && domain.NodeChainProbeSlotMatches(chain.ID, interval, tick, clock.now); i++ {
		clock.now = clock.now.Add(tick)
	}
	if domain.NodeChainProbeSlotMatches(chain.ID, interval, tick, clock.now) {
		t.Fatal("could not find a non-matching slot time")
	}
	if err := a.Probes.ProbeNodeChainsForTier(ctx, domain.NodeTierNormal); err != nil {
		t.Fatal(err)
	}
	if prober.callCount() != 0 {
		t.Fatalf("empty round probed %d candidates", prober.callCount())
	}
	if got := store.listChains.Load(); got != 1 {
		t.Fatalf("ListChains calls = %d, want 1", got)
	}
	if got := store.listQuality.Load(); got != 1 {
		t.Fatalf("ListNodeQualityStates calls = %d, want 1", got)
	}
	if got := store.listEntries.Load(); got != 0 {
		t.Fatalf("ListEntries calls in empty round = %d, want 0", got)
	}
	if got := store.listAccounts.Load(); got != 0 {
		t.Fatalf("ListAccounts calls in empty round = %d, want 0", got)
	}
	if got := store.getSettings.Load(); got != 0 {
		t.Fatalf("GetSettings calls in empty round = %d, want 0", got)
	}
	if got := store.listConfigs.Load(); got != 0 {
		t.Fatalf("ListNodeConfigs calls in empty round = %d, want 0", got)
	}
	if got := store.getHealth.Load(); got != 0 {
		t.Fatalf("GetHealthIndex calls in empty round = %d, want 0", got)
	}
	// The empty round must not publish a durable bus log; it only goes to the
	// process debug logger with due_chains=0.
	base.mu.Lock()
	defer base.mu.Unlock()
	for _, entry := range base.logs {
		if entry.Message == "node chain tier probe round finished" {
			t.Fatalf("empty round published a bus log: level %q attrs %#v", entry.Level, entry.Attrs)
		}
	}
	if !debugLog.Contains("node chain tier probe round finished") || !debugLog.Contains("due_chains=0") {
		t.Fatalf("debug log missing empty round summary: %s", debugLog.String())
	}
}
