package app

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// lockedMemStore serializes every store call made through the Store interface.
// memStore is intentionally minimal and has some unlocked reads; concurrent
// probe/update tests need a race-free wrapper around it.
type lockedMemStore struct {
	*memStore
	lmu sync.Mutex
}

func (s *lockedMemStore) GetSettings(ctx context.Context) (domain.Settings, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetSettings(ctx)
}
func (s *lockedMemStore) ListChains(ctx context.Context) ([]domain.Chain, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListChains(ctx)
}
func (s *lockedMemStore) GetChain(ctx context.Context, id int64) (domain.Chain, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetChain(ctx, id)
}
func (s *lockedMemStore) CreateChainWithCandidates(ctx context.Context, chain domain.Chain, now time.Time, build func(domain.Chain) []domain.ChainCandidate) (domain.Chain, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.CreateChainWithCandidates(ctx, chain, now, build)
}
func (s *lockedMemStore) ReplaceNodeChainCandidates(ctx context.Context, chainID int64, expectRevision string, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ReplaceNodeChainCandidates(ctx, chainID, expectRevision, candidates, refreshedAt)
}
func (s *lockedMemStore) UpdateChain(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error) (domain.Chain, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.UpdateChain(ctx, id, expectRevision, mutate)
}
func (s *lockedMemStore) UpdateChainWithCandidates(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error, refreshedAt *time.Time, build func(domain.Chain, []domain.ChainCandidate) []domain.ChainCandidate) (domain.Chain, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.UpdateChainWithCandidates(ctx, id, expectRevision, mutate, refreshedAt, build)
}
func (s *lockedMemStore) SetChainHealth(ctx context.Context, chainID int64, health domain.Health) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetChainHealth(ctx, chainID, health)
}
func (s *lockedMemStore) ReplaceChainCandidates(ctx context.Context, chainID int64, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ReplaceChainCandidates(ctx, chainID, candidates, refreshedAt)
}
func (s *lockedMemStore) ListChainCandidates(ctx context.Context, chainID int64) ([]domain.ChainCandidate, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListChainCandidates(ctx, chainID)
}
func (s *lockedMemStore) GetChainCandidateHealth(ctx context.Context, chainID int64) (domain.PathHealthIndex, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetChainCandidateHealth(ctx, chainID)
}
func (s *lockedMemStore) SetChainCandidateHealth(ctx context.Context, chainID int64, pathKey string, health domain.ChainCandidateHealth) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetChainCandidateHealth(ctx, chainID, pathKey, health)
}
func (s *lockedMemStore) SetChainCandidateHealthBatch(ctx context.Context, chainID int64, landing domain.NodeKey, health map[string]domain.ChainCandidateHealth) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetChainCandidateHealthBatch(ctx, chainID, landing, health)
}
func (s *lockedMemStore) ListNodeConfigs(ctx context.Context) ([]domain.NodeConfig, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListNodeConfigs(ctx)
}
func (s *lockedMemStore) GetNodeConfig(ctx context.Context, key domain.NodeKey) (domain.NodeConfig, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetNodeConfig(ctx, key)
}
func (s *lockedMemStore) GetHealthIndex(ctx context.Context) (domain.HealthIndex, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetHealthIndex(ctx)
}
func (s *lockedMemStore) ListEntries(ctx context.Context) ([]domain.Entry, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListEntries(ctx)
}
func (s *lockedMemStore) ListAccounts(ctx context.Context, entryID int64) ([]domain.Account, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListAccounts(ctx, entryID)
}
func (s *lockedMemStore) ListNodeQualityStates(ctx context.Context) ([]domain.NodeQualityState, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.ListNodeQualityStates(ctx)
}
func (s *lockedMemStore) GetNodeQualityState(ctx context.Context, key domain.NodeKey) (domain.NodeQualityState, bool, error) {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.GetNodeQualityState(ctx, key)
}
func (s *lockedMemStore) SetNodeQualityState(ctx context.Context, state domain.NodeQualityState) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.SetNodeQualityState(ctx, state)
}
func (s *lockedMemStore) DeleteNodeQualityState(ctx context.Context, key domain.NodeKey) error {
	s.lmu.Lock()
	defer s.lmu.Unlock()
	return s.memStore.DeleteNodeQualityState(ctx, key)
}

// blockingProbeProber blocks inside the first Probe call until release is
// closed, letting a test observe whether another operation waits on the chain
// lock held by the probe.
type blockingProbeProber struct {
	once    sync.Once
	started chan struct{}
	release chan struct{}
	calls   int
	mu      sync.Mutex
}

func (p *blockingProbeProber) Probe(_ context.Context, target ProbeTarget, _ ProbeOptions) (ProbeOutcome, error) {
	p.once.Do(func() {
		close(p.started)
		<-p.release
	})
	p.mu.Lock()
	p.calls++
	p.mu.Unlock()
	return ProbeOutcome{Target: target, OK: true, LatencyMS: 50, At: time.Now().UTC()}, nil
}

func (p *blockingProbeProber) callCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.calls
}

// blockingReplaceStore blocks the first candidate replacement until release is
// closed, letting a test observe that Update holds the shared chain lock while
// replacing candidates.
type blockingReplaceStore struct {
	*lockedMemStore
	once    sync.Once
	started chan struct{}
	release chan struct{}
}

func (s *blockingReplaceStore) ReplaceChainCandidates(ctx context.Context, chainID int64, candidates []domain.ChainCandidate, refreshedAt *time.Time) error {
	s.once.Do(func() {
		close(s.started)
		<-s.release
	})
	return s.lockedMemStore.ReplaceChainCandidates(ctx, chainID, candidates, refreshedAt)
}

func (s *blockingReplaceStore) UpdateChainWithCandidates(ctx context.Context, id int64, expectRevision string, mutate func(*domain.Chain) error, refreshedAt *time.Time, build func(domain.Chain, []domain.ChainCandidate) []domain.ChainCandidate) (domain.Chain, error) {
	s.once.Do(func() {
		close(s.started)
		<-s.release
	})
	return s.lockedMemStore.UpdateChainWithCandidates(ctx, id, expectRevision, mutate, refreshedAt, build)
}

func TestNodeChainLockSerializesProbeAndUpdate(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
	store := &lockedMemStore{memStore: base}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := &blockingProbeProber{started: make(chan struct{}), release: make(chan struct{})}
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}

	probeDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
		probeDone <- err
	}()
	select {
	case <-prober.started:
	case <-time.After(2 * time.Second):
		t.Fatal("probe did not start")
	}

	name := "renamed-while-probing"
	updateDone := make(chan error, 1)
	go func() {
		_, err := a.Chains.Update(ctx, chain.ID, chain.Revision, ChainPatch{Name: &name})
		updateDone <- err
	}()
	select {
	case err := <-updateDone:
		t.Fatalf("Update completed while probe held the per-chain lock: %v", err)
	case <-time.After(30 * time.Millisecond):
	}

	close(prober.release)
	select {
	case err := <-probeDone:
		if err != nil {
			t.Fatalf("ProbeNodeChain: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("probe did not finish")
	}
	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("Update after probe: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Update did not proceed after the probe released the chain lock")
	}
	if prober.callCount() == 0 {
		t.Fatal("probe never called Prober.Probe")
	}
}

func TestNodeChainLockSerializesUpdateCandidatesAndProbe(t *testing.T) {
	ctx := context.Background()
	base := newMemStore()
	base.configs = nodeTestConfigs()
	base.health["nk_l"] = domain.Health{State: domain.HealthHealthy}
	chain := nodeProbeTestChain(t, base, 1, 2, 2)
	store := &blockingReplaceStore{
		lockedMemStore: &lockedMemStore{memStore: base},
		started:        make(chan struct{}),
		release:        make(chan struct{}),
	}
	clock := &fixedClock{now: time.Date(2026, 12, 19, 2, 0, 0, 0, time.UTC)}
	prober := newNodeFakeProber()
	a, err := New(Deps{Clock: clock, Store: store, Prober: prober})
	if err != nil {
		t.Fatal(err)
	}

	name := "renamed-during-replace"
	updateDone := make(chan error, 1)
	go func() {
		_, err := a.Chains.Update(ctx, chain.ID, chain.Revision, ChainPatch{Name: &name})
		updateDone <- err
	}()
	select {
	case <-store.started:
	case <-time.After(2 * time.Second):
		t.Fatal("Update did not reach candidate replacement")
	}

	probeDone := make(chan error, 1)
	go func() {
		_, err := a.Probes.ProbeNodeChain(ctx, chain.ID)
		probeDone <- err
	}()
	select {
	case err := <-probeDone:
		t.Fatalf("probe completed while Update held the chain lock replacing candidates: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	if got := prober.callCount(); got != 0 {
		t.Fatalf("probe calls while Update held chain lock = %d, want 0", got)
	}

	close(store.release)
	select {
	case err := <-updateDone:
		if err != nil {
			t.Fatalf("Update: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("Update did not finish after release")
	}
	select {
	case err := <-probeDone:
		if err != nil {
			t.Fatalf("probe after Update: %v", err)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("probe did not proceed after Update released the chain lock")
	}
	if prober.callCount() == 0 {
		t.Fatal("probe never probed after Update released the chain lock")
	}
}

func TestNodeChainLockDifferentChainsIndependent(t *testing.T) {
	unlockA := lockNodeChain(900001)
	defer unlockA()
	acquired := make(chan func(), 1)
	go func() { acquired <- lockNodeChain(900002) }()
	select {
	case unlockB := <-acquired:
		unlockB()
	case <-time.After(time.Second):
		t.Fatal("locking a different chain blocked on another chain's lock")
	}
}
