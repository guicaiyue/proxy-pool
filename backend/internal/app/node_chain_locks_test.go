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
