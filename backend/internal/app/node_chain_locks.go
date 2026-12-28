package app

import "sync"

// nodeChainLocks holds the shared per-chain serialization locks. ProbeService
// (probe/refresh) and NodeAccessService (managed chain create/delete/candidate
// replacement) acquire the lock for a chain ID so a concurrent reconcile
// cannot replace or delete candidates while a probe is writing candidate
// health.
var nodeChainLocks = struct {
	mu   sync.Mutex
	byID map[int64]*sync.Mutex
}{byID: make(map[int64]*sync.Mutex)}

// lockNodeChain acquires the shared per-chain lock and returns its unlock
// function. Locks are per chain ID, so different chains never block each
// other. The lock must not be held while acquiring another per-chain lock.
func lockNodeChain(chainID int64) func() {
	nodeChainLocks.mu.Lock()
	mu, ok := nodeChainLocks.byID[chainID]
	if !ok {
		mu = &sync.Mutex{}
		nodeChainLocks.byID[chainID] = mu
	}
	nodeChainLocks.mu.Unlock()
	mu.Lock()
	return mu.Unlock
}
