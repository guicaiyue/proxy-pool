package app

import (
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeChainOutboundBudget caps the total reserved candidate outbound count of
// enabled managed node chains: Σ(candidate_limit × max_hops). It is named so
// the ceiling has one source of truth and can be recalibrated later. Every
// write that can change the set is serialized behind the same budget gate as
// NodeAccessService.Reconcile, so an over-budget managed chain is rejected
// before it is committed.
const NodeChainOutboundBudget = 4096

// nodeChainBudgetGate serializes every write that can change the node-chain
// outbound budget: managed chain creation/deletion via NodeAccessService.
// A plain mutex is the equivalent serialization boundary for the store's short
// check+write transactions: the check and the commit happen while no other
// budget-changing writer can interleave, so a write that would exceed the cap
// is never committed. Services constructed directly without an App (unit
// tests) may leave it nil, which behaves as an unserialized single-process
// writer.
type nodeChainBudgetGate struct {
	mu sync.Mutex
}

func (g *nodeChainBudgetGate) lock() func() {
	if g == nil {
		return func() {}
	}
	g.mu.Lock()
	return g.mu.Unlock
}

// nodeChainOutboundCost delegates to the one domain reservation rule:
// candidate_limit x max_hops for every node chain, regardless of any stored or
// selected Hops view. All budget paths use the same calculation.
func nodeChainOutboundCost(c domain.Chain) int {
	return domain.NodeChainOutboundCost(c)
}
