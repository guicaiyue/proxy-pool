package app

import (
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeAccessOutboundBudget caps the total reserved candidate outbound count of
// node access landings: NodeAccessMaxLandings * NodeAccessOutboundCost() =
// 1024 * 4 = 4096, because hop 0 reuses the node's own outbound and only
// hops i>=1 get dedicated outbounds.
const NodeAccessOutboundBudget = 4096

// nodeAccessBudgetGate serializes every write that can change the node-access
// outbound budget: landing creation/deletion via NodeAccessService. Services
// constructed directly without an App (unit tests) may leave it nil, which
// behaves as an unserialized single-process writer.
type nodeAccessBudgetGate struct {
	mu sync.Mutex
}

func (g *nodeAccessBudgetGate) lock() func() {
	if g == nil {
		return func() {}
	}
	g.mu.Lock()
	return g.mu.Unlock
}

// nodeAccessOutboundCost delegates to domain.NodeAccessOutboundCost (4 per landing).
func nodeAccessOutboundCost() int {
	return domain.NodeAccessOutboundCost()
}
