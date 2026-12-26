package app

import (
	"context"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeChainSelectionTransition describes a real selection-state change for a
// node chain. It is produced by the runtime evaluator after policy/health/path
// health updates so app can publish chain.node_switched without guessing.
type NodeChainSelectionTransition struct {
	ChainID        int64
	LandingNodeKey domain.NodeKey
	// Managed is true when the transition belongs to a managed node-access
	// chain (ordinary landing optimization) rather than an explicit node chain.
	Managed     bool
	OldPathKey  string
	NewPathKey  string
	OldHops     []domain.NodeKey
	NewHops     []domain.NodeKey
	OldSlot     int
	NewSlot     int
	OldState    string
	NewState    string
	Reason      string
	ToleranceMS int
}

// NodeChainSelectionEvaluator is an optional EngineRuntime capability. The
// runtime holds the per-chain selection state and is the single authority for
// both routing and the chain.node_switched event.
type NodeChainSelectionEvaluator interface {
	EvaluateNodeChainSelection(chainID int64) (NodeChainSelectionTransition, bool)
}

// NodeChainSelectionReader is an optional EngineRuntime capability: read the
// runtime's current node-chain selection without mutating state or emitting
// events. Runtimes that do not implement it fall back to score-based selection.
type NodeChainSelectionReader interface {
	CurrentNodeChainPath(chainID int64) (pathKey string, ok bool)
}

// currentNodeChainPath returns the runtime's current selected path for a node
// chain when the engine implements NodeChainSelectionReader.
func (c *CatalogService) currentNodeChainPath(chainID int64) (string, bool) {
	if c == nil || c.engine == nil {
		return "", false
	}
	if r, ok := c.engine.(NodeChainSelectionReader); ok {
		return r.CurrentNodeChainPath(chainID)
	}
	return "", false
}

// evaluateNodeChainSelections asks the runtime to re-evaluate each node chain
// and publishes chain.node_switched only for real transitions. Evaluation is
// read-only with respect to the catalog and never triggers a rebuild/push.
func (c *CatalogService) evaluateNodeChainSelections(ctx context.Context, chains []domain.Chain) {
	if c.engine == nil {
		return
	}
	evaluator, ok := c.engine.(NodeChainSelectionEvaluator)
	if !ok {
		return
	}
	for _, chain := range chains {
		if chain.Mode != domain.ChainModeNode {
			continue
		}
		c.publishNodeChainSelectionTransition(ctx, evaluator, chain.ID, chain.Managed)
	}
}

// evaluateNodeChainSelection re-evaluates only one node chain and publishes
// chain.node_switched only when the runtime reports a real transition.
func (c *CatalogService) evaluateNodeChainSelection(ctx context.Context, chainID int64) {
	if c.engine == nil {
		return
	}
	evaluator, ok := c.engine.(NodeChainSelectionEvaluator)
	if !ok {
		return
	}
	managed := false
	if c.store != nil {
		if ch, err := c.store.GetChain(ctx, chainID); err == nil {
			managed = ch.Managed
		}
	}
	c.publishNodeChainSelectionTransition(ctx, evaluator, chainID, managed)
}

// publishNodeChainSelectionTransition publishes the runtime-reported
// transition. Publish failures are ignored (publish never fails the caller).
func (c *CatalogService) publishNodeChainSelectionTransition(ctx context.Context, evaluator NodeChainSelectionEvaluator, chainID int64, managed bool) {
	transition, changed := evaluator.EvaluateNodeChainSelection(chainID)
	if !changed {
		return
	}
	// The chain row is authoritative for whether this is a managed chain; the
	// runtime may or may not have set the field on the transition.
	transition.Managed = transition.Managed || managed
	publish(ctx, c.bus, c.clock, domain.EventChainNodeSwitched, nodeChainSwitchedEventData(transition))
}

func nodeChainSwitchedEventData(tr NodeChainSelectionTransition) map[string]any {
	return map[string]any{
		"chain_id":         tr.ChainID,
		"managed":          tr.Managed,
		"landing_node_key": string(tr.LandingNodeKey),
		"old_hops":         autoChainHopsForEvent(tr.OldHops),
		"new_hops":         autoChainHopsForEvent(tr.NewHops),
		"old_prefix":       nodeChainPrefixForEvent(tr.OldHops),
		"new_prefix":       nodeChainPrefixForEvent(tr.NewHops),
		"old_path_key":     tr.OldPathKey,
		"new_path_key":     tr.NewPathKey,
		"old_slot":         tr.OldSlot,
		"new_slot":         tr.NewSlot,
		"old_state":        tr.OldState,
		"new_state":        tr.NewState,
		"reason":           tr.Reason,
		"tolerance_ms":     tr.ToleranceMS,
	}
}

// nodeChainPrefixForEvent returns the transit prefix (full path minus the fixed
// landing hop) for event payloads.
func nodeChainPrefixForEvent(hops []domain.NodeKey) []string {
	if len(hops) <= 1 {
		return []string{}
	}
	return autoChainHopsForEvent(hops[:len(hops)-1])
}
