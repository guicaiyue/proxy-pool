package app

import (
	"context"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeAccessSelectionTransition describes a real selection-state change for a
// landing's node-access path. It is produced by the runtime evaluator after
// policy/health/path health updates so app can publish
// node.access_path_switched without guessing.
type NodeAccessSelectionTransition struct {
	LandingNodeKey domain.NodeKey
	OldTag         string
	NewTag         string
	OldHops        []domain.NodeKey
	NewHops        []domain.NodeKey
	OldState       string
	NewState       string
	Reason         string
	ToleranceMS    int
}

// NodeAccessSelectionEvaluator is an optional EngineRuntime capability. The
// runtime holds the per-landing selection state and is the single authority
// for both routing and the node.access_path_switched event.
type NodeAccessSelectionEvaluator interface {
	EvaluateNodeAccessSelection(landing domain.NodeKey) (NodeAccessSelectionTransition, bool)
}

// NodeAccessSelectionReader is an optional EngineRuntime capability: read the
// runtime's current node-access selection tag without mutating state or
// emitting events. Runtimes that do not implement it fall back to score-based
// selection.
type NodeAccessSelectionReader interface {
	CurrentNodeAccessPath(landing domain.NodeKey) (tag string, ok bool)
}

// currentNodeAccessPath returns the runtime's current selected content tag for
// a landing when the engine implements NodeAccessSelectionReader.
func (c *CatalogService) currentNodeAccessPath(landing domain.NodeKey) (string, bool) {
	if c == nil || c.engine == nil {
		return "", false
	}
	if r, ok := c.engine.(NodeAccessSelectionReader); ok {
		return r.CurrentNodeAccessPath(landing)
	}
	return "", false
}

// evaluateNodeAccessSelections asks the runtime to re-evaluate each landing
// and publishes node.access_path_switched only for real transitions.
func (c *CatalogService) evaluateNodeAccessSelections(ctx context.Context, landings []domain.NodeAccessLanding) {
	if c.engine == nil {
		return
	}
	evaluator, ok := c.engine.(NodeAccessSelectionEvaluator)
	if !ok {
		return
	}
	for _, l := range landings {
		if l.LandingNodeKey != "" {
			c.publishNodeAccessSelectionTransition(ctx, evaluator, l.LandingNodeKey)
		}
	}
}

// evaluateNodeAccessSelection re-evaluates only one landing and publishes
// node.access_path_switched only when the runtime reports a real transition.
func (c *CatalogService) evaluateNodeAccessSelection(ctx context.Context, landing domain.NodeKey) {
	if c.engine == nil {
		return
	}
	evaluator, ok := c.engine.(NodeAccessSelectionEvaluator)
	if !ok {
		return
	}
	c.publishNodeAccessSelectionTransition(ctx, evaluator, landing)
}

// publishNodeAccessSelectionTransition publishes the runtime-reported
// transition. Publish failures are ignored (publish never fails the caller).
func (c *CatalogService) publishNodeAccessSelectionTransition(ctx context.Context, evaluator NodeAccessSelectionEvaluator, landing domain.NodeKey) {
	transition, changed := evaluator.EvaluateNodeAccessSelection(landing)
	if !changed {
		return
	}
	oldTag, newTag := transition.OldTag, transition.NewTag
	if oldTag == "" && len(transition.OldHops) > 0 {
		oldTag = domain.PathTerminalTag(transition.OldHops)
	}
	if newTag == "" && len(transition.NewHops) > 0 {
		newTag = domain.PathTerminalTag(transition.NewHops)
	}
	publish(ctx, c.bus, c.clock, domain.EventNodeAccessPathSwitched, nodeAccessSwitchedEventData(transition, oldTag, newTag))
}

func nodeAccessSwitchedEventData(tr NodeAccessSelectionTransition, oldTag, newTag string) map[string]any {
	return map[string]any{
		"landing_node_key": string(tr.LandingNodeKey),
		"old_hops":         nodeChainHopsForEvent(tr.OldHops),
		"new_hops":         nodeChainHopsForEvent(tr.NewHops),
		"old_prefix":       nodeChainPrefixForEvent(tr.OldHops),
		"new_prefix":       nodeChainPrefixForEvent(tr.NewHops),
		"old_tag":          oldTag,
		"new_tag":          newTag,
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
	return nodeChainHopsForEvent(hops[:len(hops)-1])
}
