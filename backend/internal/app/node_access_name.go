package app

import (
	"strconv"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessInternalNamePrefix marks managed chain rows in the chains table.
// Managed chains are identified by their managed flag and landing node, never
// by name; the stored name is an internal key so it never collides with a
// legacy user chain row. API/UI reads still display the product name
// "node-access:<landing>" through ChainDisplayName.
const nodeAccessInternalNamePrefix = "__node_access__:"

// nodeAccessInternalName returns the reserved stored name of the managed chain
// for one landing node.
func nodeAccessInternalName(landing domain.NodeKey) string {
	return nodeAccessInternalNamePrefix + string(landing)
}

// managedChainDisplayName returns the user-facing name of a managed chain.
func managedChainDisplayName(landing domain.NodeKey) string {
	return "node-access:" + string(landing)
}

// ChainDisplayName returns the name exposed by the API for a chain: managed
// chains keep their stable product name regardless of the internal row name,
// while user chains expose their own name unchanged.
func ChainDisplayName(c domain.Chain) string {
	if c.Managed && c.LandingNodeKey != "" {
		return managedChainDisplayName(c.LandingNodeKey)
	}
	return c.Name
}

// nodeAccessInternalNameFor returns the stored internal name for a new managed
// chain for landing. Managed chains are identified by their Managed flag and
// landing node, never by name, so the stored key only needs to be unique.
// The base key is deterministic; when an older user chain already occupies it
// (the reserved namespace was introduced after that row was created), the
// name stably falls back to "#2", "#3", ... without touching the user chain.
func nodeAccessInternalNameFor(landing domain.NodeKey, used map[string]bool) string {
	base := nodeAccessInternalName(landing)
	if !used[base] {
		return base
	}
	for i := 2; ; i++ {
		candidate := base + "#" + strconv.Itoa(i)
		if !used[candidate] {
			return candidate
		}
	}
}
