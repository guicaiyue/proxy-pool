package app

import (
	"strconv"
	"strings"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessInternalNamePrefix marks managed chain rows in the chains table.
// Managed chains are identified by their managed flag and landing node, never
// by name; the stored name is an internal key in a namespace users cannot
// create, so a user chain named "node-access:<landing>" (or any other name)
// can coexist with the managed chain without a UNIQUE conflict. API/UI reads
// still display the product name "node-access:<landing>" through
// ChainDisplayName.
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

// validateUserChainName reserves the internal managed-chain namespace for new
// user-created chains. Existing user chains (including ones named
// "node-access:<landing>") are unaffected because only the reserved prefix is
// rejected.
func validateUserChainName(name string) error {
	if strings.HasPrefix(name, nodeAccessInternalNamePrefix) {
		return ValidationErrorf("name", "chain names starting with %q are reserved for managed node-access chains", nodeAccessInternalNamePrefix)
	}
	return nil
}

// validateUserChainRename applies the reserved-name rule only when the name is
// actually changed. Older databases may already contain a user chain whose
// name uses the reserved prefix (the namespace was introduced later); such a
// row must remain disableable and editable without being renamed, while any
// rename into the reserved namespace is rejected.
func validateUserChainRename(curName, nextName string) error {
	if nextName == curName {
		return nil
	}
	return validateUserChainName(nextName)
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
