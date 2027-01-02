package domain

import (
	"fmt"
	"strings"
	"time"
)

// NodeAccessPath is the materialized path to a landing. At most one active path
// is stored per landing. LatencyMS and CheckedAt are the latest measured
// end-to-end latency and check time of this path (nil latency = unmeasured).
type NodeAccessPath struct {
	LandingNodeKey NodeKey `json:"landing_node_key"`
	// RelayNodeKey is "" for the direct [L] path, otherwise the first transit hop Hops[0].
	RelayNodeKey NodeKey    `json:"relay_node_key"`
	Hops         []NodeKey  `json:"hops"`
	Tag          string     `json:"tag"`
	Active       bool       `json:"active"`
	LatencyMS    *int64     `json:"latency_ms"`
	CheckedAt    *time.Time `json:"checked_at"`
	CreatedAt    time.Time  `json:"created_at"`
	UpdatedAt    time.Time  `json:"updated_at"`
}

// ValidateNodeAccessHops checks a persisted path's hops: 1..NodeAccessMaxHops
// distinct non-empty node keys without '/', the last hop is exactly landing,
// and the transit prefix never contains landing.
func ValidateNodeAccessHops(hops []NodeKey, landing NodeKey) error {
	if strings.TrimSpace(string(landing)) == "" || strings.Contains(string(landing), "/") {
		return fmt.Errorf("%w: invalid landing_node_key %q", ErrInvalid, landing)
	}
	if len(hops) == 0 {
		return fmt.Errorf("%w: node access path requires at least one hop", ErrInvalid)
	}
	if len(hops) > NodeAccessMaxHops {
		return fmt.Errorf("%w: node access path supports at most %d hops", ErrInvalid, NodeAccessMaxHops)
	}
	for i, h := range hops {
		if strings.TrimSpace(string(h)) == "" || strings.Contains(string(h), "/") {
			return fmt.Errorf("%w: invalid node access path hop %q", ErrInvalid, h)
		}
		for j := 0; j < i; j++ {
			if hops[j] == h {
				return fmt.Errorf("%w: duplicate node access path hop %q", ErrInvalid, h)
			}
		}
	}
	if hops[len(hops)-1] != landing {
		return fmt.Errorf("%w: node access path last hop %q must equal landing node %q", ErrInvalid, hops[len(hops)-1], landing)
	}
	return nil
}

// ValidateNodeAccessPath validates a persisted NodeAccessPath's landing,
// relay_node_key, tag and hops consistency.
func ValidateNodeAccessPath(landing NodeKey, relay NodeKey, tag string, hops []NodeKey) error {
	if err := ValidateNodeAccessHops(hops, landing); err != nil {
		return err
	}
	wantRelay := NodeKey("")
	if len(hops) > 1 {
		wantRelay = hops[0]
	}
	if relay != wantRelay {
		return fmt.Errorf("%w: relay_node_key %q does not match hops %v", ErrInvalid, relay, hops)
	}
	wantTag := PathTerminalTag(hops)
	if tag == "" || tag != wantTag {
		return fmt.Errorf("%w: tag %q does not match hops terminal tag %q", ErrInvalid, tag, wantTag)
	}
	return nil
}

// NodeOutboundTag returns the node outbound tag for a node key: n:<key>.
func NodeOutboundTag(key NodeKey) string {
	return "n:" + string(key)
}

// PathHopTag returns the outbound tag for hop i of a path, derived solely from
// the node sequence up to hop i: hop 0 reuses the shared node outbound
// n:<hops[0]> and hops i>=1 use p:<hops[0]>/.../<hops[i]>. It returns "" when
// hops is empty, i is out of range, or any participating node key is empty or
// contains "/".
func PathHopTag(hops []NodeKey, i int) string {
	if len(hops) == 0 || i < 0 || i >= len(hops) {
		return ""
	}
	parts := make([]string, i+1)
	for j := 0; j <= i; j++ {
		k := string(hops[j])
		if k == "" || strings.Contains(k, "/") {
			return ""
		}
		parts[j] = k
	}
	if i == 0 {
		return NodeOutboundTag(hops[0])
	}
	return "p:" + strings.Join(parts, "/")
}

// PathTerminalTag returns the terminal outbound tag of a path:
// n:<landing> for a direct [L] path, or p:<hops[0]>/.../<last> for multi-hop
// paths. Empty hops or invalid node keys return "".
func PathTerminalTag(hops []NodeKey) string {
	if len(hops) == 0 {
		return ""
	}
	return PathHopTag(hops, len(hops)-1)
}

// NodeRouteLookup resolves a node route by key, returning false when the node
// is absent from the policy snapshot.
type NodeRouteLookup func(NodeKey) (NodeRoute, bool)

// linearNodeRouteLookup adapts a route slice to NodeRouteLookup.
func linearNodeRouteLookup(routes []NodeRoute) NodeRouteLookup {
	return func(key NodeKey) (NodeRoute, bool) {
		for _, r := range routes {
			if r.Key == key {
				return r, true
			}
		}
		return NodeRoute{}, false
	}
}

// NodeAccessCandidateUsableLookup reports whether a path is usable: every hop
// (including the landing) exists, is enabled in nodes.disabled and is outside
// its disabled_until window at now.
func NodeAccessCandidateUsableLookup(hops []NodeKey, landing NodeKey, lookup NodeRouteLookup, nodeHealth HealthIndex, now time.Time) bool {
	if ValidateNodeAccessHops(hops, landing) != nil {
		return false
	}
	for _, key := range hops {
		r, ok := lookup(key)
		if !ok || r.Disabled || !nodeHealth.UsableAt(key, now) {
			return false
		}
	}
	return true
}

// NodeAccessLatencyLimit is the strictest limit among enabled ports whose
// durable filters match the landing. Keepalive and routing must agree about
// when the current path needs a verified replacement.
func NodeAccessLatencyLimit(entries []Entry, route NodeRoute, tier NodeTier) int64 {
	var limit int64
	for _, entry := range entries {
		ms := entry.Filter.MaxLatencyMS
		if !entry.Enabled || ms == nil || *ms <= 0 || limit != 0 && *ms >= limit {
			continue
		}
		if entry.Filter.MatchesDurable(route, tier) {
			limit = *ms
		}
	}
	return limit
}

// SelectNodeAccessCandidate keeps the current usable path when it satisfies
// limitMS, otherwise selects the usable path with the smallest latency_ms
// (unmeasured last, ties broken by tag). It returns false when no path is usable.
func SelectNodeAccessCandidate(candidates []NodeAccessPath, routes []NodeRoute, nodeHealth HealthIndex, landing NodeKey, current NodeAccessSelection, now time.Time, limitMS int64) (NodeAccessPath, bool) {
	return SelectNodeAccessCandidateLookup(candidates, linearNodeRouteLookup(routes), nodeHealth, landing, current, now, limitMS)
}

// SelectNodeAccessCandidateLookup is SelectNodeAccessCandidate with indexed route lookups.
func SelectNodeAccessCandidateLookup(candidates []NodeAccessPath, lookup NodeRouteLookup, nodeHealth HealthIndex, landing NodeKey, current NodeAccessSelection, now time.Time, limitMS int64) (NodeAccessPath, bool) {
	var best NodeAccessPath
	for _, cand := range candidates {
		if !cand.Active || cand.Tag == "" {
			continue
		}
		if !NodeAccessCandidateUsableLookup(cand.Hops, landing, lookup, nodeHealth, now) {
			continue
		}
		if current.Tag != "" && cand.Tag == current.Tag &&
			(limitMS <= 0 || (cand.LatencyMS != nil && *cand.LatencyMS <= limitMS)) {
			return cand, true
		}
		if pathHealthBefore(cand, best) {
			best = cand
		}
	}
	return best, best.Tag != ""
}

// pathHealthBefore orders paths by latency_ms ascending (measured before
// unmeasured, ties broken by tag). b with empty Tag is the empty sentinel.
func pathHealthBefore(a, b NodeAccessPath) bool {
	if b.Tag == "" {
		return true
	}
	if (a.LatencyMS == nil) != (b.LatencyMS == nil) {
		return a.LatencyMS != nil
	}
	if a.LatencyMS != nil && b.LatencyMS != nil && *a.LatencyMS != *b.LatencyMS {
		return *a.LatencyMS < *b.LatencyMS
	}
	return a.Tag < b.Tag
}
