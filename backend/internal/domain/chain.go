package domain

import (
	"fmt"
	"net/url"
	"strconv"
	"strings"
	"time"
)

const MaxChainHops = 4

// ChainMode selects how a chain's hops are determined.
type ChainMode string

const (
	ChainModeFixed ChainMode = "fixed"
	ChainModeAuto  ChainMode = "auto"
	ChainModeNode  ChainMode = "node"
)

// Valid reports whether m is a known chain mode.
func (m ChainMode) Valid() bool {
	switch m {
	case ChainModeFixed, ChainModeAuto, ChainModeNode:
		return true
	}
	return false
}

// Chain is an ordered chain of 1..4 node hops.
type Chain struct {
	ID      int64  `json:"id"`
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
	// Hops is the explicit 1..4 hop list for fixed chains. For auto and node
	// chains it is a read-only view of the currently selected candidate path
	// (may be empty); caller input and stored/selected hops never limit
	// candidate generation or the candidate_limit x max_hops budget.
	Hops           []NodeKey `json:"hops"`
	Revision       string    `json:"revision"`
	Health         Health    `json:"health"`
	Mode           ChainMode `json:"mode"`
	Filter         Filter    `json:"filter"`
	MinHops        int       `json:"min_hops"`
	MaxHops        int       `json:"max_hops"`
	CandidateLimit int       `json:"candidate_limit"`
	ProbeURL       string    `json:"probe_url,omitempty"`
	// LandingNodeKey is the fixed final hop of a node chain. It is immutable
	// after creation and empty for fixed/auto chains.
	LandingNodeKey NodeKey `json:"landing_node_key,omitempty"`
	// Managed marks a chain the system maintains on demand for an ordinary
	// landing node (transparent node-access optimization). Managed chains are
	// hidden from the default chain list and cannot be created, patched or
	// deleted through the chain API; they exist only for mode=node with a
	// landing node.
	Managed bool `json:"managed"`
	// CandidatesUpdatedAt is the last time the candidate set was refreshed.
	// It is read-only through the API.
	CandidatesUpdatedAt *time.Time `json:"candidates_updated_at,omitempty"`
	// Candidates is an in-memory-only view filled by CatalogService; it is
	// never serialized or persisted with the chain row.
	Candidates []ChainCandidate `json:"-"`
}

// Normalize fills defaults and canonicalizes chain fields. Fixed chains keep
// their configured hops; auto chains get the documented hop/candidate limits.
func (c Chain) Normalize() Chain {
	c.Mode = ChainMode(strings.ToLower(strings.TrimSpace(string(c.Mode))))
	if c.Mode == "" {
		c.Mode = ChainModeFixed
	}
	c.Filter = c.Filter.Normalize()
	c.ProbeURL = strings.TrimSpace(c.ProbeURL)
	if c.Mode == ChainModeNode {
		c.LandingNodeKey = NodeKey(strings.TrimSpace(string(c.LandingNodeKey)))
	} else {
		c.LandingNodeKey = ""
	}
	if c.Hops == nil {
		c.Hops = []NodeKey{}
	}
	if c.Mode == ChainModeAuto || c.Mode == ChainModeNode {
		if c.MinHops == 0 {
			c.MinHops = 1
		}
		if c.MaxHops == 0 {
			c.MaxHops = 2
		}
		if c.CandidateLimit == 0 {
			c.CandidateLimit = 8
		}
	}
	return c
}

// ValidateChainHops checks 1..4 hops with no duplicate node.
func ValidateChainHops(hops []NodeKey) error {
	if len(hops) == 0 {
		return fmt.Errorf("%w: chain requires at least one hop", ErrInvalid)
	}
	if len(hops) > MaxChainHops {
		return fmt.Errorf("%w: chain supports at most %d hops", ErrInvalid, MaxChainHops)
	}
	seen := make(map[NodeKey]struct{}, len(hops))
	for _, h := range hops {
		if strings.TrimSpace(string(h)) == "" {
			return fmt.Errorf("%w: chain hop is empty", ErrInvalid)
		}
		if _, ok := seen[h]; ok {
			return fmt.Errorf("%w: duplicate chain hop %q", ErrInvalid, h)
		}
		seen[h] = struct{}{}
	}
	return nil
}

func validateChainFilter(f Filter) error {
	for _, c := range f.Countries {
		if len(c) != 2 {
			return fmt.Errorf("%w: filter country must use ISO 3166 alpha-2 codes", ErrInvalid)
		}
	}
	// The latency and quality gates are entry-only axes: an entry answers
	// "which nodes may carry this account's traffic", while a chain builds its
	// own candidate paths and never reads them. Rejecting them here keeps an
	// accidental write from looking like a constraint the chain runtime would
	// honor.
	if f.MaxLatencyMS != nil {
		return fmt.Errorf("%w: filter max_latency_ms only applies to entries", ErrInvalid)
	}
	if len(f.QualityTiers) > 0 {
		return fmt.Errorf("%w: filter quality_tiers only applies to entries", ErrInvalid)
	}
	return nil
}

// Validate checks chain invariants.
func (c Chain) Validate() error {
	c = c.Normalize()
	if strings.TrimSpace(c.Name) == "" {
		return fmt.Errorf("%w: chain name is required", ErrInvalid)
	}
	if !c.Mode.Valid() {
		return fmt.Errorf("%w: unknown chain mode %q", ErrInvalid, c.Mode)
	}
	if err := validateChainFilter(c.Filter); err != nil {
		return err
	}
	if c.ProbeURL != "" {
		if u, err := url.Parse(c.ProbeURL); err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return fmt.Errorf("%w: probe_url must be http or https, or empty", ErrInvalid)
		}
	}
	switch c.Mode {
	case ChainModeFixed:
		if c.Managed {
			return fmt.Errorf("%w: managed is only valid for node chains", ErrInvalid)
		}
		return ValidateChainHops(c.Hops)
	case ChainModeAuto:
		if c.Managed {
			return fmt.Errorf("%w: managed is only valid for node chains", ErrInvalid)
		}
		// Auto chains may have no selected hops before the first optimization.
		// When hops are present they must still be valid 1..4 distinct nodes.
		if len(c.Hops) > 0 {
			if err := ValidateChainHops(c.Hops); err != nil {
				return err
			}
		}
		if c.MinHops < 1 {
			return fmt.Errorf("%w: min_hops must be at least 1", ErrInvalid)
		}
		if c.MaxHops > MaxChainHops {
			return fmt.Errorf("%w: max_hops must be at most %d", ErrInvalid, MaxChainHops)
		}
		if c.MinHops > c.MaxHops {
			return fmt.Errorf("%w: min_hops must be <= max_hops", ErrInvalid)
		}
		if c.CandidateLimit < 2 || c.CandidateLimit > 32 {
			return fmt.Errorf("%w: candidate_limit must be 2..32", ErrInvalid)
		}
	case ChainModeNode:
		if strings.TrimSpace(string(c.LandingNodeKey)) == "" {
			return fmt.Errorf("%w: landing_node_key is required for node chains", ErrInvalid)
		}
		// Node chains may have no selected hops before the first optimization.
		// When hops are present they must end at the fixed landing node and
		// never repeat it in the transit prefix.
		if len(c.Hops) > 0 {
			if err := ValidateNodeChainHops(c.Hops, c.LandingNodeKey); err != nil {
				return err
			}
		}
		if c.MinHops < 1 || c.MinHops > MaxChainHops {
			return fmt.Errorf("%w: min_hops must be 1..%d", ErrInvalid, MaxChainHops)
		}
		if c.MaxHops < 1 || c.MaxHops > MaxChainHops {
			return fmt.Errorf("%w: max_hops must be 1..%d", ErrInvalid, MaxChainHops)
		}
		if c.MinHops > c.MaxHops {
			return fmt.Errorf("%w: min_hops must be <= max_hops", ErrInvalid)
		}
		if c.CandidateLimit < 2 || c.CandidateLimit > 16 {
			return fmt.Errorf("%w: candidate_limit must be 2..16 for node chains", ErrInvalid)
		}
	}
	return nil
}

// NodeChainOutboundCost returns the conservative reserved outbound count of an
// enabled node chain: candidate_limit x max_hops. Candidate generation can
// produce up to max_hops outbounds for each of candidate_limit candidates, and
// max_hops is the worst case for every node chain including existing records
// whose stored/selected Hops is shorter. For auto/node chains Hops is a
// read-only selected view and must not reduce this reservation. The caller
// applies the enabled/referenced/managed predicates; a non-node chain costs 0.
func NodeChainOutboundCost(c Chain) int {
	if c.Mode != ChainModeNode {
		return 0
	}
	limit := c.CandidateLimit
	if limit < 2 {
		limit = 2
	}
	maxHops := c.MaxHops
	if maxHops < 1 {
		maxHops = 1
	}
	return limit * maxHops
}

// ChainTag returns the outbound tag for hop i (0-based) of a chain.
func ChainTag(chainID int64, hop int) string {
	return "c:" + strconv.FormatInt(chainID, 10) + ":" + strconv.Itoa(hop)
}

// ChainTerminalTag returns the outbound tag of the last hop.
func ChainTerminalTag(chainID int64, hops int) string {
	if hops <= 0 {
		return ""
	}
	return ChainTag(chainID, hops-1)
}
