package domain

import (
	"fmt"
	"strings"
	"time"
)

const (
	// NodeAccessCandidateLimit is the fixed number of paths materialized per
	// landing: one direct path plus up to three single-relay paths.
	NodeAccessCandidateLimit = 4
	// NodeAccessMaxHops is the maximum persisted path length (including the
	// landing hop): [L] or [R, L].
	NodeAccessMaxHops = 2
)

// NodeAccessLanding is one optimized landing node and its materialized paths.
// LandingNodeKey is the identity (no surrogate chain id, name, mode or managed
// flag).
type NodeAccessLanding struct {
	LandingNodeKey NodeKey `json:"landing_node_key"`
	// Hops is a read-only selected-path view, filled in memory by catalog, and
	// never updated in the DB on path switches.
	Hops           []NodeKey        `json:"hops"`
	PathsUpdatedAt *time.Time       `json:"paths_updated_at,omitempty"`
	Revision       string           `json:"revision"`
	CreatedAt      time.Time        `json:"created_at"`
	UpdatedAt      time.Time        `json:"updated_at"`
	Health         Health           `json:"health"`
	Paths          []NodeAccessPath `json:"paths"`
}

// Normalize canonicalizes the landing key and initializes nil slices.
func (l NodeAccessLanding) Normalize() NodeAccessLanding {
	l.LandingNodeKey = NodeKey(strings.TrimSpace(string(l.LandingNodeKey)))
	if l.Hops == nil {
		l.Hops = []NodeKey{}
	}
	if l.Paths == nil {
		l.Paths = []NodeAccessPath{}
	}
	return l
}

// Validate checks landing invariants.
func (l NodeAccessLanding) Validate() error {
	if strings.TrimSpace(string(l.LandingNodeKey)) == "" {
		return fmt.Errorf("%w: landing_node_key is required", ErrInvalid)
	}
	// Hops view may be empty before the first selection; when non-empty it
	// must be a valid 1..2 hop path ending at the landing.
	if len(l.Hops) > 0 {
		if err := ValidateNodeAccessHops(l.Hops, l.LandingNodeKey); err != nil {
			return err
		}
	}
	return nil
}

// NodeAccessOutboundCost returns the reserved outbound count per landing:
// NodeAccessCandidateLimit x (NodeAccessMaxHops - 1) = 4.
func NodeAccessOutboundCost() int {
	return NodeAccessCandidateLimit * (NodeAccessMaxHops - 1)
}
