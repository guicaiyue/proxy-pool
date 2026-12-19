package domain

import "time"

// NodeTier is the node value/quality tier used by tiered scheduling. Tiers are
// a scheduling attribute derived from node quality; they never replace node
// health as the availability authority.
type NodeTier int

const (
	// NodeTierHigh (T1) is a high-value node inspected frequently.
	NodeTierHigh NodeTier = 1
	// NodeTierNormal (T2) is a normal/trial node inspected at medium cadence.
	NodeTierNormal NodeTier = 2
	// NodeTierBad (T3) is unavailable/bad and only receives lightweight
	// recovery probes.
	NodeTierBad NodeTier = 3
)

// Aliases using the T1/T2/T3 vocabulary from the scheduling plan.
const (
	NodeTierT1 = NodeTierHigh
	NodeTierT2 = NodeTierNormal
	NodeTierT3 = NodeTierBad
)

// Valid reports whether t is a known node tier.
func (t NodeTier) Valid() bool {
	switch t {
	case NodeTierHigh, NodeTierNormal, NodeTierBad:
		return true
	}
	return false
}

// String returns the short tier label ("T1"/"T2"/"T3", or "unknown").
func (t NodeTier) String() string {
	switch t {
	case NodeTierHigh:
		return "T1"
	case NodeTierNormal:
		return "T2"
	case NodeTierBad:
		return "T3"
	default:
		return "unknown"
	}
}

// NodeQualityState is the persisted quality/tier snapshot of one node. It is
// stored separately from nodes/nodes.revision so periodic evaluation does not
// bump the node catalog revision.
type NodeQualityState struct {
	NodeKey          NodeKey    `json:"node_key"`
	Tier             NodeTier   `json:"tier"`
	QualityScore     float64    `json:"quality_score"`
	PurityNorm       float64    `json:"purity_norm"`
	StabilityNorm    float64    `json:"stability_norm"`
	BandwidthMbps    *float64   `json:"bandwidth_mbps,omitempty"`
	LastProbeAt      *time.Time `json:"last_probe_at,omitempty"`
	LastTierChangeAt *time.Time `json:"last_tier_change_at,omitempty"`
	Reason           string     `json:"reason,omitempty"`
	UpdatedAt        time.Time  `json:"updated_at"`
}
