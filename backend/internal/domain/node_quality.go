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

// QualityIndex maps nodes to their persisted quality tier. A node missing from
// the index (or carrying an invalid tier) was never evaluated, so Tier reports
// 0 for it. Routing reads the index for the quality-tier entry filter: an
// unevaluated node cannot satisfy "only T1".
type QualityIndex map[NodeKey]NodeTier

// NewQualityIndex builds the routing quality index from persisted quality
// states. A missing or invalid tier means "never evaluated" and stays out of
// the index, so Tier reports 0 for it; when the same node key appears twice the
// later state wins. This is the one place that turns persisted rows into the
// routing index, so every caller treats unevaluated nodes the same way.
func NewQualityIndex(states []NodeQualityState) QualityIndex {
	index := make(QualityIndex, len(states))
	for _, state := range states {
		if state.NodeKey == "" || !state.Tier.Valid() {
			continue
		}
		index[state.NodeKey] = state.Tier
	}
	return index
}

// Clone returns a copy of the index that shares no map storage with q. The
// published index is immutable, so a caller that wants to change an index must
// clone it first; a caller that only reads one must not clone it.
func (q QualityIndex) Clone() QualityIndex {
	out := make(QualityIndex, len(q))
	for key, tier := range q {
		out[key] = tier
	}
	return out
}

// Tier returns the persisted quality tier of one node, or 0 (unknown) when the
// node was never evaluated.
func (q QualityIndex) Tier(key NodeKey) NodeTier {
	if t, ok := q[key]; ok && t.Valid() {
		return t
	}
	return 0
}

// QualityState says how much trust a candidate view can place in the quality
// tiers it was computed from.
type QualityState string

const (
	// QualityStateOK: the quality table was read successfully and the tiers are
	// current.
	QualityStateOK QualityState = "ok"
	// QualityStateStale: the last read failed, so the last successful snapshot
	// is still in use.
	QualityStateStale QualityState = "stale"
	// QualityStateUnavailable: no usable snapshot exists at all, so the tiers
	// are unknown.
	QualityStateUnavailable QualityState = "unavailable"
	// QualityStateNotApplicable: the entry's routing carries no quality
	// condition, so tiers do not gate its candidates.
	QualityStateNotApplicable QualityState = "not_applicable"
)

// QualitySource says where a view's tier data came from.
type QualitySource string

const (
	// QualitySourceRuntime: the index the runtime published.
	QualitySourceRuntime QualitySource = "runtime"
	// QualitySourceStore: the persisted quality table, read because the runtime
	// could not be asked.
	QualitySourceStore QualitySource = "store"
	// QualitySourceNone: no tier data was read at all.
	QualitySourceNone QualitySource = "none"
)

// ViewSource says where a candidate view was read from.
type ViewSource string

const (
	// ViewSourceRuntime: the routing state the runtime has published right now.
	ViewSourceRuntime ViewSource = "runtime"
	// ViewSourceStore: the persisted snapshot, used only when the runtime view
	// cannot be read.
	ViewSourceStore ViewSource = "store"
)

// QualityRead is the outcome of the most recent node-quality read. The zero
// value means "no read recorded yet".
type QualityRead struct {
	// State is ok / stale / unavailable. It never carries not_applicable: that
	// depends on the entry, not on the data.
	State QualityState `json:"state"`
	// UpdatedAt is the time of the last successful read, nil when none has
	// succeeded.
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
	// Error is the last read error, empty when the read succeeded.
	Error string `json:"error,omitempty"`
}
