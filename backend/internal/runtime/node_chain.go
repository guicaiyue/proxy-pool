package runtime

import (
	"strconv"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

var _ app.NodeChainSelectionEvaluator = (*Manager)(nil)
var _ app.NodeChainSelectionReader = (*Manager)(nil)

// Node-chain selection states and transition reasons reported through
// chain.node_switched. The state strings match auto-chain events: the health
// state of the selected candidate path, or "unavailable" when nothing is
// selectable.
const (
	nodeChainStateUnavailable = "unavailable"

	NodeChainReasonInitial            = "initial"
	NodeChainReasonFaster             = "faster"
	NodeChainReasonCurrentUnavailable = "current_unavailable"
	NodeChainReasonRecovered          = "recovered"
)

// nodeChainSelectionState is the per-chain shared selection state (key
// "n:<chainID>"). It holds both the current computed selection used by routing
// and the last selection reported to the app through
// EvaluateNodeChainSelection, so a route decision that happens before the
// evaluation cannot hide a transition.
type nodeChainSelectionState struct {
	pathKey    string
	slot       int
	hops       []domain.NodeKey
	since      time.Time
	lastSwitch time.Time
	state      string
	available  bool
	landing    domain.NodeKey
	reported   nodeChainReportedSelection
}

type nodeChainReportedSelection struct {
	pathKey      string
	slot         int
	hops         []domain.NodeKey
	state        string
	hadSelection bool
}

// nodeChainSelectionKey is the runtime state key for a node chain. The "n:"
// namespace keeps node chains (shared across entries/accounts) separate from
// auto-chain selection state ("e:"/"s:").
func nodeChainSelectionKey(chainID int64) string {
	return "n:" + strconv.FormatInt(chainID, 10)
}

func parseNodeChainSelectionKey(key string) (int64, bool) {
	if !strings.HasPrefix(key, "n:") {
		return 0, false
	}
	id, err := strconv.ParseInt(strings.TrimPrefix(key, "n:"), 10, 64)
	if err != nil || id <= 0 {
		return 0, false
	}
	return id, true
}

// pruneNodeChainSelections drops selection state for chains that no longer
// exist in the published policy (or are no longer node chains). Disabled
// chains keep their state until EvaluateNodeChainSelection reports/cleans it,
// so a disable still produces one old->unavailable transition.
func (m *Manager) pruneNodeChainSelections(chains []domain.Chain) {
	live := make(map[int64]struct{}, len(chains))
	for _, c := range chains {
		if c.Mode == domain.ChainModeNode {
			live[c.ID] = struct{}{}
		}
	}
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()
	for key := range m.nodeSel {
		id, ok := parseNodeChainSelectionKey(key)
		if !ok {
			delete(m.nodeSel, key)
			continue
		}
		if _, exists := live[id]; !exists {
			delete(m.nodeSel, key)
		}
	}
}

func (m *Manager) nodeChainStateLocked(chainID int64, landing domain.NodeKey) *nodeChainSelectionState {
	key := nodeChainSelectionKey(chainID)
	st := m.nodeSel[key]
	if st == nil {
		st = &nodeChainSelectionState{
			state:   nodeChainStateUnavailable,
			landing: landing,
		}
		st.reported.state = nodeChainStateUnavailable
		m.nodeSel[key] = st
	}
	if landing != "" {
		st.landing = landing
	}
	return st
}

type nodeChainEvalResult struct {
	chosen             domain.ChainCandidate
	found              bool
	landingUnavailable bool
	transition         app.NodeChainSelectionTransition
	changed            bool
}

// dropNodeChainSelection forgets a node chain's selection state. If the chain
// had a reported selection, it returns a transition to the unavailable state.
func (m *Manager) dropNodeChainSelection(chainID int64, landing domain.NodeKey) (app.NodeChainSelectionTransition, bool) {
	key := nodeChainSelectionKey(chainID)
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()
	st := m.nodeSel[key]
	if st == nil {
		return app.NodeChainSelectionTransition{}, false
	}
	delete(m.nodeSel, key)
	oldPathKey := st.reported.pathKey
	oldSlot := st.reported.slot
	oldHops := st.reported.hops
	oldState := st.reported.state
	if oldPathKey == "" {
		// A route may have selected a path before the first evaluation. Report
		// that selection as the old state instead of silently dropping it.
		oldPathKey = st.pathKey
		oldSlot = st.slot
		oldHops = st.hops
		oldState = st.state
	}
	if oldPathKey == "" {
		return app.NodeChainSelectionTransition{}, false
	}
	if landing == "" {
		landing = st.landing
	}
	tr := app.NodeChainSelectionTransition{
		ChainID:        chainID,
		LandingNodeKey: landing,
		OldPathKey:     oldPathKey,
		NewPathKey:     "",
		OldHops:        append([]domain.NodeKey(nil), oldHops...),
		NewHops:        []domain.NodeKey{},
		OldSlot:        oldSlot,
		NewSlot:        0,
		OldState:       oldState,
		NewState:       nodeChainStateUnavailable,
		Reason:         NodeChainReasonCurrentUnavailable,
		ToleranceMS:    m.AutoChainTolerance(),
	}
	if tr.OldState == "" {
		tr.OldState = nodeChainStateUnavailable
	}
	return tr, true
}

// CurrentNodeChainPath returns the currently selected path key of a node chain
// without mutating selection state or emitting events. It is the read-only
// capability used by the probe planner to always probe the selected path.
func (m *Manager) CurrentNodeChainPath(chainID int64) (string, bool) {
	key := nodeChainSelectionKey(chainID)
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()
	st := m.nodeSel[key]
	if st == nil || !st.available || st.pathKey == "" {
		return "", false
	}
	return st.pathKey, true
}

// EvaluateNodeChainSelection recomputes the shared selection state of one node
// chain from the current policy/health/path-health snapshots and returns a
// transition only when the selected path or availability actually changed.
// It is the app-facing hook for chain.node_switched; routing uses the same
// state and selection function.
func (m *Manager) EvaluateNodeChainSelection(chainID int64) (app.NodeChainSelectionTransition, bool) {
	p := m.policy.Load()
	if p == nil {
		return m.dropNodeChainSelection(chainID, "")
	}
	chain, ok := p.ChainByID(chainID)
	if !ok || chain.Mode != domain.ChainModeNode || !chain.Enabled {
		landing := domain.NodeKey("")
		if ok {
			landing = chain.LandingNodeKey
		}
		return m.dropNodeChainSelection(chainID, landing)
	}
	// While a new engine generation is queued/building, candidate outbound
	// tags in the active engine may be stale (missing tags for candidates a
	// policy update just added, or still holding removed ones). Reporting an
	// availability change from that transient state would emit false
	// chain.node_switched events; the swap path refreshes the selection state
	// against the new generation and the next evaluation reports the real
	// transition.
	if m.reconcilePending.Load() || m.building.Load() {
		return app.NodeChainSelectionTransition{}, false
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(m.active.Load())
	now := m.opts.Now()
	res := m.evalNodeAccess(p, health, tags, chain, now, true)
	if !res.changed {
		return app.NodeChainSelectionTransition{}, false
	}
	return res.transition, true
}

// recomputeNodeChainSelections refreshes the runtime selection state of every
// enabled node chain against the active engine generation. It never reports a
// transition; it only aligns the state with the new outbound tags after an
// engine swap so the next EvaluateNodeChainSelection compares against the
// generation that routing will actually use.
func (m *Manager) recomputeNodeChainSelections() {
	p := m.policy.Load()
	if p == nil {
		return
	}
	active := m.active.Load()
	if active == nil {
		return
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(active)
	now := m.opts.Now()
	for _, chain := range p.Chains {
		if chain.Mode != domain.ChainModeNode || !chain.Enabled {
			continue
		}
		_ = m.evalNodeAccess(p, health, tags, chain, now, false)
	}
}

func nodeChainEligibleCandidates(chain domain.Chain, tags outboundView) []domain.ChainCandidate {
	out := make([]domain.ChainCandidate, 0, len(chain.Candidates))
	for _, cand := range chain.Candidates {
		if !cand.Active || cand.Slot < 0 || len(cand.Hops) == 0 {
			continue
		}
		if err := domain.ValidateNodeChainCandidate(chain.ID, chain.LandingNodeKey, cand.Hops); err != nil {
			continue
		}
		if !tags.candidateReady(chain.ID, cand) {
			continue
		}
		out = append(out, cand)
	}
	return out
}

func findNodeChainCandidate(candidates []domain.ChainCandidate, pathKey string) (domain.ChainCandidate, bool) {
	if pathKey == "" {
		return domain.ChainCandidate{}, false
	}
	for _, cand := range candidates {
		if cand.PathKey == pathKey {
			return cand, true
		}
	}
	return domain.ChainCandidate{}, false
}

func nodeChainHealthState(pathHealth domain.PathHealthIndex, pathKey string) string {
	if h, ok := pathHealth[pathKey]; ok && h.State != "" {
		return string(h.State)
	}
	return string(domain.HealthUnknown)
}
