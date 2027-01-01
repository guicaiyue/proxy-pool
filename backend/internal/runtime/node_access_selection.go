package runtime

import (
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

var _ app.NodeAccessSelectionEvaluator = (*Manager)(nil)
var _ app.NodeAccessSelectionReader = (*Manager)(nil)

// Node-access selection states and transition reasons reported through
// node.access_path_switched. The state strings are the health state of the
// selected path, or "unavailable" when nothing is selectable.
const (
	nodeAccessStateUnavailable = "unavailable"

	nodeAccessReasonInitial            = "initial"
	nodeAccessReasonScanRank           = "scan_rank"
	nodeAccessReasonLatencyLimit       = "latency_limit"
	nodeAccessReasonCurrentUnavailable = "current_unavailable"
	nodeAccessReasonRecovered          = "recovered"
)

// nodeAccessSelectionState is the per-landing shared selection state (keyed by
// the landing node key). It holds both the current computed selection used by
// routing and the last selection reported to the app through
// EvaluateNodeAccessSelection, so a route decision that happens before the
// evaluation cannot hide a transition.
type nodeAccessSelectionState struct {
	tag       string
	hops      []domain.NodeKey
	stickyTag string
	scanAt    time.Time
	state     string
	available bool
	landing   domain.NodeKey
	reported  nodeAccessReportedSelection
}

type nodeAccessReportedSelection struct {
	tag          string
	hops         []domain.NodeKey
	state        string
	hadSelection bool
	scanAt       time.Time
}

// pruneNodeAccessSelections drops selection state for landings that no longer
// exist in the published policy. Selection state is keyed by the landing node
// key, so state survives a landing row being rebuilt with the same key and is
// removed only when the landing itself disappears from the policy.
func (m *Manager) pruneNodeAccessSelections(landings []domain.NodeAccessLanding) {
	live := make(map[domain.NodeKey]struct{}, len(landings))
	for _, l := range landings {
		if l.LandingNodeKey != "" {
			live[l.LandingNodeKey] = struct{}{}
		}
	}
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()
	for landing := range m.nodeSel {
		if _, exists := live[landing]; !exists {
			delete(m.nodeSel, landing)
		}
	}
}

func (m *Manager) nodeAccessStateLocked(landing domain.NodeKey) *nodeAccessSelectionState {
	st := m.nodeSel[landing]
	if st == nil {
		st = &nodeAccessSelectionState{
			state:   nodeAccessStateUnavailable,
			landing: landing,
		}
		st.reported.state = nodeAccessStateUnavailable
		m.nodeSel[landing] = st
	}
	if landing != "" {
		st.landing = landing
	}
	return st
}

type nodeAccessEvalResult struct {
	chosen     domain.NodeAccessPath
	found      bool
	transition app.NodeAccessSelectionTransition
	changed    bool
}

// dropNodeAccessSelection forgets a landing's selection state. If the landing
// had a reported selection, it returns a transition to the unavailable state.
func (m *Manager) dropNodeAccessSelection(landing domain.NodeKey) (app.NodeAccessSelectionTransition, bool) {
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()
	st := m.nodeSel[landing]
	if st == nil {
		return app.NodeAccessSelectionTransition{}, false
	}
	delete(m.nodeSel, landing)
	oldTag := st.reported.tag
	oldHops := st.reported.hops
	oldState := st.reported.state
	if oldTag == "" {
		// A route may have selected a path before the first evaluation. Report
		// that selection as the old state instead of silently dropping it.
		oldTag = st.tag
		oldHops = st.hops
		oldState = st.state
	}
	if oldTag == "" {
		return app.NodeAccessSelectionTransition{}, false
	}
	if landing == "" {
		landing = st.landing
	}
	tr := app.NodeAccessSelectionTransition{
		LandingNodeKey: landing,
		OldTag:         oldTag,
		NewTag:         "",
		OldHops:        append([]domain.NodeKey(nil), oldHops...),
		NewHops:        []domain.NodeKey{},
		OldState:       oldState,
		NewState:       nodeAccessStateUnavailable,
		Reason:         nodeAccessReasonCurrentUnavailable,
	}
	if tr.OldState == "" {
		tr.OldState = nodeAccessStateUnavailable
	}
	return tr, true
}

// CurrentNodeAccessPath returns the currently selected content tag of a
// landing's node-access path without mutating selection state or emitting
// events. It is the read-only capability used by the probe planner to always
// probe the selected path.
func (m *Manager) CurrentNodeAccessPath(landing domain.NodeKey) (string, bool) {
	m.nodeSelMu.Lock()
	defer m.nodeSelMu.Unlock()
	st := m.nodeSel[landing]
	if st == nil || !st.available || st.tag == "" {
		return "", false
	}
	return st.tag, true
}

// EvaluateNodeAccessSelection recomputes the shared selection state of one
// landing from the current policy/health/path-health snapshots and returns a
// transition only when the selected path or availability actually changed.
// It is the app-facing hook for node.access_path_switched; routing uses the same
// state and selection function.
func (m *Manager) EvaluateNodeAccessSelection(landing domain.NodeKey) (app.NodeAccessSelectionTransition, bool) {
	p := m.policy.Load()
	if p == nil {
		return m.dropNodeAccessSelection(landing)
	}
	l, ok := p.NodeAccessLandingByKey(landing)
	if !ok {
		return m.dropNodeAccessSelection(landing)
	}
	// While a new engine generation is queued/building, candidate outbound
	// tags in the active engine may be stale (missing tags for candidates a
	// policy update just added, or still holding removed ones). Reporting an
	// availability change from that transient state would emit false
	// node.access_path_switched events; the swap path refreshes the selection state
	// against the new generation and the next evaluation reports the real
	// transition.
	if m.reconcilePending.Load() || m.building.Load() {
		return app.NodeAccessSelectionTransition{}, false
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	tags := newOutboundView(m.active.Load())
	now := m.opts.Now()
	res := m.evalNodeAccess(p, health, tags, l, now, true)
	if !res.changed {
		return app.NodeAccessSelectionTransition{}, false
	}
	return res.transition, true
}

// recomputeNodeAccessSelections refreshes the runtime selection state of every
// node-access landing against the active engine generation. It never reports a
// transition; it only aligns the state with the new outbound tags after an
// engine swap so the next EvaluateNodeAccessSelection compares against the
// generation that routing will actually use.
func (m *Manager) recomputeNodeAccessSelections() {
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
	for _, landing := range p.NodeAccessLandings {
		if landing.LandingNodeKey == "" {
			continue
		}
		_ = m.evalNodeAccess(p, health, tags, landing, now, false)
	}
}

func (m *Manager) nodeAccessEligibleCandidates(p *domain.PolicySnapshot, landing domain.NodeAccessLanding, tags outboundView) []domain.NodeAccessPath {
	out := make([]domain.NodeAccessPath, 0, len(landing.Paths))
	for _, cand := range landing.Paths {
		if !cand.Active || len(cand.Hops) == 0 {
			continue
		}
		if err := domain.ValidateNodeAccessHops(cand.Hops, landing.LandingNodeKey); err != nil {
			continue
		}
		// Validate Tag == PathTerminalTag(cand.Hops) via string comparison so
		// the Go compiler uses stack concat scratch (zero heap allocation).
		switch len(cand.Hops) {
		case 1:
			if cand.Tag != "n:"+string(cand.Hops[0]) {
				continue
			}
		case 2:
			if cand.Tag != "p:"+string(cand.Hops[0])+"/"+string(cand.Hops[1]) {
				continue
			}
		case 3:
			if cand.Tag != "p:"+string(cand.Hops[0])+"/"+string(cand.Hops[1])+"/"+string(cand.Hops[2]) {
				continue
			}
		default:
			continue
		}
		if !tags.candidateReadyWithTags(cand, m.candidateHopTags(p, cand)) {
			continue
		}
		out = append(out, cand)
	}
	return out
}

func findNodeAccessPath(candidates []domain.NodeAccessPath, tag string) (domain.NodeAccessPath, bool) {
	if tag == "" {
		return domain.NodeAccessPath{}, false
	}
	for _, cand := range candidates {
		if cand.Tag == tag {
			return cand, true
		}
	}
	return domain.NodeAccessPath{}, false
}

func nodeAccessHealthState(pathHealth domain.PathHealthIndex, tag string) string {
	if h, ok := pathHealth[tag]; ok && h.State != "" {
		return string(h.State)
	}
	return string(domain.HealthUnknown)
}
