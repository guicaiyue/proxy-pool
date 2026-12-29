package app

import (
	"encoding/json"
	"sort"
	"strings"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Node-access scheduling: one decision path for every managed landing.
//
// Reconcile takes one snapshot of the current facts (ports, effective and
// fallback paths, service evidence, managed chains, runtime demand and the
// owned progress), asks planNodeAccessAllocation for the next target set, then
// applies the difference against the stored chains. The executor never picks a
// second winner: the planner already decided which landings stay, which are
// created and which have to wait, and for which reason.

const (
	// nodeAccessPendingVerifyMargin is the extra scheduling headroom on top of
	// one retest cooldown and one reachability check timeout. A path that only
	// becomes useful through a managed chain gets at least this long to finish
	// one normal service retest before an empty-pool landing may reclaim it.
	nodeAccessPendingVerifyMargin = 15 * time.Second
)

type nodeAccessPair struct {
	EntryID int64
	Landing domain.NodeKey
}

// nodeAccessAction is the next step for one (port, landing) pair.
type nodeAccessAction int

const (
	nodeAccessActionReady nodeAccessAction = iota
	nodeAccessActionExplorePath
	nodeAccessActionRetestService
	nodeAccessActionBlocked
)

// nodeAccessServiceEvidence is the shared service classification for one port
// on one landing. The planner and RetestOnce both derive it from the same
// current-path evidence; they only read their own snapshot times.
type nodeAccessServiceEvidence int

const (
	nodeAccessServiceNotRequired nodeAccessServiceEvidence = iota
	nodeAccessServicePass
	nodeAccessServiceMissing
	nodeAccessServiceChallenge
	nodeAccessServiceFail
)

type nodeAccessPort struct {
	EntryID int64
	Filter  domain.Filter
	// Failover marks a port with an auto-failover policy. Its formal
	// candidate admission is domain.Admits (the same predicate the failover
	// preview and allocator use); other ports use
	// domain.SelectEntryCandidates.
	Failover bool
	// System is true for a permanent system port. System capacity is not a
	// reason to reclaim a working chain; a custom port with no usable landing
	// is the pressure that may rotate an optimization-only path.
	System bool
}

// nodeAccessLanding is the discovery classification of one eligible landing.
// Everything except the owned progress fields is derived fresh from the
// current snapshot.
type nodeAccessLanding struct {
	Key         domain.NodeKey
	Config      domain.NodeConfig
	Route       domain.NodeRoute
	Tier        domain.NodeTier
	Pinned      bool
	Traffic     bool
	Boosted     bool
	InFlight    int
	PortMatched bool
	// Ports keeps every enabled non-chain port whose durable filter matches
	// this landing. Exploration priority uses the strictest latency limit,
	// while retention asks whether the current path is useful for at least
	// one matching port.
	Ports           []nodeAccessPort
	HasLimit        bool
	MinLimitMS      int64
	PortRank        int
	Need            bool
	Priority        int
	LastAttempt     time.Time
	BackoffUntil    time.Time
	Seen            bool
	HasChain        bool
	Chain           *domain.Chain
	Effective       domain.EffectivePathObservation
	Fallback        domain.EffectivePathObservation
	DirectMS        int64
	DirectFresh     bool
	EffectiveAt     time.Time
	QualityKnown    bool
	OutboundKnown   bool
	Outbound        bool
	ServiceEntry    *domain.ServiceIndexEntry
	ServiceEvidence map[string]domain.ServiceObservation
	Candidates      []domain.ChainCandidate
	Now             time.Time
	LastUsed        time.Time
}

func (n *nodeAccessLanding) backoffActive(now time.Time) bool {
	if n == nil {
		return false
	}
	if n.Pinned || n.Traffic || n.Boosted || n.InFlight > 0 {
		return false
	}
	if n.PortMatched && n.Need {
		return false
	}
	return n.BackoffUntil.After(now)
}

// nodeAccessAssessment is the single classification of one (port, landing)
// pair. Admitted* are formal admission results; PathReady* ignore only the
// required service evidence so the planner can tell "path is missing" apart
// from "path is ready but service evidence is pending".
type nodeAccessAssessment struct {
	Pair                    nodeAccessPair
	Port                    nodeAccessPort
	Matched                 bool
	Admitted                bool
	AdmittedWithoutManaged  bool
	PathReady               bool
	PathReadyWithoutManaged bool
	Next                    nodeAccessAction
	Service                 nodeAccessServiceEvidence
	Required                bool
	Optimization            bool
	PendingVerification     bool
	ExitSignature           string
}

// nodeAccessPendingRecord tracks when a path first became ready while its
// required service evidence was still missing or challenged. The window is
// only reset when the exit itself changes or the service passes; repeated
// challenge/failure updates and latency refreshes do not extend it.
type nodeAccessPendingRecord struct {
	Since time.Time
	Exit  string
}

// nodeAccessProgress is the discovery-owned state that survives passes. Only
// Reconcile mutates it; View reads a copy.
type nodeAccessProgress struct {
	Records      map[domain.NodeKey]nodeAccessExploreRecord
	ManagedSince map[domain.NodeKey]time.Time
	Seen         map[domain.NodeKey]bool
	PairSeen     map[nodeAccessPair]bool
	PairAttempt  map[nodeAccessPair]time.Time
	// PortSig remembers the durable selection signature of each port seen in
	// the last pass. A changed signature (same entry id reconfigured) retires
	// the old pair history instead of letting stale attempts suppress demand.
	PortSig  map[int64]string
	Pending  map[nodeAccessPair]nodeAccessPendingRecord
	Cursor   int64
	Boost    map[domain.NodeKey]time.Time
	Inflight map[domain.NodeKey]int
}

func newNodeAccessProgress() nodeAccessProgress {
	return nodeAccessProgress{
		Records:      map[domain.NodeKey]nodeAccessExploreRecord{},
		ManagedSince: map[domain.NodeKey]time.Time{},
		Seen:         map[domain.NodeKey]bool{},
		PairSeen:     map[nodeAccessPair]bool{},
		PairAttempt:  map[nodeAccessPair]time.Time{},
		PortSig:      map[int64]string{},
		Pending:      map[nodeAccessPair]nodeAccessPendingRecord{},
		Boost:        map[domain.NodeKey]time.Time{},
		Inflight:     map[domain.NodeKey]int{},
	}
}

func (p nodeAccessProgress) clone() nodeAccessProgress {
	out := newNodeAccessProgress()
	out.Cursor = p.Cursor
	for k, v := range p.Records {
		out.Records[k] = v
	}
	for k, v := range p.ManagedSince {
		out.ManagedSince[k] = v
	}
	for k, v := range p.Seen {
		out.Seen[k] = v
	}
	for k, v := range p.PairSeen {
		out.PairSeen[k] = v
	}
	for k, v := range p.PairAttempt {
		out.PairAttempt[k] = v
	}
	for k, v := range p.PortSig {
		out.PortSig[k] = v
	}
	for k, v := range p.Pending {
		out.Pending[k] = v
	}
	for k, v := range p.Boost {
		out.Boost[k] = v
	}
	for k, v := range p.Inflight {
		out.Inflight[k] = v
	}
	return out
}

// nodeAccessPortSignature is the durable selection identity of one port.
// Name/port formatting changes do not affect discovery, while a filter or
// mode change changes the pairs this port would actually consider.
func nodeAccessPortSignature(port nodeAccessPort) string {
	payload, err := json.Marshal(struct {
		Failover bool          `json:"failover"`
		Filter   domain.Filter `json:"filter"`
	}{Failover: port.Failover, Filter: port.Filter})
	if err != nil {
		return ""
	}
	return string(payload)
}

// nodeAccessSnapshot is the immutable input of one scheduling pass.
type nodeAccessSnapshot struct {
	Now              time.Time
	Ports            []nodeAccessPort
	Landings         map[domain.NodeKey]*nodeAccessLanding
	Order            []domain.NodeKey
	Assessments      map[nodeAccessPair]nodeAccessAssessment
	Chains           []domain.Chain
	ManagedByLanding map[domain.NodeKey]domain.Chain
	Budget           int
	// MaxLandings is the managed-chain count bound of this pass. Zero means
	// NodeAccessMaxLandings.
	MaxLandings int
	Progress    nodeAccessProgress
}

func (s *nodeAccessSnapshot) landingCap() int {
	if s == nil || s.MaxLandings <= 0 {
		return NodeAccessMaxLandings
	}
	return s.MaxLandings
}

type nodeAccessReason int

const (
	nodeAccessReasonHard nodeAccessReason = iota
	nodeAccessReasonPending
	nodeAccessReasonOptimization
	nodeAccessReasonDwell
	nodeAccessReasonDemand
	nodeAccessReasonRotation
)

type nodeAccessWaitReason int

const (
	nodeAccessWaitNone nodeAccessWaitReason = iota
	nodeAccessWaitCapacity
	nodeAccessWaitBudget
)

type nodeAccessGrant struct {
	Landing  domain.NodeKey
	Reason   nodeAccessReason
	Existing bool
	Ports    []int64
	Cost     int
}

type nodeAccessWaiting struct {
	Reason nodeAccessWaitReason
	Cost   int
}

// nodeAccessAward records one port's successful proposal. The executor commits
// progress only for awards whose landing actually has a managed chain after
// the pass, so a failed create is never recorded as covered.
type nodeAccessAward struct {
	Landing       domain.NodeKey
	Port          int64
	Beneficiaries []int64
	Reason        nodeAccessReason
}

type nodeAccessAllocation struct {
	Target    map[domain.NodeKey]nodeAccessGrant
	Order     []domain.NodeKey
	Waiting   map[domain.NodeKey]nodeAccessWaiting
	WaitOrder []domain.NodeKey
	Delete    []int64
	Released  map[domain.NodeKey]bool
	Awards    []nodeAccessAward
}

// nodeAccessServiceEvidenceFor is the shared service-state function. A fresh
// explicit failure wins over challenge, which wins over missing; only a fresh
// all-pass record is Pass.
func nodeAccessServiceEvidenceFor(index domain.ServiceIndex, key domain.NodeKey, route domain.NodeRoute, required []string, now time.Time) nodeAccessServiceEvidence {
	if len(required) == 0 {
		return nodeAccessServiceNotRequired
	}
	idx, ok := index[key]
	if !ok || idx.CheckedAt.IsZero() {
		return nodeAccessServiceMissing
	}
	if fresh, _ := idx.EvidenceAt(route, now, reachabilityResultTTL); !fresh {
		return nodeAccessServiceMissing
	}
	fail, challenge, missing := false, false, false
	for _, raw := range required {
		name := strings.ToLower(strings.TrimSpace(raw))
		if name == "" {
			continue
		}
		switch idx.Statuses[name] {
		case domain.ReachabilityPass:
		case domain.ReachabilityFail:
			fail = true
		case domain.ReachabilityChallenge:
			challenge = true
		default:
			missing = true
		}
	}
	switch {
	case fail:
		return nodeAccessServiceFail
	case challenge:
		return nodeAccessServiceChallenge
	case missing:
		return nodeAccessServiceMissing
	default:
		return nodeAccessServicePass
	}
}

func nodeAccessServiceFor(port nodeAccessPort, n *nodeAccessLanding, now time.Time) nodeAccessServiceEvidence {
	if len(port.Filter.RequiredServices) == 0 {
		return nodeAccessServiceNotRequired
	}
	index := domain.ServiceIndex{}
	if n.ServiceEntry != nil {
		index[n.Key] = *n.ServiceEntry
	}
	return nodeAccessServiceEvidenceFor(index, n.Key, n.Route, port.Filter.RequiredServices, now)
}

func nodeAccessServiceAdmits(service nodeAccessServiceEvidence) bool {
	return service == nodeAccessServicePass || service == nodeAccessServiceNotRequired
}

func nodeAccessExitSignature(n *nodeAccessLanding) string {
	if n == nil {
		return ""
	}
	return n.Route.ExitIP + "|" + n.Route.EffectiveCountry()
}

// nodeAccessChainEffective reports whether the current effective path is
// actually produced by the managed chain's selected candidate. Without that,
// removing the chain cannot change the path and retention must not claim it.
func nodeAccessChainEffective(n *nodeAccessLanding) bool {
	if n == nil || n.Chain == nil {
		return false
	}
	ep := n.Effective
	if !ep.Known || !ep.Usable || !ep.LatencyFresh || ep.LatencyMS == nil || !ep.Managed {
		return false
	}
	for _, c := range n.Candidates {
		if c.PathKey == ep.PathKey {
			return true
		}
	}
	return false
}

// nodeAccessAssess classifies one (port, landing) pair.
func nodeAccessAssess(port nodeAccessPort, n *nodeAccessLanding, now time.Time) nodeAccessAssessment {
	a := nodeAccessAssessment{
		Pair:    nodeAccessPair{EntryID: port.EntryID, Landing: n.Key},
		Port:    port,
		Matched: port.Filter.MatchesDurable(n.Route, n.Tier),
	}
	if !a.Matched {
		return a
	}
	a.Service = nodeAccessServiceFor(port, n, now)
	a.PathReady = nodeAccessPortAdmitsIgnoringService(port, n, n.Effective)
	a.PathReadyWithoutManaged = nodeAccessFallbackSafe(port, n)
	a.Admitted = nodeAccessPortAdmits(port, n, n.Effective)
	a.AdmittedWithoutManaged = a.PathReadyWithoutManaged && nodeAccessServiceAdmits(a.Service)
	switch {
	case a.Service == nodeAccessServiceFail:
		a.Next = nodeAccessActionBlocked
	case a.Admitted:
		a.Next = nodeAccessActionReady
	case a.PathReady:
		a.Next = nodeAccessActionRetestService
	default:
		a.Next = nodeAccessActionExplorePath
	}
	if nodeAccessChainEffective(n) {
		switch a.Service {
		case nodeAccessServicePass, nodeAccessServiceNotRequired:
			a.Required = a.Admitted && !a.PathReadyWithoutManaged
		case nodeAccessServiceMissing, nodeAccessServiceChallenge:
			a.PendingVerification = a.PathReady && !a.PathReadyWithoutManaged
		}
		if a.Admitted && a.PathReadyWithoutManaged && n.Effective.LatencyFresh && n.Effective.LatencyMS != nil && n.Fallback.LatencyMS != nil && *n.Effective.LatencyMS < *n.Fallback.LatencyMS {
			a.Optimization = true
		}
	}
	if a.PendingVerification {
		a.ExitSignature = nodeAccessExitSignature(n)
	}
	return a
}

// nodeAccessPairNeedsExploration reports whether this port/landing pair still
// needs a managed-chain path exploration. A ready path needs no more work, a
// service-only retest is owned by the reachability maintenance loop, and an
// explicit service FAIL is not a path candidate until fresh evidence recovers.
// Coverage rounds and the empty-port nomination use the same predicate so a
// permanently unavailable or temporarily blocked pair cannot keep a sweep open
// forever.
func nodeAccessPairNeedsExploration(a nodeAccessAssessment) bool {
	return a.Matched && a.Next == nodeAccessActionExplorePath
}

// nodeAccessFallbackSafe reports whether the direct fallback after removing
// the managed chain is proven safe for this port: a fresh, usable direct
// sample that still meets the port's non-service requirements. A stale direct
// sample cannot prove the port would stay admitted, so the chain stays
// required for that port even when the port has no latency limit.
func nodeAccessFallbackSafe(port nodeAccessPort, n *nodeAccessLanding) bool {
	if n == nil {
		return false
	}
	fb := n.Fallback
	if !fb.Known || !fb.Usable || !fb.LatencyFresh || fb.LatencyMS == nil {
		return false
	}
	return nodeAccessPortAdmitsIgnoringService(port, n, fb)
}

func nodeAccessPendingWindow() time.Duration {
	return failoverRetestCooldown + reachabilityCheckTimeout + nodeAccessPendingVerifyMargin
}

// nodeAccessPendingSince returns the first time this pair entered pending
// verification. A missing record means the window starts now; an exit change
// starts a new window.
func nodeAccessPendingSince(progress nodeAccessProgress, pair nodeAccessPair, exit string, now time.Time) time.Time {
	if rec, ok := progress.Pending[pair]; ok && rec.Exit == exit && !rec.Since.IsZero() {
		return rec.Since
	}
	return now
}

// nodeAccessPortServed reports whether any landing formally admits this port
// on its current effective path. A pending service never counts as served.
func nodeAccessPortServed(port nodeAccessPort, snap *nodeAccessSnapshot) bool {
	for _, key := range snap.Order {
		if a, ok := snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: key}]; ok && a.Matched && a.Admitted {
			return true
		}
	}
	return false
}

type nodeAccessCandidateState struct {
	landing    *nodeAccessLanding
	chain      *domain.Chain // primary non-structural chain
	structural *domain.Chain // primary structural chain (delete then create)
	extra      []domain.Chain
	cost       int
	created    time.Time
	inDwell    bool
	hard       bool
	required   bool
	pending    bool
	// pendingUntil is the latest protection deadline over every pending pair
	// of this landing. The union protects the landing while any pair is still
	// inside its verification window; a single expired pair cannot release it.
	pendingUntil   time.Time
	optimization   bool
	pendingPairs   []nodeAccessPair
	beneficiaries  []int64
	servicePending bool
}

// nodeAccessPlanInputs derives per-landing states from the snapshot. It is
// deterministic: every iteration over a map goes through snap.Order.
func nodeAccessPlanStates(snap *nodeAccessSnapshot) (map[domain.NodeKey]*nodeAccessCandidateState, map[int64]bool, map[domain.NodeKey]domain.Chain) {
	structural := map[int64]bool{}
	primaryByLanding := map[domain.NodeKey]domain.Chain{}
	extraByLanding := map[domain.NodeKey][]domain.Chain{}
	// The first managed chain in stored order is the primary one; any other
	// managed chain for the same landing is an extra that must be removed.
	for _, c := range snap.Chains {
		// Only managed chains belong to the node-access decision. Explicit
		// node chains are owned by the user and share only the outbound budget.
		if !c.Managed {
			continue
		}
		if c.Mode != domain.ChainModeNode || !c.Enabled {
			structural[c.ID] = true
			continue
		}
		if _, ok := snap.Landings[c.LandingNodeKey]; !ok {
			structural[c.ID] = true
			continue
		}
		if _, exists := primaryByLanding[c.LandingNodeKey]; !exists {
			primaryByLanding[c.LandingNodeKey] = c
		} else {
			extraByLanding[c.LandingNodeKey] = append(extraByLanding[c.LandingNodeKey], c)
		}
	}
	// Chains that are structurally invalid but were selected as primary still
	// occupy the primary slot until deleted.
	states := make(map[domain.NodeKey]*nodeAccessCandidateState, len(snap.Order))
	for _, key := range snap.Order {
		n := snap.Landings[key]
		state := &nodeAccessCandidateState{landing: n, cost: nodeChainOutboundCost(nodeAccessManagedChain(key))}
		if c, ok := primaryByLanding[key]; ok {
			cc := c
			if structural[c.ID] {
				state.structural = &cc
			} else {
				state.chain = &cc
				state.cost = nodeChainOutboundCost(c)
			}
		}
		state.extra = extraByLanding[key]
		state.created = snap.Progress.ManagedSince[key]
		if state.created.IsZero() {
			state.created = snap.Now
		}
		state.inDwell = snap.Now.Sub(state.created) < nodeAccessExploreDwellFor(n.Tier)
		state.hard = n.Pinned || n.Traffic || n.InFlight > 0
		state.beneficiaries = nil
		state.servicePending = false
		for _, port := range n.Ports {
			a, ok := snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: key}]
			if !ok || !a.Matched {
				continue
			}
			if a.Next != nodeAccessActionBlocked {
				state.beneficiaries = append(state.beneficiaries, port.EntryID)
			}
			switch a.Service {
			case nodeAccessServiceMissing, nodeAccessServiceChallenge, nodeAccessServiceFail:
				state.servicePending = true
			}
			if a.Required {
				state.required = true
			}
			if a.Optimization {
				state.optimization = true
			}
			if a.PendingVerification {
				state.pending = true
				state.pendingPairs = append(state.pendingPairs, a.Pair)
				since := nodeAccessPendingSince(snap.Progress, a.Pair, a.ExitSignature, snap.Now)
				if until := since.Add(nodeAccessPendingWindow()); until.After(state.pendingUntil) {
					state.pendingUntil = until
				}
			}
		}
		if state.required {
			state.hard = true
		}
		states[key] = state
	}
	return states, structural, primaryByLanding
}

func nodeAccessWaitFor(managedCount, maxLandings, used, budget, cost int) nodeAccessWaitReason {
	if managedCount >= maxLandings {
		return nodeAccessWaitCapacity
	}
	if used+cost > budget {
		return nodeAccessWaitBudget
	}
	return nodeAccessWaitNone
}

// planNodeAccessAllocation selects the next target set from one snapshot and
// one copy of the owned progress. It does not mutate either input.
func planNodeAccessAllocation(snap *nodeAccessSnapshot, progress nodeAccessProgress) nodeAccessAllocation {
	alloc := nodeAccessAllocation{
		Target:   map[domain.NodeKey]nodeAccessGrant{},
		Waiting:  map[domain.NodeKey]nodeAccessWaiting{},
		Released: map[domain.NodeKey]bool{},
	}
	if snap == nil {
		return alloc
	}
	now := snap.Now
	maxLandings := snap.landingCap()
	states, structural, _ := nodeAccessPlanStates(snap)

	// Delete every structural chain, every extra managed chain for a landing,
	// and every primary chain whose landing is not selected by the planner.
	selected := map[int64]bool{}
	// First, record structural and extra chains as unconditional deletes.
	for _, c := range snap.Chains {
		if structural[c.ID] {
			alloc.Delete = append(alloc.Delete, c.ID)
		}
	}
	for _, key := range snap.Order {
		st := states[key]
		for _, c := range st.extra {
			alloc.Delete = append(alloc.Delete, c.ID)
		}
	}

	managedCount := 0
	used := 0
	fits := func(cost int) bool {
		return managedCount < maxLandings && used+cost <= snap.Budget
	}
	admit := func(cost int) {
		managedCount++
		used += cost
	}
	addTarget := func(st *nodeAccessCandidateState, reason nodeAccessReason, existing bool) {
		if _, ok := alloc.Target[st.landing.Key]; ok {
			return
		}
		alloc.Target[st.landing.Key] = nodeAccessGrant{
			Landing:  st.landing.Key,
			Reason:   reason,
			Existing: existing,
			Ports:    append([]int64(nil), st.beneficiaries...),
			Cost:     st.cost,
		}
		alloc.Order = append(alloc.Order, st.landing.Key)
		admit(st.cost)
		if st.chain != nil {
			selected[st.chain.ID] = true
		}
	}
	markWait := func(st *nodeAccessCandidateState) {
		if _, ok := alloc.Target[st.landing.Key]; ok {
			return
		}
		if _, ok := alloc.Waiting[st.landing.Key]; ok {
			return
		}
		reason := nodeAccessWaitFor(managedCount, maxLandings, used, snap.Budget, st.cost)
		if reason == nodeAccessWaitNone {
			// The landing did not fit for another planner reason (for example a
			// protected slot is kept); report the most useful capacity reason
			// instead of silently dropping it.
			if managedCount >= maxLandings {
				reason = nodeAccessWaitCapacity
			} else {
				reason = nodeAccessWaitBudget
			}
		}
		alloc.Waiting[st.landing.Key] = nodeAccessWaiting{Reason: reason, Cost: st.cost}
		alloc.WaitOrder = append(alloc.WaitOrder, st.landing.Key)
	}
	// removeSelected releases a previously selected non-hard chain and keeps
	// it out of the rest of this pass.
	removeSelected := func(st *nodeAccessCandidateState) bool {
		if st.chain == nil {
			return false
		}
		if !selected[st.chain.ID] {
			return false
		}
		delete(selected, st.chain.ID)
		managedCount--
		used -= st.cost
		if g, ok := alloc.Target[st.landing.Key]; ok {
			delete(alloc.Target, st.landing.Key)
			// Remove from Order while preserving the relative order.
			for i, key := range alloc.Order {
				if key == st.landing.Key {
					alloc.Order = append(alloc.Order[:i], alloc.Order[i+1:]...)
					break
				}
			}
			_ = g
		}
		alloc.Released[st.landing.Key] = true
		return true
	}

	// 1. Hard-protected existing chains: pinned/traffic/in-flight or a path
	// whose removal would lose formal admission. They are never donors.
	hardExisting := make([]*nodeAccessCandidateState, 0)
	for _, key := range snap.Order {
		st := states[key]
		if st.chain != nil && st.hard {
			hardExisting = append(hardExisting, st)
		}
	}
	sort.SliceStable(hardExisting, func(i, j int) bool {
		a, b := hardExisting[i], hardExisting[j]
		na, nb := a.landing, b.landing
		if na.Pinned != nb.Pinned {
			return na.Pinned
		}
		if !na.LastUsed.Equal(nb.LastUsed) {
			return na.LastUsed.After(nb.LastUsed)
		}
		return a.chain.ID < b.chain.ID
	})
	for _, st := range hardExisting {
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonHard, true)
		} else {
			markWait(st)
		}
	}

	// 2. Hard new landings that may preempt the measurement dwell: pinned
	// bindings and in-flight manual measurements. Recent traffic alone still
	// waits for dwell to finish and competes through the rotation queue, so a
	// freshly created background batch gets its measurement rounds.
	hardNew := make([]*nodeAccessCandidateState, 0)
	for _, key := range snap.Order {
		st := states[key]
		if st.chain != nil || st.structural != nil {
			continue
		}
		if st.landing.Pinned || st.landing.InFlight > 0 {
			hardNew = append(hardNew, st)
		}
	}
	sort.SliceStable(hardNew, func(i, j int) bool {
		a, b := hardNew[i], hardNew[j]
		na, nb := a.landing, b.landing
		rank := func(n *nodeAccessLanding) int {
			switch {
			case n.Pinned:
				return 0
			case n.Traffic:
				return 1
			case n.InFlight > 0:
				return 2
			default:
				return 3
			}
		}
		ra, rb := rank(na), rank(nb)
		if ra != rb {
			return ra < rb
		}
		if na.Seen != nb.Seen {
			return !na.Seen
		}
		if !na.LastAttempt.Equal(nb.LastAttempt) {
			return na.LastAttempt.Before(nb.LastAttempt)
		}
		if na.PortRank != nb.PortRank {
			return na.PortRank < nb.PortRank
		}
		return na.Key < nb.Key
	})
	for _, st := range hardNew {
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonHard, false)
		} else {
			markWait(st)
		}
	}

	// 3. Retained non-hard chains, in priority order: pending verification
	// (still useful while awaiting service), optimization (faster than an
	// admitted fallback), then the measurement dwell (oldest first so the
	// newest background chain is reclaimed first).
	pendingList := make([]*nodeAccessCandidateState, 0)
	optimizationList := make([]*nodeAccessCandidateState, 0)
	dwellList := make([]*nodeAccessCandidateState, 0)
	for _, key := range snap.Order {
		st := states[key]
		if st.chain == nil {
			continue
		}
		if st.hard {
			continue
		}
		switch {
		case st.pending:
			pendingList = append(pendingList, st)
		case st.optimization:
			optimizationList = append(optimizationList, st)
		case st.inDwell:
			dwellList = append(dwellList, st)
		}
	}
	sortByUsefulAt := func(list []*nodeAccessCandidateState) {
		sort.SliceStable(list, func(i, j int) bool {
			a, b := list[i], list[j]
			if !a.landing.EffectiveAt.Equal(b.landing.EffectiveAt) {
				return a.landing.EffectiveAt.After(b.landing.EffectiveAt)
			}
			return a.chain.ID < b.chain.ID
		})
	}
	sortByUsefulAt(pendingList)
	sortByUsefulAt(optimizationList)
	sort.SliceStable(dwellList, func(i, j int) bool {
		a, b := dwellList[i], dwellList[j]
		if !a.created.Equal(b.created) {
			return a.created.Before(b.created)
		}
		return a.chain.ID < b.chain.ID
	})
	for _, st := range pendingList {
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonPending, true)
		}
	}
	for _, st := range optimizationList {
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonOptimization, true)
		}
	}
	for _, st := range dwellList {
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonDwell, true)
		}
	}

	// 4. Empty custom ports get one dedicated proposal each, in round-robin
	// order starting after the last actually granted port. A port with no
	// feasible proposal is skipped without consuming capacity.
	emptyPorts := make([]nodeAccessPort, 0)
	for _, port := range snap.Ports {
		if port.System || nodeAccessPortServed(port, snap) {
			continue
		}
		emptyPorts = append(emptyPorts, port)
	}
	sort.SliceStable(emptyPorts, func(i, j int) bool { return emptyPorts[i].EntryID < emptyPorts[j].EntryID })
	start := 0
	for i, port := range emptyPorts {
		if port.EntryID > progress.Cursor {
			start = i
			break
		}
		start = 0
	}
	// Donor lists for empty-pool pressure: optimization-only chains out of
	// dwell first, then pending-verification chains whose window has expired.
	// Both are ordered oldest-measurement first and never include hard or
	// dwelling chains.
	donorOptimization := make([]*nodeAccessCandidateState, 0)
	donorPending := make([]*nodeAccessCandidateState, 0)
	for _, key := range snap.Order {
		st := states[key]
		if st.chain == nil || st.hard || !selected[st.chain.ID] || st.inDwell {
			continue
		}
		// A pending landing is an ordinary donor only after every pending
		// pair's verification window has expired. One active window protects
		// the landing even when another port's window is already expired.
		if st.pending && !st.pendingUntil.After(now) {
			donorPending = append(donorPending, st)
			continue
		}
		if !st.pending && st.optimization {
			donorOptimization = append(donorOptimization, st)
		}
	}
	sortDonor := func(list []*nodeAccessCandidateState) {
		sort.SliceStable(list, func(i, j int) bool {
			a, b := list[i], list[j]
			if !a.landing.EffectiveAt.Equal(b.landing.EffectiveAt) {
				return a.landing.EffectiveAt.Before(b.landing.EffectiveAt)
			}
			return a.chain.ID < b.chain.ID
		})
	}
	sortDonor(donorOptimization)
	sortDonor(donorPending)
	releaseNext := func() bool {
		for len(donorOptimization) > 0 {
			st := donorOptimization[0]
			donorOptimization = donorOptimization[1:]
			if removeSelected(st) {
				return true
			}
		}
		for len(donorPending) > 0 {
			st := donorPending[0]
			donorPending = donorPending[1:]
			if removeSelected(st) {
				return true
			}
		}
		return false
	}
	place := func(st *nodeAccessCandidateState, allowRelease bool) bool {
		if _, ok := alloc.Target[st.landing.Key]; ok {
			return true
		}
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonDemand, st.chain != nil)
			return true
		}
		if !allowRelease {
			return false
		}
		// Check whether releasing every currently selected donor could make
		// this target fit before evicting anything.
		releasableCount := 0
		releasableCost := 0
		for _, st2 := range donorOptimization {
			if st2.chain != nil && selected[st2.chain.ID] {
				releasableCount++
				releasableCost += st2.cost
			}
		}
		for _, st2 := range donorPending {
			if st2.chain != nil && selected[st2.chain.ID] {
				releasableCount++
				releasableCost += st2.cost
			}
		}
		if managedCount-releasableCount+1 > maxLandings || used-releasableCost+st.cost > snap.Budget {
			return false
		}
		for !fits(st.cost) {
			if !releaseNext() {
				return false
			}
		}
		addTarget(st, nodeAccessReasonDemand, st.chain != nil)
		return true
	}
	// portProposal picks one landing for an empty port. Only chainless (or
	// structural) landings are proposed; a landing whose path already meets
	// non-service conditions is left to RetestOnce and never consumes a
	// dedicated discovery slot.
	portProposal := func(port nodeAccessPort) *nodeAccessCandidateState {
		candidates := make([]*nodeAccessCandidateState, 0)
		for _, key := range snap.Order {
			st := states[key]
			if st.chain != nil {
				continue
			}
			if _, ok := alloc.Waiting[key]; ok {
				continue
			}
			if alloc.Released[key] {
				continue
			}
			if st.landing.backoffActive(now) {
				continue
			}
			a, ok := snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: key}]
			if !ok || !a.Matched {
				continue
			}
			if a.Next != nodeAccessActionExplorePath {
				continue
			}
			candidates = append(candidates, st)
		}
		if len(candidates) == 0 {
			return nil
		}
		pairPending := func(st *nodeAccessCandidateState) bool {
			a := snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: st.landing.Key}]
			return a.Service == nodeAccessServiceMissing || a.Service == nodeAccessServiceChallenge
		}
		sort.SliceStable(candidates, func(i, j int) bool {
			a, b := candidates[i], candidates[j]
			pa := nodeAccessPair{EntryID: port.EntryID, Landing: a.landing.Key}
			pb := nodeAccessPair{EntryID: port.EntryID, Landing: b.landing.Key}
			au, bu := !progress.PairSeen[pa], !progress.PairSeen[pb]
			if au != bu {
				return au
			}
			ap, bp := pairPending(a), pairPending(b)
			if ap != bp {
				return !ap
			}
			if !progress.PairAttempt[pa].Equal(progress.PairAttempt[pb]) {
				return progress.PairAttempt[pa].Before(progress.PairAttempt[pb])
			}
			if !a.landing.LastAttempt.Equal(b.landing.LastAttempt) {
				return a.landing.LastAttempt.Before(b.landing.LastAttempt)
			}
			if a.landing.Priority != b.landing.Priority {
				return a.landing.Priority < b.landing.Priority
			}
			if a.landing.PortRank != b.landing.PortRank {
				return a.landing.PortRank < b.landing.PortRank
			}
			return a.landing.Key < b.landing.Key
		})
		// Exactly one ordering rule is applied: never-tried first, then fresh
		// pass/no-service before pending evidence, then the oldest attempt and
		// stable tie-breaks. A second scan that forced a non-pending landing
		// ahead of an untried pending one would defeat that ordering and let a
		// tested, over-limit landing consume every round.
		return candidates[0]
	}
	awardByLanding := map[domain.NodeKey]int{}
	grantEmptyPort := func(port nodeAccessPort, st *nodeAccessCandidateState) {
		if st == nil {
			st = portProposal(port)
		}
		if st == nil {
			return
		}
		// A landing already granted by an earlier port this pass serves this
		// port too. It stays one allocation action with one primary nominator:
		// merge the beneficiary into that award instead of creating a second
		// award, so the port cursor only advances for the primary port.
		if g, ok := alloc.Target[st.landing.Key]; ok {
			if !nodeAccessInt64SetHas(g.Ports, port.EntryID) {
				g.Ports = append(g.Ports, port.EntryID)
				alloc.Target[st.landing.Key] = g
			}
			if idx, ok := awardByLanding[st.landing.Key]; ok {
				award := &alloc.Awards[idx]
				if !nodeAccessInt64SetHas(award.Beneficiaries, port.EntryID) {
					award.Beneficiaries = append(award.Beneficiaries, port.EntryID)
				}
			}
			return
		}
		if !place(st, true) {
			markWait(st)
			return
		}
		g := alloc.Target[st.landing.Key]
		if !nodeAccessInt64SetHas(g.Ports, port.EntryID) {
			g.Ports = append(g.Ports, port.EntryID)
			alloc.Target[st.landing.Key] = g
		}
		awardByLanding[st.landing.Key] = len(alloc.Awards)
		alloc.Awards = append(alloc.Awards, nodeAccessAward{
			Landing:       st.landing.Key,
			Port:          port.EntryID,
			Beneficiaries: append([]int64(nil), g.Ports...),
			Reason:        g.Reason,
		})
	}
	// An empty port's first coverage round keeps its dedicated proposal. Once
	// every exploration candidate of that port has been attempted, a repeated
	// proposal must not consume the last capacity while globally untried
	// background landings are waiting for their first chance. Defer those
	// retries until after generic coverage; if capacity remains (or a donor is
	// still available) they are granted at the end of the same pass.
	deferredEmpty := make([]nodeAccessPort, 0)
	for i := 0; i < len(emptyPorts); i++ {
		port := emptyPorts[(start+i)%len(emptyPorts)]
		st := portProposal(port)
		if st == nil {
			continue
		}
		if !nodeAccessPortHasUntriedExploration(port, snap, snap.Progress) &&
			nodeAccessUntriedBackgroundAvailable(snap, &alloc) {
			deferredEmpty = append(deferredEmpty, port)
			continue
		}
		grantEmptyPort(port, st)
	}

	// 5. Generic rotation fills whatever capacity is left with the fair queue:
	// never-attempted landings first, fresh pass/no-service before pending,
	// then the landing whose last attempt is oldest, then priority and the
	// rotating port tie-break. No capacity is reclaimed here; landings that do
	// not fit are reported with their waiting reason.
	rotation := make([]*nodeAccessCandidateState, 0)
	for _, key := range snap.Order {
		st := states[key]
		if _, ok := alloc.Target[key]; ok {
			continue
		}
		if _, ok := alloc.Waiting[key]; ok {
			continue
		}
		if alloc.Released[key] {
			continue
		}
		if st.landing.backoffActive(now) {
			continue
		}
		rotation = append(rotation, st)
	}
	sort.SliceStable(rotation, func(i, j int) bool {
		a, b := rotation[i], rotation[j]
		na, nb := a.landing, b.landing
		if na.Seen != nb.Seen {
			return !na.Seen
		}
		if a.servicePending != b.servicePending {
			return !a.servicePending
		}
		if !na.LastAttempt.Equal(nb.LastAttempt) {
			return na.LastAttempt.Before(nb.LastAttempt)
		}
		if na.Priority != nb.Priority {
			return na.Priority < nb.Priority
		}
		if na.PortRank != nb.PortRank {
			return na.PortRank < nb.PortRank
		}
		return na.Key < nb.Key
	})
	for _, st := range rotation {
		if st.chain != nil {
			if fits(st.cost) {
				addTarget(st, nodeAccessReasonRotation, true)
			} else {
				markWait(st)
			}
			continue
		}
		if fits(st.cost) {
			addTarget(st, nodeAccessReasonRotation, false)
		} else {
			markWait(st)
		}
	}
	for _, port := range deferredEmpty {
		grantEmptyPort(port, nil)
	}

	// Delete every primary chain whose landing is not in the target set.
	for _, key := range snap.Order {
		st := states[key]
		if st.chain == nil {
			continue
		}
		if !selected[st.chain.ID] {
			alloc.Delete = append(alloc.Delete, st.chain.ID)
		}
	}
	sort.Slice(alloc.Delete, func(i, j int) bool { return alloc.Delete[i] < alloc.Delete[j] })
	return alloc
}

// nodeAccessPortHasUntriedExploration reports whether the port still has an
// exploration pair that has never been attempted. PairAttempt survives the
// per-round PairSeen reset, so this distinguishes the first coverage round
// from later retries.
func nodeAccessPortHasUntriedExploration(port nodeAccessPort, snap *nodeAccessSnapshot, progress nodeAccessProgress) bool {
	for _, key := range snap.Order {
		a, ok := snap.Assessments[nodeAccessPair{EntryID: port.EntryID, Landing: key}]
		if !ok || !nodeAccessPairNeedsExploration(a) {
			continue
		}
		if progress.PairAttempt[nodeAccessPair{EntryID: port.EntryID, Landing: key}].IsZero() {
			return true
		}
	}
	return false
}

// nodeAccessUntriedBackgroundAvailable reports whether generic rotation still
// has an unseen landing it could take. Already-targeted, waiting, released and
// backed-off landings are excluded, matching the rotation candidate set.
func nodeAccessUntriedBackgroundAvailable(snap *nodeAccessSnapshot, alloc *nodeAccessAllocation) bool {
	for _, key := range snap.Order {
		n := snap.Landings[key]
		if n == nil || n.Seen || n.backoffActive(snap.Now) {
			continue
		}
		if _, ok := alloc.Target[key]; ok {
			continue
		}
		if _, ok := alloc.Waiting[key]; ok {
			continue
		}
		if alloc.Released[key] {
			continue
		}
		return true
	}
	return false
}

func nodeAccessInt64SetHas(values []int64, want int64) bool {
	for _, v := range values {
		if v == want {
			return true
		}
	}
	return false
}
