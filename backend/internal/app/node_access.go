package app

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeAccessMaxLandings is the default bound on managed node-access chains
// (one per landing node). It is exactly the number of managed chains the
// outbound budget can hold: NodeChainOutboundBudget / (candidate_limit x
// max_hops) = 4096 / 8 = 512. Below it every explorable landing keeps its own
// chain, so nothing is reclaimed and no landing waits for an exploration
// slot; rotation only starts once the pool is larger than this. Deps can
// lower it (the rotation regression tests run at 64).
const NodeAccessMaxLandings = NodeChainOutboundBudget / (nodeAccessManagedCandidateLimit * nodeAccessManagedMaxHops)

// NodeAccessDemandTTL is how long a managed chain of a landing that this
// process once observed as demanded survives after the demand disappeared.
// It matches the runtime's landing-demand TTL so the two bounds agree.
const NodeAccessDemandTTL = 15 * time.Minute

// nodeAccessReconcileInterval throttles MaybeReconcile: three tier ticks per
// probe tick must not each run a full reconcile.
const nodeAccessReconcileInterval = 10 * time.Second

// nodeAccessManagedCandidateLimit and the fixed managed chain shape. A managed
// chain allows the direct path and one transit hop and competes on measurement.
const (
	nodeAccessManagedMinHops        = 1
	nodeAccessManagedMaxHops        = 2
	nodeAccessManagedCandidateLimit = 4
)

// NodeAccessView states (must match the openapi NodeAccessView.state enum).
const (
	NodeAccessStateOptimized   = "optimized"
	NodeAccessStateDirect      = "direct"
	NodeAccessStateUnmeasured  = "unmeasured"
	NodeAccessStateUnavailable = "unavailable"
	NodeAccessStateDisabled    = "disabled"
)

// NodeAccessView reason codes (must match the openapi
// NodeAccessView.reason_code enum).
const (
	NodeAccessReasonTransitFaster          = "transit_faster"
	NodeAccessReasonDirectFaster           = "direct_faster"
	NodeAccessReasonDirectUnmeasured       = "direct_unmeasured"
	NodeAccessReasonTransitUnmeasured      = "transit_unmeasured"
	NodeAccessReasonWithinToleranceOrDwell = "within_tolerance_or_dwell"
	NodeAccessReasonDirectUnavailable      = "direct_unavailable"
	NodeAccessReasonLandingUnavailable     = "landing_unavailable"
	NodeAccessReasonNoUsablePath           = "no_usable_path"
	NodeAccessReasonPendingEngine          = "pending_engine"
	NodeAccessReasonNotDemanded            = "not_demanded"
	NodeAccessReasonNoCandidates           = "no_candidates"
	NodeAccessReasonCapExceeded            = "cap_exceeded"
	NodeAccessReasonBudgetExhausted        = "budget_exhausted"
	NodeAccessReasonDisabled               = "disabled"
	NodeAccessReasonDirectWithinLimit      = "direct_within_limit"
	NodeAccessReasonQueued                 = "queued"
	NodeAccessReasonBackoff                = "backoff"
	NodeAccessReasonNoSource               = "no_source"
)

// NodeAccessView waiting reasons (must match the openapi
// NodeAccessView.waiting_reason enum). Empty means the landing is not waiting
// for anything: its current path is a settled result.
const (
	NodeAccessWaitCapacity      = "capacity"
	NodeAccessWaitBudget        = "budget"
	NodeAccessWaitBackoff       = "backoff"
	NodeAccessWaitMeasurement   = "measurement"
	NodeAccessWaitDwell         = "dwell"
	NodeAccessWaitPendingEngine = "pending_engine"
	NodeAccessWaitNoSource      = "no_source"
	NodeAccessWaitQueued        = "queued"
)

// NodeAccessView is the node-detail view of transparent path optimization for
// one landing node. Its JSON tags mirror the openapi NodeAccessView schema.
type NodeAccessView struct {
	NodeKey             domain.NodeKey        `json:"node_key"`
	State               string                `json:"state"`
	ReasonCode          string                `json:"reason_code"`
	Detail              string                `json:"detail"`
	Demand              bool                  `json:"demand"`
	Managed             bool                  `json:"managed"`
	ChainID             *int64                `json:"chain_id"`
	ChainEnabled        bool                  `json:"chain_enabled"`
	CandidatesUpdatedAt *time.Time            `json:"candidates_updated_at"`
	Current             *NodeAccessPath       `json:"current"`
	Direct              *NodeAccessPath       `json:"direct"`
	GainMS              *float64              `json:"gain_ms"`
	GainPercent         *float64              `json:"gain_percent"`
	Candidates          []NodeAccessCandidate `json:"candidates"`
	MeasuredAt          *time.Time            `json:"measured_at"`
	Stale               bool                  `json:"stale"`
	WaitingReason       string                `json:"waiting_reason,omitempty"`
	WaitingDetail       string                `json:"waiting_detail,omitempty"`
	LastAttemptAt       *time.Time            `json:"last_attempt_at,omitempty"`
	QueuedCount         int                   `json:"queued_count"`
	UntestedCount       int                   `json:"untested_count"`
	TransitBestMS       *int64                `json:"transit_best_ms,omitempty"`
	TransitMeasured     int                   `json:"transit_measured"`
}

// NodeAccessPath is one end-to-end path of a landing node: a candidate path,
// either the direct landing or a transit prefix ending at the landing.
type NodeAccessPath struct {
	PathKey      string           `json:"path_key"`
	Hops         []domain.NodeKey `json:"hops"`
	Prefix       []domain.NodeKey `json:"prefix"`
	Direct       bool             `json:"direct"`
	Selected     bool             `json:"selected"`
	LatencyMS    *int64           `json:"latency_ms"`
	EWMAms       *float64         `json:"ewma_ms"`
	P95ms        *float64         `json:"p95_ms"`
	State        string           `json:"state"`
	SampleCount  int              `json:"sample_count"`
	SuccessCount int              `json:"success_count"`
	FailureCount int              `json:"failure_count"`
	Stale        bool             `json:"stale"`
	CheckedAt    *time.Time       `json:"checked_at"`
	Source       string           `json:"source"`
}

// NodeAccessCandidate is one active candidate path of a managed chain with
// its rolling health snapshot.
type NodeAccessCandidate struct {
	PathKey  string                      `json:"path_key"`
	Hops     []domain.NodeKey            `json:"hops"`
	Prefix   []domain.NodeKey            `json:"prefix"`
	Slot     int                         `json:"slot"`
	Active   bool                        `json:"active"`
	Selected bool                        `json:"selected"`
	Health   domain.ChainCandidateHealth `json:"health"`
}

// NodeAccessSyncResult is the outcome of one Reconcile pass. Created,
// Removed, Capped, OverBudget and Failed list landing nodes; Capped and
// OverBudget are the demanded landings that stay on direct access because the
// managed-chain cap or the shared outbound budget was exhausted.
type NodeAccessSyncResult struct {
	Created    []domain.NodeKey `json:"created"`
	Removed    []domain.NodeKey `json:"removed"`
	Capped     []domain.NodeKey `json:"capped"`
	OverBudget []domain.NodeKey `json:"over_budget"`
	Failed     []domain.NodeKey `json:"failed"`
	Pinned     int              `json:"pinned"`
	Demanded   int              `json:"demanded"`
	Eligible   int              `json:"eligible"`
	Queued     int              `json:"queued"`
	Managed    int              `json:"managed"`
	Refreshed  bool             `json:"refreshed"`
	At         time.Time        `json:"at"`
}

// NodeAccessService maintains the managed node-access chains of landing nodes
// demanded by ordinary entries and computes the node-detail access view.
type NodeAccessService struct {
	clock       Clock
	store       Store
	bus         EventBus
	catalog     *CatalogService
	engine      EngineRuntime
	nodeFlights *nodeChainProbeCoordinator
	budget      *nodeChainBudgetGate
	// maxLandings bounds the managed chains this service keeps. Zero means
	// NodeAccessMaxLandings; read it through landingCap.
	maxLandings int

	reconcileMu sync.Mutex

	maybeMu   sync.Mutex
	lastMaybe time.Time

	// mu guards observed demand times and the last sync result shared with
	// the read-only View.
	mu             sync.Mutex
	observed       map[domain.NodeKey]time.Time
	explore        map[domain.NodeKey]nodeAccessExploreRecord
	rotationSeen   map[domain.NodeKey]bool
	managedSince   map[domain.NodeKey]time.Time
	boost          map[domain.NodeKey]time.Time
	pairSeen       map[nodeAccessPair]bool
	pairAttempt    map[nodeAccessPair]time.Time
	portSig        map[int64]string
	pending        map[nodeAccessPair]nodeAccessPendingRecord
	inflight       map[domain.NodeKey]int
	portCursor     int64
	lastSync       NodeAccessSyncResult
	haveSync       bool
	publishPending bool

	wakeMu      sync.Mutex
	wakeRunning bool
	wakePending bool
	// wakeDisabled is a test-only hook: unit tests that drive manual clocks and
	// mutate a nil/unsynchronized fixture store directly must not have a
	// background discovery pass racing their assertions.
	wakeDisabled bool

	probeMu sync.Mutex
	prober  func(ctx context.Context, chainID int64) (nodeAccessProbeOutcome, error)

	landingLocks struct {
		mu    sync.Mutex
		byKey map[domain.NodeKey]*sync.Mutex
	}
}

func newNodeAccessService(clock Clock, store Store, bus EventBus, catalog *CatalogService, engine EngineRuntime, flights *nodeChainProbeCoordinator, budget *nodeChainBudgetGate, maxLandings int) *NodeAccessService {
	return &NodeAccessService{
		clock:        clock,
		store:        store,
		bus:          bus,
		catalog:      catalog,
		engine:       engine,
		nodeFlights:  flights,
		budget:       budget,
		maxLandings:  maxLandings,
		observed:     map[domain.NodeKey]time.Time{},
		explore:      map[domain.NodeKey]nodeAccessExploreRecord{},
		rotationSeen: map[domain.NodeKey]bool{},
		managedSince: map[domain.NodeKey]time.Time{},
		boost:        map[domain.NodeKey]time.Time{},
		pairSeen:     map[nodeAccessPair]bool{},
		pairAttempt:  map[nodeAccessPair]time.Time{},
		portSig:      map[int64]string{},
		pending:      map[nodeAccessPair]nodeAccessPendingRecord{},
		inflight:     map[domain.NodeKey]int{},
	}
}

// landingCap is the effective bound on managed chains for this service.
func (s *NodeAccessService) landingCap() int {
	if s == nil || s.maxLandings <= 0 {
		return NodeAccessMaxLandings
	}
	return s.maxLandings
}

// MaybeReconcile runs Reconcile at most once per nodeAccessReconcileInterval.
// Probe scheduler entry points call this so three tier ticks do not each run
// a full reconcile.
func (s *NodeAccessService) MaybeReconcile(ctx context.Context) error {
	if s == nil {
		return nil
	}
	now := s.clock.Now()
	s.maybeMu.Lock()
	if !s.lastMaybe.IsZero() && now.Sub(s.lastMaybe) < nodeAccessReconcileInterval {
		s.maybeMu.Unlock()
		return nil
	}
	s.lastMaybe = now
	s.maybeMu.Unlock()
	_, err := s.Reconcile(ctx)
	return err
}

// Wake schedules one coalesced background discovery pass. It is safe to call
// from event paths (catalog refresh, source apply, port/account change, probe
// completion, engine ready): a burst of wakes collapses into at most one
// queued pass, and MaybeReconcile's interval throttle keeps the periodic
// rotation the floor. It never blocks the caller or takes the reconcile lock.
func (s *NodeAccessService) Wake() {
	if s == nil {
		return
	}
	s.wakeMu.Lock()
	if s.wakeDisabled {
		s.wakeMu.Unlock()
		return
	}
	if s.wakeRunning {
		s.wakePending = true
		s.wakeMu.Unlock()
		return
	}
	s.wakeRunning = true
	s.wakeMu.Unlock()
	go func() {
		for {
			ctx := context.Background()
			if err := s.MaybeReconcile(ctx); err != nil {
				s.logNodeAccess(ctx, "debug", "node access discovery wake failed", map[string]any{"error": err.Error()})
			}
			s.wakeMu.Lock()
			if s.wakePending {
				s.wakePending = false
				s.wakeMu.Unlock()
				continue
			}
			s.wakeRunning = false
			s.wakeMu.Unlock()
			return
		}
	}()
}

// nodeAccessProbeOutcome distinguishes a new sample from a valid reused
// result. MeasureNow must not show a measurement wait when the coordinator
// reused fresh samples, but must keep the wait when no sample exists.
type nodeAccessProbeOutcome struct {
	Probed bool
	Reused bool
}

// SetChainProber wires the explicit single-chain probe used by the manual
// "measure now" operation. It is kept as the simple bool adapter for callers
// that only need "a new sample was written".
func (s *NodeAccessService) SetChainProber(fn func(ctx context.Context, chainID int64) (bool, error)) {
	if s == nil {
		return
	}
	s.SetChainProbeOutcome(func(ctx context.Context, chainID int64) (nodeAccessProbeOutcome, error) {
		probed, err := fn(ctx, chainID)
		return nodeAccessProbeOutcome{Probed: probed}, err
	})
}

// SetChainProbeOutcome wires the outcome-aware single-chain probe. App wiring
// uses it to forward the probe coordinator's reused/sampled result.
func (s *NodeAccessService) SetChainProbeOutcome(fn func(ctx context.Context, chainID int64) (nodeAccessProbeOutcome, error)) {
	if s == nil {
		return
	}
	s.probeMu.Lock()
	s.prober = fn
	s.probeMu.Unlock()
}

// NodeAccessMeasureResult is the outcome of an explicit "measure now"
// request. It reports whether the landing already had a managed chain, was
// created by this pass, and whether the single-chain probe ran.
type NodeAccessMeasureResult struct {
	NodeKey       domain.NodeKey `json:"node_key"`
	Created       bool           `json:"created"`
	Managed       bool           `json:"managed"`
	Probed        bool           `json:"probed"`
	WaitingReason string         `json:"waiting_reason,omitempty"`
	View          NodeAccessView `json:"view"`
}

// MeasureNow is the explicit manual "measure this landing's path" action. It
// raises the landing's priority in the same discovery queue, clears a
// no-benefit backoff, runs one reconcile pass and, when a managed chain is now
// available, runs the existing single-chain probe once. It changes no account,
// port or chain configuration and never runs from a dial request.
func (s *NodeAccessService) MeasureNow(ctx context.Context, key domain.NodeKey) (NodeAccessMeasureResult, error) {
	out := NodeAccessMeasureResult{NodeKey: key}
	cfg, err := s.store.GetNodeConfig(ctx, key)
	if err != nil {
		return out, mapStoreErr(err)
	}
	if cfg.Disabled {
		view, verr := s.View(ctx, key)
		if verr != nil {
			return out, verr
		}
		out.View = view
		out.WaitingReason = view.WaitingReason
		return out, nil
	}
	now := s.clock.Now()
	releaseInflight := s.nodeAccessInflightBegin(key)
	defer releaseInflight()
	s.mu.Lock()
	if s.boost == nil {
		s.boost = map[domain.NodeKey]time.Time{}
	}
	if s.explore == nil {
		s.explore = map[domain.NodeKey]nodeAccessExploreRecord{}
	}
	s.boost[key] = now
	rec := s.explore[key]
	rec.BackoffUntil = time.Time{}
	s.explore[key] = rec
	s.mu.Unlock()
	// A manual request must not wait behind MaybeReconcile's interval throttle.
	s.maybeMu.Lock()
	s.lastMaybe = time.Time{}
	s.maybeMu.Unlock()
	sync, rerr := s.Reconcile(ctx)
	if rerr != nil {
		return out, rerr
	}
	out.Created = keySetHas(sync.Created, key)
	probeReused := false
	chains, cerr := s.store.ListChains(ctx)
	if cerr == nil {
		for _, c := range chains {
			if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == key {
				out.Managed = true
				chainID := c.ID
				s.probeMu.Lock()
				prober := s.prober
				s.probeMu.Unlock()
				if prober != nil {
					outcome, perr := prober(ctx, chainID)
					if perr != nil {
						s.logNodeAccess(ctx, "warn", "node access manual probe failed", map[string]any{
							"landing": string(key), "chain_id": chainID, "error": perr.Error(),
						})
					} else {
						out.Probed = outcome.Probed
						probeReused = outcome.Reused
					}
				}
				break
			}
		}
	}
	view, verr := s.View(ctx, key)
	if verr != nil {
		return out, verr
	}
	out.View = view
	out.WaitingReason = view.WaitingReason
	if !out.Probed && !probeReused && out.WaitingReason == "" {
		// A nil probe error only means the round finished; it does not prove a
		// sample was written. Never present that as a successful measurement.
		out.WaitingReason = NodeAccessWaitMeasurement
	}
	return out, nil
}

// chainSampleCount counts stored candidate samples for one chain. It is the
// only evidence that a manual probe actually measured something; a not-ready
// engine can finish without an error but writes no sample.
func (s *NodeAccessService) chainSampleCount(ctx context.Context, chainID int64) int {
	health, err := s.store.GetChainCandidateHealth(ctx, chainID)
	if err != nil {
		return 0
	}
	total := 0
	for _, h := range health {
		total += h.SampleCount
	}
	return total
}

// landingLock serializes create/delete/candidate refresh of one landing's
// managed chain. It is always taken before lockNodeChain when both are held.
func (s *NodeAccessService) landingLock(key domain.NodeKey) func() {
	s.landingLocks.mu.Lock()
	if s.landingLocks.byKey == nil {
		s.landingLocks.byKey = map[domain.NodeKey]*sync.Mutex{}
	}
	mu, ok := s.landingLocks.byKey[key]
	if !ok {
		mu = &sync.Mutex{}
		s.landingLocks.byKey[key] = mu
	}
	s.landingLocks.mu.Unlock()
	mu.Lock()
	return mu.Unlock
}

// nodeAccessManagedChain returns the fixed shape of a managed node-access
// chain for one landing node using the base internal name. Creation paths use
// nodeAccessManagedChainNamed so an older user chain occupying the base name
// is avoided without touching it.
func nodeAccessManagedChain(landing domain.NodeKey) domain.Chain {
	return nodeAccessManagedChainNamed(landing, nodeAccessInternalName(landing))
}

func nodeAccessManagedChainNamed(landing domain.NodeKey, name string) domain.Chain {
	return domain.Chain{
		Name:           name,
		Mode:           domain.ChainModeNode,
		Enabled:        true,
		LandingNodeKey: landing,
		Filter:         domain.Filter{},
		MinHops:        nodeAccessManagedMinHops,
		MaxHops:        nodeAccessManagedMaxHops,
		CandidateLimit: nodeAccessManagedCandidateLimit,
		Managed:        true,
	}
}

// nodeAccessDemandEntry is one landing node demanded by ordinary traffic.
type nodeAccessDemandEntry struct {
	Key      domain.NodeKey
	Pinned   bool
	LastUsed time.Time
}

// nodeAccessDemandSet is the ordered demand set: pinned (specify node targets)
// first, then runtime-recorded landings by most recent use.
type nodeAccessDemandSet struct {
	entries []nodeAccessDemandEntry
	byKey   map[domain.NodeKey]nodeAccessDemandEntry
}

func (d nodeAccessDemandSet) contains(key domain.NodeKey) bool {
	_, ok := d.byKey[key]
	return ok
}

// demandSet computes the landing demand from its two sources:
//   - pinned: enabled entries' enabled accounts with a node target, ignoring
//     node health (only the node must exist and not be disabled), so a landing
//     whose direct probe is down is still explored through transit;
//   - runtime: LandingDemand() of the engine (recently used landings), bounded
//     by the runtime and filtered to existing, enabled nodes.
//
// The result is ordered pinned first, then landings whose direct health is
// abnormal (down/degraded/stale/unknown) or slower than the median latency,
// then by most recent use. That order drives cap/budget truncation so the
// limited managed chains go to the landings that most need optimization.
func (s *NodeAccessService) demandSet(ctx context.Context, configByKey map[domain.NodeKey]domain.NodeConfig, health domain.HealthIndex) (nodeAccessDemandSet, error) {
	set := nodeAccessDemandSet{byKey: map[domain.NodeKey]nodeAccessDemandEntry{}}
	nodeUsable := func(key domain.NodeKey) bool {
		cfg, ok := configByKey[key]
		return ok && !cfg.Disabled
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return set, mapStoreErr(err)
	}
	for _, e := range entries {
		if !e.Enabled {
			continue
		}
		accounts, err := s.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return set, mapStoreErr(err)
		}
		for _, a := range accounts {
			if !a.Enabled || a.Target == nil {
				continue
			}
			key := a.Target.NodeKey
			if !nodeUsable(key) {
				continue
			}
			if cur, ok := set.byKey[key]; ok {
				cur.Pinned = true
				set.byKey[key] = cur
				continue
			}
			set.byKey[key] = nodeAccessDemandEntry{Key: key, Pinned: true}
		}
	}
	if s.engine != nil {
		if src, ok := s.engine.(LandingDemandSource); ok {
			for _, d := range src.LandingDemand() {
				if !nodeUsable(d.Key) {
					continue
				}
				cur, ok := set.byKey[d.Key]
				if !ok {
					set.byKey[d.Key] = nodeAccessDemandEntry{Key: d.Key, LastUsed: d.LastUsed}
					continue
				}
				if d.LastUsed.After(cur.LastUsed) {
					cur.LastUsed = d.LastUsed
				}
				set.byKey[d.Key] = cur
			}
		}
	}
	set.entries = make([]nodeAccessDemandEntry, 0, len(set.byKey))
	for _, e := range set.byKey {
		set.entries = append(set.entries, e)
	}
	median := nodeAccessMedianLatency(health)
	abnormal := func(key domain.NodeKey) bool {
		h, ok := health[key]
		if !ok || h.State != domain.HealthHealthy || h.Stale {
			return true
		}
		return median > 0 && h.LatencyMS != nil && *h.LatencyMS > median
	}
	sort.Slice(set.entries, func(i, j int) bool {
		a, b := set.entries[i], set.entries[j]
		if a.Pinned != b.Pinned {
			return a.Pinned
		}
		aa, ab := abnormal(a.Key), abnormal(b.Key)
		if aa != ab {
			return aa
		}
		if !a.LastUsed.Equal(b.LastUsed) {
			return a.LastUsed.After(b.LastUsed)
		}
		return a.Key < b.Key
	})
	return set, nil
}

// nodeAccessMedianLatency returns the median measured direct latency of the
// health index (zero when no node has a latency). It is the threshold above
// which a landing's direct baseline counts as slow for demand priority.
func nodeAccessMedianLatency(health domain.HealthIndex) int64 {
	latencies := make([]int64, 0, len(health))
	for _, h := range health {
		if h.LatencyMS != nil && *h.LatencyMS > 0 {
			latencies = append(latencies, *h.LatencyMS)
		}
	}
	if len(latencies) == 0 {
		return 0
	}
	sort.Slice(latencies, func(i, j int) bool { return latencies[i] < latencies[j] })
	return latencies[len(latencies)/2]
}

// Reconcile is the single-flight maintenance pass for managed node-access
// chains. It:
//   - creates a managed chain (and its candidates) for every demanded landing
//     that lacks one, pinned first then most recently used, up to
//     NodeAccessMaxLandings and within the shared node-chain outbound budget;
//   - removes managed chains whose landing node is missing/disabled, whose
//     demand disappeared for longer than NodeAccessDemandTTL after this
//     process observed it, or that no longer fit the cap/budget (oldest
//     retained first);
//   - regenerates candidates of demanded managed chains when the candidate
//     set is empty, never refreshed or older than the slow refresh interval;
//   - publishes the new catalog exactly once when anything changed.
//
// A managed chain that already exists on startup is kept until this process
// observes its demand disappear for the TTL, or until cap/budget eviction.
// ensureManagedCandidates regenerates a managed chain's candidates when the
// chain has none, was never refreshed, or its last refresh is older than the
// slow refresh interval. It takes the per-chain lock so it cannot interleave
// with a probe of the same chain.
func (s *NodeAccessService) ensureManagedCandidates(ctx context.Context, chain domain.Chain, configs []domain.NodeConfig, health domain.HealthIndex, slow time.Duration, now time.Time) (bool, error) {
	unlock := lockNodeChain(chain.ID)
	defer unlock()
	fresh, err := s.store.GetChain(ctx, chain.ID)
	if err != nil {
		if errors.Is(err, domain.ErrNotFound) {
			return false, nil
		}
		return false, mapStoreErr(err)
	}
	if !fresh.Managed || !fresh.Enabled || fresh.Mode != domain.ChainModeNode {
		return false, nil
	}
	cands, err := s.store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		return false, mapStoreErr(err)
	}
	if len(cands) > 0 && fresh.CandidatesUpdatedAt != nil && !nodeChainCandidatesExpired(fresh, now, slow) {
		return false, nil
	}
	return replaceNodeChainCandidatesWithSnapshot(ctx, s.store, fresh, configs, health, now)
}

// logReconcile publishes one operator-facing log entry when the reconcile
// pass changed anything or its capped/over-budget set changed.
func (s *NodeAccessService) logReconcile(ctx context.Context, result NodeAccessSyncResult, prevCapped, prevOverBudget map[domain.NodeKey]bool) {
	if s.bus == nil {
		return
	}
	cappedChanged := !sameKeySet(prevCapped, result.Capped)
	overBudgetChanged := !sameKeySet(prevOverBudget, result.OverBudget)
	if len(result.Created) == 0 && len(result.Removed) == 0 && len(result.Failed) == 0 && !cappedChanged && !overBudgetChanged {
		return
	}
	level := "info"
	if len(result.Failed) > 0 || len(result.Capped) > 0 || len(result.OverBudget) > 0 {
		level = "warn"
	}
	attrs := map[string]any{
		"created":         nodeKeysToStrings(result.Created),
		"removed":         nodeKeysToStrings(result.Removed),
		"capped":          nodeKeysToStrings(result.Capped),
		"over_budget":     nodeKeysToStrings(result.OverBudget),
		"failed":          nodeKeysToStrings(result.Failed),
		"pinned":          result.Pinned,
		"demanded":        result.Demanded,
		"eligible":        result.Eligible,
		"queued":          result.Queued,
		"managed":         result.Managed,
		"max_landings":    s.landingCap(),
		"outbound_budget": NodeChainOutboundBudget,
	}
	s.logNodeAccess(ctx, level, "node access managed chains reconciled", attrs)
}

func (s *NodeAccessService) logNodeAccess(ctx context.Context, level, message string, attrs map[string]any) {
	if s.bus == nil {
		return
	}
	s.bus.PublishLog(ctx, domain.LogEntry{
		At:      s.clock.Now(),
		Level:   level,
		Message: message,
		Attrs:   attrs,
	})
}

func (s *NodeAccessService) lastSyncSnapshot() NodeAccessSyncResult {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.lastSync
}

// View computes the complete node-access view of one landing node. It is
// read-only: it never creates or mutates managed chains or selection state.
//
// The current path comes from the runtime's live selection when the engine
// implements NodeAccessRuntimeSource and has evaluated this chain; otherwise
// it falls back to the same pure selection function
// (domain.SelectNodeAccessCandidate) without mutating runtime state, so the
// view never re-derives a different answer than routing.
func (s *NodeAccessService) View(ctx context.Context, key domain.NodeKey) (NodeAccessView, error) {
	cfg, err := s.store.GetNodeConfig(ctx, key)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	configByKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, c := range configs {
		configByKey[c.Key] = c
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	demand, err := s.demandSet(ctx, configByKey, health)
	if err != nil {
		return NodeAccessView{}, err
	}
	chains, err := s.store.ListChains(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	now := s.clock.Now()
	out := NodeAccessView{
		NodeKey:    key,
		Demand:     demand.contains(key),
		Candidates: []NodeAccessCandidate{},
	}
	var chain *domain.Chain
	managedByLanding := map[domain.NodeKey]domain.Chain{}
	for i := range chains {
		c := chains[i]
		if c.Managed && c.Mode == domain.ChainModeNode {
			if _, ok := managedByLanding[c.LandingNodeKey]; !ok {
				managedByLanding[c.LandingNodeKey] = c
			}
		}
		if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == key {
			if chain == nil || c.ID < chain.ID {
				cc := c
				chain = &cc
			}
		}
	}
	if chain != nil {
		id := chain.ID
		out.Managed = true
		out.ChainID = &id
		out.ChainEnabled = chain.Enabled
		out.CandidatesUpdatedAt = chain.CandidatesUpdatedAt
	}
	queueInfo, queuedCount, untestedCount, qerr := s.nodeAccessQueueInfo(ctx, key, cfg, configs, health, demand, chains, managedByLanding)
	if qerr != nil {
		return NodeAccessView{}, qerr
	}
	out.QueuedCount = queuedCount
	out.UntestedCount = untestedCount
	if queueInfo != nil && !queueInfo.LastAttempt.IsZero() {
		at := queueInfo.LastAttempt
		out.LastAttemptAt = &at
	} else if chain != nil && chain.CandidatesUpdatedAt != nil {
		at := *chain.CandidatesUpdatedAt
		out.LastAttemptAt = &at
	}

	nodeHealth := health[key]
	if cfg.Disabled {
		out.State = NodeAccessStateDisabled
		out.ReasonCode = NodeAccessReasonDisabled
		out.Detail = "节点已禁用，不参与自动路径优化"
		out.Demand = false
		return out, nil
	}
	if chain == nil {
		out.State = nodeAccessStateFromNodeHealth(nodeHealth)
		eligible := queueInfo != nil
		backoff := queueInfo != nil && queueInfo.backoffActive(now)
		// "Direct already meets the port condition" only applies when a port
		// actually matches this landing and its fresh direct sample satisfies
		// every latency limit. Without a matching port the landing is still a
		// background exploration target, so queue/backoff/capacity waits stay
		// visible instead of being masked by a fresh direct sample.
		directWithin := queueInfo != nil && queueInfo.PortMatched && !queueInfo.Need && queueInfo.DirectFresh
		switch {
		case !eligible:
			out.ReasonCode = NodeAccessReasonNoSource
			out.WaitingReason = NodeAccessWaitNoSource
			out.WaitingDetail = "节点缺少有效来源或配置无效，暂不参与自动路径探索"
		case directWithin:
			out.ReasonCode = NodeAccessReasonDirectWithinLimit
		case backoff:
			out.ReasonCode = NodeAccessReasonBackoff
			out.WaitingReason = NodeAccessWaitBackoff
			out.WaitingDetail = fmt.Sprintf("上一轮探索未发现更优路径，等待退避至 %s 后重新排队", queueInfo.BackoffUntil.Local().Format("15:04:05"))
		default:
			snap := s.lastSyncSnapshot()
			switch {
			case keySetHas(snap.Capped, key):
				out.ReasonCode = NodeAccessReasonCapExceeded
				out.WaitingReason = NodeAccessWaitCapacity
				out.WaitingDetail = fmt.Sprintf("受管落地上限 %d 已满，另有 %d 个落地排队等待探索名额", s.landingCap(), out.QueuedCount)
			case keySetHas(snap.OverBudget, key):
				out.ReasonCode = NodeAccessReasonBudgetExhausted
				out.WaitingReason = NodeAccessWaitBudget
				out.WaitingDetail = fmt.Sprintf("共享出站预算已被占用，另有 %d 个落地排队等待探索名额", out.QueuedCount)
			default:
				out.ReasonCode = NodeAccessReasonQueued
				out.WaitingReason = NodeAccessWaitQueued
				out.WaitingDetail = fmt.Sprintf("排队等待自动路径探索调度，当前排队 %d 个落地", out.QueuedCount)
			}
		}
		out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
		return out, nil
	}

	candidates, err := s.store.ListChainCandidates(ctx, chain.ID)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	routes := nodeRoutesFromConfigs(configs)
	tolerance := settings.AutoChainToleranceMS
	var tier domain.NodeTier
	if states, qerr := s.store.ListNodeQualityStates(ctx); qerr == nil {
		for _, q := range states {
			if q.NodeKey == key {
				tier = q.Tier
				break
			}
		}
	}
	staleAfter := nodeChainSampleTTL(*chain, tier)
	// The view shares the runtime's sample validity window: an aged sample is
	// shown as stale and cannot prove a down landing reachable or produce a
	// gain comparison.
	for i := range candidates {
		candidates[i].Health = markNodeCandidateStale(candidates[i].Health, now, staleAfter)
	}

	var directCand *domain.ChainCandidate
	for i := range candidates {
		if len(candidates[i].Hops) == 1 && candidates[i].Hops[0] == key {
			c := candidates[i]
			directCand = &c
			break
		}
	}
	if directCand != nil {
		p := nodeAccessPathFromCandidate(*directCand, directCand.Health, false)
		out.Direct = &p
	}
	out.Stale = nodeAccessCandidatesStale(candidates, now, staleAfter)
	anyTransitData, anyTransitValid, minTransit := nodeAccessTransitStats(candidates, "", now, staleAfter)
	if best, count := nodeAccessHasFreshTransit(candidates, now, staleAfter); count > 0 {
		b := best
		out.TransitBestMS = &b
		out.TransitMeasured = count
	}

	var rv NodeAccessRuntimeView
	haveRV := false
	if s.engine != nil {
		if src, ok := s.engine.(NodeAccessRuntimeSource); ok {
			rv = src.NodeAccessRuntimeView(chain.ID)
			haveRV = true
		}
	}
	isReady := func(pathKey string) bool {
		if !haveRV {
			return true
		}
		return rv.CandidateReady[pathKey]
	}

	var chosen *domain.ChainCandidate
	if haveRV && rv.Evaluated {
		// The runtime computed the next connection's selection with the same
		// read-only function routing uses (current engine generation, sample
		// clock, dwell/cooldown, tolerance and tier TTL). Trust that single
		// prediction instead of re-deriving a second answer from the view.
		if rv.CurrentPathKey != "" {
			if c, ok := findUsableNodeChainCandidate(candidates, rv.CurrentPathKey); ok && c.Active && isReady(c.PathKey) {
				cc := c
				chosen = &cc
			}
		}
	} else {
		// Engines without the runtime prediction capability: fall back to the
		// stateless selector with the cached current path when one is present.
		if haveRV && rv.CurrentPathKey != "" {
			if c, ok := findUsableNodeChainCandidate(candidates, rv.CurrentPathKey); ok && isReady(c.PathKey) &&
				domain.NodeAccessCandidateUsable(c.Hops, key, c.Health, true, routes, health, now, staleAfter) {
				cc := c
				chosen = &cc
			}
		}
		if chosen == nil {
			ready := make([]domain.ChainCandidate, 0, len(candidates))
			for _, c := range candidates {
				if c.Active && isReady(c.PathKey) {
					ready = append(ready, c)
				}
			}
			if c, ok := domain.SelectNodeAccessCandidate(ready, pathHealthFromCandidates(ready), routes, health, key, domain.NodeChainSelection{}, now, tolerance, staleAfter); ok {
				cc := c
				chosen = &cc
			}
		}
	}

	// pendingEngine: a path exists ignoring outbound tags, but its tags are not
	// in the active engine generation (or the engine is still building).
	pendingEngine := false
	if haveRV && chosen == nil && len(candidates) > 0 {
		if c, ok := domain.SelectNodeAccessCandidate(candidates, pathHealthFromCandidates(candidates), routes, health, key, domain.NodeChainSelection{}, now, tolerance, staleAfter); ok {
			if !isReady(c.PathKey) {
				pendingEngine = true
			}
		} else if rv.Pending && len(rv.CandidateReady) == 0 {
			pendingEngine = true
		}
	}

	out.Candidates = make([]NodeAccessCandidate, 0, len(candidates))
	for _, c := range candidates {
		selected := chosen != nil && c.PathKey == chosen.PathKey
		prefix := []domain.NodeKey{}
		if len(c.Hops) > 1 {
			prefix = append(prefix, c.Hops[:len(c.Hops)-1]...)
		}
		out.Candidates = append(out.Candidates, NodeAccessCandidate{
			PathKey:  c.PathKey,
			Hops:     append([]domain.NodeKey(nil), c.Hops...),
			Prefix:   prefix,
			Slot:     c.Slot,
			Active:   c.Active,
			Selected: selected,
			Health:   c.Health,
		})
	}

	if chosen == nil {
		if pendingEngine {
			out.State = nodeAccessStateFromNodeHealth(nodeHealth)
			out.ReasonCode = NodeAccessReasonPendingEngine
			out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
			out.WaitingReason = NodeAccessWaitPendingEngine
			out.WaitingDetail = "引擎尚未加载该路径的出站标签，等待引擎就绪后重新评估"
			return out, nil
		}
		if len(candidates) == 0 {
			out.State = nodeAccessStateFromNodeHealth(nodeHealth)
			out.ReasonCode = NodeAccessReasonNoCandidates
			out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
			out.WaitingReason = NodeAccessWaitMeasurement
			out.WaitingDetail = "等待候选路径生成后开始测量"
			return out, nil
		}
		if nodeHealth.State == domain.HealthDown {
			out.State = NodeAccessStateUnavailable
			out.ReasonCode = NodeAccessReasonLandingUnavailable
			out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
			out.WaitingReason = NodeAccessWaitMeasurement
			out.WaitingDetail = "暂无可用路径样本，等待下一轮路径探测"
			return out, nil
		}
		out.State = nodeAccessStateFromNodeHealth(nodeHealth)
		out.ReasonCode = NodeAccessReasonNoUsablePath
		out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
		out.WaitingReason = NodeAccessWaitMeasurement
		out.WaitingDetail = "暂无可用路径样本，等待下一轮路径探测"
		return out, nil
	}

	currentPath := nodeAccessPathFromCandidate(*chosen, chosen.Health, true)
	out.Current = &currentPath
	out.MeasuredAt = chosen.Health.CheckedAt

	// Gain compares the direct baseline (hops=[L]) with the current path only
	// when both carry a recent, successful end-to-end sample under the same
	// validity rule; otherwise it stays null. Historical EWMA/P95 remain on the
	// path entries for rolling statistics and scoring.
	directLatency, directValid := domain.CandidateSampleLatency(domain.ChainCandidateHealth{}, now, staleAfter)
	if directCand != nil {
		directLatency, directValid = domain.CandidateSampleLatency(directCand.Health, now, staleAfter)
	}
	currentLatency, currentValid := domain.CandidateSampleLatency(chosen.Health, now, staleAfter)
	if directCand != nil && chosen.PathKey != directCand.PathKey && directValid && currentValid {
		gain := directLatency - currentLatency
		out.GainMS = &gain
		if directLatency > 0 {
			pct := gain / directLatency * 100
			out.GainPercent = &pct
		}
	}

	outcome := nodeAccessOutcome(chosen, candidates, directCand, directLatency, directValid, now, staleAfter)
	out.State = outcome.state
	out.ReasonCode = outcome.reason
	if outcome.detail != "" {
		out.Detail = outcome.detail
	} else {
		out.Detail = nodeAccessDetail(outcome.reason, outcome.state, chosen)
	}
	out.WaitingReason, out.WaitingDetail = nodeAccessWaitForOutcome(outcome.reason, chosen, directLatency, directValid, anyTransitData, anyTransitValid, minTransit, now, staleAfter)
	return out, nil
}

// nodeAccessOutcome maps the current path and its direct baseline to the
// view state and reason code. detail optionally overrides the default prose
// when the reason code alone cannot explain why gain is not comparable (for
// example a stale direct sample keeps direct_unmeasured but says it expired).
type nodeAccessOutcomeResult struct {
	state  string
	reason string
	detail string
}

func transitPrefixDetail(chosen *domain.ChainCandidate, format string) string {
	if chosen == nil || len(chosen.Hops) <= 1 {
		switch format {
		case "stale":
			return "直连测量已过期，收益不可比"
		case "stale_current":
			return "当前中转测量已过期，收益不可比"
		}
		return ""
	}
	parts := make([]string, 0, len(chosen.Hops)-1)
	for _, h := range chosen.Hops[:len(chosen.Hops)-1] {
		parts = append(parts, string(h))
	}
	prefix := strings.Join(parts, " → ")
	if format == "stale" {
		return fmt.Sprintf("直连测量已过期，当前经 %s 中转，收益不可比", prefix)
	}
	return fmt.Sprintf("当前经 %s 的中转测量已过期，收益不可比", prefix)
}

func nodeAccessOutcome(chosen *domain.ChainCandidate, candidates []domain.ChainCandidate, directCand *domain.ChainCandidate, directLatency float64, directValid bool, now time.Time, staleAfter time.Duration) nodeAccessOutcomeResult {
	if len(chosen.Hops) > 1 {
		// Current path goes through a transit prefix.
		if directCand == nil || directCand.Health.State == domain.HealthDown {
			return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonDirectUnavailable}
		}
		if !directValid {
			// A failed direct probe is unavailable, not unmeasured; a stale or
			// missing successful sample stays unmeasured so the gain is not
			// comparable while the state does not claim the direct path is down.
			if directCand.Health.FailureCount > 0 || directCand.Health.State == domain.HealthDegraded {
				return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonDirectUnavailable}
			}
			if !directCand.Health.Stale && directCand.Health.CheckedAt != nil {
				return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonDirectUnmeasured}
			}
			return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonDirectUnmeasured, detail: transitPrefixDetail(chosen, "stale")}
		}
		if curLatency, ok := domain.CandidateSampleLatency(chosen.Health, now, staleAfter); ok && directLatency-curLatency > 0 {
			return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonTransitFaster}
		}
		if !domain.CandidateSampleFresh(chosen.Health, now, staleAfter) {
			return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonWithinToleranceOrDwell, detail: transitPrefixDetail(chosen, "stale_current")}
		}
		return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonWithinToleranceOrDwell}
	}
	// Current path is the direct landing.
	if !directValid {
		if directCand != nil && (directCand.Health.Stale || domain.CandidateSampleExpired(directCand.Health, now, staleAfter)) && directCand.Health.CheckedAt != nil {
			return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonDirectUnmeasured, detail: "直连测量已过期，收益不可比"}
		}
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonDirectUnmeasured}
	}
	anyData, anyValid, minTransit := nodeAccessTransitStats(candidates, chosen.PathKey, now, staleAfter)
	switch {
	case !anyData:
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonTransitUnmeasured}
	case !anyValid || minTransit >= directLatency:
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonDirectFaster}
	default:
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonWithinToleranceOrDwell}
	}
}

// nodeAccessTransitStats inspects the transit candidates of one landing to
// explain why the direct path is current: no measurement at all, all transit
// paths failed/slower, or a faster transit path kept out by dwell/tolerance.
func nodeAccessTransitStats(candidates []domain.ChainCandidate, directPathKey string, now time.Time, staleAfter time.Duration) (anyData, anyValid bool, minLatency float64) {
	for _, c := range candidates {
		if c.PathKey == directPathKey || len(c.Hops) <= 1 {
			continue
		}
		h := c.Health
		if h.SampleCount > 0 || h.CheckedAt != nil ||
			h.State == domain.HealthHealthy || h.State == domain.HealthDegraded || h.State == domain.HealthDown {
			anyData = true
		}
		if lat, ok := domain.CandidateSampleLatency(h, now, staleAfter); ok {
			if !anyValid || lat < minLatency {
				minLatency = lat
			}
			anyValid = true
		}
	}
	return anyData, anyValid, minLatency
}

func nodeAccessPathFromCandidate(c domain.ChainCandidate, h domain.ChainCandidateHealth, selected bool) NodeAccessPath {
	hops := append([]domain.NodeKey(nil), c.Hops...)
	prefix := []domain.NodeKey{}
	if len(hops) > 1 {
		prefix = append(prefix, hops[:len(hops)-1]...)
	}
	state := string(h.State)
	if state == "" {
		state = string(domain.HealthUnknown)
	}
	out := NodeAccessPath{
		PathKey:      c.PathKey,
		Hops:         hops,
		Prefix:       prefix,
		Direct:       len(hops) == 1,
		Selected:     selected,
		LatencyMS:    h.LatencyMS,
		State:        state,
		SampleCount:  h.SampleCount,
		SuccessCount: h.SuccessCount,
		FailureCount: h.FailureCount,
		Stale:        h.Stale,
		CheckedAt:    h.CheckedAt,
		Source:       h.Source,
	}
	if h.EWMAms > 0 {
		v := h.EWMAms
		out.EWMAms = &v
	}
	if h.P95ms > 0 {
		v := h.P95ms
		out.P95ms = &v
	}
	return out
}

// nodeAccessStateFromNodeHealth maps the landing node's own (direct) health to
// the view state when no managed path is selected.
func nodeAccessStateFromNodeHealth(h domain.Health) string {
	switch h.State {
	case domain.HealthHealthy, domain.HealthDegraded:
		return NodeAccessStateDirect
	case domain.HealthDown:
		return NodeAccessStateUnavailable
	default:
		return NodeAccessStateUnmeasured
	}
}

func nodeAccessDetail(reason, state string, chosen *domain.ChainCandidate) string {
	prefix := ""
	if chosen != nil && len(chosen.Hops) > 1 {
		parts := make([]string, 0, len(chosen.Hops)-1)
		for _, h := range chosen.Hops[:len(chosen.Hops)-1] {
			parts = append(parts, string(h))
		}
		prefix = strings.Join(parts, " → ")
	}
	switch reason {
	case NodeAccessReasonDisabled:
		return "节点已禁用，不参与自动路径优化"
	case NodeAccessReasonNoSource:
		return "节点缺少有效来源，不参与自动路径探索"
	case NodeAccessReasonDirectWithinLimit:
		return "直连延迟已满足端口条件，无需等待路径探索"
	case NodeAccessReasonQueued:
		return "已进入自动路径探索队列，等待调度名额"
	case NodeAccessReasonBackoff:
		return "上一轮探索未发现更优路径，等待退避结束后重新排队"
	case NodeAccessReasonNotDemanded:
		if state == NodeAccessStateUnavailable {
			return "该节点直连不可用，且尚未被普通端口或指定端口使用"
		}
		return "该节点尚未被普通端口或指定端口使用，保持直连"
	case NodeAccessReasonCapExceeded:
		return "受管自动优化链数量已达上限，该落地暂保持直连"
	case NodeAccessReasonBudgetExhausted:
		return "中转出站预算不足，该落地暂保持直连"
	case NodeAccessReasonNoCandidates:
		return "尚未生成可用的自动优化候选路径"
	case NodeAccessReasonPendingEngine:
		return "引擎构建中，候选出站尚未就绪，暂按直连处理"
	case NodeAccessReasonNoUsablePath:
		return "没有可用的自动优化路径"
	case NodeAccessReasonLandingUnavailable:
		return "落地节点直连不可用且无可用中转路径"
	case NodeAccessReasonDirectUnavailable:
		if prefix != "" {
			return fmt.Sprintf("直连不可用，当前经 %s 中转", prefix)
		}
		return "直连不可用"
	case NodeAccessReasonDirectUnmeasured:
		if prefix != "" {
			return fmt.Sprintf("直连尚未测量，当前经 %s 中转", prefix)
		}
		return "直连路径尚未测量"
	case NodeAccessReasonTransitFaster:
		if prefix != "" {
			return fmt.Sprintf("中转快于直连，当前经 %s 中转", prefix)
		}
		return "中转快于直连"
	case NodeAccessReasonDirectFaster:
		return "直连快于中转，当前使用直连"
	case NodeAccessReasonTransitUnmeasured:
		return "中转路径尚未测量，暂用直连"
	case NodeAccessReasonWithinToleranceOrDwell:
		if prefix != "" {
			return fmt.Sprintf("当前经 %s 的中转仍在驻留或容差内，暂不切换", prefix)
		}
		return "中转仍在容差或驻留期内，暂用直连"
	}
	if state == NodeAccessStateDisabled {
		return "节点已禁用，不参与自动路径优化"
	}
	return "自动路径优化状态未知"
}

func keySet(keys []domain.NodeKey) map[domain.NodeKey]bool {
	out := make(map[domain.NodeKey]bool, len(keys))
	for _, k := range keys {
		out[k] = true
	}
	return out
}

func sameKeySet(a map[domain.NodeKey]bool, keys []domain.NodeKey) bool {
	b := keySet(keys)
	if len(a) != len(b) {
		return false
	}
	for k := range a {
		if !b[k] {
			return false
		}
	}
	return true
}

func keySetHas(keys []domain.NodeKey, key domain.NodeKey) bool {
	for _, k := range keys {
		if k == key {
			return true
		}
	}
	return false
}

func uniqueNodeKeys(keys []domain.NodeKey) []domain.NodeKey {
	if len(keys) == 0 {
		return []domain.NodeKey{}
	}
	seen := make(map[domain.NodeKey]bool, len(keys))
	out := make([]domain.NodeKey, 0, len(keys))
	for _, k := range keys {
		if seen[k] {
			continue
		}
		seen[k] = true
		out = append(out, k)
	}
	return out
}

func nodeKeysToStrings(keys []domain.NodeKey) []string {
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		out = append(out, string(k))
	}
	return out
}
