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

// NodeAccessMaxLandings bounds the number of managed node-access chains
// (one per landing node) the system creates and keeps. Explicit node chains
// share the outbound budget but not this count.
const NodeAccessMaxLandings = 64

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

	reconcileMu sync.Mutex

	maybeMu   sync.Mutex
	lastMaybe time.Time

	// mu guards observed demand times and the last sync result shared with
	// the read-only View.
	mu             sync.Mutex
	observed       map[domain.NodeKey]time.Time
	lastSync       NodeAccessSyncResult
	haveSync       bool
	publishPending bool

	landingLocks struct {
		mu    sync.Mutex
		byKey map[domain.NodeKey]*sync.Mutex
	}
}

func newNodeAccessService(clock Clock, store Store, bus EventBus, catalog *CatalogService, engine EngineRuntime, flights *nodeChainProbeCoordinator, budget *nodeChainBudgetGate) *NodeAccessService {
	return &NodeAccessService{
		clock:       clock,
		store:       store,
		bus:         bus,
		catalog:     catalog,
		engine:      engine,
		nodeFlights: flights,
		budget:      budget,
		observed:    map[domain.NodeKey]time.Time{},
	}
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
//   - pinned: enabled specify entries' enabled accounts with a node target,
//     ignoring node health (only the node must exist and not be disabled), so
//     a landing whose direct probe is down is still explored through transit;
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
		if !e.Enabled || e.Mode != domain.EntryModeSpecify {
			continue
		}
		accounts, err := s.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return set, mapStoreErr(err)
		}
		for _, a := range accounts {
			if !a.Enabled || a.Target == nil || a.Target.Kind != domain.TargetKindNode {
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
func (s *NodeAccessService) Reconcile(ctx context.Context) (NodeAccessSyncResult, error) {
	if s == nil {
		return NodeAccessSyncResult{}, nil
	}
	s.reconcileMu.Lock()
	defer s.reconcileMu.Unlock()
	// Serialize budget accounting and managed-chain mutations with every
	// explicit-reference write (entry/account/chain) under the shared gate, so
	// a reference addition and a Reconcile cannot both fit while their sum
	// exceeds the budget.
	unlockBudget := s.budget.lock()
	defer unlockBudget()

	now := s.clock.Now()
	result := NodeAccessSyncResult{
		Created:    []domain.NodeKey{},
		Removed:    []domain.NodeKey{},
		Capped:     []domain.NodeKey{},
		OverBudget: []domain.NodeKey{},
		Failed:     []domain.NodeKey{},
		At:         now,
	}
	var firstErr error
	noteErr := func(err error) {
		if err != nil && firstErr == nil {
			firstErr = err
		}
	}

	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	configByKey := make(map[domain.NodeKey]domain.NodeConfig, len(configs))
	for _, cfg := range configs {
		configByKey[cfg.Key] = cfg
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	demand, err := s.demandSet(ctx, configByKey, health)
	if err != nil {
		return result, err
	}
	result.Demanded = len(demand.entries)
	for _, d := range demand.entries {
		if d.Pinned {
			result.Pinned++
		}
	}

	chains, err := s.store.ListChains(ctx)
	if err != nil {
		return result, mapStoreErr(err)
	}
	refs, err := referencedChainIDs(ctx, s.store)
	if err != nil {
		return result, err
	}
	baseBudget := 0
	allManaged := make([]domain.Chain, 0)
	for _, c := range chains {
		if c.Managed {
			allManaged = append(allManaged, c)
			continue
		}
		if c.Mode == domain.ChainModeNode && c.Enabled && refs[c.ID] {
			baseBudget += nodeChainOutboundCost(c)
		}
	}
	managedByLanding := map[domain.NodeKey]domain.Chain{}
	for _, c := range allManaged {
		if _, ok := managedByLanding[c.LandingNodeKey]; !ok {
			managedByLanding[c.LandingNodeKey] = c
		}
	}

	s.mu.Lock()
	observed := make(map[domain.NodeKey]time.Time, len(s.observed))
	for k, v := range s.observed {
		observed[k] = v
	}
	prevCapped := keySet(s.lastSync.Capped)
	prevOverBudget := keySet(s.lastSync.OverBudget)
	s.mu.Unlock()

	// Structural cleanup: invalid managed rows, disabled chains, and landings
	// that are missing or disabled are removed unconditionally.
	toDelete := map[int64]domain.Chain{}
	for _, c := range allManaged {
		if c.Mode != domain.ChainModeNode || !c.Enabled {
			toDelete[c.ID] = c
			continue
		}
		cfg, ok := configByKey[c.LandingNodeKey]
		if !ok || cfg.Disabled {
			toDelete[c.ID] = c
			continue
		}
		// TTL cleanup only after this process has observed the landing
		// demanded: a chain that existed before startup keeps its first grace.
		if !demand.contains(c.LandingNodeKey) {
			if seen, ok := observed[c.LandingNodeKey]; ok && now.Sub(seen) > NodeAccessDemandTTL {
				toDelete[c.ID] = c
			}
		}
	}

	budget := NodeChainOutboundBudget - baseBudget
	if budget < 0 {
		budget = 0
	}
	used := 0
	managedCount := 0
	kept := map[int64]bool{}
	createLandings := make([]domain.NodeKey, 0)
	createSet := map[domain.NodeKey]bool{}
	inDemand := map[domain.NodeKey]bool{}
	for _, d := range demand.entries {
		inDemand[d.Key] = true
	}

	// Pass 1: demanded landings. Existing managed chains are kept first; the
	// rest are created in demand order while the cap and budget allow.
	for _, d := range demand.entries {
		key := d.Key
		c, exists := managedByLanding[key]
		_, deleted := toDelete[c.ID]
		exists = exists && !deleted
		if exists {
			cost := nodeChainOutboundCost(c)
			if managedCount < NodeAccessMaxLandings && used+cost <= budget {
				kept[c.ID] = true
				managedCount++
				used += cost
				continue
			}
			toDelete[c.ID] = c
			if managedCount >= NodeAccessMaxLandings {
				result.Capped = append(result.Capped, key)
			} else {
				result.OverBudget = append(result.OverBudget, key)
			}
			continue
		}
		newChain := nodeAccessManagedChain(key)
		cost := nodeChainOutboundCost(newChain)
		if managedCount >= NodeAccessMaxLandings {
			result.Capped = append(result.Capped, key)
			continue
		}
		if used+cost > budget {
			result.OverBudget = append(result.OverBudget, key)
			continue
		}
		managedCount++
		used += cost
		createLandings = append(createLandings, key)
		createSet[key] = true
	}

	// Pass 2: retained managed chains not currently demanded (startup grace or
	// demand that has not expired the TTL yet). They fill the remaining cap and
	// budget, most recently used first; the rest are evicted (LRU).
	retained := make([]domain.Chain, 0)
	for _, c := range allManaged {
		if _, del := toDelete[c.ID]; del || kept[c.ID] || inDemand[c.LandingNodeKey] || createSet[c.LandingNodeKey] {
			continue
		}
		retained = append(retained, c)
	}
	recency := func(c domain.Chain) time.Time {
		if t, ok := observed[c.LandingNodeKey]; ok {
			return t
		}
		if c.CandidatesUpdatedAt != nil {
			return *c.CandidatesUpdatedAt
		}
		return time.Time{}
	}
	sort.Slice(retained, func(i, j int) bool {
		ti, tj := recency(retained[i]), recency(retained[j])
		if !ti.Equal(tj) {
			return ti.After(tj)
		}
		return retained[i].ID < retained[j].ID
	})
	for _, c := range retained {
		cost := nodeChainOutboundCost(c)
		if managedCount < NodeAccessMaxLandings && used+cost <= budget {
			kept[c.ID] = true
			managedCount++
			used += cost
			continue
		}
		toDelete[c.ID] = c
	}
	result.Managed = managedCount

	changed := false

	// Execute deletions first so a re-created landing cannot trip the unique
	// landing index. The per-chain lock serializes with in-flight probes.
	deleteList := make([]domain.Chain, 0, len(toDelete))
	for _, c := range toDelete {
		deleteList = append(deleteList, c)
	}
	sort.Slice(deleteList, func(i, j int) bool { return deleteList[i].ID < deleteList[j].ID })
	removedIDs := make(map[int64]bool, len(deleteList))
	for _, c := range deleteList {
		landing := c.LandingNodeKey
		unlockLanding := s.landingLock(landing)
		unlockChain := lockNodeChain(c.ID)
		fresh, gerr := s.store.GetChain(ctx, c.ID)
		switch {
		case errors.Is(gerr, domain.ErrNotFound):
			changed = true
			removedIDs[c.ID] = true
		case gerr != nil:
			noteErr(mapStoreErr(gerr))
		case !fresh.Managed:
			// The row is no longer a managed chain: never delete an explicit
			// chain from here.
		default:
			if derr := s.store.DeleteChain(ctx, fresh.ID, fresh.Revision); derr != nil {
				if errors.Is(derr, domain.ErrNotFound) {
					removedIDs[c.ID] = true
				} else {
					if !errors.Is(derr, domain.ErrPrecondition) {
						noteErr(mapStoreErr(derr))
					}
				}
			} else {
				changed = true
				removedIDs[c.ID] = true
				result.Removed = append(result.Removed, landing)
				delete(observed, landing)
			}
		}
		unlockChain()
		unlockLanding()
	}

	// Execution is not atomic: a failed delete keeps the old row (and its
	// reserved budget) in place. Recompute the capacity that actually remains
	// from the rows present now, and admit a planned creation only when that
	// real residual still fits the cap and the shared outbound budget. When
	// the fault disappears the next pass can delete and create normally.
	actualManagedCount := 0
	actualManagedCost := 0
	remaining, rerr := s.store.ListChains(ctx)
	if rerr != nil {
		noteErr(mapStoreErr(rerr))
		for _, c := range allManaged {
			if removedIDs[c.ID] || c.Mode != domain.ChainModeNode {
				continue
			}
			actualManagedCount++
			if c.Enabled {
				actualManagedCost += nodeChainOutboundCost(c)
			}
		}
		remaining = chains
	}
	// The fresh rows (or the pre-delete list when the re-read failed) also
	// supply the current name set for internal-key collision avoidance and
	// the count/cost used to admit each planned creation.
	usedNames := make(map[string]bool, len(remaining)+len(createLandings))
	for _, c := range remaining {
		usedNames[c.Name] = true
	}
	if rerr == nil {
		actualManagedCount = 0
		actualManagedCost = 0
		for _, c := range remaining {
			if !c.Managed || c.Mode != domain.ChainModeNode {
				continue
			}
			actualManagedCount++
			if c.Enabled {
				actualManagedCost += nodeChainOutboundCost(c)
			}
		}
	}

	slow := nodeChainSlowRefreshInterval(settings)
	for _, landing := range createLandings {
		cost := nodeChainOutboundCost(nodeAccessManagedChain(landing))
		if actualManagedCount >= NodeAccessMaxLandings || baseBudget+actualManagedCost+cost > NodeChainOutboundBudget {
			// The capacity planned for this creation was not actually released
			// (for example a failed delete left the old managed chain in
			// place). Do not over-admit; the next Reconcile retries.
			result.Failed = append(result.Failed, landing)
			continue
		}
		unlockLanding := s.landingLock(landing)
		name := nodeAccessInternalNameFor(landing, usedNames)
		chain := nodeAccessManagedChainNamed(landing, name)
		_, cerr := s.store.CreateChainWithCandidates(ctx, chain, now, func(c domain.Chain) []domain.ChainCandidate {
			return buildNodeChainCandidates(c, configs, health)
		})
		switch {
		case cerr == nil:
			changed = true
			usedNames[name] = true
			actualManagedCount++
			actualManagedCost += cost
			result.Created = append(result.Created, landing)
		case errors.Is(cerr, domain.ErrConflict):
			// Re-read: maybe a managed chain for this landing appeared.
			reloaded, rerr := s.store.ListChains(ctx)
			if rerr != nil {
				noteErr(mapStoreErr(rerr))
			} else {
				found := false
				for _, c := range reloaded {
					if c.Managed && c.Mode == domain.ChainModeNode && c.LandingNodeKey == landing {
						found = true
						usedNames[c.Name] = true
						// It may be a half-created chain from an interrupted
						// attempt; ensure it has candidates.
						if cchg, ferr := s.ensureManagedCandidates(ctx, c, configs, health, slow, now); ferr != nil {
							result.Failed = append(result.Failed, landing)
							noteErr(ferr)
						} else if cchg {
							changed = true
						}
						actualManagedCount++
						if c.Enabled {
							actualManagedCost += nodeChainOutboundCost(c)
						}
						break
					}
				}
				if !found {
					result.Failed = append(result.Failed, landing)
					s.logNodeAccess(ctx, "warn", "node access managed chain create conflict", map[string]any{
						"landing": string(landing), "error": cerr.Error(),
					})
				}
			}
		default:
			// The atomic create rolled the chain row back together with the
			// failed candidate write; there is nothing to keep or repair in
			// this pass. Do not publish a fake success.
			result.Failed = append(result.Failed, landing)
			noteErr(mapStoreErr(cerr))
		}
		unlockLanding()
	}

	// Repair / refresh candidates of demanded managed chains. This covers a
	// chain created without candidates, a chain that never refreshed, and the
	// slow candidate refresh period. Failures leave the chain intact.
	for _, d := range demand.entries {
		c, ok := managedByLanding[d.Key]
		if !ok {
			continue
		}
		if _, del := toDelete[c.ID]; del {
			continue
		}
		if createSet[d.Key] {
			continue
		}
		if !kept[c.ID] {
			continue
		}
		cchg, ferr := s.ensureManagedCandidates(ctx, c, configs, health, slow, now)
		if ferr != nil {
			result.Failed = append(result.Failed, d.Key)
			s.logNodeAccess(ctx, "warn", "node access candidate refresh failed", map[string]any{
				"landing": string(d.Key), "chain_id": c.ID, "error": ferr.Error(),
			})
			continue
		}
		if cchg {
			changed = true
		}
	}

	// Report Managed from the rows that actually exist after create/delete
	// operations, not from the planned count: a failed create (conflict or
	// candidate write error) must not be counted as a managed chain.
	if rows, rerr := s.store.ListChains(ctx); rerr == nil {
		actual := 0
		for _, c := range rows {
			if c.Managed && c.Mode == domain.ChainModeNode {
				actual++
			}
		}
		result.Managed = actual
	} else {
		noteErr(mapStoreErr(rerr))
	}

	// Update observed demand times for demanded landings and prune expired
	// entries that no longer have a managed chain.
	for _, d := range demand.entries {
		if _, ok := observed[d.Key]; !ok {
			observed[d.Key] = now
			continue
		}
		if now.After(observed[d.Key]) {
			observed[d.Key] = now
		}
	}
	remainingChain := map[domain.NodeKey]bool{}
	for _, c := range allManaged {
		if _, del := toDelete[c.ID]; !del {
			remainingChain[c.LandingNodeKey] = true
		}
	}
	for k, t := range observed {
		if inDemand[k] || remainingChain[k] {
			continue
		}
		if now.Sub(t) > NodeAccessDemandTTL {
			delete(observed, k)
		}
	}

	// Publish catalog changes exactly once. A failed publish is remembered so
	// the next Reconcile retries it even without further changes.
	s.mu.Lock()
	s.observed = observed
	s.mu.Unlock()

	s.mu.Lock()
	pending := s.publishPending
	s.mu.Unlock()
	if (changed || pending) && s.catalog != nil {
		if rerr := s.catalog.Refresh(ctx); rerr != nil {
			s.mu.Lock()
			s.publishPending = true
			s.mu.Unlock()
			noteErr(rerr)
		} else {
			s.mu.Lock()
			s.publishPending = false
			s.mu.Unlock()
			result.Refreshed = true
		}
	}
	result.Created = uniqueNodeKeys(result.Created)
	result.Removed = uniqueNodeKeys(result.Removed)
	result.Capped = uniqueNodeKeys(result.Capped)
	result.OverBudget = uniqueNodeKeys(result.OverBudget)
	result.Failed = uniqueNodeKeys(result.Failed)

	s.mu.Lock()
	s.lastSync = result
	s.haveSync = true
	s.mu.Unlock()

	s.logReconcile(ctx, result, prevCapped, prevOverBudget)
	return result, firstErr
}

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
		"managed":         result.Managed,
		"max_landings":    NodeAccessMaxLandings,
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
	for i := range chains {
		c := chains[i]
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
		out.ReasonCode = NodeAccessReasonNotDemanded
		if out.Demand {
			out.ReasonCode = NodeAccessReasonNoCandidates
			snap := s.lastSyncSnapshot()
			switch {
			case keySetHas(snap.Capped, key):
				out.ReasonCode = NodeAccessReasonCapExceeded
			case keySetHas(snap.OverBudget, key):
				out.ReasonCode = NodeAccessReasonBudgetExhausted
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
			return out, nil
		}
		if len(candidates) == 0 {
			out.State = nodeAccessStateFromNodeHealth(nodeHealth)
			out.ReasonCode = NodeAccessReasonNoCandidates
			out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
			return out, nil
		}
		if nodeHealth.State == domain.HealthDown {
			out.State = NodeAccessStateUnavailable
			out.ReasonCode = NodeAccessReasonLandingUnavailable
			out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
			return out, nil
		}
		out.State = nodeAccessStateFromNodeHealth(nodeHealth)
		out.ReasonCode = NodeAccessReasonNoUsablePath
		out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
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
	case NodeAccessReasonNotDemanded:
		if state == NodeAccessStateUnavailable {
			return "该节点直连不可用，且尚未被普通端口或指定端口使用"
		}
		return "该节点尚未被普通端口或指定端口使用，保持直连"
	case NodeAccessReasonCapExceeded:
		return fmt.Sprintf("受管自动优化链数量已达上限 %d，该落地暂保持直连", NodeAccessMaxLandings)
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
