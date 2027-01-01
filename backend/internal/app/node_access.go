package app

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeAccessMaxLandings bounds dedicated relay outbounds in the live policy.
// Direct access reuses the node outbound. Isolated scans have their own budget.
const NodeAccessMaxLandings = NodeAccessOutboundBudget / (domain.NodeAccessCandidateLimit * (domain.NodeAccessMaxHops - 1))

// Coalesce periodic and event-driven reconciliation requests.
const nodeAccessReconcileInterval = 10 * time.Second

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
	NodeAccessReasonTransitFaster      = "transit_faster"
	NodeAccessReasonDirectFaster       = "direct_faster"
	NodeAccessReasonDirectUnmeasured   = "direct_unmeasured"
	NodeAccessReasonTransitUnmeasured  = "transit_unmeasured"
	NodeAccessReasonPrimaryRetained    = "primary_retained"
	NodeAccessReasonDirectUnavailable  = "direct_unavailable"
	NodeAccessReasonLandingUnavailable = "landing_unavailable"
	NodeAccessReasonNoUsablePath       = "no_usable_path"
	NodeAccessReasonPendingEngine      = "pending_engine"
	NodeAccessReasonNoCandidates       = "no_candidates"
	NodeAccessReasonCapExceeded        = "cap_exceeded"
	NodeAccessReasonDisabled           = "disabled"
	NodeAccessReasonNoSource           = "no_source"
)

// NodeAccessView waiting reasons (must match the openapi
// NodeAccessView.waiting_reason enum). Empty means the landing is not waiting
// for anything: its current path is a settled result.
const (
	NodeAccessWaitCapacity      = "capacity"
	NodeAccessWaitMeasurement   = "measurement"
	NodeAccessWaitPendingEngine = "pending_engine"
	NodeAccessWaitNoSource      = "no_source"
)

// NodeAccessView is the node-detail view of transparent path optimization for
// one landing node. Its JSON tags mirror the openapi NodeAccessView schema.
type NodeAccessView struct {
	NodeKey         domain.NodeKey        `json:"node_key"`
	State           string                `json:"state"`
	ReasonCode      string                `json:"reason_code"`
	Detail          string                `json:"detail"`
	Demand          bool                  `json:"demand"`
	Managed         bool                  `json:"managed"`
	PathsUpdatedAt  *time.Time            `json:"paths_updated_at"`
	Current         *NodeAccessPath       `json:"current"`
	Direct          *NodeAccessPath       `json:"direct"`
	GainMS          *float64              `json:"gain_ms"`
	GainPercent     *float64              `json:"gain_percent"`
	Candidates      []NodeAccessCandidate `json:"candidates"`
	MeasuredAt      *time.Time            `json:"measured_at"`
	Stale           bool                  `json:"stale"`
	WaitingReason   string                `json:"waiting_reason,omitempty"`
	WaitingDetail   string                `json:"waiting_detail,omitempty"`
	TransitBestMS   *int64                `json:"transit_best_ms,omitempty"`
	TransitMeasured int                   `json:"transit_measured"`
}

// NodeAccessPath is one end-to-end path of a landing node: a candidate path,
// either the direct landing or a transit prefix ending at the landing.
type NodeAccessPath struct {
	ScanRank     int              `json:"scan_rank"`
	Tag          string           `json:"tag"`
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

// NodeAccessCandidate is one active path of a managed landing with
// its rolling health snapshot.
type NodeAccessCandidate struct {
	ScanRank int                         `json:"scan_rank"`
	Tag      string                      `json:"tag"`
	Hops     []domain.NodeKey            `json:"hops"`
	Prefix   []domain.NodeKey            `json:"prefix"`
	Active   bool                        `json:"active"`
	Selected bool                        `json:"selected"`
	Health   domain.NodeAccessPathHealth `json:"health"`
}

// NodeAccessSyncResult describes storage changes, not engine capacity.
type NodeAccessSyncResult struct {
	Created   []domain.NodeKey `json:"created"`
	Removed   []domain.NodeKey `json:"removed"`
	Failed    []domain.NodeKey `json:"failed"`
	Eligible  int              `json:"eligible"`
	Managed   int              `json:"managed"`
	Refreshed bool             `json:"refreshed"`
	At        time.Time        `json:"at"`
}

// NodeAccessService reconciles all eligible landings and schedules full scans.
type NodeAccessService struct {
	clock       Clock
	store       Store
	bus         EventBus
	catalog     *CatalogService
	engine      EngineRuntime
	probes      *ProbeService
	scans       *relayScanner
	maxLandings int

	reconcileMu sync.Mutex

	maybeMu   sync.Mutex
	lastMaybe time.Time

	publishPending bool // protected by reconcileMu, also held during scan commits

	wakeMu      sync.Mutex
	wakeRunning bool
	wakePending bool
}

// A smaller deployment can reserve fewer relay slots, never more than the budget.
func (s *NodeAccessService) landingCap() int {
	if s == nil || s.maxLandings <= 0 {
		return NodeAccessMaxLandings
	}
	return min(s.maxLandings, NodeAccessMaxLandings)
}

// MaybeReconcile runs Reconcile at most once per nodeAccessReconcileInterval.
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
// work bounded. It never blocks the caller or takes the reconcile lock.
func (s *NodeAccessService) Wake() {
	if s == nil {
		return
	}
	s.wakeMu.Lock()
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

// NodeAccessMeasureResult is the outcome of an explicit "measure now"
// request, including whether it created or probed the landing.
type NodeAccessMeasureResult struct {
	NodeKey       domain.NodeKey `json:"node_key"`
	Created       bool           `json:"created"`
	Managed       bool           `json:"managed"`
	Probed        bool           `json:"probed"`
	WaitingReason string         `json:"waiting_reason,omitempty"`
	View          NodeAccessView `json:"view"`
}

// MeasureNow verifies the published paths. It does not allocate relay slots
// or change the full-scan order.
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
	// A manual request must not wait behind MaybeReconcile's interval throttle.
	s.maybeMu.Lock()
	s.lastMaybe = time.Time{}
	s.maybeMu.Unlock()
	sync, rerr := s.Reconcile(ctx)
	if rerr != nil {
		return out, rerr
	}
	out.Created = slices.Contains(sync.Created, key)
	sampled := false
	if nodeAccessEligible(cfg) {
		_, outcome, perr := s.probes.ProbeNodeAccessLanding(ctx, key)
		if perr != nil {
			s.logNodeAccess(ctx, "warn", "node access manual probe failed", map[string]any{
				"landing_node_key": string(key), "error": perr.Error(),
			})
		} else {
			sampled = outcome.Sampled
			out.Probed = sampled && !outcome.Reused
		}
	}
	view, verr := s.View(ctx, key)
	if verr != nil {
		return out, verr
	}
	out.View = view
	out.Managed = view.Managed
	out.WaitingReason = view.WaitingReason
	if !sampled && out.WaitingReason == "" {
		// A nil probe error only means the round finished; it does not prove a
		// sample was written. Never present that as a successful measurement.
		out.WaitingReason = NodeAccessWaitMeasurement
	}
	return out, nil
}

// demand is informational. It does not start work or allocate relay slots.
func (s *NodeAccessService) demand(ctx context.Context, key domain.NodeKey, entries []domain.Entry) (bool, error) {
	if src, ok := s.engine.(LandingDemandSource); ok {
		for _, d := range src.LandingDemand() {
			if d.Key == key {
				return true, nil
			}
		}
	}
	for _, e := range entries {
		if !e.Enabled {
			continue
		}
		accounts, err := s.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return false, mapStoreErr(err)
		}
		for _, a := range accounts {
			if a.Enabled && a.Target != nil && a.Target.NodeKey == key {
				return true, nil
			}
		}
	}
	return false, nil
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

// View computes the complete node-access view of one landing node. It is
// read-only: it never creates or mutates landings or selection state.
//
// The current path comes from the runtime's live selection when the engine
// implements NodeAccessRuntimeSource and has evaluated this landing; otherwise
// it falls back to the same pure selection function
// (domain.SelectNodeAccessCandidate) without mutating runtime state, so the
// view never re-derives a different answer than routing.
func (s *NodeAccessService) View(ctx context.Context, key domain.NodeKey) (NodeAccessView, error) {
	cfg, err := s.store.GetNodeConfig(ctx, key)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	settings := domain.DefaultSettings()
	if got, settingsErr := s.store.GetSettings(ctx); settingsErr == nil {
		settings = got
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	demand, err := s.demand(ctx, key, entries)
	if err != nil {
		return NodeAccessView{}, err
	}
	var landingRow *domain.NodeAccessLanding
	lr, lerr := s.store.GetNodeAccessLanding(ctx, key)
	if lerr != nil {
		if !errors.Is(lerr, domain.ErrNotFound) {
			return NodeAccessView{}, mapStoreErr(lerr)
		}
	} else {
		landingRow = &lr
	}
	now := s.clock.Now()
	out := NodeAccessView{
		NodeKey:    key,
		Demand:     demand,
		Candidates: []NodeAccessCandidate{},
	}
	if landingRow != nil {
		out.Managed = true
		out.PathsUpdatedAt = landingRow.PathsUpdatedAt
	}
	nodeHealth := health[key]
	if cfg.Disabled {
		out.State = NodeAccessStateDisabled
		out.ReasonCode = NodeAccessReasonDisabled
		out.Detail = "节点已禁用，不参与自动路径优化"
		out.Demand = false
		return out, nil
	}
	if landingRow == nil {
		out.State = nodeAccessStateFromNodeHealth(nodeHealth)
		out.ReasonCode = NodeAccessReasonNoCandidates
		out.WaitingReason = NodeAccessWaitMeasurement
		if !nodeAccessEligible(cfg) {
			out.ReasonCode = NodeAccessReasonNoSource
			out.WaitingReason = NodeAccessWaitNoSource
		}
		out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
		return out, nil
	}

	candidates, err := s.store.ListNodeAccessPaths(ctx, key)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	routes := nodeRoutesFromConfigs(configs)
	var tier domain.NodeTier
	if q, ok, err := s.store.GetNodeQualityState(ctx, key); err == nil && ok && q.Tier.Valid() {
		tier = q.Tier
	}
	staleAfter := domain.NodeAccessSampleTTLForScanInterval(time.Duration(settings.RelayScanIntervalS) * time.Second)
	// Keep the current path's validity separate from dormant backup samples.
	var directCand *domain.NodeAccessPath
	var anyTransitData bool
	for i := range candidates {
		c := &candidates[i]
		c.Health = markNodeCandidateStale(c.Health, now, staleAfter)
		if len(c.Hops) == 1 && c.Hops[0] == key {
			directCand = c
			continue
		}
		anyTransitData = anyTransitData || nodeAccessSampleHasData(c.Health)
		if latency, ok := domain.CandidateSampleLatency(c.Health, now, staleAfter); ok {
			ms := int64(latency)
			if out.TransitBestMS == nil || ms < *out.TransitBestMS {
				out.TransitBestMS = &ms
			}
			out.TransitMeasured++
		}
	}
	if directCand != nil {
		p := nodeAccessPathFromCandidate(*directCand, directCand.Health, false)
		out.Direct = &p
	}
	out.Stale = nodeAccessCandidatesStale(candidates, now, staleAfter)
	limitMS := nodeAccessKeepaliveLimit(key, tier, routes, entries)
	capped := s.catalog != nil && s.catalog.relayCapped(key)

	var rv NodeAccessRuntimeView
	haveRV := false
	if s.engine != nil {
		if src, ok := s.engine.(NodeAccessRuntimeSource); ok {
			rv = src.NodeAccessRuntimeView(key)
			haveRV = true
		}
	}
	isReady := func(tag string) bool {
		if capped && tag != directPath(key).Tag {
			return false
		}
		if !haveRV {
			return true
		}
		return rv.CandidateReady[tag]
	}

	var chosen *domain.NodeAccessPath
	if haveRV && rv.Evaluated {
		// The runtime computed the next connection's selection with the same
		// read-only function routing uses (current engine generation, sample
		// clock, scan order, failover state and tier TTL). Trust that single
		// prediction instead of re-deriving a second answer from the view.
		if rv.CurrentTag != "" {
			if c, ok := findUsableNodeAccessPath(candidates, rv.CurrentTag); ok && c.Active && isReady(c.Tag) {
				cc := c
				chosen = &cc
			}
		}
	} else {
		ready := make([]domain.NodeAccessPath, 0, len(candidates))
		for _, c := range candidates {
			if c.Active && isReady(c.Tag) {
				ready = append(ready, c)
			}
		}
		current := domain.NodeAccessSelection{Tag: rv.CurrentTag}
		if c, ok := domain.SelectNodeAccessCandidate(ready, nil, routes, health, key, current, now, limitMS, staleAfter); ok {
			chosen = &c
		}
	}

	// pendingEngine: a path exists ignoring outbound tags, but its tags are not
	// in the active engine generation (or the engine is still building).
	pendingEngine := false
	if haveRV && chosen == nil && len(candidates) > 0 {
		if c, ok := domain.SelectNodeAccessCandidate(candidates, nil, routes, health, key, domain.NodeAccessSelection{}, now, limitMS, staleAfter); ok {
			if !isReady(c.Tag) {
				pendingEngine = true
			}
		} else if rv.Pending && len(rv.CandidateReady) == 0 {
			pendingEngine = true
		}
	}

	out.Candidates = make([]NodeAccessCandidate, 0, len(candidates))
	for _, c := range candidates {
		selected := chosen != nil && c.Tag == chosen.Tag
		prefix := []domain.NodeKey{}
		if len(c.Hops) > 1 {
			prefix = append(prefix, c.Hops[:len(c.Hops)-1]...)
		}
		out.Candidates = append(out.Candidates, NodeAccessCandidate{
			ScanRank: c.ScanRank,
			Tag:      c.Tag,
			Hops:     append([]domain.NodeKey(nil), c.Hops...),
			Prefix:   prefix,
			Active:   c.Active,
			Selected: selected,
			Health:   c.Health,
		})
	}

	if capped {
		out.State = NodeAccessStateUnavailable
		if chosen != nil {
			out.State = NodeAccessStateDirect
			current := nodeAccessPathFromCandidate(*chosen, chosen.Health, true)
			out.Current, out.MeasuredAt = &current, chosen.Health.CheckedAt
		}
		out.ReasonCode = NodeAccessReasonCapExceeded
		out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
		out.WaitingReason, out.WaitingDetail = NodeAccessWaitCapacity, out.Detail
		return out, nil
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
	// path entries for display only.
	var directLatency float64
	var directValid bool
	if directCand != nil {
		directLatency, directValid = domain.CandidateSampleLatency(directCand.Health, now, staleAfter)
	}
	currentLatency, currentValid := domain.CandidateSampleLatency(chosen.Health, now, staleAfter)
	if directCand != nil && chosen.Tag != directCand.Tag && directValid && currentValid {
		gain := directLatency - currentLatency
		out.GainMS = &gain
		if directLatency > 0 {
			pct := gain / directLatency * 100
			out.GainPercent = &pct
		}
	}

	outcome := nodeAccessOutcome(chosen, directCand, directLatency, directValid, anyTransitData, out.TransitBestMS, now, staleAfter)
	out.State = outcome.state
	out.ReasonCode = outcome.reason
	if outcome.detail != "" {
		out.Detail = outcome.detail
	} else {
		out.Detail = nodeAccessDetail(outcome.reason, outcome.state, chosen)
	}
	out.WaitingReason, out.WaitingDetail = nodeAccessWaitForOutcome(outcome.reason, chosen, anyTransitData, out.TransitBestMS != nil, now, staleAfter)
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

func transitPrefixDetail(chosen *domain.NodeAccessPath, format string) string {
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

func nodeAccessOutcome(chosen, directCand *domain.NodeAccessPath, directLatency float64, directValid, anyTransitData bool, bestTransit *int64, now time.Time, staleAfter time.Duration) nodeAccessOutcomeResult {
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
			return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonPrimaryRetained, detail: transitPrefixDetail(chosen, "stale_current")}
		}
		return nodeAccessOutcomeResult{state: NodeAccessStateOptimized, reason: NodeAccessReasonPrimaryRetained}
	}
	// Current path is the direct landing.
	if !directValid {
		if directCand != nil && (directCand.Health.Stale || domain.CandidateSampleExpired(directCand.Health, now, staleAfter)) && directCand.Health.CheckedAt != nil {
			return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonDirectUnmeasured, detail: "直连测量已过期，收益不可比"}
		}
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonDirectUnmeasured}
	}
	switch {
	case !anyTransitData:
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonTransitUnmeasured}
	case bestTransit == nil || float64(*bestTransit) >= directLatency:
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonDirectFaster}
	default:
		return nodeAccessOutcomeResult{state: NodeAccessStateDirect, reason: NodeAccessReasonPrimaryRetained}
	}
}

func nodeAccessPathFromCandidate(c domain.NodeAccessPath, h domain.NodeAccessPathHealth, selected bool) NodeAccessPath {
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
		ScanRank:     c.ScanRank,
		Tag:          domain.PathTerminalTag(c.Hops),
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

func nodeAccessDetail(reason, state string, chosen *domain.NodeAccessPath) string {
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
		return "节点缺少有效来源或配置无效，不参与路径比选"
	case NodeAccessReasonCapExceeded:
		return "正式引擎中继名额已满，已保留比选结果，当前仅允许直连"
	case NodeAccessReasonNoCandidates:
		return "尚未生成可用的自动优化候选路径"
	case NodeAccessReasonPendingEngine:
		return "引擎构建中，候选出站尚未就绪"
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
	case NodeAccessReasonPrimaryRetained:
		if prefix != "" {
			return fmt.Sprintf("当前经 %s 中转，保活测量不改变主备顺序", prefix)
		}
		return "当前保持直连，保活测量不改变主备顺序"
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

func nodeAccessSampleHasData(h domain.NodeAccessPathHealth) bool {
	return h.SampleCount > 0 || h.CheckedAt != nil || (h.State != "" && h.State != domain.HealthUnknown)
}

// nodeAccessCandidateStale reports whether a candidate carries an aged or
// already-flagged sample. A fresh failed sample is not stale: it is a current
// result (unavailable health), not an invalidated one.
func nodeAccessCandidateStale(h domain.NodeAccessPathHealth, now time.Time, staleAfter time.Duration) bool {
	if h.CheckedAt == nil {
		return false
	}
	if h.Stale {
		return true
	}
	return staleAfter > 0 && now.Sub(*h.CheckedAt) > staleAfter
}

func nodeAccessCandidatesStale(candidates []domain.NodeAccessPath, now time.Time, staleAfter time.Duration) bool {
	for _, c := range candidates {
		if nodeAccessCandidateStale(c.Health, now, staleAfter) {
			return true
		}
	}
	return false
}

// nodeAccessWaitForOutcome derives the waiting reason shown in the detail
// panel from the path-selection outcome. An empty reason means the current
// result is settled (direct better, or a fresh transit path already current).
func nodeAccessWaitForOutcome(reason string, chosen *domain.NodeAccessPath, anyTransitData, anyTransitValid bool, now time.Time, staleAfter time.Duration) (string, string) {
	switch reason {
	case NodeAccessReasonPendingEngine:
		return NodeAccessWaitPendingEngine, "引擎尚未加载该路径的出站标签，等待引擎就绪后重新评估"
	case NodeAccessReasonNoCandidates:
		return NodeAccessWaitMeasurement, "等待候选路径生成后开始测量"
	case NodeAccessReasonNoUsablePath, NodeAccessReasonLandingUnavailable:
		return NodeAccessWaitMeasurement, "暂无可用路径样本，等待下一轮路径探测"
	case NodeAccessReasonTransitUnmeasured:
		return NodeAccessWaitMeasurement, "等待中转候选完成实测"
	case NodeAccessReasonDirectUnmeasured:
		if chosen != nil && len(chosen.Hops) == 1 {
			return NodeAccessWaitMeasurement, "等待直连基准样本刷新"
		}
		return "", ""
	case NodeAccessReasonDirectFaster:
		if anyTransitData && !anyTransitValid {
			return NodeAccessWaitMeasurement, "中转样本已过期，等待下一轮探测刷新"
		}
		return "", ""
	case NodeAccessReasonPrimaryRetained:
		if chosen != nil && len(chosen.Hops) > 1 {
			if !domain.CandidateSampleFresh(chosen.Health, now, staleAfter) {
				return NodeAccessWaitMeasurement, "当前中转样本已过期，等待下一轮探测刷新"
			}
			return "", ""
		}
		return "", ""
	default:
		return "", ""
	}
}
