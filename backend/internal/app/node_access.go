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
// Each landing keeps one path with at most (domain.NodeAccessMaxHops - 1) relay hops.
const NodeAccessMaxLandings = NodeAccessOutboundBudget / (domain.NodeAccessMaxHops - 1)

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

// NodeAccessPath is an end-to-end path of a landing node for API views.
type NodeAccessPath struct {
	Tag       string           `json:"tag"`
	Hops      []domain.NodeKey `json:"hops"`
	Prefix    []domain.NodeKey `json:"prefix"`
	Direct    bool             `json:"direct"`
	Selected  bool             `json:"selected"`
	LatencyMS *int64           `json:"latency_ms"`
	CheckedAt *time.Time       `json:"checked_at"`
}

// NodeAccessCandidate is the active path of a managed landing (at most one).
type NodeAccessCandidate struct {
	Tag       string           `json:"tag"`
	Hops      []domain.NodeKey `json:"hops"`
	Prefix    []domain.NodeKey `json:"prefix"`
	Active    bool             `json:"active"`
	Selected  bool             `json:"selected"`
	LatencyMS *int64           `json:"latency_ms"`
	CheckedAt *time.Time       `json:"checked_at"`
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
	pathFails   pathFailCounter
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

// View computes the node-access view of one landing node. It is read-only:
// it never creates or mutates landings or selection state.
func (s *NodeAccessService) View(ctx context.Context, key domain.NodeKey) (NodeAccessView, error) {
	cfg, err := s.store.GetNodeConfig(ctx, key)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
	}
	health, err := s.store.GetHealthIndex(ctx)
	if err != nil {
		return NodeAccessView{}, mapStoreErr(err)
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
		out.State = nodeAccessStateFromNodeHealth(nodeHealth, now)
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
	if haveRV && rv.Evaluated && rv.CurrentTag != "" {
		if c, ok := findUsableNodeAccessPath(candidates, rv.CurrentTag); ok && c.Active && isReady(c.Tag) {
			cc := c
			chosen = &cc
		} else if capped && rv.CurrentTag == directPath(key).Tag {
			d := directPath(key)
			d.LatencyMS = nodeHealth.LatencyMS
			d.CheckedAt = nodeHealth.CheckedAt
			chosen = &d
		}
	} else {
		ready := make([]domain.NodeAccessPath, 0, len(candidates))
		for _, c := range candidates {
			if c.Active && isReady(c.Tag) {
				ready = append(ready, c)
			}
		}
		current := domain.NodeAccessSelection{Tag: rv.CurrentTag}
		if c, ok := domain.SelectNodeAccessCandidate(ready, routes, health, key, current, now, limitMS); ok {
			chosen = &c
		}
	}

	pendingEngine := false
	if haveRV && chosen == nil && len(candidates) > 0 {
		if c, ok := domain.SelectNodeAccessCandidate(candidates, routes, health, key, domain.NodeAccessSelection{}, now, limitMS); ok {
			if !isReady(c.Tag) {
				pendingEngine = true
			}
		} else if rv.Pending && len(rv.CandidateReady) == 0 {
			pendingEngine = true
		}
	}

	out.Candidates = make([]NodeAccessCandidate, 0, len(candidates))
	for _, c := range candidates {
		prefix := []domain.NodeKey{}
		if len(c.Hops) > 1 {
			prefix = append(prefix, c.Hops[:len(c.Hops)-1]...)
		}
		out.Candidates = append(out.Candidates, NodeAccessCandidate{
			Tag:       c.Tag,
			Hops:      append([]domain.NodeKey(nil), c.Hops...),
			Prefix:    prefix,
			Active:    c.Active,
			Selected:  chosen != nil && c.Tag == chosen.Tag,
			LatencyMS: c.LatencyMS,
			CheckedAt: c.CheckedAt,
		})
	}

	if chosen == nil {
		switch {
		case pendingEngine:
			out.State = nodeAccessStateFromNodeHealth(nodeHealth, now)
			out.ReasonCode = NodeAccessReasonPendingEngine
			out.WaitingReason = NodeAccessWaitPendingEngine
			out.WaitingDetail = "引擎尚未加载该路径的出站标签，等待引擎就绪后重新评估"
		case len(candidates) == 0:
			out.State = nodeAccessStateFromNodeHealth(nodeHealth, now)
			out.ReasonCode = NodeAccessReasonNoCandidates
			out.WaitingReason = NodeAccessWaitMeasurement
			out.WaitingDetail = "等待当前路径生成后开始测量"
		case !nodeHealth.UsableAt(now):
			out.State = NodeAccessStateUnavailable
			out.ReasonCode = NodeAccessReasonLandingUnavailable
			out.WaitingReason = NodeAccessWaitMeasurement
			out.WaitingDetail = "落地节点处于异常禁用窗口，等待恢复探测"
		default:
			out.State = nodeAccessStateFromNodeHealth(nodeHealth, now)
			out.ReasonCode = NodeAccessReasonNoUsablePath
			out.WaitingReason = NodeAccessWaitMeasurement
			out.WaitingDetail = "当前路径经过不可用节点，等待重选中继或恢复"
		}
		out.Detail = nodeAccessDetail(out.ReasonCode, out.State, nil)
		return out, nil
	}

	currentPath := nodeAccessPathFromDomain(*chosen, true)
	out.Current = &currentPath
	out.MeasuredAt = chosen.CheckedAt
	if len(chosen.Hops) == 1 {
		d := currentPath
		out.Direct = &d
		out.State = NodeAccessStateDirect
		if chosen.LatencyMS != nil {
			out.ReasonCode = NodeAccessReasonDirectFaster
		} else {
			out.ReasonCode = NodeAccessReasonDirectUnmeasured
		}
	} else {
		out.State = NodeAccessStateOptimized
		out.ReasonCode = NodeAccessReasonPrimaryRetained
		if chosen.LatencyMS != nil {
			ms := *chosen.LatencyMS
			out.TransitBestMS = &ms
			out.TransitMeasured = 1
		}
	}
	if capped {
		out.WaitingReason = NodeAccessWaitCapacity
		out.WaitingDetail = "正式引擎中继名额已满，当前仅发布直连"
	}
	out.Detail = nodeAccessDetail(out.ReasonCode, out.State, chosen)
	return out, nil
}

func nodeAccessPathFromDomain(c domain.NodeAccessPath, selected bool) NodeAccessPath {
	hops := append([]domain.NodeKey(nil), c.Hops...)
	prefix := []domain.NodeKey{}
	if len(hops) > 1 {
		prefix = append(prefix, hops[:len(hops)-1]...)
	}
	return NodeAccessPath{
		Tag:       domain.PathTerminalTag(c.Hops),
		Hops:      hops,
		Prefix:    prefix,
		Direct:    len(hops) == 1,
		Selected:  selected,
		LatencyMS: c.LatencyMS,
		CheckedAt: c.CheckedAt,
	}
}

func nodeAccessStateFromNodeHealth(h domain.Health, now time.Time) string {
	switch h.StateAt(now) {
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
		return "正式引擎中继名额已满，当前仅发布直连"
	case NodeAccessReasonNoCandidates:
		return "尚未生成当前路径"
	case NodeAccessReasonPendingEngine:
		return "引擎构建中，候选出站尚未就绪"
	case NodeAccessReasonNoUsablePath:
		return "没有可用的自动优化路径"
	case NodeAccessReasonLandingUnavailable:
		return "落地节点不可用（处于异常禁用窗口或已禁用）"
	case NodeAccessReasonDirectUnavailable:
		if prefix != "" {
			return fmt.Sprintf("直连不可用，当前经 %s 中转", prefix)
		}
		return "直连不可用"
	case NodeAccessReasonDirectUnmeasured:
		return "直连路径尚未测量"
	case NodeAccessReasonTransitFaster:
		if prefix != "" {
			return fmt.Sprintf("当前经 %s 中转", prefix)
		}
		return "当前经中转访问"
	case NodeAccessReasonDirectFaster:
		return "当前使用直连"
	case NodeAccessReasonTransitUnmeasured:
		return "当前中转路径尚未测量"
	case NodeAccessReasonPrimaryRetained:
		if prefix != "" {
			return fmt.Sprintf("当前保持经 %s 中转的路径", prefix)
		}
		return "当前保持直连"
	}
	if state == NodeAccessStateDisabled {
		return "节点已禁用，不参与自动路径优化"
	}
	return "自动路径优化状态未知"
}
