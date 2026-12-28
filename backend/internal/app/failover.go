package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// This file is the use-case layer of custom-port pools and account failover.
// The pure admission/retention/replacement rules live in domain/pool.go. This
// service gathers one immutable observation snapshot, evaluates accounts in
// stable id order with batch occupancy simulated, commits switches in one
// short store transaction, and publishes the resulting policy and dial gates.

const (
	// failoverEntryLockWait bounds how long a connection decision may wait for
	// another allocation pass of the same entry before giving up and returning
	// the current target-unavailable error.
	failoverEntryLockWait = 1500 * time.Millisecond
	// failoverRetestCooldown prevents the scheduler from repeatedly probing the
	// same node when a result is still absent or failing.
	failoverRetestCooldown = 15 * time.Second
	// failoverRetestConcurrency bounds background probes started by one pass.
	failoverRetestConcurrency = 3
	// failoverRetestRefreshMargin refreshes a fresh service result once it has
	// consumed 80% of its TTL, so a required service does not lapse between
	// ticks.
	failoverRetestRefreshMargin = 0.2
)

// failoverStore is the optional persistence capability for atomic account
// rebinding and its history. adapters/store implements it; app.Store stays
// unchanged so existing fakes keep compiling.
type failoverStore interface {
	ApplyAccountFailoverSwitches(ctx context.Context, batch domain.FailoverBatch) (domain.FailoverBatchResult, error)
	LatestAccountFailoverSwitches(ctx context.Context, entryID int64) (map[int64]domain.AccountFailoverSwitch, error)
	ListAccountFailoverSwitches(ctx context.Context, accountID int64, limit int) ([]domain.AccountFailoverSwitch, error)
}

// reachabilityLister reads every persisted reachability row for building the
// service index and the candidate view.
type reachabilityLister interface {
	ListNodeReachability(ctx context.Context) ([]domain.NodeReachability, error)
}

// poolSnapshot is the immutable observation set one allocation pass evaluates.
type poolSnapshot struct {
	entry        domain.Entry
	accounts     []domain.Account
	configs      []domain.NodeConfig
	view         candidateView
	observations []domain.LandingObservation
	byKey        map[domain.NodeKey]domain.LandingObservation
	occupancy    map[string]int
}

// FailoverService evaluates and commits automatic account rebinding for custom
// specify ports, previews the same rules for the candidate/account views, and
// schedules the service/latency retests that keep the evidence fresh.
type FailoverService struct {
	clock        Clock
	store        Store
	bus          EventBus
	catalog      *CatalogService
	engine       EngineRuntime
	entries      *EntryService
	accounts     *AccountService
	reachability *ReachabilityService
	nodeAccess   *NodeAccessService
	probeNode    func(ctx context.Context, key domain.NodeKey) (domain.Health, error)

	mu     sync.Mutex
	locks  map[int64]chan struct{}
	gateMu sync.Mutex
	gates  map[domain.AccountGateKey]domain.AccountGate
	// serviceMu serializes RefreshServices read+SetServices as one ordered
	// publication: an older reachability read can never be published after a
	// newer one. Network probes stay outside this lock.
	serviceMu sync.Mutex
	retestMu  sync.Mutex
	retestAt  map[string]time.Time
	recMu     sync.Mutex
	retryMu   sync.Mutex

	pendingPublish atomic.Bool
}

func newFailoverService(clock Clock, store Store, bus EventBus, catalog *CatalogService, engine EngineRuntime) *FailoverService {
	return &FailoverService{
		clock:    clock,
		store:    store,
		bus:      bus,
		catalog:  catalog,
		engine:   engine,
		locks:    map[int64]chan struct{}{},
		gates:    map[domain.AccountGateKey]domain.AccountGate{},
		retestAt: map[string]time.Time{},
	}
}

// SetEntries / SetAccounts / SetReachability / SetNodeAccess / SetNodeProber
// complete wiring after all services exist (App.New).
func (s *FailoverService) SetEntries(v *EntryService)             { s.entries = v }
func (s *FailoverService) SetAccounts(v *AccountService)          { s.accounts = v }
func (s *FailoverService) SetReachability(v *ReachabilityService) { s.reachability = v }
func (s *FailoverService) SetNodeAccess(v *NodeAccessService)     { s.nodeAccess = v }
func (s *FailoverService) SetNodeProber(fn func(ctx context.Context, key domain.NodeKey) (domain.Health, error)) {
	s.probeNode = fn
}

func (s *FailoverService) entryLock(id int64) chan struct{} {
	s.mu.Lock()
	defer s.mu.Unlock()
	ch, ok := s.locks[id]
	if !ok {
		ch = make(chan struct{}, 1)
		s.locks[id] = ch
	}
	return ch
}

// lockEntry acquires the per-entry allocation lock. tryOnly skips an entry
// another pass is already handling.
func (s *FailoverService) lockEntry(ctx context.Context, id int64, wait time.Duration, tryOnly bool) (func(), bool) {
	ch := s.entryLock(id)
	if tryOnly {
		select {
		case ch <- struct{}{}:
			return func() { <-ch }, true
		default:
			return nil, false
		}
	}
	if wait > 0 {
		timer := time.NewTimer(wait)
		defer timer.Stop()
		select {
		case ch <- struct{}{}:
			return func() { <-ch }, true
		case <-timer.C:
			return nil, false
		case <-ctx.Done():
			return nil, false
		}
	}
	select {
	case ch <- struct{}{}:
		return func() { <-ch }, true
	case <-ctx.Done():
		return nil, false
	}
}

func (s *FailoverService) catalogQualityRead() domain.QualityRead {
	if s.catalog == nil {
		return domain.QualityRead{}
	}
	return s.catalog.QualityRead()
}

func (s *FailoverService) failoverStore() (failoverStore, bool) {
	fs, ok := s.store.(failoverStore)
	return fs, ok
}

// buildServiceIndex converts persisted reachability rows into the published
// service index. Only a fresh row whose recorded exit still matches the node's
// current exit is fresh; everything else keeps its status for display but is
// not evidence. A store read error yields an empty index (missing evidence),
// never a stale pass.
func buildServiceIndex(ctx context.Context, store Store, routes []domain.NodeRoute, now time.Time) domain.ServiceIndex {
	out := domain.ServiceIndex{}
	if store == nil {
		return out
	}
	var recs []domain.NodeReachability
	if lister, ok := store.(reachabilityLister); ok {
		list, err := lister.ListNodeReachability(ctx)
		if err != nil {
			return out
		}
		recs = list
	} else if rs, ok := store.(reachabilityStore); ok {
		for _, route := range routes {
			if rec, found, err := rs.GetNodeReachability(ctx, route.Key); err == nil && found {
				recs = append(recs, rec)
			}
		}
	} else {
		return out
	}
	byKey := make(map[domain.NodeKey]domain.NodeReachability, len(recs))
	for _, rec := range recs {
		byKey[rec.NodeKey] = rec
	}
	for _, route := range routes {
		rec, ok := byKey[route.Key]
		if !ok {
			continue
		}
		statuses := make(map[string]domain.ReachabilityStatus, len(rec.Items))
		for _, item := range rec.Items {
			statuses[strings.ToLower(strings.TrimSpace(item.Target))] = item.Status
		}
		entry := domain.ServiceIndexEntry{
			CheckedAt:   rec.CheckedAt,
			ExitIP:      rec.ExitIP,
			ExitCountry: rec.ExitCountry,
			Statuses:    statuses,
		}
		entry.Fresh, entry.StaleReason = entry.EvidenceAt(route, now, reachabilityResultTTL)
		out[route.Key] = entry
	}
	return out
}

// buildPoolSnapshot turns the current configs, runtime/route view, quality
// table and account list into one immutable observation set plus occupancy.
func (s *FailoverService) buildPoolSnapshot(ctx context.Context, entry domain.Entry, accounts []domain.Account, configs []domain.NodeConfig, view candidateView) poolSnapshot {
	snap := poolSnapshot{
		entry:     entry,
		accounts:  accounts,
		configs:   configs,
		view:      view,
		byKey:     make(map[domain.NodeKey]domain.LandingObservation, len(configs)),
		occupancy: map[string]int{},
	}
	sort.Slice(configs, func(i, j int) bool { return configs[i].Key < configs[j].Key })

	routeByKey := make(map[domain.NodeKey]domain.NodeRoute, len(view.routes))
	for _, route := range view.routes {
		routeByKey[route.Key] = route
	}
	now := s.clock.Now()
	nameByKey := make(map[domain.NodeKey]string, len(configs))
	for _, cfg := range configs {
		nameByKey[cfg.Key] = cfg.Name
	}
	qualityScores, qualityReadOK := s.readQualityScores(ctx)
	for _, cfg := range configs {
		route, ok := routeByKey[cfg.Key]
		if !ok {
			routes := nodeRoutesFromConfigs([]domain.NodeConfig{cfg})
			if len(routes) == 1 {
				route = routes[0]
			}
		}
		route.Disabled = route.Disabled || cfg.Disabled
		if len(route.SourceIDs) == 0 && len(cfg.SourceIDs) > 0 {
			route.SourceIDs = cfg.SourceIDs
		}
		obs := domain.LandingObservation{
			Key:      cfg.Key,
			Name:     nameByKey[cfg.Key],
			Route:    route,
			Health:   view.health[cfg.Key],
			Observed: true,
			Path:     view.effective[cfg.Key],
		}
		if obs.Health.State == "" {
			obs.Health.State = domain.HealthUnknown
		}
		if qs, ok := qualityScores[cfg.Key]; ok && qualityReadOK {
			if qs.Tier.Valid() {
				obs.Tier = qs.Tier
				obs.QualityKnown = view.qualityState == domain.QualityStateOK
			}
			score := qs.QualityScore
			obs.QualityScore = &score
		} else if tier := view.quality.Tier(cfg.Key); tier.Valid() {
			// The runtime effective view is the same current quality evidence
			// ordinary ports admit from. Use it when the persisted score table
			// has no row for this landing, so specify previews cannot reject a
			// tier that the shared admission view already trusts.
			obs.Tier = tier
			obs.QualityKnown = view.qualityState == domain.QualityStateOK
		}
		idx, hasIdx := view.services[cfg.Key]
		obs.Services = make(map[string]domain.ServiceObservation, len(domain.BuiltinServiceKeys))
		for _, name := range domain.BuiltinServiceKeys {
			so := domain.ServiceObservation{}
			if hasIdx {
				if status, found := idx.Statuses[name]; found {
					so.Known = true
					so.Status = status
					// Revalidate the published evidence against the current
					// clock and the actual route. A cached Fresh flag may have
					// aged out or its exit may have moved since publication.
					so.Fresh, _ = idx.EvidenceAt(route, now, reachabilityResultTTL)
					if !idx.CheckedAt.IsZero() {
						at := idx.CheckedAt
						so.CheckedAt = &at
					}
				}
			}
			obs.Services[name] = so
		}
		obs.SourceMissing = len(route.SourceIDs) == 0
		obs.OutboundKnown = view.outboundsChecked
		obs.Outbound = view.outbounds[cfg.Key]
		snap.observations = append(snap.observations, obs)
		snap.byKey[cfg.Key] = obs
	}
	for _, acc := range accounts {
		if !acc.Enabled || acc.Target == nil || acc.Target.Kind != domain.TargetKindNode || acc.Target.NodeKey == "" {
			continue
		}
		group := s.exitGroupOf(snap, acc.Target.NodeKey)
		snap.occupancy[group]++
	}
	return snap
}

func (s *FailoverService) readQualityScores(ctx context.Context) (map[domain.NodeKey]domain.NodeQualityState, bool) {
	states, err := s.store.ListNodeQualityStates(ctx)
	if err != nil {
		return nil, false
	}
	out := make(map[domain.NodeKey]domain.NodeQualityState, len(states))
	for _, st := range states {
		out[st.NodeKey] = st
	}
	return out, true
}

func (s *FailoverService) exitGroupOf(snap poolSnapshot, key domain.NodeKey) string {
	if obs, ok := snap.byKey[key]; ok {
		g, _ := domain.ExitGroup(obs.Route.ExitIP, key)
		return g
	}
	g, _ := domain.ExitGroup("", key)
	return g
}

func cloneOccupancy(in map[string]int) map[string]int {
	out := make(map[string]int, len(in))
	for k, v := range in {
		out[k] = v
	}
	return out
}

func policyFor(entry domain.Entry) domain.EntryFailover {
	if entry.Failover != nil {
		return *entry.Failover
	}
	return domain.EntryFailover{RankBy: domain.FailoverRankLatency}
}

func snapshotOptions(entry domain.Entry, others map[string]int) domain.PoolOptions {
	return domain.PoolOptions{
		Filter:   entry.Filter,
		Failover: policyFor(entry),
		Others:   others,
	}
}

// othersForAccount returns the occupancy map with the evaluated account's own
// binding removed (when it is enabled and currently node-bound).
func othersForAccount(snap poolSnapshot, acc domain.Account) map[string]int {
	occ := cloneOccupancy(snap.occupancy)
	if acc.Enabled && acc.Target != nil && acc.Target.Kind == domain.TargetKindNode && acc.Target.NodeKey != "" {
		group, _ := domain.ExitGroup(snap.byKey[acc.Target.NodeKey].Route.ExitIP, acc.Target.NodeKey)
		if occ[group] > 0 {
			occ[group]--
		}
	}
	return occ
}

// evaluateAccount evaluates one account against the snapshot with the given
// occupancy map (which must already exclude this account).
func evaluateAccount(snap poolSnapshot, acc domain.Account, others map[string]int) domain.PoolEvaluation {
	key := domain.NodeKey("")
	if acc.Target != nil && acc.Target.Kind == domain.TargetKindNode {
		key = acc.Target.NodeKey
	}
	return domain.EvaluateBinding(key, snap.observations, snapshotOptions(snap.entry, others))
}

func applySimulatedSwitch(occ map[string]int, snap poolSnapshot, acc domain.Account, cand domain.PoolCandidate) {
	if acc.Target != nil && acc.Target.Kind == domain.TargetKindNode {
		oldKey := acc.Target.NodeKey
		oldGroup := ""
		if obs, ok := snap.byKey[oldKey]; ok {
			oldGroup, _ = domain.ExitGroup(obs.Route.ExitIP, oldKey)
		} else {
			oldGroup, _ = domain.ExitGroup("", oldKey)
		}
		if occ[oldGroup] > 0 {
			occ[oldGroup]--
		}
	}
	occ[cand.ExitGroup]++
}

func gateForEvaluation(ev domain.PoolEvaluation) domain.AccountGate {
	switch ev.Status {
	case domain.FailoverStatusSwitch:
		return domain.AccountGate{Status: domain.AccountGateWait, Reason: ev.Reason, Detail: "已选中替补节点，等待换绑提交"}
	case domain.FailoverStatusWaiting:
		return domain.GateForEvaluation(ev, ev.Reason, ev.Detail)
	case domain.FailoverStatusUnavailable:
		return domain.GateForEvaluation(ev, ev.Reason, ev.Detail)
	default:
		return domain.AccountGate{Status: domain.AccountGateAllow}
	}
}

// ---------------------------------------------------------------------------
// Preview and account views
// ---------------------------------------------------------------------------

// previewEntry builds the specify candidate pool rows and the account impact
// preview. It is pure with respect to the store: previewing never allocates,
// consumes a slot or commits a switch.
func (s *FailoverService) previewEntry(ctx context.Context, entry domain.Entry, configs []domain.NodeConfig, view candidateView) (EntryCandidates, error) {
	accounts, err := s.store.ListAccounts(ctx, entry.ID)
	if err != nil {
		return EntryCandidates{}, mapStoreErr(err)
	}
	snap := s.buildPoolSnapshot(ctx, entry, accounts, configs, view)
	opts := snapshotOptions(entry, snap.occupancy)
	ranked := domain.RankCandidates(snap.observations, nil, opts)
	now := s.clock.Now()
	out := EntryCandidates{Items: []EntryCandidateRow{}, MissingOutbound: []domain.NodeKey{}}
	known := map[string]struct{}{}
	for _, cand := range ranked {
		obs := cand.Obs
		row := EntryCandidateRow{
			NodeKey:     obs.Key,
			Name:        obs.Name,
			Protocol:    obs.Route.Protocol,
			Country:     obs.Route.EffectiveCountry(),
			IPFamily:    domain.IPFamilyOf(obs.Route.ExitIP),
			LatencyMS:   cand.LatencyMS,
			PathType:    effectivePathType(obs.Path),
			HealthState: obs.Health.State,
			CheckedAt:   obs.Path.CheckedAt,
			ExitIP:      obs.Route.ExitIP,
			ExitCountry: obs.Route.ExitCountry,
			Occupancy:   snap.occupancy[cand.ExitGroup],
			Services:    serviceRows(view.services, obs.Key, obs.Route, now),
		}
		if row.Country == "" {
			row.Country = obs.Route.Country
		}
		if tier := obs.Tier; tier.Valid() && obs.QualityKnown {
			t := tier
			row.QualityTier = &t
		}
		if row.HealthState == "" {
			row.HealthState = domain.HealthUnknown
		}
		out.Items = append(out.Items, row)
		if cand.ExitKnown {
			known[cand.ExitGroup] = struct{}{}
		} else {
			out.UnknownExitCount++
		}
	}
	out.CandidateCount = len(out.Items)
	out.KnownExitCount = len(known)
	out.EligibleCount, out.ToExploreCount, out.OverLimitCount = entryCandidateCountsFromObservations(snap.observations, entry.Filter)
	out.FailoverPreview = s.previewAccounts(snap)
	return out, nil
}

func (s *FailoverService) previewAccounts(snap poolSnapshot) *EntryFailoverPreview {
	enabled := snap.entry.Failover != nil
	policy := policyFor(snap.entry)
	prev := &EntryFailoverPreview{
		Enabled:       enabled,
		RankBy:        policy.RankBy,
		MinimizeReuse: policy.MinimizeReuse,
		Accounts:      []EntryFailoverPreviewAccount{},
	}
	occ := cloneOccupancy(snap.occupancy)
	accounts := append([]domain.Account(nil), snap.accounts...)
	sort.Slice(accounts, func(i, j int) bool { return accounts[i].ID < accounts[j].ID })
	for _, acc := range accounts {
		if !acc.Enabled || acc.Target == nil || acc.Target.Kind != domain.TargetKindNode {
			continue
		}
		others := cloneOccupancy(occ)
		group := s.exitGroupOf(snap, acc.Target.NodeKey)
		if others[group] > 0 {
			others[group]--
		}
		ev := evaluateAccount(snap, acc, others)
		item := EntryFailoverPreviewAccount{
			AccountID:      acc.ID,
			Username:       acc.Username,
			CurrentNodeKey: acc.Target.NodeKey,
			Status:         ev.Status,
			Reason:         ev.Reason,
			Detail:         ev.Detail,
		}
		if ev.Switch && ev.Replacement != nil {
			item.Status = domain.FailoverStatusSwitch
			item.ReplacementNodeKey = ev.Replacement.Obs.Key
			applySimulatedSwitch(occ, snap, acc, *ev.Replacement)
		}
		prev.TotalAccounts++
		switch item.Status {
		case domain.FailoverStatusSwitch:
			prev.SwitchAccounts++
		case domain.FailoverStatusDegraded:
			prev.DegradedAccounts++
		case domain.FailoverStatusWaiting:
			prev.WaitingAccounts++
		case domain.FailoverStatusUnavailable:
			prev.UnavailableAccounts++
		default:
			prev.KeepAccounts++
		}
		prev.Accounts = append(prev.Accounts, item)
	}
	return prev
}

// DecorateAccounts attaches the server-computed failover view to accounts of a
// specify port. Non-specify entries and system ports leave Failover nil.
func (s *FailoverService) DecorateAccounts(ctx context.Context, entry domain.Entry, accounts []domain.Account) {
	if s == nil || entry.Mode != domain.EntryModeSpecify || entry.SystemSlot != "" {
		return
	}
	hasNode := false
	for _, acc := range accounts {
		if acc.Target != nil && acc.Target.Kind == domain.TargetKindNode {
			hasNode = true
			break
		}
	}
	if !hasNode {
		return
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return
	}
	view, err := readCandidateView(ctx, s.clock, s.store, s.engine, s.catalogQualityRead(), configs)
	if err != nil {
		return
	}
	snap := s.buildPoolSnapshot(ctx, entry, accounts, configs, view)
	var switches map[int64]domain.AccountFailoverSwitch
	if fs, ok := s.failoverStore(); ok {
		if m, err := fs.LatestAccountFailoverSwitches(ctx, entry.ID); err == nil {
			switches = m
		}
	}
	policy := policyFor(entry)
	enabled := entry.Failover != nil
	now := s.clock.Now()
	for i := range accounts {
		acc := &accounts[i]
		if acc.Target == nil || acc.Target.Kind != domain.TargetKindNode {
			continue
		}
		key := acc.Target.NodeKey
		obs := snap.byKey[key]
		others := othersForAccount(snap, *acc)
		ev := domain.EvaluateBinding(key, snap.observations, snapshotOptions(entry, others))
		viewOut := &domain.AccountFailoverView{
			Enabled:            enabled,
			Status:             ev.Status,
			Reason:             ev.Reason,
			Detail:             ev.Detail,
			NeedsRetest:        ev.NeedsRetest,
			MissingEvidence:    ev.MissingEvidence,
			RankBy:             policy.RankBy,
			MinimizeReuse:      policy.MinimizeReuse,
			AdmissionLatencyMS: cloneInt64(entry.Filter.MaxLatencyMS),
			TriggerLatencyMS:   cloneInt64(entry.Filter.MaxLatencyMS),
			Occupancy:          others[s.exitGroupOf(snap, key)],
			SourceMissing:      obs.SourceMissing,
			ExitIP:             obs.Route.ExitIP,
			ExitCountry:        obs.Route.EffectiveCountry(),
		}
		if viewOut.TriggerLatencyMS != nil {
			v := *viewOut.TriggerLatencyMS * 2
			viewOut.TriggerLatencyMS = &v
		}
		if obs.Path.LatencyFresh && obs.Path.LatencyMS != nil {
			viewOut.EffectiveLatencyMS = cloneInt64(obs.Path.LatencyMS)
		}
		for _, svc := range serviceRows(view.services, key, obs.Route, now) {
			viewOut.Services = append(viewOut.Services, domain.AccountFailoverServiceStatus{
				Service:     svc.Service,
				Status:      svc.Status,
				CheckedAt:   svc.CheckedAt,
				Fresh:       svc.Fresh,
				Stale:       svc.Stale,
				StaleReason: svc.StaleReason,
			})
		}
		if enabled {
			if ev.Status == domain.FailoverStatusSwitch {
				viewOut.Status = domain.FailoverStatusKeep
				viewOut.Detail = "已满足换绑条件，等待分配流程提交"
			}
			if !acc.Enabled {
				// Disabled accounts are not managed; still show the last known
				// evidence but never claim they are active failover targets.
				viewOut.Detail = "账号已禁用，不参与自动换绑"
			}
		} else {
			viewOut.Status = domain.FailoverStatusFixed
			viewOut.Reason = domain.FailoverReasonNone
			viewOut.Detail = "自动换绑未开启，账号严格固定当前绑定"
			viewOut.NeedsRetest = false
		}
		if sw, ok := switches[acc.ID]; ok {
			cp := sw
			viewOut.LastSwitch = &cp
		}
		acc.Failover = viewOut
	}
}

func cloneInt64(p *int64) *int64 {
	if p == nil {
		return nil
	}
	v := *p
	return &v
}

// AutoPickTarget selects the first admitted candidate for a new account or a
// manual "自动挑选" action. It holds the entry allocation lock and re-reads the
// entry and accounts, so concurrent picks and background failover share one
// allocation order. It uses the same snapshot, admission rules and failover
// ordering as an automatic replacement; with failover disabled the default
// latency ranking applies and no account is migrated.
func (s *FailoverService) AutoPickTarget(ctx context.Context, entryID, excludeAccountID int64) (domain.NodeKey, error) {
	unlock, ok := s.lockEntry(ctx, entryID, failoverEntryLockWait, false)
	if !ok {
		return "", ConflictError("port pool is busy; retry the pick")
	}
	defer unlock()
	entry, err := s.store.GetEntry(ctx, entryID)
	if err != nil {
		return "", mapStoreErr(err)
	}
	accounts, err := s.store.ListAccounts(ctx, entryID)
	if err != nil {
		return "", mapStoreErr(err)
	}
	return s.autoPickTarget(ctx, entry, accounts, excludeAccountID)
}

// autoPickTarget is the lock-free core shared by AutoPickTarget and account
// creation/update. Callers must hold the entry allocation lock and pass the
// entry/accounts read inside that lock.
func (s *FailoverService) autoPickTarget(ctx context.Context, entry domain.Entry, accounts []domain.Account, excludeAccountID int64) (domain.NodeKey, error) {
	if entry.Mode != domain.EntryModeSpecify || entry.SystemSlot != "" {
		return "", ValidationErrorf("auto_assign", "auto_assign is only available for custom specify ports")
	}
	ranked, err := s.rankEntryCandidates(ctx, entry, accounts, excludeAccountID)
	if err != nil {
		return "", err
	}
	if len(ranked) == 0 {
		return "", &Error{Code: CodeNoAvailableNode, Detail: "no admitted candidate in this port's pool"}
	}
	return ranked[0].Obs.Key, nil
}

// rankEntryCandidates builds the same admitted, ranked candidate list used by
// candidates, auto-pick and failover. excludeAccountID frees that account's
// current exit from occupancy when re-picking for an edit.
func (s *FailoverService) rankEntryCandidates(ctx context.Context, entry domain.Entry, accounts []domain.Account, excludeAccountID int64) ([]domain.PoolCandidate, error) {
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	view, err := readCandidateView(ctx, s.clock, s.store, s.engine, s.catalogQualityRead(), configs)
	if err != nil {
		return nil, err
	}
	snap := s.buildPoolSnapshot(ctx, entry, accounts, configs, view)
	occ := cloneOccupancy(snap.occupancy)
	if excludeAccountID > 0 {
		for _, acc := range accounts {
			if acc.ID == excludeAccountID && acc.Enabled && acc.Target != nil && acc.Target.Kind == domain.TargetKindNode {
				group := s.exitGroupOf(snap, acc.Target.NodeKey)
				if occ[group] > 0 {
					occ[group]--
				}
			}
		}
	}
	opt := entry.Failover
	if opt == nil {
		// auto_assign still uses the port filter and effective-path admission;
		// default to latency ordering without occupancy preference.
		opt = &domain.EntryFailover{RankBy: domain.FailoverRankLatency}
	}
	opts := domain.PoolOptions{Filter: entry.Filter, Failover: *opt, Others: occ}
	ranked := domain.RankCandidates(snap.observations, nil, opts)
	return ranked, nil
}

// admitNodeTarget applies the port's candidate admission rules to a manually
// selected node. Occupancy is not an admission condition: users may still bind
// several accounts to the same exit; it only affects ranking.
func (s *FailoverService) admitNodeTarget(ctx context.Context, entry domain.Entry, accounts []domain.Account, key domain.NodeKey) error {
	if entry.Mode != domain.EntryModeSpecify || entry.SystemSlot != "" {
		return nil
	}
	ranked, err := s.rankEntryCandidates(ctx, entry, accounts, 0)
	if err != nil {
		return err
	}
	for _, cand := range ranked {
		if cand.Obs.Key == key {
			return nil
		}
	}
	return ValidationErrorf("target", "target node %q is not admitted by this port's candidate pool", key)
}

// ---------------------------------------------------------------------------
// Reconcile and commit
// ---------------------------------------------------------------------------

// Reconcile runs one full allocation pass over every failover-enabled custom
// specify entry and clears gates of entries that no longer qualify. It blocks
// until the pass is done (startup, tests); background hooks use
// MaybeReconcile.
func (s *FailoverService) Reconcile(ctx context.Context) error {
	if s == nil {
		return nil
	}
	s.recMu.Lock()
	defer s.recMu.Unlock()
	if err := s.recoverPendingPublish(ctx); err != nil {
		return err
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	var firstErr error
	live := make(map[int64]bool, len(entries))
	for _, entry := range entries {
		live[entry.ID] = true
		if !failoverEntryEligible(entry) {
			s.setEntryGates(entry.ID, nil)
			continue
		}
		if _, err := s.reconcileEntry(ctx, entry.ID, false, 0); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	// Drop gates of entries/accounts that no longer exist or are no longer
	// failover-managed.
	s.pruneGates(live)
	return firstErr
}

// MaybeReconcile is the scheduler hook: it runs the same pass, skipping work
// that is already in flight instead of piling up ticks.
func (s *FailoverService) MaybeReconcile(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if !s.recMu.TryLock() {
		return nil
	}
	defer s.recMu.Unlock()
	// A committed switch whose policy publication failed keeps its gates
	// waiting. Retry that publication before evaluating anything: evaluating
	// against the new database state while runtime still carries the old
	// policy would clear the wait gate and route new connections to the old
	// target.
	if err := s.recoverPendingPublish(ctx); err != nil {
		return err
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	var firstErr error
	live := make(map[int64]bool, len(entries))
	for _, entry := range entries {
		live[entry.ID] = true
		if !failoverEntryEligible(entry) {
			s.setEntryGates(entry.ID, nil)
			continue
		}
		if _, err := s.reconcileEntry(ctx, entry.ID, true, 0); err != nil && firstErr == nil {
			firstErr = err
		}
	}
	s.pruneGates(live)
	return firstErr
}

// MaybeReconcileAsync wakes the allocation pass without blocking the caller.
func (s *FailoverService) MaybeReconcileAsync() {
	if s == nil {
		return
	}
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
		defer cancel()
		_ = s.MaybeReconcile(ctx)
	}()
}

func failoverEntryEligible(entry domain.Entry) bool {
	return entry.Enabled && entry.Mode == domain.EntryModeSpecify && entry.SystemSlot == "" && entry.Failover != nil && entry.ChainID == nil
}

// ReconcileEntry runs the allocation pass for one entry. It is used by tests
// and by the connection-time notifier.
func (s *FailoverService) ReconcileEntry(ctx context.Context, entryID int64) error {
	if s == nil {
		return nil
	}
	_, err := s.reconcileEntry(ctx, entryID, false, 0)
	return err
}

// reconcileEntry evaluates and commits one entry. It returns true when at
// least one switch was committed. All network probes are outside the lock and
// none happen here: this function only reads the store/runtime and commits a
// short transaction.
func (s *FailoverService) reconcileEntry(ctx context.Context, entryID int64, tryOnly bool, wait time.Duration) (bool, error) {
	unlock, ok := s.lockEntry(ctx, entryID, wait, tryOnly)
	if !ok {
		return false, nil
	}
	defer unlock()
	if err := s.recoverPendingPublish(ctx); err != nil {
		// Direct callers (the connection-time notifier and ReconcileEntry) share
		// the same retry/recovery rule as the full pass.
		return false, err
	}
	for attempt := 0; attempt < 5; attempt++ {
		entry, err := s.store.GetEntry(ctx, entryID)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				s.setEntryGates(entryID, nil)
				return false, nil
			}
			return false, mapStoreErr(err)
		}
		if !failoverEntryEligible(entry) {
			s.setEntryGates(entryID, nil)
			return false, nil
		}
		accounts, err := s.store.ListAccounts(ctx, entryID)
		if err != nil {
			return false, mapStoreErr(err)
		}
		configs, err := s.store.ListNodeConfigs(ctx)
		if err != nil {
			return false, mapStoreErr(err)
		}
		view, err := readCandidateView(ctx, s.clock, s.store, s.engine, s.catalogQualityRead(), configs)
		if err != nil {
			return false, err
		}
		snap := s.buildPoolSnapshot(ctx, entry, accounts, configs, view)
		occ := cloneOccupancy(snap.occupancy)
		sorted := append([]domain.Account(nil), accounts...)
		sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })

		gates := map[domain.AccountGateKey]domain.AccountGate{}
		type pendingSwitch struct {
			acc domain.Account
			ev  domain.PoolEvaluation
		}
		var switches []pendingSwitch
		for _, acc := range sorted {
			if acc.Target == nil || acc.Target.Kind != domain.TargetKindNode {
				continue
			}
			if !acc.Enabled {
				continue
			}
			others := cloneOccupancy(occ)
			group := s.exitGroupOf(snap, acc.Target.NodeKey)
			if others[group] > 0 {
				others[group]--
			}
			ev := evaluateAccount(snap, acc, others)
			key := domain.AccountGateKey{EntryID: entry.ID, Username: acc.Username}
			if ev.Switch && ev.Replacement != nil {
				gates[key] = gateForEvaluation(ev)
				switches = append(switches, pendingSwitch{acc: acc, ev: ev})
				applySimulatedSwitch(occ, snap, acc, *ev.Replacement)
				continue
			}
			gates[key] = gateForEvaluation(ev)
		}

		if len(switches) == 0 {
			s.setEntryGates(entry.ID, gates)
			return false, nil
		}

		// Commit guard: the entry configuration, every account revision/target
		// and the observation generation must still match the snapshot the
		// decisions were computed from. Anything else means the result is stale
		// and the pass must re-read and recompute.
		curEntry, err := s.store.GetEntry(ctx, entryID)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				s.setEntryGates(entryID, nil)
				return false, nil
			}
			return false, mapStoreErr(err)
		}
		if curEntry.Revision != entry.Revision || !failoverEntryEligible(curEntry) || entryDigest(curEntry) != entryDigest(entry) {
			continue
		}
		curAccounts, err := s.store.ListAccounts(ctx, entryID)
		if err != nil {
			return false, mapStoreErr(err)
		}
		if accountsDigest(curAccounts) != accountsDigest(accounts) {
			continue
		}
		if gen, has := s.observationGeneration(); has && gen != view.generation {
			continue
		}
		curView, err := readCandidateView(ctx, s.clock, s.store, s.engine, s.catalogQualityRead(), configs)
		if err != nil {
			return false, err
		}
		if curView.generation != view.generation || snapshotDigest(snap) != snapshotDigest(s.buildPoolSnapshot(ctx, curEntry, curAccounts, configs, curView)) {
			continue
		}

		var reqs []domain.FailoverSwitchRequest
		for _, sw := range switches {
			reqs = append(reqs, domain.FailoverSwitchRequest{
				AccountID:      sw.acc.ID,
				ExpectRevision: sw.acc.Revision,
				OldNodeKey:     sw.acc.Target.NodeKey,
				NewNodeKey:     sw.ev.Replacement.Obs.Key,
				Reason:         sw.ev.Reason,
				Basis:          sw.ev.Basis,
			})
		}
		fs, ok := s.failoverStore()
		if !ok {
			return false, &Error{Code: CodeOperationFailed, Detail: "account failover store capability is unavailable"}
		}
		// Enter the waiting gate BEFORE the switch transaction commits. The
		// runtime must not keep routing the old target while the database
		// already holds the new binding and policy publication is in flight.
		type priorGate struct {
			gate domain.AccountGate
			ok   bool
		}
		prior := make(map[domain.AccountGateKey]priorGate, len(switches))
		for _, sw := range switches {
			k := domain.AccountGateKey{EntryID: entry.ID, Username: sw.acc.Username}
			g, existed := s.accountGateOf(k)
			prior[k] = priorGate{gate: g, ok: existed}
		}
		restoreGates := func() {
			for k, p := range prior {
				if p.ok {
					gates[k] = p.gate
				} else {
					gates[k] = domain.AccountGate{}
				}
			}
			s.setEntryGates(entry.ID, gates)
		}
		s.setEntryGates(entry.ID, gates)
		at := s.clock.Now()
		result, err := fs.ApplyAccountFailoverSwitches(ctx, domain.FailoverBatch{
			EntryID:             entry.ID,
			ExpectEntryRevision: entry.Revision,
			Switches:            reqs,
			At:                  at,
		})
		if err != nil {
			if errors.Is(err, domain.ErrConflict) || errors.Is(err, domain.ErrPrecondition) {
				// A concurrent manual edit or another allocator won; re-read and
				// decide again from the new committed state.
				restoreGates()
				continue
			}
			restoreGates()
			return false, mapStoreErr(err)
		}
		// Publish one event per committed switch with the old/new target and
		// the selection evidence.
		for i, rec := range result.Applied {
			ev := switches[i].ev
			data := map[string]any{
				"entry_id":     entry.ID,
				"account_id":   rec.AccountID,
				"username":     switches[i].acc.Username,
				"old_node_key": string(rec.OldNodeKey),
				"new_node_key": string(rec.NewNodeKey),
				"reason":       string(rec.Reason),
				"basis":        rec.Basis,
				"since":        ev.Detail,
				"admission_ms": ev.AdmissionMS,
				"trigger_ms":   ev.TriggerMS,
			}
			publish(ctx, s.bus, s.clock, domain.EventAccountFailoverSwitched, data)
		}
		// The new binding is committed in the database. Keep switched accounts
		// gated (wait) while the new policy is published; if publication fails,
		// the wait gate stays in place and the next pass retries publication.
		for _, sw := range switches {
			gates[domain.AccountGateKey{EntryID: entry.ID, Username: sw.acc.Username}] = domain.AccountGate{
				Status: domain.AccountGateWait,
				Reason: sw.ev.Reason,
				Detail: "换绑已提交，等待策略发布",
			}
		}
		s.setEntryGates(entry.ID, gates)
		if s.catalog != nil {
			if err := s.catalog.PublishPolicy(ctx); err != nil {
				s.pendingPublish.Store(true)
				return true, err
			}
		}
		s.pendingPublish.Store(false)
		// Only after the new policy is visible to the runtime may the switched
		// accounts be released to dial the committed target.
		for _, sw := range switches {
			gates[domain.AccountGateKey{EntryID: entry.ID, Username: sw.acc.Username}] = domain.AccountGate{Status: domain.AccountGateAllow}
		}
		s.setEntryGates(entry.ID, gates)
		if s.nodeAccess != nil {
			go func() {
				ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_ = s.nodeAccess.MaybeReconcile(ctx)
			}()
		}
		return true, nil
	}
	return false, &Error{Code: CodeConflict, Detail: "port pool changed while allocating; retry on the next pass"}
}

// recoverPendingPublish retries the policy publication of a switch that was
// already committed. It returns an error while publication is still failing;
// callers must then leave the switched accounts gated (wait) and must not
// evaluate them against the un-published runtime policy.
func (s *FailoverService) recoverPendingPublish(ctx context.Context) error {
	if !s.pendingPublish.Load() || s.catalog == nil {
		return nil
	}
	if err := s.catalog.PublishPolicy(ctx); err != nil {
		return err
	}
	s.pendingPublish.Store(false)
	return nil
}

// NotifyAccountUnavailable is called by runtime routing when a new connection
// finds a failover-managed account's committed target unusable or gated. It
// runs the same allocation pass and reports whether a new binding was committed
// (or the gate became allow), so the caller may re-decide exactly once.
func (s *FailoverService) NotifyAccountUnavailable(entryID int64, username string) bool {
	if s == nil {
		return false
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	before, _ := s.accountTarget(ctx, entryID, username)
	beforeGate := s.gateStatus(domain.AccountGateKey{EntryID: entryID, Username: username})
	_, _ = s.reconcileEntry(ctx, entryID, false, failoverEntryLockWait)
	after, err := s.accountTarget(ctx, entryID, username)
	if err != nil {
		return false
	}
	if before != after {
		return true
	}
	afterGate := s.gateStatus(domain.AccountGateKey{EntryID: entryID, Username: username})
	return beforeGate != domain.AccountGateAllow && afterGate == domain.AccountGateAllow
}

func (s *FailoverService) accountTarget(ctx context.Context, entryID int64, username string) (domain.NodeKey, error) {
	accounts, err := s.store.ListAccounts(ctx, entryID)
	if err != nil {
		return "", mapStoreErr(err)
	}
	for _, acc := range accounts {
		if acc.Username == username {
			if acc.Target != nil && acc.Target.Kind == domain.TargetKindNode {
				return acc.Target.NodeKey, nil
			}
			return "", nil
		}
	}
	return "", domain.ErrNotFound
}

// ---------------------------------------------------------------------------
// Gates
// ---------------------------------------------------------------------------

func (s *FailoverService) gateStatus(key domain.AccountGateKey) domain.AccountGateStatus {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	if g, ok := s.gates[key]; ok {
		return g.Status
	}
	return ""
}

// accountGateOf returns the full gate currently published for one account and
// whether a gate existed, so a rolled-back switch attempt can restore the exact
// pre-commit gate (including wait/deny details).
func (s *FailoverService) accountGateOf(key domain.AccountGateKey) (domain.AccountGate, bool) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	g, ok := s.gates[key]
	return g, ok
}

// publishGatesLocked hands the current local gate map to the runtime as one
// immutable copy. The caller holds gateMu across both the merge and this
// hand-off, so runtime publication has the same order as the local gate view:
// a snapshot prepared for an older entry can never overwrite a gate another
// goroutine merged and published later. Some runtime test doubles pause inside
// SetAccountGates to exercise concurrent publishers; the lock covers only this
// short publication, never probes, switch transactions or policy rebuilds.
func (s *FailoverService) publishGatesLocked() {
	cp := make(map[domain.AccountGateKey]domain.AccountGate, len(s.gates))
	for k, v := range s.gates {
		cp[k] = v
	}
	if setter, ok := s.engine.(AccountGateSetter); ok {
		setter.SetAccountGates(cp)
	}
}

// setEntryGates replaces every gate belonging to entryID while preserving
// other entries' gates, then publishes the whole map to the runtime.
func (s *FailoverService) setEntryGates(entryID int64, next map[domain.AccountGateKey]domain.AccountGate) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	merged := make(map[domain.AccountGateKey]domain.AccountGate, len(next)+len(s.gates))
	for k, v := range s.gates {
		if k.EntryID == entryID {
			continue
		}
		merged[k] = v
	}
	for k, v := range next {
		merged[k] = v
	}
	// Keep the local gate view in step even when the runtime cannot accept
	// gates: NotifyAccountUnavailable decides on the gate transition.
	s.gates = merged
	s.publishGatesLocked()
}

func (s *FailoverService) pruneGates(liveEntries map[int64]bool) {
	s.gateMu.Lock()
	defer s.gateMu.Unlock()
	changed := false
	for k := range s.gates {
		if !liveEntries[k.EntryID] {
			delete(s.gates, k)
			changed = true
		}
	}
	if changed {
		s.publishGatesLocked()
	}
}

// ---------------------------------------------------------------------------
// Service index publication and retests
// ---------------------------------------------------------------------------

// RefreshServices rebuilds the published AI-entry index from persisted results
// and current exits. It is called after reachability checks and at startup.
func (s *FailoverService) RefreshServices(ctx context.Context) {
	if s == nil || s.engine == nil {
		return
	}
	setter, ok := s.engine.(ServiceIndexSetter)
	if !ok {
		return
	}
	s.serviceMu.Lock()
	defer s.serviceMu.Unlock()
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return
	}
	routes := nodeRoutesFromConfigs(configs)
	setter.SetServices(buildServiceIndex(ctx, s.store, routes, s.clock.Now()))
}

// MaybeRetest is the scheduler hook for evidence collection. It runs at most
// one retest pass at a time.
func (s *FailoverService) MaybeRetest(ctx context.Context) error {
	if s == nil {
		return nil
	}
	if !s.retryMu.TryLock() {
		return nil
	}
	defer s.retryMu.Unlock()
	return s.RetestOnce(ctx)
}

type retestTarget struct {
	key          domain.NodeKey
	service      bool
	probeLatency bool
	priority     int // lower is more important
}

// RetestOnce collects nodes whose required service evidence is missing, stale
// or near expiry, and nodes whose effective latency/path sample is missing for
// a failover decision. Bound nodes are probed first. Nodes are deduplicated
// across entries and all probes run outside the allocation locks.
func (s *FailoverService) RetestOnce(ctx context.Context) error {
	if s == nil {
		return nil
	}
	entries, err := s.store.ListEntries(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	targets := map[domain.NodeKey]*retestTarget{}
	add := func(key domain.NodeKey, service, latency bool, priority int) {
		if key == "" {
			return
		}
		t, ok := targets[key]
		if !ok {
			t = &retestTarget{key: key, priority: priority}
			targets[key] = t
		}
		t.service = t.service || service
		t.probeLatency = t.probeLatency || latency
		if priority < t.priority {
			t.priority = priority
		}
	}
	now := s.clock.Now()
	// Automatic retests never take a discovery slot ahead of the measured
	// rotation: they only report that some landing needs path exploration and
	// wake the existing discovery pass once at the end. The pass reuses the
	// same port-demand scan, dwell, backoff and capacity rules as every other
	// reconciliation; only a manual MeasureNow or a pinned binding may
	// pre-empt ordinary measurement slots.
	exploreNeeded := false
	markExplore := func() { exploreNeeded = true }
	// pathOverLimit reports a fresh effective sample still above the entry's
	// latency gate. A managed chain with no usable/fresh sample is also not
	// ready for service retest: path discovery must run first.
	pathOverLimit := func(obs domain.LandingObservation, entry domain.Entry) bool {
		if entry.Filter.MaxLatencyMS == nil {
			return false
		}
		return obs.Path.Known && obs.Path.LatencyFresh && obs.Path.LatencyMS != nil && *obs.Path.LatencyMS > *entry.Filter.MaxLatencyMS
	}
	managedPathPending := func(obs domain.LandingObservation) bool {
		return obs.Path.Managed && (!obs.Path.Known || !obs.Path.Usable || !obs.Path.LatencyFresh || obs.Path.LatencyMS == nil)
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	view, err := readCandidateView(ctx, s.clock, s.store, s.engine, s.catalogQualityRead(), configs)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		if !entry.Enabled || entry.SystemSlot != "" {
			continue
		}
		// Service evidence is required by every custom port mode; failover
		// latency evidence only exists for specify ports with a failover policy.
		if entry.Mode != domain.EntryModeSpecify && entry.Mode != domain.EntryModeRandom && entry.Mode != domain.EntryModeSticky {
			continue
		}
		hasServices := len(entry.Filter.RequiredServices) > 0
		needLatency := entry.Mode == domain.EntryModeSpecify && entry.Failover != nil && entry.Filter.MaxLatencyMS != nil
		if !hasServices && !needLatency {
			continue
		}
		accounts, err := s.store.ListAccounts(ctx, entry.ID)
		if err != nil {
			continue
		}
		snap := s.buildPoolSnapshot(ctx, entry, accounts, configs, view)

		// Bound nodes: highest priority. Retest missing/stale services and
		// unknown/stale effective latency.
		for _, acc := range accounts {
			if !acc.Enabled || acc.Target == nil || acc.Target.Kind != domain.TargetKindNode {
				continue
			}
			obs, ok := snap.byKey[acc.Target.NodeKey]
			if !ok {
				continue
			}
			if hasServices && serviceEvidenceNeedsRetest(view.services, obs.Key, obs.Route, entry.Filter.RequiredServices, now) {
				add(obs.Key, true, false, 0)
			}
			if needLatency {
				missing := !obs.Path.Known || !obs.Path.LatencyFresh || obs.Path.LatencyMS == nil
				if pathOverLimit(obs, entry) || managedPathPending(obs) {
					// The bound landing's current effective path cannot pass the
					// gate: raise its exploration priority instead of re-testing
					// the direct route. A direct probe is still queued for a
					// chain-less landing with no usable sample, so cold start
					// keeps collecting the direct baseline.
					markExplore()
					if !obs.Path.Managed && missing {
						add(obs.Key, false, true, 0)
					}
				} else if missing {
					markExplore()
					if !obs.Path.Managed {
						add(obs.Key, false, true, 0)
					}
				}
			}
		}

		// Potential pool nodes matching every non-service axis: retest missing
		// or stale required-service evidence so the pool can recover.
		if hasServices {
			soft := entry.Filter
			soft.RequiredServices = nil
			soft.MaxLatencyMS = nil
			for _, obs := range snap.observations {
				if !domain.Admits(obs, soft) {
					continue
				}
				if serviceEvidenceNeedsRetest(view.services, obs.Key, obs.Route, entry.Filter.RequiredServices, now) {
					// Explore the path first when the known/likely effective
					// path cannot pass the latency gate yet; probing the
					// service over a rejected direct route would only leave
					// stale evidence for the path that is eventually chosen.
					if pathOverLimit(obs, entry) || managedPathPending(obs) {
						markExplore()
						continue
					}
					add(obs.Key, true, false, 2)
				}
			}
		}

		// Top replacement candidates with unknown latency when a latency gate
		// exists: request a fresh node sample so ranking is based on evidence.
		// Selection for a retest tolerates a missing/stale latency sample (the
		// evidence this pass collects) while preserving every other filter
		// gate; new bindings still require a fresh admissible sample.
		if needLatency {
			opts := snapshotOptions(entry, snap.occupancy)
			ranked := domain.RankRetestCandidates(snap.observations, nil, opts)
			count := 0
			for _, c := range ranked {
				if pathOverLimit(c.Obs, entry) || managedPathPending(c.Obs) {
					markExplore()
					count++
					if count >= 5 {
						break
					}
				} else if c.LatencyMS == nil || !c.Obs.Path.LatencyFresh {
					markExplore()
					if !c.Obs.Path.Managed {
						add(c.Obs.Key, false, true, 3)
					}
					count++
					if count >= 5 {
						break
					}
				}
			}
		}
	}

	list := make([]*retestTarget, 0, len(targets))
	for _, t := range targets {
		list = append(list, t)
	}
	sort.Slice(list, func(i, j int) bool {
		if list[i].priority != list[j].priority {
			return list[i].priority < list[j].priority
		}
		return list[i].key < list[j].key
	})
	sem := make(chan struct{}, failoverRetestConcurrency)
	var wg sync.WaitGroup
	for _, t := range list {
		if !s.claimRetest(t.key) {
			continue
		}
		t := t
		wg.Add(1)
		sem <- struct{}{}
		go func() {
			defer wg.Done()
			defer func() { <-sem }()
			pctx, cancel := context.WithTimeout(ctx, reachabilityCheckTimeout)
			defer cancel()
			if t.service && s.reachability != nil {
				// Force a real probe: the target was selected because its
				// published evidence is missing, stale or inside the refresh
				// window, so reusing the cached result would keep the old pass
				// alive instead of refreshing it.
				_, _ = s.reachability.Check(pctx, t.key, true)
			}
			if t.probeLatency && s.probeNode != nil {
				_, _ = s.probeNode(pctx, t.key)
			}
		}()
	}
	wg.Wait()
	s.RefreshServices(ctx)
	if exploreNeeded && s.nodeAccess != nil {
		s.nodeAccess.Wake()
	}
	return nil
}

// serviceEvidenceNeedsRetest reports whether a node's required-service
// evidence for one entry is missing, not passing, stale, or inside the
// pre-expiry refresh window. This is the single decision shared by bound-node
// and potential-pool retest selection.
func serviceEvidenceNeedsRetest(index domain.ServiceIndex, key domain.NodeKey, route domain.NodeRoute, required []string, now time.Time) bool {
	if len(required) == 0 {
		return false
	}
	refreshLine := now.Add(-time.Duration(float64(reachabilityResultTTL) * (1 - failoverRetestRefreshMargin)))
	idx, has := index[key]
	if !has || idx.CheckedAt.IsZero() || idx.CheckedAt.Before(refreshLine) {
		return true
	}
	return nodeAccessServiceEvidenceFor(index, key, route, required, now) != nodeAccessServicePass
}

func (s *FailoverService) claimRetest(key domain.NodeKey) bool {
	now := s.clock.Now()
	s.retestMu.Lock()
	defer s.retestMu.Unlock()
	if at, ok := s.retestAt[string(key)]; ok && now.Sub(at) < failoverRetestCooldown {
		return false
	}
	s.retestAt[string(key)] = now
	return true
}

func (s *FailoverService) observationGeneration() (uint64, bool) {
	if src, ok := s.engine.(ObservationGenerationSource); ok {
		return src.ObservationGeneration(), true
	}
	return 0, false
}

// ---------------------------------------------------------------------------
// Snapshot digests
// ---------------------------------------------------------------------------

func entryDigest(e domain.Entry) string {
	// CanonicalJSON dereferences every pointer (filter thresholds, chain id,
	// failover policy) and sorts map keys, so two reads of the same committed
	// entry hash identically. Plain %v would hash pointer addresses and make
	// every post-commit comparison fail.
	raw, err := domain.CanonicalJSON(e)
	if err != nil {
		raw = []byte(fmt.Sprintf("%+v", e))
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func accountsDigest(accounts []domain.Account) string {
	h := sha256.New()
	sorted := append([]domain.Account(nil), accounts...)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].ID < sorted[j].ID })
	for _, a := range sorted {
		target := ""
		if a.Target != nil {
			if a.Target.NodeKey != "" {
				target = string(a.Target.NodeKey)
			}
			if a.Target.ChainID != nil {
				target = fmt.Sprintf("chain:%d", *a.Target.ChainID)
			}
		}
		_, _ = fmt.Fprintf(h, "%d|%s|%s|%v|%s|%s\n", a.ID, a.Username, a.Revision, a.Enabled, a.Target.Kind, target)
	}
	return hex.EncodeToString(h.Sum(nil))
}

func snapshotDigest(snap poolSnapshot) string {
	h := sha256.New()
	keys := make([]domain.NodeKey, 0, len(snap.observations))
	for _, obs := range snap.observations {
		keys = append(keys, obs.Key)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i] < keys[j] })
	for _, key := range keys {
		obs := snap.byKey[key]
		lat := ""
		if obs.Path.LatencyMS != nil {
			lat = fmt.Sprintf("%d", *obs.Path.LatencyMS)
		}
		score := ""
		if obs.QualityScore != nil {
			score = fmt.Sprintf("%.4f", *obs.QualityScore)
		}
		_, _ = fmt.Fprintf(h, "%s|%v|%v|%s|%s|%v|%v|%v|%v|%s|%d|%v|%s|%s|%s|%s|%s\n",
			obs.Key, obs.Route.Disabled, obs.SourceMissing, obs.Route.ExitIP, obs.Route.EffectiveCountry(),
			obs.OutboundKnown, obs.Outbound, obs.Path.Known, obs.Path.Usable, lat, obs.Tier, obs.QualityKnown, score,
			obs.Health.State, latencyKey(obs.Health.LatencyMS), serviceEvidenceKey(obs), obs.Path.PathKey)
	}
	occKeys := make([]string, 0, len(snap.occupancy))
	for k := range snap.occupancy {
		occKeys = append(occKeys, k)
	}
	sort.Strings(occKeys)
	for _, k := range occKeys {
		_, _ = fmt.Fprintf(h, "occ|%s|%d\n", k, snap.occupancy[k])
	}
	_, _ = fmt.Fprintf(h, "entry|%s\n", entryDigest(snap.entry))
	return hex.EncodeToString(h.Sum(nil))
}

func serviceEvidenceKey(obs domain.LandingObservation) string {
	var b strings.Builder
	for _, name := range domain.BuiltinServiceKeys {
		so := obs.Services[name]
		fmt.Fprintf(&b, "%s:%v:%v:%v;", name, so.Known, so.Fresh, so.Status)
	}
	return b.String()
}

func latencyKey(p *int64) string {
	if p == nil {
		return ""
	}
	return fmt.Sprintf("%d", *p)
}
