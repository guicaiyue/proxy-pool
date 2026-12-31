package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// CatalogCounts are the resource counts in /snapshot.
type CatalogCounts struct {
	Nodes              int `json:"nodes"`
	Entries            int `json:"entries"`
	NodeAccessLandings int `json:"node_access_landings"`
	Sources            int `json:"sources"`
	Zones              int `json:"zones"`
}

// CatalogView is the /snapshot payload backing structure. It contains no
// health or exit profile.
type CatalogView struct {
	Revision           string
	GeneratedAt        time.Time
	Engine             EngineStatus
	Nodes              []domain.NodeBase
	Entries            []domain.Entry
	NodeAccessLandings []domain.NodeAccessLanding
	Zones              []domain.Zone
	Counts             CatalogCounts
}

// NodeStatusItem pairs one node with its health and exit profile.
type NodeStatusItem struct {
	NodeKey domain.NodeKey
	Health  domain.Health
	Profile *domain.NodeProfile
	Access  *NodeAccessSummary
}

// NodeAccessSummary is the compact effective-path summary in /node-status so
// the node list can show the effective latency and path type without opening
// the detail drawer. Health.LatencyMS remains the direct baseline.
type NodeAccessSummary struct {
	PathType           string     `json:"path_type"`
	EffectiveLatencyMS *int64     `json:"effective_latency_ms,omitempty"`
	LatencyFresh       bool       `json:"latency_fresh"`
	Usable             bool       `json:"usable"`
	Managed            bool       `json:"managed"`
	CheckedAt          *time.Time `json:"checked_at,omitempty"`
}

// NodeStatusView is the /node-status payload backing structure.
type NodeStatusView struct {
	Revision string
	Items    []NodeStatusItem
}

// CatalogService builds policy snapshots and views. The revision is derived
// from the canonical policy content; health never participates.
type CatalogService struct {
	clock       Clock
	store       Store
	bus         EventBus
	engine      EngineRuntime
	engineSvc   *EngineService
	nodeFlights *nodeChainProbeCoordinator
	// failover is woken asynchronously after a publication or state push so
	// allocation decisions run against the newly published runtime state. It is
	// never called synchronously while publishMu is held.
	failover *FailoverService
	// nodeAccess is woken asynchronously after path-health changes so background
	// discovery re-evaluates retention/priority without waiting for a UI poll.
	nodeAccess *NodeAccessService
	// failoverRelevant records whether the last published policy contains any
	// failover-managed entry (one with node-target accounts). notifyFailover only wakes the allocation
	// pass when it does, so catalogs without failover never pay for (or race
	// tests with) an asynchronous store read after every publication.
	failoverRelevant atomic.Bool

	// publishMu serializes every policy publication: reading the policy and
	// handing that read to the runtime (SetPolicy + recordExitSnapshot) happen
	// inside one ordered section, so a round that read an older catalog cannot
	// publish after a round that read a newer one. It is taken by
	// publishCurrentPolicy (Refresh's first publish and PublishPolicy) and by
	// EngineService.reconcile from the policy build through the spec hand-off
	// (async enqueue or synchronous Apply).
	//
	// It is a publication-order lock, not a cross-table transaction: read paths
	// (Snapshot, NodeStatus, BuildPolicy, ordinary probes) never take it,
	// candidate writes and probe rounds run outside it, and a catalog edit can
	// still land between two rounds. Nothing called while it is held (store
	// reads, the runtime's SetPolicy/SetHealth/SetQuality/BuildSpec/Apply/
	// RequestReconcile, the event bus) calls back into a publisher, so it
	// cannot deadlock with itself; see EngineService.reconcile for the
	// reconcile-side section. A waiting publisher is not cancelable while it
	// waits for the lock, and a holder blocked in a store read or a synchronous
	// Apply keeps the lock until that call returns (or its context cancels the
	// call): that is the intended serialization, not a deadlock.
	publishMu sync.Mutex

	nodeRefreshMu sync.Mutex
	nodeCatalogFP string

	// Runtime-state pushes: health, quality and path health fail independently,
	// so each concern keeps its own rate-limited warning/recovery state.
	concernMu    sync.Mutex
	concernState map[string]*concernFailure

	// The outcome of the most recent node-quality read. Probe rounds read that
	// table on every push; candidate views report how trustworthy the tiers are
	// from here.
	qualityMu   sync.Mutex
	qualityRead domain.QualityRead
	qualityHave bool

	// Exit-profile publishing: the (exit IP, route country) signature of every
	// node in the last published policy, plus the keys a failed publish still
	// owes so the next round retries them.
	exitMu      sync.Mutex
	exitSnap    map[domain.NodeKey]exitSignature
	exitPending map[domain.NodeKey]struct{}
}

// Concerns of a runtime-state push, used to keep their warnings independent.
const (
	concernHealth  = "health"
	concernQuality = "quality"
	concernPath    = "path_health"
	concernExit    = "exit_profile"
)

// concernWarnInterval is the minimum interval between repeated warnings for the
// same failing concern. The first failure always warns; while it persists the
// warning repeats at most once per interval, and one recovery entry marks the
// end of the outage.
const concernWarnInterval = 5 * time.Minute

// concernFailure is the warning state of one runtime-state concern.
type concernFailure struct {
	failing    bool
	lastWarn   time.Time
	suppressed int
}

// exitSignature is the exit-profile state that routing can see: the measured
// exit IP (which the ip_families filter reads) and the country the country
// filter uses (the configured country, else the measured exit country).
type exitSignature struct {
	ExitIP       string
	RouteCountry string
}

// BuildPolicy builds the policy snapshot from the store.
func (c *CatalogService) BuildPolicy(ctx context.Context) (domain.PolicySnapshot, error) {
	snap, _, err := c.buildPolicyRound(ctx)
	return snap, err
}

// buildPolicyRound builds one policy snapshot and returns the node configs that
// snapshot's routes were derived from, so a caller that also compiles the engine
// spec (the reconcile) uses the exact inputs of that build instead of reading
// the node table a second time and risking a mix of two generations.
//
// The configs are build input only: they are not part of the public snapshot,
// the revision or the logs, and nothing here assumes the reads are
// transactional. A concurrent catalog edit can still land between this read and
// the next round; the paired configs only guarantee that one round's policy and
// engine spec describe the same node catalog.
func (c *CatalogService) buildPolicyRound(ctx context.Context) (domain.PolicySnapshot, []domain.NodeConfig, error) {
	entries, err := c.store.ListEntries(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, nil, mapStoreErr(err)
	}
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })

	accounts := make([]domain.Account, 0)
	for _, e := range entries {
		list, err := c.store.ListAccounts(ctx, e.ID)
		if err != nil {
			return domain.PolicySnapshot{}, nil, mapStoreErr(err)
		}
		accounts = append(accounts, list...)
	}
	sort.Slice(accounts, func(i, j int) bool {
		if accounts[i].EntryID != accounts[j].EntryID {
			return accounts[i].EntryID < accounts[j].EntryID
		}
		return accounts[i].ID < accounts[j].ID
	})

	landings, err := c.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, nil, mapStoreErr(err)
	}
	sort.Slice(landings, func(i, j int) bool { return landings[i].LandingNodeKey < landings[j].LandingNodeKey })
	if len(landings) > 0 {
		allPaths, err := c.store.ListAllNodeAccessPaths(ctx)
		if err != nil {
			return domain.PolicySnapshot{}, nil, mapStoreErr(err)
		}
		for i := range landings {
			paths := allPaths[landings[i].LandingNodeKey]
			if paths == nil {
				paths = []domain.NodeAccessPath{}
			}
			landings[i].Paths = paths
		}
	}

	zones, err := c.store.ListZones(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, nil, mapStoreErr(err)
	}
	sort.Slice(zones, func(i, j int) bool { return zones[i].Country < zones[j].Country })

	configs, err := c.store.ListNodeConfigs(ctx)
	if err != nil {
		return domain.PolicySnapshot{}, nil, mapStoreErr(err)
	}
	routes := nodeRoutesFromConfigs(configs)
	sort.Slice(routes, func(i, j int) bool { return routes[i].Key < routes[j].Key })

	snap := domain.PolicySnapshot{
		GeneratedAt:        c.clock.Now(),
		Entries:            entries,
		Accounts:           accounts,
		NodeAccessLandings: landings,
		Zones:              zones,
		Nodes:              routes,
	}
	rev, err := policyRevision(snap)
	if err != nil {
		return domain.PolicySnapshot{}, nil, InternalError("compute policy revision", err)
	}
	snap.Revision = rev
	return snap, configs, nil
}

func policyRevision(snap domain.PolicySnapshot) (string, error) {
	doc := snap
	doc.Revision = ""
	doc.GeneratedAt = time.Time{}
	raw, err := domain.CanonicalJSON(doc)
	if err != nil {
		return "", err
	}
	sum := sha256.Sum256(raw)
	return "rev_" + hex.EncodeToString(sum[:8]), nil
}

// Snapshot builds the /snapshot view.
func (c *CatalogService) Snapshot(ctx context.Context) (CatalogView, error) {
	snap, err := c.BuildPolicy(ctx)
	if err != nil {
		return CatalogView{}, err
	}
	if err := c.populateNodeAccessLandingView(ctx, snap.NodeAccessLandings, snap.Nodes); err != nil {
		return CatalogView{}, err
	}
	nodes, err := listAllNodes(ctx, c.store)
	if err != nil {
		return CatalogView{}, err
	}
	sources, err := c.store.ListSources(ctx)
	if err != nil {
		return CatalogView{}, mapStoreErr(err)
	}
	engine := EngineStatus{State: EngineStateEmpty}
	if c.engine != nil {
		engine = c.engine.Status()
	}
	bases := make([]domain.NodeBase, 0, len(nodes))
	for _, n := range nodes {
		bases = append(bases, n.NodeBase)
	}
	return CatalogView{
		Revision:           snap.Revision,
		GeneratedAt:        snap.GeneratedAt,
		Engine:             engine,
		Nodes:              bases,
		Entries:            snap.Entries,
		NodeAccessLandings: snap.NodeAccessLandings,
		Zones:              snap.Zones,
		Counts: CatalogCounts{
			Nodes:              len(nodes),
			Entries:            len(snap.Entries),
			NodeAccessLandings: len(snap.NodeAccessLandings),
			Sources:            len(sources),
			Zones:              len(snap.Zones),
		},
	}, nil
}

// populateNodeAccessLandingView fills the read-only selected Hops view of
// node access landings in snapshot responses using the same stateless
// selection rule as the runtime (without mutating dwell state).
func (c *CatalogService) populateNodeAccessLandingView(ctx context.Context, landings []domain.NodeAccessLanding, routes []domain.NodeRoute) error {
	if len(landings) == 0 {
		return nil
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	settings, err := c.store.GetSettings(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	now := c.clock.Now()
	ttls := nodeAccessSampleTTLs(ctx, c.store, landings)
	for i := range landings {
		if landings[i].LandingNodeKey == "" {
			continue
		}
		staleAfter := ttls[landings[i].LandingNodeKey]
		landings[i].Hops = selectNodeAccessHopsAt(landings[i].LandingNodeKey, landings[i].Paths, pathHealthFromCandidates(landings[i].Paths), routes, health, now, settings.NodeAccessToleranceMS, staleAfter)
	}
	return nil
}

// NodeStatus builds the /node-status view. Its revision changes with health
// and profile updates and is independent of the catalog revision.
func (c *CatalogService) NodeStatus(ctx context.Context) (NodeStatusView, error) {
	nodes, err := listAllNodes(ctx, c.store)
	if err != nil {
		return NodeStatusView{}, err
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return NodeStatusView{}, mapStoreErr(err)
	}
	var access map[domain.NodeKey]domain.EffectivePathObservation
	if src, ok := c.engine.(RoutingViewSource); ok {
		if v := src.RoutingView(); v.Loaded {
			access = v.Effective
		}
	}
	items := make([]NodeStatusItem, 0, len(nodes))
	for _, n := range nodes {
		h := domain.Health{State: domain.HealthUnknown}
		if v, ok := health[n.Key]; ok {
			h = v
		}
		profile, ok, err := c.store.GetNodeProfile(ctx, n.Key)
		if err != nil {
			return NodeStatusView{}, mapStoreErr(err)
		}
		var pp *domain.NodeProfile
		if ok {
			p := profile
			pp = &p
		}
		var summary *NodeAccessSummary
		if access != nil {
			ep := access[n.Key]
			summary = &NodeAccessSummary{
				PathType:     effectivePathType(ep),
				Usable:       ep.Known && ep.Usable,
				Managed:      ep.Managed,
				LatencyFresh: ep.LatencyFresh && ep.LatencyMS != nil,
			}
			if ep.LatencyMS != nil {
				ms := *ep.LatencyMS
				summary.EffectiveLatencyMS = &ms
			}
			if ep.CheckedAt != nil {
				at := *ep.CheckedAt
				summary.CheckedAt = &at
			}
		}
		items = append(items, NodeStatusItem{NodeKey: n.Key, Health: h, Profile: pp, Access: summary})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].NodeKey < items[j].NodeKey })
	raw, err := domain.CanonicalJSON(items)
	if err != nil {
		return NodeStatusView{}, InternalError("compute node-status revision", err)
	}
	sum := sha256.Sum256(raw)
	return NodeStatusView{Revision: "ns_" + hex.EncodeToString(sum[:8]), Items: items}, nil
}

// Refresh publishes the new policy and health to the runtime and reconciles the
// engine. It is safe to call after any policy or catalog change.
func (c *CatalogService) Refresh(ctx context.Context) error {
	// Invalidate reusable node-access probe results before any early return so
	// catalog/node changes are never masked by a stale 5s result. Slow
	// candidate refreshes run as one batch before a tier round dispatches its
	// probes, so no in-flight probe needs an exemption here.
	c.nodeFlights.forgetAll(c.clock.Now())
	if c.engine == nil {
		return nil
	}
	// Refresh node-chain candidates when the node catalog changed. This does
	// not call Refresh recursively; the current pass publishes the result.
	c.refreshNodeAccessPathsForCatalog(ctx)
	if err := c.publishCurrentPolicy(ctx); err != nil {
		return err
	}
	// The three state pushes below fail independently: a quality-table failure
	// must not skip path health, the auto-chain tolerance update or node-chain
	// selection evaluation. Their errors are reported through the rate-limited
	// warning and recovery log and never turn into a failed refresh — a stale
	// snapshot keeps routing on the last one, so a caller that edited the
	// catalog must not see an error for a read-only quality table.
	_ = c.pushHealth(ctx)
	_ = c.pushQuality(ctx)
	// Publish path health/tolerance before reconciling so the builder sees the
	// latest policy, but defer node-access selection evaluation until after the
	// reconcile so a synchronous rebuild has the new outbound tags in place.
	_ = c.pushPathHealthState(ctx, false)
	var reconcileErr error
	if c.engineSvc != nil {
		// Refresh has just pushed health and quality, so the reconcile skips
		// reading them a second time.
		_, reconcileErr = c.engineSvc.reconcile(ctx, false)
	}
	c.evaluateNodeChainSelectionsForStore(ctx)
	c.notifyFailover()
	// Only build/apply failures fail a refresh: they mean the runtime is not
	// carrying the new catalog.
	return reconcileErr
}

// HealthSummary aggregates node health counts for status/diagnostics views.
func (c *CatalogService) HealthSummary(ctx context.Context) (domain.HealthCounts, error) {
	idx, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return domain.HealthCounts{}, mapStoreErr(err)
	}
	return domain.SummarizeHealth(idx), nil
}

// notifyFailover wakes the allocation pass after a policy/health/quality/path
// publication. The pass is asynchronous and coalesced; it takes its own locks,
// and its own PublishPolicy call comes back here as a no-op pass once there is
// no switch left to commit.
func (c *CatalogService) notifyFailover() {
	if c != nil && c.failover != nil && c.failoverRelevant.Load() {
		c.failover.MaybeReconcileAsync()
	}
}

// notifyFailoverRetest wakes the bounded evidence retest pass asynchronously
// after a direct/path measurement or engine rebuild. It always runs in its own
// goroutine and is coalesced by the failover service's retry lock, so it is
// safe to call from probe paths that still hold a per-chain lock.
func (c *CatalogService) notifyFailoverRetest() {
	if c == nil || c.failover == nil || !c.failoverRelevant.Load() {
		return
	}
	go func() {
		_ = c.failover.MaybeRetest(context.Background())
	}()
}

// PushHealth publishes the current health index, the quality index and the
// auto-chain runtime state to the runtime without rebuilding the engine.
//
// The three concerns are independent: health, quality and path health each run
// to completion, so a quality-table failure never skips path health, the
// auto-chain tolerance update or node-access selection evaluation. Each failure
// gets a rate-limited warning (and one recovery entry when it works again); the
// errors are reported together once every step ran. Probe rounds (single node
// and sweep) call this and ignore the returned error: the warnings are how they
// report.
func (c *CatalogService) PushHealth(ctx context.Context) error {
	if c.engine == nil {
		return nil
	}
	healthErr := c.pushHealth(ctx)
	qualityErr := c.pushQuality(ctx)
	pathErr := c.pushPathHealthState(ctx, true)
	c.notifyFailover()
	c.notifyFailoverRetest()
	if c.nodeAccess != nil {
		c.nodeAccess.Wake()
	}
	return errors.Join(healthErr, qualityErr, pathErr)
}

// pushHealth publishes the node health index without rebuilding the engine.
func (c *CatalogService) pushHealth(ctx context.Context) error {
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		c.noteFailure(ctx, concernHealth, err)
		return mapStoreErr(err)
	}
	c.noteRecovery(ctx, concernHealth)
	c.engine.SetHealth(health)
	return nil
}

// pushQuality publishes the persisted node quality tiers to the runtime, when
// it supports that optional capability. It is deliberately independent of the
// policy snapshot: tiers change during probe rounds, and a quality-tier entry
// filter must route on the current evaluation rather than on the last policy
// build. Reading the quality table is skipped when the runtime cannot accept
// the index (test fakes and other runtimes).
//
// A failed read is recorded (stale while a snapshot exists, unavailable when
// none ever succeeded) and the runtime keeps routing on the last index it was
// handed. A successful read of an empty table is a valid empty snapshot and
// clears the published tiers.
func (c *CatalogService) pushQuality(ctx context.Context) error {
	states, err := c.store.ListNodeQualityStates(ctx)
	if err != nil {
		c.noteQualityRead(c.clock.Now(), err)
		c.noteFailure(ctx, concernQuality, err)
		return mapStoreErr(err)
	}
	index := domain.NewQualityIndex(states)
	c.noteQualityRead(c.clock.Now(), nil)
	c.noteRecovery(ctx, concernQuality)
	if setter, ok := c.engine.(QualityIndexSetter); ok {
		setter.SetQuality(index)
	}
	return nil
}

// pushPathHealthState publishes auto-chain candidate health and tolerance and
// evaluates node-chain selection, recording the failure/recovery of that
// concern. evaluate=false only publishes (Refresh defers the evaluation until
// after the reconcile).
func (c *CatalogService) pushPathHealthState(ctx context.Context, evaluate bool) error {
	err := c.pushNodeAccessPathStateWithEval(ctx, evaluate)
	if err != nil {
		c.noteFailure(ctx, concernPath, err)
		return err
	}
	c.noteRecovery(ctx, concernPath)
	return nil
}

// noteFailure records that one concern of a runtime-state push failed and
// publishes a rate-limited warning: the first failure warns immediately,
// further failures warn at most once per concernWarnInterval, and the recovery
// is logged by noteRecovery.
func (c *CatalogService) noteFailure(ctx context.Context, concern string, err error) {
	if err == nil {
		return
	}
	now := c.clock.Now()
	c.concernMu.Lock()
	if c.concernState == nil {
		c.concernState = map[string]*concernFailure{}
	}
	state := c.concernState[concern]
	if state == nil {
		state = &concernFailure{}
		c.concernState[concern] = state
	}
	state.failing = true
	warn := state.lastWarn.IsZero() || now.Sub(state.lastWarn) >= concernWarnInterval
	suppressed := 0
	if warn {
		suppressed = state.suppressed
		state.suppressed = 0
		state.lastWarn = now
	} else {
		state.suppressed++
	}
	c.concernMu.Unlock()
	if !warn {
		return
	}
	attrs := map[string]any{"concern": concern, "error": err.Error()}
	if suppressed > 0 {
		attrs["suppressed"] = suppressed
	}
	c.publishLog(ctx, "warn", "runtime state push failed", attrs)
}

// noteRecovery publishes one recovery entry when a failing concern works
// again. It is a no-op when the concern was not failing, so a healthy system
// logs nothing.
func (c *CatalogService) noteRecovery(ctx context.Context, concern string) {
	c.concernMu.Lock()
	state := c.concernState[concern]
	if state == nil || !state.failing {
		c.concernMu.Unlock()
		return
	}
	suppressed := state.suppressed
	state.failing = false
	state.lastWarn = time.Time{}
	state.suppressed = 0
	c.concernMu.Unlock()
	attrs := map[string]any{"concern": concern}
	if suppressed > 0 {
		attrs["suppressed"] = suppressed
	}
	c.publishLog(ctx, "info", "runtime state push recovered", attrs)
}

// publishLog writes one operator-facing log entry to the durable log bus.
func (c *CatalogService) publishLog(ctx context.Context, level, message string, attrs map[string]any) {
	if c.bus == nil {
		return
	}
	c.bus.PublishLog(ctx, domain.LogEntry{
		At:      c.clock.Now(),
		Level:   level,
		Message: message,
		Attrs:   attrs,
	})
}

// noteQualityRead records the outcome of one node-quality read: ok with the
// read time on success, stale while a snapshot exists on failure, unavailable
// when no read ever succeeded.
func (c *CatalogService) noteQualityRead(at time.Time, err error) {
	c.qualityMu.Lock()
	defer c.qualityMu.Unlock()
	if err != nil {
		c.qualityRead.Error = err.Error()
		if c.qualityHave {
			c.qualityRead.State = domain.QualityStateStale
		} else {
			c.qualityRead.State = domain.QualityStateUnavailable
		}
		return
	}
	c.qualityHave = true
	c.qualityRead.State = domain.QualityStateOK
	c.qualityRead.Error = ""
	c.qualityRead.UpdatedAt = &at
}

// QualityRead returns the outcome of the most recent node-quality read: its
// state (ok / stale / unavailable), the time of the last successful read and
// the last error. The zero value means no read has been recorded yet.
func (c *CatalogService) QualityRead() domain.QualityRead {
	c.qualityMu.Lock()
	defer c.qualityMu.Unlock()
	out := c.qualityRead
	if c.qualityRead.UpdatedAt != nil {
		at := *c.qualityRead.UpdatedAt
		out.UpdatedAt = &at
	}
	return out
}

// publishCurrentPolicy reads the current policy and hands that snapshot to the
// runtime as one ordered section under publishMu, together with the exit
// snapshot routing sees. Every policy publisher (Refresh's first publish,
// PublishPolicy and therefore the exit-profile retry, and
// EngineService.reconcile) takes the same lock, so an older read can never be
// published after a newer one. Callers must not already hold publishMu: the
// lock is not reentrant. Read paths (BuildPolicy, Snapshot, probes) do not take
// it.
func (c *CatalogService) publishCurrentPolicy(ctx context.Context) error {
	c.publishMu.Lock()
	defer c.publishMu.Unlock()
	snap, err := c.BuildPolicy(ctx)
	if err != nil {
		return err
	}
	c.engine.SetPolicy(snap)
	c.recordExitSnapshot(snap)
	relevant := false
	for _, e := range snap.Entries {
		if e.Enabled && e.Failover != nil {
			relevant = true
			break
		}
	}
	c.failoverRelevant.Store(relevant)
	return nil
}

// PublishPolicy publishes the current policy snapshot only.
func (c *CatalogService) PublishPolicy(ctx context.Context) error {
	if c.engine == nil {
		return nil
	}
	if err := c.publishCurrentPolicy(ctx); err != nil {
		return err
	}
	_ = c.pushPathHealthState(ctx, true)
	c.notifyFailover()
	c.wakeNodeAccess()
	return nil
}

// wakeNodeAccess coalesces a discovery pass after a catalog/port/account/exit
// change. It never reconciles synchronously and never runs from Refresh itself
// (Reconcile calls Refresh, so a wake inside it would loop).
func (c *CatalogService) wakeNodeAccess() {
	if c != nil && c.nodeAccess != nil {
		c.nodeAccess.Wake()
	}
}

// PublishPolicyForExitChange publishes the policy snapshot only when the exit
// profile routing can see (the measured exit IP or the country used for the
// country filter) changed for one of the given nodes. Probe rounds persist exit
// profiles on every node; republishing the policy for an unchanged profile would
// churn the runtime and the engine for nothing.
//
// A failed publish is remembered: the keys stay pending, so the next call
// publishes them even though the profile is already stored and the caller has
// nothing new to report. Batch callers pass every node whose profile was
// refreshed in the round in one call.
func (c *CatalogService) PublishPolicyForExitChange(ctx context.Context, keys ...domain.NodeKey) error {
	if c.engine == nil {
		return nil
	}
	pending := c.pendingExitKeys(keys)
	if len(pending) == 0 {
		return nil
	}
	changed := false
	for key := range pending {
		cfg, err := c.store.GetNodeConfig(ctx, key)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				// The node is gone; dropping it from the policy is the
				// catalog's job, not an exit-profile publish.
				continue
			}
			c.markExitPending(pending)
			c.noteFailure(ctx, concernExit, err)
			return mapStoreErr(err)
		}
		if c.exitSignature(key) != exitSignatureOfConfig(cfg) {
			changed = true
			break
		}
	}
	if !changed {
		// Everything the caller named is already published.
		c.clearExitPending(pending)
		return nil
	}
	if err := c.PublishPolicy(ctx); err != nil {
		c.markExitPending(pending)
		c.noteFailure(ctx, concernExit, err)
		return err
	}
	c.clearExitPending(pending)
	c.noteRecovery(ctx, concernExit)
	c.wakeNodeAccess()
	return nil
}

// pendingExitKeys returns the union of the keys a caller named and the keys a
// previous failed publish still owes.
func (c *CatalogService) pendingExitKeys(keys []domain.NodeKey) map[domain.NodeKey]struct{} {
	c.exitMu.Lock()
	defer c.exitMu.Unlock()
	pending := make(map[domain.NodeKey]struct{}, len(c.exitPending)+len(keys))
	for key := range c.exitPending {
		pending[key] = struct{}{}
	}
	for _, key := range keys {
		pending[key] = struct{}{}
	}
	return pending
}

// markExitPending remembers keys whose publish failed so the next round
// retries them.
func (c *CatalogService) markExitPending(keys map[domain.NodeKey]struct{}) {
	c.exitMu.Lock()
	defer c.exitMu.Unlock()
	if c.exitPending == nil {
		c.exitPending = map[domain.NodeKey]struct{}{}
	}
	for key := range keys {
		c.exitPending[key] = struct{}{}
	}
}

// clearExitPending drops the keys a publish (or a no-op comparison) settled.
func (c *CatalogService) clearExitPending(keys map[domain.NodeKey]struct{}) {
	c.exitMu.Lock()
	defer c.exitMu.Unlock()
	for key := range keys {
		delete(c.exitPending, key)
	}
}

// exitSignature returns the signature recorded for one node by the last
// published policy.
func (c *CatalogService) exitSignature(key domain.NodeKey) exitSignature {
	c.exitMu.Lock()
	defer c.exitMu.Unlock()
	return c.exitSnap[key]
}

// recordExitSnapshot remembers the exit profile of every node in a policy
// snapshot the runtime has just been handed. The map is replaced, never
// mutated, so a concurrent reader of the previous snapshot stays valid.
func (c *CatalogService) recordExitSnapshot(snap domain.PolicySnapshot) {
	next := make(map[domain.NodeKey]exitSignature, len(snap.Nodes))
	for _, route := range snap.Nodes {
		next[route.Key] = exitSignature{ExitIP: route.ExitIP, RouteCountry: route.EffectiveCountry()}
	}
	c.exitMu.Lock()
	c.exitSnap = next
	c.exitMu.Unlock()
}

// exitSignatureOfConfig is the signature a node's stored config carries now.
func exitSignatureOfConfig(cfg domain.NodeConfig) exitSignature {
	return exitSignature{ExitIP: cfg.ExitIP, RouteCountry: routeCountryOf(cfg.Country, cfg.ExitCountry)}
}

// routeCountryOf returns the country the country filter compares: the
// configured country when present, else the measured exit country, lowercased
// like NodeRoute.EffectiveCountry.
func routeCountryOf(country, exitCountry string) string {
	if configured := strings.ToLower(strings.TrimSpace(country)); configured != "" {
		return configured
	}
	return strings.ToLower(strings.TrimSpace(exitCountry))
}

// PushPathHealth publishes auto-chain candidate health and tolerance to the
// runtime without rebuilding the engine.
func (c *CatalogService) PushPathHealth(ctx context.Context) error {
	if c.engine == nil {
		return nil
	}
	err := c.pushNodeAccessPathState(ctx)
	c.notifyFailover()
	return err
}

// PushNodeAccessPathHealth publishes one landing's active path health to the
// runtime incrementally (preserving other landings' entries) and evaluates
// only that landing's selection, publishing node.access_path_switched on a
// real transition. It never rebuilds the engine or triggers a reconcile.
// Runtimes without incremental merge fall back to one full path-health push
// without evaluating all landings.
func (c *CatalogService) PushNodeAccessPathHealth(ctx context.Context, landing domain.NodeKey) error {
	if c.engine == nil {
		return nil
	}
	health, err := c.store.GetNodeAccessPathHealth(ctx, landing)
	if err != nil {
		return mapStoreErr(err)
	}
	if updater, ok := c.engine.(PathHealthUpdater); ok {
		if len(health) > 0 {
			updater.UpdatePathHealth(health)
		}
	} else if err := c.pushNodeAccessPathStateWithEval(ctx, false); err != nil {
		return err
	}
	c.evaluateNodeAccessSelection(ctx, landing)
	// A probe round just wrote new path samples: notify candidate views and
	// wake account evaluation/service retesting without requiring a UI poll.
	// The probe still holds its per-landing lock here, so these notifications
	// are asynchronous and never reconcile synchronously.
	if _, cerr := c.store.GetNodeAccessLanding(ctx, landing); cerr == nil {
		publish(ctx, c.bus, c.clock, domain.EventNodeAccessMeasured, map[string]any{
			"node_key":    string(landing),
			"measured_at": c.clock.Now(),
		})
		c.notifyFailover()
		c.notifyFailoverRetest()
		if c.nodeAccess != nil {
			c.nodeAccess.Wake()
		}
	}
	return nil
}

// PushNodeAccessPathHealthBatch is the bounded batch counterpart of
// PushNodeAccessPathHealth for sweep-reused direct candidates: one bulk read
// of paths/health, one incremental UpdatePathHealth merge (or one fallback
// state push), per-landing selection evaluation and node.access_measured
// events, and exactly one failover/retest/node-access wake for the batch.
func (c *CatalogService) PushNodeAccessPathHealthBatch(ctx context.Context, landings []domain.NodeKey) error {
	if c == nil || c.engine == nil || len(landings) == 0 {
		return nil
	}
	seen := make(map[domain.NodeKey]bool, len(landings))
	list := make([]domain.NodeKey, 0, len(landings))
	for _, landing := range landings {
		if landing == "" || seen[landing] {
			continue
		}
		seen[landing] = true
		list = append(list, landing)
	}
	if len(list) == 0 {
		return nil
	}
	sort.Slice(list, func(i, j int) bool { return list[i] < list[j] })

	allPaths, err := c.store.ListAllNodeAccessPaths(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	health := make(domain.PathHealthIndex)
	for _, landing := range list {
		for _, cand := range allPaths[landing] {
			if cand.Active {
				health[cand.Tag] = cand.Health
			}
		}
	}
	if updater, ok := c.engine.(PathHealthUpdater); ok {
		if len(health) > 0 {
			updater.UpdatePathHealth(health)
		}
	} else if err := c.pushNodeAccessPathStateWithEval(ctx, false); err != nil {
		return err
	}
	if evaluator, ok := c.engine.(NodeAccessSelectionEvaluator); ok {
		for _, landing := range list {
			c.publishNodeAccessSelectionTransition(ctx, evaluator, landing)
		}
	}
	now := c.clock.Now()
	for _, landing := range list {
		publish(ctx, c.bus, c.clock, domain.EventNodeAccessMeasured, map[string]any{
			"node_key":    string(landing),
			"measured_at": now,
		})
	}
	c.notifyFailover()
	c.notifyFailoverRetest()
	c.wakeNodeAccess()
	return nil
}

func (c *CatalogService) pushNodeAccessPathState(ctx context.Context) error {
	return c.pushNodeAccessPathStateWithEval(ctx, true)
}

// collectPathHealth gathers active path health of all landings into one flat
// index keyed by path content tag via a single ListAllNodeAccessPaths query.
func (c *CatalogService) collectPathHealth(ctx context.Context) (domain.PathHealthIndex, error) {
	allPaths, err := c.store.ListAllNodeAccessPaths(ctx)
	if err != nil {
		return nil, mapStoreErr(err)
	}
	index := domain.PathHealthIndex{}
	for _, paths := range allPaths {
		for _, cand := range paths {
			if cand.Active {
				index[cand.Tag] = cand.Health
			}
		}
	}
	return index, nil
}

func (c *CatalogService) pushNodeAccessPathStateWithEval(ctx context.Context, evaluate bool) error {
	if c.engine == nil {
		return nil
	}
	landings, err := c.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return mapStoreErr(err)
	}
	// Skip the ListAllNodeAccessPaths batch query entirely when there are no
	// landings, while still pushing an empty non-nil index to clear runtime
	// path health.
	index := domain.PathHealthIndex{}
	if len(landings) > 0 {
		index, err = c.collectPathHealth(ctx)
		if err != nil {
			return err
		}
	}
	if setter, ok := c.engine.(PathHealthSetter); ok {
		setter.SetPathHealth(index)
	}
	if settings, err := c.store.GetSettings(ctx); err == nil {
		if setter, ok := c.engine.(NodeAccessToleranceSetter); ok {
			setter.SetNodeAccessTolerance(settings.NodeAccessToleranceMS)
		}
		if setter, ok := c.engine.(CandidateSampleTTLSetter); ok {
			setter.SetCandidateSampleTTL(3 * nodeChainProbeInterval(settings))
		}
	}
	// Ask the runtime to re-evaluate node-access selection after the new policy,
	// health and path health are visible. Only real transitions publish events.
	if evaluate {
		c.evaluateNodeAccessSelections(ctx, landings)
	}
	return nil
}

func (c *CatalogService) evaluateNodeChainSelectionsForStore(ctx context.Context) {
	if c.engine == nil {
		return
	}
	if _, ok := c.engine.(NodeAccessSelectionEvaluator); !ok {
		return
	}
	landings, err := c.store.ListNodeAccessLandings(ctx)
	if err != nil {
		return
	}
	c.evaluateNodeAccessSelections(ctx, landings)
}

// NodeAccessHops returns the current read-only selected path of a landing
// using the same stateless selection rule as the snapshot view. The boolean
// reports whether the landing row exists.
func (c *CatalogService) NodeAccessHops(ctx context.Context, landing domain.NodeKey) ([]domain.NodeKey, bool) {
	l, err := c.store.GetNodeAccessLanding(ctx, landing)
	if err != nil {
		return nil, false
	}
	paths, err := c.store.ListNodeAccessPaths(ctx, landing)
	if err != nil {
		return nil, true
	}
	configs, err := c.store.ListNodeConfigs(ctx)
	if err != nil {
		return nil, true
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return nil, true
	}
	settings, err := c.store.GetSettings(ctx)
	if err != nil {
		return nil, true
	}
	now := c.clock.Now()
	staleAfter := nodeAccessSampleTTLs(ctx, c.store, []domain.NodeAccessLanding{l})[l.LandingNodeKey]
	hops := selectNodeAccessHopsAt(l.LandingNodeKey, paths, pathHealthFromCandidates(paths), nodeRoutesFromConfigs(configs), health, now, settings.NodeAccessToleranceMS, staleAfter)
	return hops, true
}

// refreshNodeAccessPathsForCatalog regenerates active paths for node
// access landings when the node catalog fingerprint changed. Path sets are
// stable for the same node catalog, so this converges after one pass. A
// failed landing leaves the fingerprint unrecorded so the next Refresh
// retries it.
func (c *CatalogService) refreshNodeAccessPathsForCatalog(ctx context.Context) {
	landings, err := c.store.ListNodeAccessLandings(ctx)
	if err != nil || len(landings) == 0 {
		return
	}
	configs, err := c.store.ListNodeConfigs(ctx)
	if err != nil {
		return
	}
	fp := nodeCatalogFingerprint(configs)
	c.nodeRefreshMu.Lock()
	defer c.nodeRefreshMu.Unlock()
	if fp == c.nodeCatalogFP {
		return
	}
	health, err := c.store.GetHealthIndex(ctx)
	if err != nil {
		return
	}
	relays := rankNodeChainRelays(configs, health)
	hadErr := false
	now := c.clock.Now()
	for _, l := range landings {
		if l.LandingNodeKey == "" {
			continue
		}
		if _, err := replaceNodeAccessPathsWithSnapshot(ctx, c.store, l, relays, now); err != nil {
			hadErr = true
		}
	}
	if !hadErr {
		c.nodeCatalogFP = fp
	}
}

// nodeCatalogFingerprint hashes the node catalog attributes that participate
// in candidate generation (identity, filter fields, validity inputs and the
// raw config). Health is deliberately excluded: health only affects ordering.
func nodeCatalogFingerprint(configs []domain.NodeConfig) string {
	type fpNode struct {
		Key       domain.NodeKey `json:"key"`
		Protocol  string         `json:"protocol"`
		Server    string         `json:"server"`
		Port      int            `json:"port"`
		Transport domain.Transport
		Security  domain.Security
		Country   string         `json:"country"`
		Tags      []string       `json:"tags"`
		Disabled  bool           `json:"disabled"`
		SourceIDs []int64        `json:"source_ids"`
		Config    map[string]any `json:"config,omitempty"`
	}
	items := make([]fpNode, 0, len(configs))
	for _, cfg := range configs {
		items = append(items, fpNode{
			Key:       cfg.Key,
			Protocol:  cfg.Protocol,
			Server:    cfg.Server,
			Port:      cfg.Port,
			Transport: cfg.Transport,
			Security:  cfg.Security,
			Country:   cfg.Country,
			Tags:      cfg.Tags,
			Disabled:  cfg.Disabled,
			SourceIDs: cfg.SourceIDs,
			Config:    cfg.Config,
		})
	}
	sort.Slice(items, func(i, j int) bool { return items[i].Key < items[j].Key })
	raw, err := domain.CanonicalJSON(items)
	if err != nil {
		return ""
	}
	sum := sha256.Sum256(raw)
	return hex.EncodeToString(sum[:])
}

func listAllNodes(ctx context.Context, store Store) ([]domain.Node, error) {
	out := make([]domain.Node, 0)
	cursor := ""
	for {
		items, next, err := store.ListNodes(ctx, NodeFilter{}, Page{Limit: 200, Cursor: cursor})
		if err != nil {
			return nil, mapStoreErr(err)
		}
		out = append(out, items...)
		if next == "" || len(items) == 0 {
			break
		}
		cursor = next
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Key < out[j].Key })
	return out, nil
}
