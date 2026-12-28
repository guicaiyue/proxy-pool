package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/app"
	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Manager implements app.EngineRuntime and the entry routing/auth ports.
//
// It holds independent atomic snapshots: the cheap policy snapshot
// (domain.PolicySnapshot), the health index (domain.HealthIndex) and the
// quality index (domain.QualityIndex). Updating any of them never rebuilds the
// box. The engine (a compiled EngineSpec) is
// rebuilt only when Apply/RequestReconcile receives a spec whose canonical
// hash differs from the active generation.
type Manager struct {
	builder EngineBuilder
	opts    Options

	policy     atomic.Pointer[domain.PolicySnapshot]
	health     atomic.Pointer[domain.HealthIndex]
	quality    atomic.Pointer[domain.QualityIndex]
	pathHealth atomic.Pointer[domain.PathHealthIndex]
	pathMu     sync.Mutex
	active     atomic.Pointer[EngineHandle]

	// Published port-pool routing inputs. services and gates are immutable
	// copies replaced wholesale on publish; obsGen counts every publication so
	// the failover allocator can detect a stale candidate snapshot.
	services atomic.Pointer[domain.ServiceIndex]
	gates    atomic.Pointer[map[domain.AccountGateKey]domain.AccountGate]
	obsGen   atomic.Uint64
	// notifierMu guards the optional failover notifier. It is copied out and
	// invoked without any runtime lock held.
	notifierMu sync.Mutex
	notifier   func(entryID int64, username string) bool

	autoTolerance atomic.Int64
	sampleTTL     atomic.Int64
	healthTTL     atomic.Int64
	autoSelMu     sync.Mutex
	autoSel       map[string]string
	nodeSelMu     sync.Mutex
	nodeSel       map[string]*nodeChainSelectionState
	demandMu      sync.Mutex
	demand        map[domain.NodeKey]time.Time
	exploreMu     sync.Mutex
	exploreNext   map[int64]uint64

	closed     atomic.Bool
	ctx        context.Context
	cancel     context.CancelFunc
	closeOnce  sync.Once
	workerDone chan struct{}

	// routing state
	rotateMu sync.Mutex
	rotate   map[int64]*atomic.Uint64
	loads    sync.Map // domain.NodeKey -> *atomic.Int64
	rngMu    sync.Mutex

	// engine lifecycle
	buildMu  sync.Mutex
	statusMu sync.Mutex
	status   app.EngineStatus

	// debounced single-flight reconcile
	wantMu           sync.Mutex
	want             *domain.EngineSpec
	wake             chan struct{}
	reconcilePending atomic.Bool
	building         atomic.Bool
}

var _ app.EngineRuntime = (*Manager)(nil)
var _ app.PathHealthUpdater = (*Manager)(nil)
var _ app.RoutingViewSource = (*Manager)(nil)
var _ app.ServiceIndexSetter = (*Manager)(nil)
var _ app.AccountGateSetter = (*Manager)(nil)
var _ app.ObservationGenerationSource = (*Manager)(nil)

// NewManager creates a Manager and starts its debounced reconciliation worker.
// Call Close to stop it. builder must be non-nil for builds to succeed.
func NewManager(builder EngineBuilder, opts Options) *Manager {
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		builder:     builder,
		opts:        opts,
		ctx:         ctx,
		cancel:      cancel,
		rotate:      make(map[int64]*atomic.Uint64),
		autoSel:     make(map[string]string),
		nodeSel:     make(map[string]*nodeChainSelectionState),
		exploreNext: make(map[int64]uint64),
		wake:        make(chan struct{}, 1),
		workerDone:  make(chan struct{}),
	}
	m.autoTolerance.Store(50)
	m.sampleTTL.Store(int64(opts.CandidateSampleTTL))
	m.healthTTL.Store(int64(opts.HealthSampleTTL))
	since := opts.Now()
	m.status = app.EngineStatus{State: EngineStateEmpty, Since: &since}
	go m.reconcileLoop()
	return m
}

// ---------------------------------------------------------------------------
// Cheap atomic snapshots
// ---------------------------------------------------------------------------

func cloneHealthIndex(index domain.HealthIndex) domain.HealthIndex {
	out := make(domain.HealthIndex, len(index))
	for k, v := range index {
		out[k] = v
	}
	return out
}

// SetPolicy atomically publishes the policy snapshot. It never triggers a box
// rebuild.
func (m *Manager) SetPolicy(snapshot domain.PolicySnapshot) {
	cp := clonePolicySnapshot(snapshot)
	m.policy.Store(&cp)
	m.pruneNodeChainSelections(cp.Chains)
	m.obsGen.Add(1)
}

// Policy returns the current policy snapshot. The returned value is an
// immutable snapshot; callers must not mutate its slices/maps.
func (m *Manager) Policy() domain.PolicySnapshot {
	p := m.policy.Load()
	if p == nil {
		return domain.PolicySnapshot{}
	}
	return *p
}

// ---------------------------------------------------------------------------
// Published port-pool inputs (services, dial gates, notifier, generation)
// ---------------------------------------------------------------------------

// cloneServiceIndex deep-copies the published service index so the runtime
// never shares a mutable map with the caller that published it.
func cloneServiceIndex(in domain.ServiceIndex) domain.ServiceIndex {
	out := make(domain.ServiceIndex, len(in))
	for k, v := range in {
		cp := v
		if v.Statuses != nil {
			cp.Statuses = make(map[string]domain.ReachabilityStatus, len(v.Statuses))
			for name, status := range v.Statuses {
				cp.Statuses[name] = status
			}
		}
		out[k] = cp
	}
	return out
}

// SetServices publishes the AI-entry reachability index used by the
// required_services candidate gate. The stored index is an immutable copy.
func (m *Manager) SetServices(index domain.ServiceIndex) {
	cp := cloneServiceIndex(index)
	m.services.Store(&cp)
	m.obsGen.Add(1)
}

// Services returns the current service index. The returned map is immutable;
// callers must not mutate it. The connection path reads it without copying the
// whole table.
func (m *Manager) Services() domain.ServiceIndex {
	s := m.services.Load()
	if s == nil {
		return domain.ServiceIndex{}
	}
	return *s
}

// SetAccountGates publishes the dial gates of failover-managed accounts. The
// stored map is an immutable copy.
func (m *Manager) SetAccountGates(gates map[domain.AccountGateKey]domain.AccountGate) {
	cp := make(map[domain.AccountGateKey]domain.AccountGate, len(gates))
	for k, v := range gates {
		cp[k] = v
	}
	m.gates.Store(&cp)
	m.obsGen.Add(1)
}

// accountGate returns the published dial gate of one account, if any.
func (m *Manager) accountGate(entryID int64, username string) (domain.AccountGate, bool) {
	gates := m.gates.Load()
	if gates == nil {
		return domain.AccountGate{}, false
	}
	gate, ok := (*gates)[domain.AccountGateKey{EntryID: entryID, Username: username}]
	return gate, ok
}

// SetAccountUnavailableNotifier installs the callback runtime routing invokes
// (at most once per decision, synchronously and without runtime locks held)
// when a failover-managed specify account's committed target is gated or
// unusable. The callback returns true when the caller may re-decide once with
// freshly loaded state.
func (m *Manager) SetAccountUnavailableNotifier(fn func(entryID int64, username string) bool) {
	m.notifierMu.Lock()
	m.notifier = fn
	m.notifierMu.Unlock()
}

// accountUnavailableNotifier copies the registered notifier so it can be
// invoked without holding notifierMu.
func (m *Manager) accountUnavailableNotifier() func(entryID int64, username string) bool {
	m.notifierMu.Lock()
	defer m.notifierMu.Unlock()
	return m.notifier
}

// ObservationGeneration returns the monotonic counter of published routing
// observations (policy, health, quality, path health, services, gates, engine
// generation and node-access selection changes). The failover allocator reads
// it with a routing view to detect that its candidate snapshot went stale.
func (m *Manager) ObservationGeneration() uint64 { return m.obsGen.Load() }

// SetHealthSampleTTL overrides how old a direct health latency may be before
// the effective path treats it as unknown. Non-positive values are ignored.
func (m *Manager) SetHealthSampleTTL(d time.Duration) {
	if d > 0 {
		m.healthTTL.Store(int64(d))
	}
}

// healthSampleTTL returns the current direct-health latency freshness window.
func (m *Manager) healthSampleTTL() time.Duration {
	d := time.Duration(m.healthTTL.Load())
	if d <= 0 {
		return DefaultHealthSampleTTL
	}
	return d
}

// NodeOutbounds reports which node outbounds the active engine generation
// actually contains. A node missing here cannot be dialed yet even when the
// filter and health allow it (the engine is still building, a build failed, or
// the node arrived after the last build). It never triggers a rebuild.
func (m *Manager) NodeOutbounds() (map[domain.NodeKey]bool, error) {
	p := m.policy.Load()
	if p == nil {
		return map[domain.NodeKey]bool{}, nil
	}
	h := m.active.Load()
	out := make(map[domain.NodeKey]bool, len(p.Nodes))
	for _, route := range p.Nodes {
		out[route.Key] = h != nil && h.engine.HasTag(NodeTag(route.Key))
	}
	return out, nil
}

// SetHealth atomically publishes the node health index. It never triggers a
// box rebuild.
func (m *Manager) SetHealth(index domain.HealthIndex) {
	cp := cloneHealthIndex(index)
	m.health.Store(&cp)
	m.obsGen.Add(1)
}

// Health returns the current health index. The returned map is immutable.
func (m *Manager) Health() domain.HealthIndex {
	h := m.health.Load()
	if h == nil {
		return domain.HealthIndex{}
	}
	return *h
}

// SetQuality atomically publishes the persisted node quality tiers. It never
// triggers a box rebuild. A quality-tier entry filter reads this index at
// routing time, so tiers stay current between policy rebuilds.
func (m *Manager) SetQuality(index domain.QualityIndex) {
	cp := index.Clone()
	m.quality.Store(&cp)
	m.obsGen.Add(1)
}

// Quality returns a copy of the published quality index, so a reader that is
// not on the connection path (the candidate view) can hold it without ever
// seeing a concurrent publish. The connection decision path deliberately does
// not use this: Decide reads the published index directly and never copies the
// whole table per connection.
func (m *Manager) Quality() domain.QualityIndex {
	q := m.quality.Load()
	if q == nil {
		return domain.QualityIndex{}
	}
	return q.Clone()
}

// RoutingView returns the routing state the runtime has published right now:
// the node routes of the policy snapshot, the health index, the quality index,
// the outbounds of the active engine generation, the effective path of every
// node, the published service index and the observation generation. Health,
// quality and outbounds are copies; the route slice and Services are shared
// with immutable snapshots. It never rebuilds the engine and never mutates
// published state (the effective-path computation is read-only).
//
// The observation generation is read before and after the snapshot and the
// read is retried when a publish landed in between, so the returned Generation
// describes the same state the view was computed from (the failover allocator
// compares it to reject a stale candidate set).
func (m *Manager) RoutingView() app.RoutingView {
	for attempt := 0; ; attempt++ {
		gen := m.obsGen.Load()
		p := m.policy.Load()
		view := app.RoutingView{Loaded: p != nil, Quality: m.Quality(), Services: m.Services()}
		var health domain.HealthIndex
		if hp := m.health.Load(); hp != nil {
			health = *hp
			view.Health = cloneHealthIndex(*hp)
		}
		h := m.active.Load()
		tags := newOutboundView(h)
		if p != nil {
			view.Nodes = p.Nodes
			outbounds := make(map[domain.NodeKey]bool, len(p.Nodes))
			for _, route := range p.Nodes {
				outbounds[route.Key] = tags.hasTag(NodeTag(route.Key))
			}
			view.Outbounds = outbounds
			if reach := m.nodeAccessReachable(p, health, tags); len(reach) > 0 {
				view.Reachable = reach
			}
			view.Effective, view.Direct = m.effectivePathsAndDirectFor(p, health, tags, m.opts.Now())
		} else {
			view.Outbounds = map[domain.NodeKey]bool{}
			view.Effective = map[domain.NodeKey]domain.EffectivePathObservation{}
			view.Direct = map[domain.NodeKey]domain.EffectivePathObservation{}
		}
		after := m.obsGen.Load()
		view.Generation = after
		if after == gen || attempt >= 3 {
			return view
		}
	}
}

// SetPathHealth atomically publishes auto-chain candidate measurements. It
// replaces the whole index and never triggers a box rebuild.
func (m *Manager) SetPathHealth(index domain.PathHealthIndex) {
	cp := clonePathHealthIndex(index)
	m.pathMu.Lock()
	m.pathHealth.Store(&cp)
	m.obsGen.Add(1)
	m.pathMu.Unlock()
}

// UpdatePathHealth merges the supplied candidate measurements into the current
// index, preserving entries for other chains. It is atomic with respect to
// concurrent updates and never triggers a box rebuild.
func (m *Manager) UpdatePathHealth(index domain.PathHealthIndex) {
	if len(index) == 0 {
		return
	}
	m.pathMu.Lock()
	defer m.pathMu.Unlock()
	merged := domain.PathHealthIndex{}
	if cur := m.pathHealth.Load(); cur != nil {
		merged = clonePathHealthIndex(*cur)
	}
	for k, v := range index {
		merged[k] = cloneChainCandidateHealth(v)
	}
	m.pathHealth.Store(&merged)
	m.obsGen.Add(1)
}

// PathHealth returns a copy of the current candidate measurement index.
func (m *Manager) PathHealth() domain.PathHealthIndex {
	h := m.pathHealth.Load()
	if h == nil {
		return domain.PathHealthIndex{}
	}
	return clonePathHealthIndex(*h)
}

// SetCandidateSampleTTL publishes how long a successful candidate sample stays
// fresh. The app derives it from settings as 3 x node-chain probe interval.
func (m *Manager) SetCandidateSampleTTL(d time.Duration) {
	if d > 0 {
		m.sampleTTL.Store(int64(d))
	}
}

// candidateSampleTTL returns the current freshness window for candidate
// samples (falling back to the default when unset).
func (m *Manager) candidateSampleTTL() time.Duration {
	d := time.Duration(m.sampleTTL.Load())
	if d <= 0 {
		return DefaultCandidateSampleTTL
	}
	return d
}

// SetAutoChainTolerance publishes the hysteresis used by auto-chain selection.
func (m *Manager) SetAutoChainTolerance(toleranceMS int) {
	if toleranceMS < 0 {
		toleranceMS = 0
	}
	m.autoTolerance.Store(int64(toleranceMS))
}

// AutoChainTolerance returns the current hysteresis in milliseconds.
func (m *Manager) AutoChainTolerance() int {
	return int(m.autoTolerance.Load())
}

func clonePathHealthIndex(in domain.PathHealthIndex) domain.PathHealthIndex {
	out := make(domain.PathHealthIndex, len(in))
	for k, v := range in {
		out[k] = cloneChainCandidateHealth(v)
	}
	return out
}

func cloneChainCandidateHealth(in domain.ChainCandidateHealth) domain.ChainCandidateHealth {
	out := in
	if in.LatencyMS != nil {
		v := *in.LatencyMS
		out.LatencyMS = &v
	}
	if in.CheckedAt != nil {
		v := *in.CheckedAt
		out.CheckedAt = &v
	}
	if in.CooldownUntil != nil {
		v := *in.CooldownUntil
		out.CooldownUntil = &v
	}
	return out
}

func clonePolicySnapshot(in domain.PolicySnapshot) domain.PolicySnapshot {
	out := in
	out.Entries = make([]domain.Entry, len(in.Entries))
	for i, e := range in.Entries {
		cp := e
		cp.Filter = cloneFilter(e.Filter)
		if e.ChainID != nil {
			v := *e.ChainID
			cp.ChainID = &v
		}
		if e.Failover != nil {
			f := *e.Failover
			f.CountryOrder = append([]string(nil), e.Failover.CountryOrder...)
			cp.Failover = &f
		}
		out.Entries[i] = cp
	}
	out.Accounts = make([]domain.Account, len(in.Accounts))
	for i, a := range in.Accounts {
		cp := a
		if a.Target != nil {
			t := *a.Target
			if a.Target.ChainID != nil {
				v := *a.Target.ChainID
				t.ChainID = &v
			}
			cp.Target = &t
		}
		out.Accounts[i] = cp
	}
	out.Chains = make([]domain.Chain, len(in.Chains))
	for i, c := range in.Chains {
		cp := c
		cp.Hops = append([]domain.NodeKey(nil), c.Hops...)
		if c.Candidates != nil {
			cp.Candidates = make([]domain.ChainCandidate, len(c.Candidates))
			for j, cand := range c.Candidates {
				cc := cand
				cc.Hops = append([]domain.NodeKey(nil), cand.Hops...)
				cc.Health = cloneChainCandidateHealth(cand.Health)
				cp.Candidates[j] = cc
			}
		}
		out.Chains[i] = cp
	}
	out.Zones = append([]domain.Zone(nil), in.Zones...)
	out.Nodes = make([]domain.NodeRoute, len(in.Nodes))
	for i, n := range in.Nodes {
		cp := n
		cp.SourceIDs = append([]int64(nil), n.SourceIDs...)
		cp.Tags = append([]string(nil), n.Tags...)
		out.Nodes[i] = cp
	}
	return out
}

func cloneFilter(f domain.Filter) domain.Filter {
	out := domain.Filter{
		Countries:        append([]string(nil), f.Countries...),
		ExcludeCountries: append([]string(nil), f.ExcludeCountries...),
		Protocols:        append([]string(nil), f.Protocols...),
		SourceIDs:        append([]int64(nil), f.SourceIDs...),
		Tags:             append([]string(nil), f.Tags...),
		IPFamilies:       append([]string(nil), f.IPFamilies...),
		QualityTiers:     append([]domain.NodeTier(nil), f.QualityTiers...),
		RequiredServices: append([]string(nil), f.RequiredServices...),
	}
	// Every filter axis must be copied here: a dropped axis silently widens the
	// entry's candidate set at routing time.
	if f.MaxLatencyMS != nil {
		v := *f.MaxLatencyMS
		out.MaxLatencyMS = &v
	}
	return out
}

// ---------------------------------------------------------------------------
// Entry authentication ports (implement entry.PolicyView)
// ---------------------------------------------------------------------------

// EntryRequiresAuth reports whether the entry exists and is enabled, and
// whether its mode requires username/password authentication: sticky and
// specify require credentials; random and chain accept anonymous clients.
func (m *Manager) EntryRequiresAuth(entryID int64) (exists bool, required bool) {
	p := m.policy.Load()
	if p == nil {
		return false, false
	}
	e, ok := p.EntryByID(entryID)
	if !ok || !e.Enabled {
		return false, false
	}
	return true, entryRequiresAuth(e.Mode)
}

func entryRequiresAuth(mode domain.EntryMode) bool {
	return mode == domain.EntryModeSticky || mode == domain.EntryModeSpecify
}

// AccountPassword returns the expected password for an enabled account of an
// entry. The account must exist and be enabled in the current policy snapshot;
// the password itself is read live through the Credentials callback so that
// rotation takes effect immediately.
func (m *Manager) AccountPassword(entryID int64, username string) (string, bool) {
	p := m.policy.Load()
	if p == nil {
		return "", false
	}
	e, ok := p.EntryByID(entryID)
	if !ok || !e.Enabled {
		return "", false
	}
	if _, ok := domain.ResolveAccount(p.Accounts, entryID, username); !ok {
		return "", false
	}
	if m.opts.Credentials == nil {
		return "", false
	}
	return m.opts.Credentials(entryID, username)
}

// ---------------------------------------------------------------------------
// Engine reconciliation
// ---------------------------------------------------------------------------

func (m *Manager) normalizeSpec(spec domain.EngineSpec) (domain.EngineSpec, string, error) {
	spec = cloneEngineSpec(spec)
	if m.builder != nil {
		if spec.BuilderVersion == "" {
			spec.BuilderVersion = m.builder.BuilderVersion()
		}
		if spec.SingBoxVersion == "" {
			spec.SingBoxVersion = m.builder.SingBoxVersion()
		}
	}
	canon, err := domain.CanonicalizeEngineSpec(spec)
	if err != nil {
		return domain.EngineSpec{}, "", err
	}
	hash, err := domain.EngineHash(canon)
	if err != nil {
		return domain.EngineSpec{}, "", err
	}
	return canon, hash, nil
}

// RequestReconcile queues a desired engine spec. Calls are coalesced with a
// debounce (default 300ms) and builds are single-flight; a build failure keeps
// the old engine active and is retried with exponential backoff
// (retry_base..retry_max). The latest request wins: a request for the active
// hash replaces a queued or retrying build of another target, while a request
// for the target whose timer is already armed leaves that timer and its
// backoff untouched. Requesting the currently active hash with nothing queued
// is a no-op after the debounce expires.
func (m *Manager) RequestReconcile(spec domain.EngineSpec) {
	if m.closed.Load() {
		return
	}
	cp := cloneEngineSpec(spec)
	m.wantMu.Lock()
	m.want = &cp
	m.reconcilePending.Store(true)
	m.wantMu.Unlock()
	select {
	case m.wake <- struct{}{}:
	default:
	}
}

func (m *Manager) takeWant() (domain.EngineSpec, bool) {
	m.wantMu.Lock()
	defer m.wantMu.Unlock()
	if m.want == nil {
		return domain.EngineSpec{}, false
	}
	spec := *m.want
	m.want = nil
	return spec, true
}

// Apply builds spec synchronously (single-flight with the debounced worker)
// and swaps it in as the active generation. On success the previous generation
// is retired (drained, then closed); on failure the previous generation stays
// active and an engine_build_failed event is emitted.
func (m *Manager) Apply(ctx context.Context, spec domain.EngineSpec) (app.EngineStatus, error) {
	if m.closed.Load() {
		return m.Status(), codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	canon, hash, err := m.normalizeSpec(spec)
	if err != nil {
		return m.Status(), err
	}
	if ctx == nil {
		ctx = context.Background()
	}
	st, ev, err := m.applyOnce(ctx, canon, hash)
	if ev != nil {
		m.emit(*ev)
	}
	if err != nil {
		return st, err
	}
	return st, nil
}

func (m *Manager) applyOnce(ctx context.Context, spec domain.EngineSpec, hash string) (app.EngineStatus, *EngineEvent, error) {
	m.buildMu.Lock()
	defer m.buildMu.Unlock()
	if m.closed.Load() {
		return m.Status(), nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if h := m.active.Load(); h != nil && h.hash == hash && !h.IsClosed() {
		// The requested target is already the active generation, so no build
		// is needed. A previous build failure for another target can still
		// leave the status in failed even though this generation keeps
		// serving (retreating from B back to A). Restore the ready state
		// here, in the single place every reconcile passes through (a queued
		// request and a retry timer both reach applyOnce), instead of
		// skipping before applyOnce: a skip there would clear pending but
		// leave the stale failure and LastError behind.
		m.statusMu.Lock()
		if m.status.State == EngineStateFailed {
			now := m.opts.Now()
			m.status.State = EngineStateReady
			m.status.Hash = h.hash
			m.status.Outbounds = len(h.spec.Outbounds)
			m.status.LastError = ""
			m.status.Since = &now
		}
		m.statusMu.Unlock()
		return m.Status(), nil, nil
	}
	if m.builder == nil {
		err := errors.New("no engine builder configured")
		st := m.recordBuildFailure(hash, err)
		return st, &EngineEvent{Type: EventEngineBuildFailed, At: m.opts.Now(), Hash: hash, Error: err.Error()},
			codedError(app.CodeEngineBuildFailed, err.Error(), nil)
	}

	m.beginBuild()
	m.building.Store(true)
	eng, err := m.builder.Build(ctx, spec)
	m.building.Store(false)
	if err != nil {
		st := m.recordBuildFailure(hash, err)
		ev := &EngineEvent{Type: EventEngineBuildFailed, At: m.opts.Now(), Hash: hash, Error: err.Error()}
		return st, ev, engineBuildError(err)
	}
	if m.closed.Load() {
		_ = eng.Close()
		return m.Status(), nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}

	h := newEngineHandle(spec, hash, eng, m.opts.DrainTimeout, m.opts.Now)
	old := m.active.Swap(h)
	// A new generation may expose different candidate outbound tags. Refresh
	// the runtime selection state against it without reporting an event; the
	// app's next evaluation reports the real transition.
	m.recomputeNodeChainSelections()
	// A successful switch of the active generation changes the outbound tags
	// (and therefore effective paths) every decision reads.
	m.obsGen.Add(1)
	prevHash := ""
	if old != nil {
		prevHash = old.hash
		old.retire()
	}
	st := m.recordBuildReady(hash, len(spec.Outbounds))
	ev := &EngineEvent{
		Type:      EventEngineRebuilt,
		At:        m.opts.Now(),
		Hash:      hash,
		PrevHash:  prevHash,
		Outbounds: len(spec.Outbounds),
	}
	return st, ev, nil
}

func engineBuildError(err error) error {
	ae := app.NewError(app.CodeEngineBuildFailed, err.Error())
	ae.Cause = err
	return ae
}

func (m *Manager) beginBuild() {
	m.statusMu.Lock()
	defer m.statusMu.Unlock()
	now := m.opts.Now()
	h := m.active.Load()
	next := m.status
	next.State = EngineStateBuilding
	next.LastError = ""
	next.Since = &now
	if h != nil {
		next.Hash = h.hash
		next.Outbounds = len(h.spec.Outbounds)
	}
	m.status = next
}

func (m *Manager) recordBuildReady(hash string, outbounds int) app.EngineStatus {
	m.statusMu.Lock()
	defer m.statusMu.Unlock()
	now := m.opts.Now()
	m.status.Generation++
	m.status.State = EngineStateReady
	m.status.Hash = hash
	m.status.Outbounds = outbounds
	m.status.LastError = ""
	m.status.Since = &now
	return copyStatus(m.status)
}

func (m *Manager) recordBuildFailure(hash string, err error) app.EngineStatus {
	m.statusMu.Lock()
	defer m.statusMu.Unlock()
	now := m.opts.Now()
	h := m.active.Load()
	m.status.State = EngineStateFailed
	if h != nil {
		m.status.Hash = h.hash
		m.status.Outbounds = len(h.spec.Outbounds)
	} else if hash == "" {
		m.status.Hash = ""
		m.status.Outbounds = 0
	}
	m.status.LastError = err.Error()
	m.status.Since = &now
	return copyStatus(m.status)
}

func copyStatus(st app.EngineStatus) app.EngineStatus {
	if st.Since != nil {
		t := *st.Since
		st.Since = &t
	}
	return st
}

// Status returns a copy of the current engine status.
func (m *Manager) Status() app.EngineStatus {
	m.statusMu.Lock()
	defer m.statusMu.Unlock()
	st := copyStatus(m.status)
	// Pending comes from the runtime's one reconcile flag (reconcilePending),
	// sampled into the snapshot so the app can tell an idle matching
	// generation from one that still has another target queued, building or
	// waiting to retry.
	st.Pending = m.reconcilePending.Load()
	return st
}

func (m *Manager) emit(ev EngineEvent) {
	if m.opts.OnEvent == nil {
		return
	}
	m.opts.OnEvent(ev)
}

func (m *Manager) reconcileLoop() {
	defer close(m.workerDone)
	var (
		timer       *time.Timer
		timerC      <-chan time.Time
		desired     domain.EngineSpec
		desiredSet  bool
		desiredHash string
		retryDelay  time.Duration
	)
	stopTimer := func() {
		if timer != nil {
			timer.Stop()
			timer = nil
			timerC = nil
		}
	}
	startTimer := func(d time.Duration) {
		stopTimer()
		timer = time.NewTimer(d)
		timerC = timer.C
	}
	for {
		select {
		case <-m.ctx.Done():
			stopTimer()
			return
		case <-m.wake:
			if m.closed.Load() {
				stopTimer()
				return
			}
			raw, ok := m.takeWant()
			if !ok {
				// An empty wake carries no target. It must not clear the
				// pending flag: a debounce/retry timer or an in-flight build
				// can still own a target. Only clearReconcilePendingIfIdle
				// clears the flag, atomically with observing an empty want
				// queue under wantMu.
				continue
			}
			canon, hash, err := m.normalizeSpec(raw)
			if err != nil {
				// Invalid desired spec: record failure, do not retry until a
				// new request arrives.
				st := m.recordBuildFailure("", err)
				_ = st
				m.emit(EngineEvent{Type: EventEngineBuildFailed, At: m.opts.Now(), Error: err.Error()})
				desiredSet = false
				retryDelay = 0
				m.clearReconcilePendingIfIdle()
				stopTimer()
				continue
			}
			// A request for the target that already has a timer armed leaves
			// that timer untouched. The armed timer always belongs to
			// desiredHash, and retryDelay is non-zero exactly while a failed
			// target's backoff is in effect (a new target resets it below).
			// Skipping here therefore keeps both the retry deadline and the
			// backoff: re-arming a fresh debounce and resetting retryDelay
			// let repeated identical requests force a build every Debounce
			// instead of respecting RetryBase..RetryMax. For a debounce timer
			// the target is already scheduled, so the new request adds
			// nothing. timer == nil means no target is scheduled right now
			// (idle after a successful build, or a build in flight when this
			// request arrived), so the request is always recorded below even
			// when its hash equals desiredHash. desired/desiredHash outlive a
			// successful build; recording the request is what runs it through
			// applyOnce, which clears the pending flag and restores a failed
			// generation when the active hash already matches. Keying the skip
			// on desiredHash alone would skip such a request and leave pending
			// stuck true.
			if desiredSet && timer != nil && desiredHash == hash {
				continue
			}
			desired = canon
			desiredHash = hash
			desiredSet = true
			retryDelay = 0
			startTimer(m.opts.Debounce)
		case <-timerC:
			timer = nil
			timerC = nil
			if !desiredSet {
				continue
			}
			_, ev, err := m.applyOnce(m.ctx, desired, desiredHash)
			if ev != nil {
				m.emit(*ev)
			}
			if m.closed.Load() || m.ctx.Err() != nil {
				return
			}
			if err != nil {
				if retryDelay == 0 {
					retryDelay = m.opts.RetryBase
				}
				m.reconcilePending.Store(true)
				startTimer(retryDelay)
				retryDelay *= 2
				if retryDelay > m.opts.RetryMax {
					retryDelay = m.opts.RetryMax
				}
			} else {
				retryDelay = 0
				m.clearReconcilePendingIfIdle()
			}
		}
	}
}

// clearReconcilePendingIfIdle clears the pending flag only when no newer
// desired spec has been queued while the build was running. Observing the
// empty want queue and storing the flag happen under wantMu, the same lock
// RequestReconcile holds while it sets want and the flag, so a concurrent
// request can never have its flag erased by a stale observation.
func (m *Manager) clearReconcilePendingIfIdle() {
	m.wantMu.Lock()
	if m.want == nil {
		m.reconcilePending.Store(false)
	}
	m.wantMu.Unlock()
}

// Close stops the reconcile worker, force-closes the active engine (and all
// tracked connections) and releases its resources. It is idempotent.
func (m *Manager) Close() error {
	var closeErr error
	m.closeOnce.Do(func() {
		m.closed.Store(true)
		m.cancel()
		m.statusMu.Lock()
		now := m.opts.Now()
		m.status.State = EngineStateDraining
		m.status.Since = &now
		m.statusMu.Unlock()
		<-m.workerDone

		m.buildMu.Lock()
		h := m.active.Swap(nil)
		m.buildMu.Unlock()
		if h != nil {
			closeErr = h.forceClose()
		}
		m.statusMu.Lock()
		now = m.opts.Now()
		m.status.State = EngineStateEmpty
		m.status.Hash = ""
		m.status.Outbounds = 0
		m.status.LastError = ""
		m.status.Since = &now
		m.statusMu.Unlock()
	})
	return closeErr
}

// ---------------------------------------------------------------------------
// Dial paths
// ---------------------------------------------------------------------------

func (m *Manager) rotateNext(entryID int64) uint64 {
	m.rotateMu.Lock()
	c := m.rotate[entryID]
	if c == nil {
		c = &atomic.Uint64{}
		m.rotate[entryID] = c
	}
	m.rotateMu.Unlock()
	return c.Add(1) - 1
}

func (m *Manager) nodeLoad(key domain.NodeKey) *atomic.Int64 {
	if v, ok := m.loads.Load(key); ok {
		return v.(*atomic.Int64)
	}
	c := &atomic.Int64{}
	actual, _ := m.loads.LoadOrStore(key, c)
	return actual.(*atomic.Int64)
}

func (m *Manager) addLoad(key domain.NodeKey, delta int64) {
	if key == "" {
		return
	}
	m.nodeLoad(key).Add(delta)
}

func (m *Manager) acquireActive() (*EngineHandle, error) {
	h := m.active.Load()
	if h == nil {
		return nil, nil
	}
	if !h.Acquire() {
		return nil, nil
	}
	return h, nil
}

// Dial routes a connection for entryID as username through the active engine
// and tracks the connection on that engine generation. Domain destinations are
// forwarded unchanged (FQDN preserved).
func (m *Manager) Dial(ctx context.Context, entryID int64, username, network, host string, port uint16) (net.Conn, error) {
	conn, _, err := m.DialWithRoute(ctx, entryID, username, network, host, port)
	return conn, err
}

// DialWithRoute is Dial plus the routing decision behind it. Entry listeners
// use the route to describe the connection (node/chain/country) without
// duplicating the routing logic.
func (m *Manager) DialWithRoute(ctx context.Context, entryID int64, username, network, host string, port uint16) (net.Conn, domain.DialRoute, error) {
	if m.closed.Load() {
		return nil, domain.DialRoute{}, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if network == "" {
		network = "tcp"
	}
	h, err := m.acquireActive()
	if err != nil {
		return nil, domain.DialRoute{}, err
	}
	decision, derr := m.decideWith(h, entryID, username)
	if derr != nil {
		if h != nil {
			h.Release()
		}
		return nil, domain.DialRoute{}, derr
	}
	if h == nil {
		// decideWith returns an unavailable error when no engine is active;
		// this is a defensive fallback.
		return nil, domain.DialRoute{}, codedError(app.CodeNoAvailableNode, "engine not ready", ErrNoAvailableNode)
	}
	conn, err := h.engine.DialContext(ctx, decision.Tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, domain.DialRoute{}, err
	}
	m.addLoad(decision.Node, 1)
	route := domain.DialRoute{
		NodeKey: decision.Node,
		ChainID: decision.ChainID,
		PathKey: decision.PathKey,
		Tag:     decision.Tag,
		Managed: decision.Managed,
		Hops:    append([]domain.NodeKey(nil), decision.Hops...),
	}
	if p := m.policy.Load(); p != nil {
		if nodeRoute, ok := findNodeRoute(p.Nodes, decision.Node); ok {
			route.Country = nodeRoute.EffectiveCountry()
		}
	}
	return h.track(conn, func() { m.addLoad(decision.Node, -1) }), route, nil
}

// DialChainCandidate dials one auto/node-chain candidate's terminal outbound
// on the active engine generation. Unlike DialTag it verifies that the
// generation's tag still carries the candidate's path identity, so a probe
// scheduled for a new path never measures a slot reused by an older
// generation while a rebuild is pending. It is the probe adapter's
// ChainCandidate dialer when available.
func (m *Manager) DialChainCandidate(ctx context.Context, chainID int64, pathKey, tag, network, host string, port uint16) (net.Conn, error) {
	if m.closed.Load() {
		return nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if network == "" {
		network = "tcp"
	}
	h, err := m.acquireActive()
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, codedError(app.CodeTargetUnavailable, "engine not ready", ErrTargetUnavailable)
	}
	tags := newOutboundView(h)
	if !tags.tagMatches(tag, pathKey) {
		h.Release()
		return nil, codedError(app.CodeTargetUnavailable, "candidate outbound not available in the active engine generation", ErrTargetUnavailable)
	}
	conn, err := h.engine.DialContext(ctx, tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, err
	}
	return h.Track(conn), nil
}

// DialTag dials an explicit outbound tag on the active engine, bypassing
// routing decisions. Used by probes and diagnostics.
func (m *Manager) DialTag(ctx context.Context, tag, network, host string, port uint16) (net.Conn, error) {
	if m.closed.Load() {
		return nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if network == "" {
		network = "tcp"
	}
	h, err := m.acquireActive()
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, codedError(app.CodeTargetUnavailable, "engine not ready", ErrTargetUnavailable)
	}
	if !h.engine.HasTag(tag) {
		h.Release()
		return nil, codedError(app.CodeTargetUnavailable, "outbound not available", ErrTargetUnavailable)
	}
	conn, err := h.engine.DialContext(ctx, tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, err
	}
	return h.Track(conn), nil
}

// DialNode dials a specific node's outbound directly (no health/filter gate;
// intended for probing so down nodes can recover).
func (m *Manager) DialNode(ctx context.Context, key domain.NodeKey, network, host string, port uint16) (net.Conn, error) {
	if m.closed.Load() {
		return nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if network == "" {
		network = "tcp"
	}
	h, err := m.acquireActive()
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, codedError(app.CodeTargetUnavailable, "engine not ready", ErrTargetUnavailable)
	}
	tag := NodeTag(key)
	if !h.engine.HasTag(tag) {
		h.Release()
		return nil, codedError(app.CodeTargetUnavailable, "node outbound not available", ErrTargetUnavailable)
	}
	conn, err := h.engine.DialContext(ctx, tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, err
	}
	m.addLoad(key, 1)
	return h.track(conn, func() { m.addLoad(key, -1) }), nil
}

// DialChain dials a chain's terminal outbound directly (intended for probing
// a chain as a whole). It requires the chain to exist, be enabled, have valid
// hops and all hop outbounds present; it does not gate on health.
func (m *Manager) DialChain(ctx context.Context, chainID int64, network, host string, port uint16) (net.Conn, error) {
	if m.closed.Load() {
		return nil, codedError(app.CodeInternal, "runtime closed", ErrClosed)
	}
	if network == "" {
		network = "tcp"
	}
	p := m.policy.Load()
	if p == nil {
		return nil, codedError(app.CodeChainUnavailable, "policy not loaded", ErrChainUnavailable)
	}
	h, err := m.acquireActive()
	if err != nil {
		return nil, err
	}
	if h == nil {
		return nil, codedError(app.CodeChainUnavailable, "engine not ready", ErrChainUnavailable)
	}
	chain, ok := p.ChainByID(chainID)
	if !ok || !chain.Enabled {
		h.Release()
		return nil, codedError(app.CodeChainUnavailable, "chain unavailable", ErrChainUnavailable)
	}
	if err := domain.ValidateChainHops(chain.Hops); err != nil {
		h.Release()
		return nil, codedError(app.CodeChainUnavailable, err.Error(), ErrChainUnavailable)
	}
	tags := newOutboundView(h)
	if !tags.fixedChainReady(chain) {
		h.Release()
		return nil, codedError(app.CodeChainUnavailable, "chain outbound not built", ErrChainUnavailable)
	}
	tag := domain.ChainTerminalTag(chainID, len(chain.Hops))
	last := chain.Hops[len(chain.Hops)-1]
	conn, err := h.engine.DialContext(ctx, tag, network, Dest{Host: host, Port: port})
	if err != nil {
		h.Release()
		return nil, err
	}
	m.addLoad(last, 1)
	return h.track(conn, func() { m.addLoad(last, -1) }), nil
}

// ActiveHandle returns the current active engine generation, or nil.
func (m *Manager) ActiveHandle() *EngineHandle { return m.active.Load() }

// ---------------------------------------------------------------------------
// Routing decisions
// ---------------------------------------------------------------------------

// Decide resolves the route for entryID/username using the live policy, health
// and quality snapshots and the active engine's outbound tags. It reads the
// published indexes directly: a connection never copies the quality table.
func (m *Manager) Decide(entryID int64, username string) (RouteDecision, error) {
	return m.decideWith(m.active.Load(), entryID, username)
}

func (m *Manager) decideWith(h *EngineHandle, entryID int64, username string) (RouteDecision, error) {
	return m.decideWithRetry(h, entryID, username, true)
}

// decideWithRetry is the single decision path. allowRetry is true for the
// first attempt of a connection decision: when a failover-managed specify
// account's committed target is gated or unusable, the notifier is invoked at
// most once and the decision is re-run once with freshly loaded state.
// allowRetry=false on the second pass guarantees the notifier can never loop.
func (m *Manager) decideWithRetry(h *EngineHandle, entryID int64, username string, allowRetry bool) (RouteDecision, error) {
	p := m.policy.Load()
	if p == nil {
		return RouteDecision{}, codedError(app.CodeTargetUnavailable, "policy not loaded", ErrTargetUnavailable)
	}
	entry, ok := p.EntryByID(entryID)
	if !ok || !entry.Enabled {
		return RouteDecision{}, codedError(app.CodeTargetUnavailable, "entry unavailable", ErrTargetUnavailable)
	}
	var health domain.HealthIndex
	if hp := m.health.Load(); hp != nil {
		health = *hp
	}
	var quality domain.QualityIndex
	if qp := m.quality.Load(); qp != nil {
		// The published index is immutable; reading it here (instead of going
		// through Quality(), which copies) keeps a connection decision O(1) in
		// table size.
		quality = *qp
	}
	services := m.Services()
	now := m.opts.Now()
	tags := newOutboundView(h)
	var (
		reachOnce sync.Once
		reachable map[domain.NodeKey]bool
	)
	reach := func() map[domain.NodeKey]bool {
		reachOnce.Do(func() { reachable = m.nodeAccessReachable(p, health, tags) })
		return reachable
	}
	// The effective path of every node is computed at most once per decision
	// (against the acquired engine handle), so candidate selection and the
	// effective-path latency gate read one consistent snapshot.
	var (
		effectiveOnce sync.Once
		effective     map[domain.NodeKey]domain.EffectivePathObservation
	)
	effectivePaths := func() map[domain.NodeKey]domain.EffectivePathObservation {
		effectiveOnce.Do(func() {
			effective = m.effectivePathsFor(p, health, tags, now)
		})
		return effective
	}
	candidates := func() []domain.NodeKey {
		eff := effectivePaths()
		all := domain.SelectEntryCandidates(p.Nodes, health, quality, services, eff, entry.Filter, now)
		out := make([]domain.NodeKey, 0, len(all))
		for _, k := range all {
			// A managed path's outbounds were already verified by the selection
			// that produced the effective path; a direct landing still needs
			// its own node outbound in the active generation.
			if eff[k].Managed || tags.hasTag(NodeTag(k)) {
				out = append(out, k)
			}
		}
		return out
	}
	// When an ordinary entry has no candidate at all, record bounded
	// exploration demand for nodes matching every non-path filter axis that
	// were excluded only because their path is unusable. The connection itself
	// is still refused; once a managed path produces a fresh end-to-end
	// success the landing becomes reachable and routing picks it up.
	exploreOnEmpty := func() {
		m.recordExplorationDemand(entryID, p, health, quality, services, effectivePaths(), entry.Filter, tags, now)
	}

	switch entry.Mode {
	case domain.EntryModeRandom:
		cands := candidates()
		if len(cands) == 0 {
			exploreOnEmpty()
			return RouteDecision{}, codedError(app.CodeNoAvailableNode, "no available node", ErrNoAvailableNode)
		}
		var (
			key domain.NodeKey
			ok  bool
		)
		switch entry.Strategy {
		case domain.StrategyRotate:
			key, ok = domain.RotatePick(m.rotateNext(entryID), cands)
		case domain.StrategyLeastConn:
			active := make(map[domain.NodeKey]int, len(cands))
			for _, k := range cands {
				active[k] = int(m.nodeLoad(k).Load())
			}
			key, ok = m.leastConnPick(cands, active)
		case domain.StrategyRandom, "":
			key, ok = m.randomPick(cands)
		default:
			return RouteDecision{}, domain.ErrInvalid
		}
		if !ok {
			return RouteDecision{}, codedError(app.CodeNoAvailableNode, "no available node", ErrNoAvailableNode)
		}
		d, err := m.resolveNodeAccess(p, health, tags, key)
		if err != nil {
			return RouteDecision{}, err
		}
		d.EntryID = entryID
		d.Mode = entry.Mode
		m.recordOrdinaryLandingDemand(p, d)
		return d, nil

	case domain.EntryModeSticky:
		cands := candidates()
		if len(cands) == 0 {
			exploreOnEmpty()
			return RouteDecision{}, codedError(app.CodeNoAvailableNode, "no available node", ErrNoAvailableNode)
		}
		key, ok := domain.StickyPick(entryID, username, cands)
		if !ok {
			return RouteDecision{}, codedError(app.CodeNoAvailableNode, "no available node", ErrNoAvailableNode)
		}
		d, err := m.resolveNodeAccess(p, health, tags, key)
		if err != nil {
			return RouteDecision{}, err
		}
		d.EntryID = entryID
		d.Mode = entry.Mode
		m.recordOrdinaryLandingDemand(p, d)
		return d, nil

	case domain.EntryModeSpecify:
		account, ok := domain.ResolveAccount(p.Accounts, entryID, username)
		if !ok || account.Target == nil {
			return RouteDecision{}, codedError(app.CodeTargetUnavailable, "account target unavailable", ErrTargetUnavailable)
		}
		target := account.Target
		switch target.Kind {
		case domain.TargetKindNode:
			// The landing node may be health-down on its direct probe while a
			// measured path sample proves it reachable; resolveNodeAccess owns
			// that decision and keeps the landing fixed.
			//
			// Auto-failover applies only to a custom specify port with a
			// published failover policy: its committed target may be gated by
			// the allocator (wait/deny) or unusable. System entries, entries
			// without a failover policy and chain targets stay strictly fixed
			// and ignore published gates.
			failover := entry.Failover != nil && entry.SystemSlot == ""
			var gate domain.AccountGate
			gated := false
			if failover {
				if g, ok := m.accountGate(entryID, username); ok && g.Status != "" && g.Status != domain.AccountGateAllow {
					gate = g
					gated = true
				}
			}
			pathUsable := false
			if !gated {
				pathUsable = nodeRouteUsable(p.Nodes, health, target.NodeKey) || reach()[target.NodeKey]
				if pathUsable && !tags.hasTag(NodeTag(target.NodeKey)) && !reach()[target.NodeKey] {
					pathUsable = false
				}
			}
			serviceBlocked := false
			if len(entry.Filter.RequiredServices) > 0 {
				route, ok := findNodeRoute(p.Nodes, target.NodeKey)
				if !ok || !services.RequiredPassAt(target.NodeKey, route, entry.Filter.RequiredServices, now, domain.ReachabilityResultTTL) {
					serviceBlocked = true
				}
			}
			if gated || serviceBlocked || !pathUsable {
				if failover && allowRetry && m.notifyAccountUnavailable(entryID, username) {
					// The notifier ran the allocation pass and may have
					// committed a new binding, refreshed health or flipped the
					// gate to allow. Re-run the decision once against freshly
					// loaded policy/health/gates; never loop and never call
					// the notifier again.
					return m.decideWithRetry(h, entryID, username, false)
				}
				if gated {
					return RouteDecision{}, codedError(app.CodeTargetUnavailable, gateUnavailableDetail(gate), ErrTargetUnavailable)
				}
				if serviceBlocked {
					return RouteDecision{}, codedError(app.CodeTargetUnavailable, "required service evidence is missing or stale", ErrTargetUnavailable)
				}
				return RouteDecision{}, codedError(app.CodeTargetUnavailable, "target node unavailable", ErrTargetUnavailable)
			}
			d, err := m.resolveNodeAccess(p, health, tags, target.NodeKey)
			if err != nil {
				return RouteDecision{}, err
			}
			d.EntryID = entryID
			d.Mode = entry.Mode
			m.recordOrdinaryLandingDemand(p, d)
			return d, nil
		case domain.TargetKindChain:
			if target.ChainID == nil {
				return RouteDecision{}, codedError(app.CodeTargetUnavailable, "target chain unavailable", ErrTargetUnavailable)
			}
			d, err := m.resolveChainTarget(p, health, tags, *target.ChainID, autoChainSelectionKey(entryID, username, true, *target.ChainID))
			if err != nil {
				return RouteDecision{}, err
			}
			d.EntryID = entryID
			d.Mode = entry.Mode
			return d, nil
		default:
			return RouteDecision{}, codedError(app.CodeTargetUnavailable, "unknown target kind", ErrTargetUnavailable)
		}

	case domain.EntryModeChain:
		if entry.ChainID == nil || *entry.ChainID <= 0 {
			return RouteDecision{}, codedError(app.CodeChainUnavailable, "entry has no chain", ErrChainUnavailable)
		}
		d, err := m.resolveChainTarget(p, health, tags, *entry.ChainID, autoChainSelectionKey(entryID, username, false, *entry.ChainID))
		if err != nil {
			return RouteDecision{}, err
		}
		d.EntryID = entryID
		d.Mode = entry.Mode
		return d, nil
	}
	return RouteDecision{}, domain.ErrInvalid
}

func autoChainSelectionKey(entryID int64, username string, specify bool, chainID int64) string {
	if specify {
		return fmt.Sprintf("s:%d:%s:%d", entryID, username, chainID)
	}
	return fmt.Sprintf("e:%d:%d", entryID, chainID)
}

// notifyAccountUnavailable invokes the registered failover notifier
// synchronously and without any runtime lock held, so the callback may publish
// a new policy/health/gate snapshot. It reports whether the caller may
// re-decide once. A missing notifier means "not retried".
func (m *Manager) notifyAccountUnavailable(entryID int64, username string) bool {
	fn := m.accountUnavailableNotifier()
	if fn == nil {
		return false
	}
	return fn(entryID, username)
}

// gateUnavailableDetail is the target-unavailable detail of a gated account:
// the gate's own detail when present, otherwise its reason/status.
func gateUnavailableDetail(gate domain.AccountGate) string {
	if d := strings.TrimSpace(gate.Detail); d != "" {
		return d
	}
	if r := strings.TrimSpace(string(gate.Reason)); r != "" {
		return fmt.Sprintf("account target %s: %s", gate.Status, r)
	}
	if s := strings.TrimSpace(string(gate.Status)); s != "" {
		return "account target " + s
	}
	return "target node unavailable"
}

func (m *Manager) resolveChainTarget(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, chainID int64, selectionKey string) (RouteDecision, error) {
	chain, ok := p.ChainByID(chainID)
	if !ok {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain unavailable", ErrChainUnavailable)
	}
	switch chain.Mode {
	case domain.ChainModeAuto:
		return m.resolveAutoChain(p, health, tags, chain, selectionKey)
	case domain.ChainModeNode:
		return m.resolveNodeChain(p, health, tags, chain)
	}
	return m.resolveChain(p, health, tags, chainID)
}

func (m *Manager) resolveAutoChain(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, chain domain.Chain, selectionKey string) (RouteDecision, error) {
	if !chain.Enabled {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain unavailable", ErrChainUnavailable)
	}
	if len(chain.Candidates) == 0 {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "auto chain has no candidates", ErrChainUnavailable)
	}
	eligible := make([]domain.ChainCandidate, 0, len(chain.Candidates))
	for _, cand := range chain.Candidates {
		if !cand.Active || len(cand.Hops) == 0 {
			continue
		}
		if tags.candidateReady(chain.ID, cand) {
			eligible = append(eligible, cand)
		}
	}
	if len(eligible) == 0 {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "auto chain outbounds not built", ErrChainUnavailable)
	}
	current := m.currentAutoPath(selectionKey)
	pathHealth := m.PathHealth()
	for _, cand := range eligible {
		if _, ok := pathHealth[cand.PathKey]; ok {
			continue
		}
		if cand.Health.State != "" || cand.Health.SampleCount > 0 || cand.Health.EWMAms > 0 || cand.Health.LatencyMS != nil {
			pathHealth[cand.PathKey] = cand.Health
		}
	}
	chosen, ok := domain.PickAutoChainCandidateAt(eligible, pathHealth, p.Nodes, health, current, m.AutoChainTolerance(), m.opts.Now(), m.candidateSampleTTL())
	if !ok {
		m.clearAutoPath(selectionKey)
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "auto chain has no usable candidate", ErrChainUnavailable)
	}
	m.setAutoPath(selectionKey, chosen.PathKey)
	last := chosen.Hops[len(chosen.Hops)-1]
	return RouteDecision{
		Tag:           domain.AutoChainTerminalTag(chain.ID, chosen.Slot, len(chosen.Hops)),
		Node:          last,
		ChainID:       chain.ID,
		CandidateSlot: chosen.Slot,
		PathKey:       chosen.PathKey,
	}, nil
}

func (m *Manager) currentAutoPath(key string) string {
	if key == "" {
		return ""
	}
	m.autoSelMu.Lock()
	defer m.autoSelMu.Unlock()
	return m.autoSel[key]
}

func (m *Manager) setAutoPath(key, pathKey string) {
	if key == "" {
		return
	}
	m.autoSelMu.Lock()
	m.autoSel[key] = pathKey
	m.autoSelMu.Unlock()
}

func (m *Manager) clearAutoPath(key string) {
	if key == "" {
		return
	}
	m.autoSelMu.Lock()
	delete(m.autoSel, key)
	m.autoSelMu.Unlock()
}

func findNodeRoute(routes []domain.NodeRoute, key domain.NodeKey) (domain.NodeRoute, bool) {
	for _, r := range routes {
		if r.Key == key {
			return r, true
		}
	}
	return domain.NodeRoute{}, false
}

func nodeRouteUsable(routes []domain.NodeRoute, health domain.HealthIndex, key domain.NodeKey) bool {
	r, ok := findNodeRoute(routes, key)
	if !ok || r.Disabled {
		return false
	}
	st := domain.HealthUnknown
	if health != nil {
		if v, ok := health[key]; ok && v.State != "" {
			st = v.State
		}
	}
	return st.Usable()
}

// resolveChain validates a chain for routing: enabled, 1..4 distinct hops,
// chain health not down, every hop node enabled and health usable, and every
// hop outbound present in the active engine. It returns the terminal tag.
func (m *Manager) resolveChain(p *domain.PolicySnapshot, health domain.HealthIndex, tags outboundView, chainID int64) (RouteDecision, error) {
	chain, ok := p.ChainByID(chainID)
	if !ok || !chain.Enabled {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain unavailable", ErrChainUnavailable)
	}
	if err := domain.ValidateChainHops(chain.Hops); err != nil {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, err.Error(), ErrChainUnavailable)
	}
	if !chain.Health.State.Usable() {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain health is down", ErrChainUnavailable)
	}
	for _, key := range chain.Hops {
		if !nodeRouteUsable(p.Nodes, health, key) {
			return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain hop node unavailable", ErrChainUnavailable)
		}
	}
	if !tags.fixedChainReady(chain) {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain outbound not built", ErrChainUnavailable)
	}
	last := chain.Hops[len(chain.Hops)-1]
	return RouteDecision{
		Tag:     domain.ChainTerminalTag(chainID, len(chain.Hops)),
		Node:    last,
		ChainID: chainID,
	}, nil
}

func (m *Manager) randomPick(cands []domain.NodeKey) (domain.NodeKey, bool) {
	if m.opts.Rand == nil {
		return domain.RandomPick(cands, nil)
	}
	m.rngMu.Lock()
	defer m.rngMu.Unlock()
	return domain.RandomPick(cands, m.opts.Rand)
}

func (m *Manager) leastConnPick(cands []domain.NodeKey, active map[domain.NodeKey]int) (domain.NodeKey, bool) {
	if m.opts.Rand == nil {
		return domain.LeastConnPick(cands, active, nil)
	}
	m.rngMu.Lock()
	defer m.rngMu.Unlock()
	return domain.LeastConnPick(cands, active, m.opts.Rand)
}
