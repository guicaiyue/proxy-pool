package runtime

import (
	"context"
	"errors"
	"fmt"
	"net"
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

	autoTolerance atomic.Int64
	autoSelMu     sync.Mutex
	autoSel       map[string]string
	nodeSelMu     sync.Mutex
	nodeSel       map[string]*nodeChainSelectionState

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

// NewManager creates a Manager and starts its debounced reconciliation worker.
// Call Close to stop it. builder must be non-nil for builds to succeed.
func NewManager(builder EngineBuilder, opts Options) *Manager {
	opts = opts.withDefaults()
	ctx, cancel := context.WithCancel(context.Background())
	m := &Manager{
		builder:    builder,
		opts:       opts,
		ctx:        ctx,
		cancel:     cancel,
		rotate:     make(map[int64]*atomic.Uint64),
		autoSel:    make(map[string]string),
		nodeSel:    make(map[string]*nodeChainSelectionState),
		wake:       make(chan struct{}, 1),
		workerDone: make(chan struct{}),
	}
	m.autoTolerance.Store(50)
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
// the node routes of the policy snapshot, the health index, the quality index
// and the node outbounds of the active engine generation. Health and quality
// are copies; the route slice is shared with the immutable policy snapshot. It
// never rebuilds the engine and never mutates published state.
func (m *Manager) RoutingView() app.RoutingView {
	p := m.policy.Load()
	view := app.RoutingView{Loaded: p != nil, Quality: m.Quality()}
	if hp := m.health.Load(); hp != nil {
		view.Health = cloneHealthIndex(*hp)
	}
	if p != nil {
		view.Nodes = p.Nodes
	}
	if outbounds, err := m.NodeOutbounds(); err == nil {
		view.Outbounds = outbounds
	}
	return view
}

// SetPathHealth atomically publishes auto-chain candidate measurements. It
// replaces the whole index and never triggers a box rebuild.
func (m *Manager) SetPathHealth(index domain.PathHealthIndex) {
	cp := clonePathHealthIndex(index)
	m.pathMu.Lock()
	m.pathHealth.Store(&cp)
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
}

// PathHealth returns a copy of the current candidate measurement index.
func (m *Manager) PathHealth() domain.PathHealthIndex {
	h := m.pathHealth.Load()
	if h == nil {
		return domain.PathHealthIndex{}
	}
	return clonePathHealthIndex(*h)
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
	}
	if p := m.policy.Load(); p != nil {
		if nodeRoute, ok := findNodeRoute(p.Nodes, decision.Node); ok {
			route.Country = nodeRoute.EffectiveCountry()
		}
	}
	return h.track(conn, func() { m.addLoad(decision.Node, -1) }), route, nil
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
	for i := range chain.Hops {
		if !h.engine.HasTag(domain.ChainTag(chainID, i)) {
			h.Release()
			return nil, codedError(app.CodeChainUnavailable, "chain outbound not built", ErrChainUnavailable)
		}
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
	hasTag := func(tag string) bool { return h != nil && h.engine.HasTag(tag) }
	candidates := func() []domain.NodeKey {
		all := domain.SelectCandidates(p.Nodes, health, quality, entry.Filter)
		out := make([]domain.NodeKey, 0, len(all))
		for _, k := range all {
			if hasTag(NodeTag(k)) {
				out = append(out, k)
			}
		}
		return out
	}

	switch entry.Mode {
	case domain.EntryModeRandom:
		cands := candidates()
		if len(cands) == 0 {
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
		return RouteDecision{EntryID: entryID, Mode: entry.Mode, Tag: NodeTag(key), Node: key}, nil

	case domain.EntryModeSticky:
		cands := candidates()
		if len(cands) == 0 {
			return RouteDecision{}, codedError(app.CodeNoAvailableNode, "no available node", ErrNoAvailableNode)
		}
		key, ok := domain.StickyPick(entryID, username, cands)
		if !ok {
			return RouteDecision{}, codedError(app.CodeNoAvailableNode, "no available node", ErrNoAvailableNode)
		}
		return RouteDecision{EntryID: entryID, Mode: entry.Mode, Tag: NodeTag(key), Node: key}, nil

	case domain.EntryModeSpecify:
		account, ok := domain.ResolveAccount(p.Accounts, entryID, username)
		if !ok || account.Target == nil {
			return RouteDecision{}, codedError(app.CodeTargetUnavailable, "account target unavailable", ErrTargetUnavailable)
		}
		target := account.Target
		switch target.Kind {
		case domain.TargetKindNode:
			if !nodeRouteUsable(p.Nodes, health, target.NodeKey) || !hasTag(NodeTag(target.NodeKey)) {
				return RouteDecision{}, codedError(app.CodeTargetUnavailable, "target node unavailable", ErrTargetUnavailable)
			}
			return RouteDecision{EntryID: entryID, Mode: entry.Mode, Tag: NodeTag(target.NodeKey), Node: target.NodeKey}, nil
		case domain.TargetKindChain:
			if target.ChainID == nil {
				return RouteDecision{}, codedError(app.CodeTargetUnavailable, "target chain unavailable", ErrTargetUnavailable)
			}
			d, err := m.resolveChainTarget(p, health, hasTag, *target.ChainID, autoChainSelectionKey(entryID, username, true, *target.ChainID))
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
		d, err := m.resolveChainTarget(p, health, hasTag, *entry.ChainID, autoChainSelectionKey(entryID, username, false, *entry.ChainID))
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

func (m *Manager) resolveChainTarget(p *domain.PolicySnapshot, health domain.HealthIndex, hasTag func(string) bool, chainID int64, selectionKey string) (RouteDecision, error) {
	chain, ok := p.ChainByID(chainID)
	if !ok {
		return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain unavailable", ErrChainUnavailable)
	}
	switch chain.Mode {
	case domain.ChainModeAuto:
		return m.resolveAutoChain(p, health, hasTag, chain, selectionKey)
	case domain.ChainModeNode:
		return m.resolveNodeChain(p, health, hasTag, chain)
	}
	return m.resolveChain(p, health, hasTag, chainID)
}

func (m *Manager) resolveAutoChain(p *domain.PolicySnapshot, health domain.HealthIndex, hasTag func(string) bool, chain domain.Chain, selectionKey string) (RouteDecision, error) {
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
		ok := true
		for i := range cand.Hops {
			if !hasTag(domain.AutoChainTag(chain.ID, cand.Slot, i)) {
				ok = false
				break
			}
		}
		if ok {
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
	chosen, ok := domain.PickAutoChainCandidate(eligible, pathHealth, p.Nodes, health, current, m.AutoChainTolerance())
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
func (m *Manager) resolveChain(p *domain.PolicySnapshot, health domain.HealthIndex, hasTag func(string) bool, chainID int64) (RouteDecision, error) {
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
	for i, key := range chain.Hops {
		if !nodeRouteUsable(p.Nodes, health, key) {
			return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain hop node unavailable", ErrChainUnavailable)
		}
		if !hasTag(domain.ChainTag(chainID, i)) {
			return RouteDecision{}, codedError(app.CodeChainUnavailable, "chain outbound not built", ErrChainUnavailable)
		}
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
