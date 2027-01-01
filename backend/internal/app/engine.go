package app

import (
	"context"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// Engine state values reported in EngineStatus.State.
const (
	EngineStateEmpty    = "empty"
	EngineStateReady    = "ready"
	EngineStateBuilding = "building"
	EngineStateFailed   = "failed"
	EngineStateDraining = "draining"
)

// EngineService compiles and applies engine generations.
type EngineService struct {
	clock   Clock
	store   Store
	bus     EventBus
	engine  EngineRuntime
	catalog *CatalogService
}

// Status returns the current engine status.
func (s *EngineService) Status() EngineStatus {
	if s.engine == nil {
		return EngineStatus{State: EngineStateEmpty}
	}
	return s.engine.Status()
}

// Reconcile builds the desired EngineSpec from the current policy and node
// configs, compares its EngineHash with the active generation, and applies it
// only when it differs. Policy/health updates alone never reach Apply.
//
// The health and quality indexes are published before the build. Those two
// pushes are independent and never fail the reconcile: a failed read of either
// one leaves routing on the last snapshot it published, which is exactly what
// the stale quality state describes. Only build/apply failures are returned.
func (s *EngineService) Reconcile(ctx context.Context) (EngineStatus, error) {
	return s.reconcile(ctx, true)
}

// reconcile is Reconcile with an explicit choice of whether to publish the
// health and quality indexes. Refresh has just pushed both, so it passes false
// instead of reading them twice.
func (s *EngineService) reconcile(ctx context.Context, pushState bool) (EngineStatus, error) {
	if s.engine == nil {
		return EngineStatus{State: EngineStateEmpty}, InternalError("engine runtime is not configured", nil)
	}
	// The whole round is one publication: the policy build, the settings read,
	// SetPolicy, the exit snapshot, the independent health/quality pushes and
	// the spec hand-off (async enqueue or synchronous Apply) share the
	// catalog's publishMu with every other policy publisher. Holding it from
	// the policy read through the spec hand-off means no round can publish an
	// older snapshot after a newer one, and the spec is compiled from the same
	// policy and node configs that were published in this section. Nothing
	// called here re-enters a publisher (store reads and the runtime's
	// SetPolicy/SetHealth/SetQuality/BuildSpec/Apply/RequestReconcile and event
	// bus are all leaf calls), so the lock is not reentrant and cannot deadlock
	// with itself. The asynchronous RequestReconcile only queues a spec and
	// never blocks on a build; the synchronous Apply may block on the runtime's
	// own buildMu, and the event bus only persists and fans out events. The lock
	// only orders publications; it is released before this function returns, so
	// readers (Status, Snapshot, BuildPolicy, probes) and the runtime's
	// debounced worker never wait on it.
	s.catalog.publishMu.Lock()
	defer s.catalog.publishMu.Unlock()
	// One round supplies both the policy and the node configs the engine spec
	// is built from: the reconcile re-reads the catalog (a refresh may have run
	// in between), and that same build hands over the configs it just used
	// instead of reading the node table a second time.
	var limits relayLimits
	snap, configs, err := s.catalog.buildPolicyRound(ctx, &limits)
	if err != nil {
		return s.engine.Status(), err
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return s.engine.Status(), mapStoreErr(err)
	}
	s.engine.SetPolicy(snap)
	s.catalog.limited.Store(&limits)
	s.catalog.recordExitSnapshot(snap)
	if pushState {
		// Both concerns run even when the other one fails; their failures are
		// logged (rate-limited) and do not fail the reconcile.
		_ = s.catalog.pushHealth(ctx)
		_ = s.catalog.pushQuality(ctx)
	}
	return s.applySpec(ctx, snap, configs, settings)
}

// applySpec builds the engine spec for the current policy and applies it when
// its hash differs from the active generation.
func (s *EngineService) applySpec(ctx context.Context, snap domain.PolicySnapshot, configs []domain.NodeConfig, settings domain.Settings) (EngineStatus, error) {
	spec, err := s.engine.BuildSpec(EngineInput{Revision: snap.Revision, Policy: snap, Nodes: configs, Settings: &settings})
	if err != nil {
		status := s.engine.Status()
		publish(ctx, s.bus, s.clock, domain.EventEngineBuildFailed, map[string]any{
			"revision": snap.Revision,
			"error":    err.Error(),
		})
		return status, &Error{Code: CodeEngineBuildFailed, Detail: err.Error(), Cause: err}
	}
	hash, err := domain.EngineHash(spec)
	if err != nil {
		status := s.engine.Status()
		publish(ctx, s.bus, s.clock, domain.EventEngineBuildFailed, map[string]any{
			"revision": snap.Revision,
			"error":    err.Error(),
		})
		return status, &Error{Code: CodeEngineBuildFailed, Detail: err.Error(), Cause: err}
	}
	status := s.engine.Status()
	// Only an idle engine already carrying this exact hash is a no-op. A
	// ready active generation can still have a different target queued,
	// building or waiting to retry (for example A active while B waits out the
	// debounce); returning early then would drop this request and let B win.
	// The runtime reports that state through Pending, so a request for the
	// active hash still reaches the worker and cancels the queued target.
	if status.Hash == hash && status.State == EngineStateReady && !status.Pending {
		return status, nil
	}
	// Prefer the runtime's debounced single-flight reconciler when available:
	// it coalesces bursts and retries build failures with backoff while
	// keeping the previous engine active. The runtime publishes the resulting
	// engine.rebuilt / engine.build_failed events through its OnEvent hook, so
	// the app does not emit them on this path.
	if async, ok := s.engine.(RequestReconciler); ok {
		async.RequestReconcile(spec)
		return status, nil
	}
	status, err = s.engine.Apply(ctx, spec)
	if err != nil {
		publish(ctx, s.bus, s.clock, domain.EventEngineBuildFailed, map[string]any{
			"revision": snap.Revision,
			"hash":     hash,
			"error":    err.Error(),
		})
		return status, &Error{Code: CodeEngineBuildFailed, Detail: err.Error(), Cause: err}
	}
	status.Hash = hash
	publish(ctx, s.bus, s.clock, domain.EventEngineRebuilt, map[string]any{
		"revision":   snap.Revision,
		"hash":       hash,
		"generation": status.Generation,
		"outbounds":  status.Outbounds,
	})
	return status, nil
}
