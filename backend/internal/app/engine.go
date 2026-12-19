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
func (s *EngineService) Reconcile(ctx context.Context) (EngineStatus, error) {
	if s.engine == nil {
		return EngineStatus{State: EngineStateEmpty}, InternalError("engine runtime is not configured", nil)
	}
	snap, err := s.catalog.BuildPolicy(ctx)
	if err != nil {
		return s.engine.Status(), err
	}
	configs, err := s.store.ListNodeConfigs(ctx)
	if err != nil {
		return s.engine.Status(), mapStoreErr(err)
	}
	settings, err := s.store.GetSettings(ctx)
	if err != nil {
		return s.engine.Status(), mapStoreErr(err)
	}
	s.engine.SetPolicy(snap)
	if health, herr := s.store.GetHealthIndex(ctx); herr == nil {
		s.engine.SetHealth(health)
	}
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
	if status.Hash == hash && status.State == EngineStateReady {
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
