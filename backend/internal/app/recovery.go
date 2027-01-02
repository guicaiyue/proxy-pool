package app

import (
	"context"
	"errors"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// NodeRecovery runs one ladder-probe goroutine per disabled node. A node enters
// recovery after consecutive probe failures set target_health.disabled_until.
// The goroutine sleeps until disabled_until, probes the node directly, clears
// the disable on success (and triggers Reconcile + policy/health refresh) or
// advances disabled_until along settings.node_probe_ladder_s on failure.
type NodeRecovery struct {
	clock      Clock
	store      Store
	probes     *ProbeService
	nodeAccess *NodeAccessService
	catalog    *CatalogService

	mu      sync.Mutex
	ctx     context.Context
	running map[domain.NodeKey]struct{}
	wg      sync.WaitGroup
	sleep   func(context.Context, time.Duration) bool
}

// NewNodeRecovery constructs a recovery manager. Run must be called with the
// daemon lifetime context before Ensure can start goroutines.
func NewNodeRecovery(clock Clock, store Store, probes *ProbeService, nodeAccess *NodeAccessService, catalog *CatalogService) *NodeRecovery {
	return &NodeRecovery{
		clock:      clock,
		store:      store,
		probes:     probes,
		nodeAccess: nodeAccess,
		catalog:    catalog,
		running:    make(map[domain.NodeKey]struct{}),
	}
}

// Run rebuilds goroutines for nodes whose disabled_until is set in the store
// and blocks until ctx is canceled, then waits for every goroutine to exit.
func (r *NodeRecovery) Run(ctx context.Context) {
	r.mu.Lock()
	r.ctx = ctx
	r.mu.Unlock()

	if health, err := r.store.GetHealthIndex(ctx); err == nil {
		for key, h := range health {
			if h.DisabledUntil != nil {
				r.Ensure(key)
			}
		}
	}
	<-ctx.Done()
	r.wg.Wait()

	r.mu.Lock()
	r.ctx = nil
	r.mu.Unlock()
}

// Ensure starts at most one recovery goroutine for key. Safe to call from
// probe paths; before Run starts it is a no-op (Run's startup scan catches up).
func (r *NodeRecovery) Ensure(key domain.NodeKey) {
	if r == nil || key == "" {
		return
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.ctx == nil || r.ctx.Err() != nil {
		return
	}
	if _, ok := r.running[key]; ok {
		return
	}
	r.running[key] = struct{}{}
	r.wg.Add(1)
	go func() {
		defer r.wg.Done()
		defer func() {
			r.mu.Lock()
			delete(r.running, key)
			r.mu.Unlock()
		}()
		r.loop(r.ctx, key)
	}()
}

func (r *NodeRecovery) loop(ctx context.Context, key domain.NodeKey) {
	for ctx.Err() == nil {
		node, err := r.store.GetNode(ctx, key)
		if err != nil {
			if errors.Is(err, domain.ErrNotFound) {
				return
			}
			if !r.sleepCtx(ctx, time.Second) {
				return
			}
			continue
		}
		// Manual disable or deletion stops recovery; cleared disabled_until
		// (e.g. another direct probe recovered it) also stops it.
		if node.Disabled || node.Health.DisabledUntil == nil {
			return
		}
		now := r.clock.Now()
		if d := node.Health.DisabledUntil.Sub(now); d > 0 {
			if !r.sleepCtx(ctx, d) {
				return
			}
			// Re-check store state at the wake boundary before dialing.
			continue
		}

		settings, err := r.store.GetSettings(ctx)
		if err != nil {
			if !r.sleepCtx(ctx, time.Second) {
				return
			}
			continue
		}
		if r.probes == nil || r.probes.prober == nil {
			if !r.sleepCtx(ctx, 5*time.Second) {
				return
			}
			continue
		}
		r.probes.applyProbeConcurrency(settings)
		opts := pathProbeOptions(settings)
		outcome, err := r.probes.probeLimited(ctx, probePriorityHigh, ProbeTarget{Kind: ProbeTargetNode, NodeKey: key}, opts)
		if ctx.Err() != nil {
			return
		}
		if err != nil || (!outcome.OK && isNodeAccessProbeInfraFailure(outcome.Error)) {
			// Infrastructure failure (engine rebuilding, outbound missing):
			// never record a fake probe failure; retry shortly.
			if !r.sleepCtx(ctx, 5*time.Second) {
				return
			}
			continue
		}
		if outcome.At.IsZero() {
			outcome.At = r.clock.Now()
		}
		stored, err := r.probes.applyOutcome(ctx, key, outcome, settings)
		if err != nil {
			if !r.sleepCtx(ctx, time.Second) {
				return
			}
			continue
		}
		if stored.UsableAt(r.clock.Now()) {
			// Recovery succeeded: publish health, reconcile landings/pool and
			// refresh policy/selection, then exit this node's goroutine.
			if r.catalog != nil {
				_ = r.catalog.PushHealth(ctx)
			}
			if r.nodeAccess != nil {
				_, _ = r.nodeAccess.Reconcile(ctx)
			}
			if r.catalog != nil {
				_ = r.catalog.Refresh(ctx)
			}
			return
		}
		// Failure: ApplyProbe advanced fail_streak and disabled_until along the
		// latest ladder. Publish and loop back to sleep to the new deadline.
		if r.catalog != nil {
			_ = r.catalog.PushHealth(ctx)
		}
	}
}

func (r *NodeRecovery) sleepCtx(ctx context.Context, d time.Duration) bool {
	if r.sleep != nil {
		return r.sleep(ctx, d)
	}
	return sleepRecoveryCtx(ctx, d)
}

func sleepRecoveryCtx(ctx context.Context, d time.Duration) bool {
	if d <= 0 {
		select {
		case <-ctx.Done():
			return false
		default:
			return true
		}
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-t.C:
		return true
	}
}
