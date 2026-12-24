package app

import (
	"context"
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// reachabilityTargetProber is the optional Prober capability the AI-entry
// reachability check needs. adapters/probe.Prober implements it; the app.Prober
// interface stays unchanged so existing probers and test fakes keep compiling.
// A Prober without this capability means App.Reachability is nil and the HTTP
// handler answers 503 target_unavailable.
type reachabilityTargetProber interface {
	ProbeReachabilityTarget(ctx context.Context, key domain.NodeKey, target domain.ReachabilityTarget) (domain.ReachabilityItem, error)
}

const (
	// reachabilityTargetConcurrency is the most targets one node check keeps in
	// flight at once. Each in-flight request still takes its own global
	// probeLimiter slot, so the limiter capacity can lower this further.
	reachabilityTargetConcurrency = 3
)

// ProbeNodeTargets runs targets through one node, at most concurrency requests
// in flight, each taking one low-priority probeLimiter slot. The task itself
// never holds a slot: slots are acquired around the single target request and
// released as soon as it returns or its context is canceled. A canceled or
// expired ctx returns its error and no partial results.
func (s *ProbeService) ProbeNodeTargets(ctx context.Context, key domain.NodeKey, targets []domain.ReachabilityTarget, concurrency int) ([]domain.ReachabilityItem, error) {
	prober, ok := s.prober.(reachabilityTargetProber)
	if !ok {
		return nil, NewError(CodeTargetUnavailable, "reachability probing is not available")
	}
	if len(targets) == 0 {
		return []domain.ReachabilityItem{}, nil
	}
	if concurrency <= 0 {
		concurrency = 1
	}
	if concurrency > reachabilityTargetConcurrency {
		concurrency = reachabilityTargetConcurrency
	}
	if concurrency > len(targets) {
		concurrency = len(targets)
	}
	// Respect the configured global probe budget. A failed settings read keeps
	// the limiter's current capacity instead of failing the reachability check.
	if settings, err := s.store.GetSettings(ctx); err == nil {
		s.applyProbeConcurrency(settings)
	}

	items := make([]domain.ReachabilityItem, len(targets))
	jobs := make(chan int)
	var wg sync.WaitGroup
	for w := 0; w < concurrency; w++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range jobs {
				items[i] = s.probeNodeTarget(ctx, prober, key, targets[i])
			}
		}()
	}
	for i := range targets {
		jobs <- i
	}
	close(jobs)
	wg.Wait()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return items, nil
}

// probeNodeTarget runs one target under its own low-priority limiter slot.
// The slot covers only the target request; it is always released before the
// worker moves on, including when the context is canceled.
func (s *ProbeService) probeNodeTarget(ctx context.Context, prober reachabilityTargetProber, key domain.NodeKey, target domain.ReachabilityTarget) domain.ReachabilityItem {
	if err := s.limiter.Acquire(ctx, probePriorityLow); err != nil {
		return domain.ReachabilityItem{
			Target:  target.Key,
			Name:    target.Name,
			Status:  domain.ReachabilityUnknown,
			Message: "reachability probe was canceled before it started",
		}
	}
	item, err := prober.ProbeReachabilityTarget(ctx, key, target)
	s.limiter.Release()
	if item.Target == "" {
		item.Target = target.Key
	}
	if item.Name == "" {
		item.Name = target.Name
	}
	if err != nil {
		// A per-target failure is not a verdict about the service: the probe
		// could not run, so the item stays unknown instead of fail.
		item.Status = domain.ReachabilityUnknown
		if item.Message == "" {
			item.Message = "reachability probe could not run"
		}
		return item
	}
	if item.Status == "" {
		item.Status = domain.ReachabilityUnknown
	}
	return item
}
