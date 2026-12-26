package app

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

const (
	// reachabilityResultTTL is how long a persisted reachability result is
	// reused instead of probing again. It is a constant, not a setting: v1 has
	// no operator tuning, and the check is read-only and on demand.
	reachabilityResultTTL = domain.ReachabilityResultTTL
	// reachabilityStartCooldown is the minimum interval between two real
	// checks of the same node. force=true bypasses the result cache but never
	// this limit, so a burst of forced clicks cannot turn into a request storm.
	reachabilityStartCooldown = 10 * time.Second
	// reachabilityCheckTimeout bounds one whole check, queueing for a probe
	// limiter slot included.
	reachabilityCheckTimeout = 30 * time.Second
)

// reachabilityStore is the optional persistence capability for the latest
// reachability result of a node. adapters/store.Store implements it; app.Store
// stays unchanged so existing fakes keep compiling.
type reachabilityStore interface {
	GetNodeReachability(ctx context.Context, key domain.NodeKey) (domain.NodeReachability, bool, error)
	PutNodeReachability(ctx context.Context, rec domain.NodeReachability) error
}

// reachabilityNodeReader reads the catalog node: existence, disabled flag and
// the current exit profile used to invalidate a stale result.
type reachabilityNodeReader interface {
	GetNode(ctx context.Context, key domain.NodeKey) (domain.Node, error)
}

// reachabilityNodeProber runs the built-in targets through one node. It is
// implemented by ProbeService, which owns the global probe limiter.
type reachabilityNodeProber interface {
	ProbeNodeTargets(ctx context.Context, key domain.NodeKey, targets []domain.ReachabilityTarget, concurrency int) ([]domain.ReachabilityItem, error)
}

// reachabilityEngine is the optional runtime capability the check needs: a
// ready engine generation that reports which node outbounds it contains. A
// node without an outbound cannot be dialed, and a direct connection is never
// substituted for the node.
type reachabilityEngine interface {
	EngineRuntime
	EngineOutboundSource
}

// reachabilityCall is one in-flight check shared by every waiter of a node.
type reachabilityCall struct {
	done   chan struct{}
	result domain.NodeReachability
	err    error
}

// reachabilityFlight is the per-node coordinator state. Its mutex guards only
// these fields: cache reads and the in-flight registration happen under the
// lock, while waiting and network requests happen outside it.
type reachabilityFlight struct {
	inFlight  *reachabilityCall
	lastStart time.Time
	hasStart  bool
}

// ReachabilityService runs the on-demand AI-entry reachability check of one
// node. It is strictly read-only with respect to node state: it never calls
// applyOutcome or ApplyProbe, never writes health, profile or quality, and
// takes no part in the periodic sweep or in routing. The only things it
// persists are the latest reachability result and the checked event.
type ReachabilityService struct {
	clock  Clock
	store  reachabilityStore
	nodes  reachabilityNodeReader
	bus    EventBus
	engine reachabilityEngine
	prober reachabilityNodeProber
	// targets overrides the four built-in AI-entry targets. Empty means
	// domain.DefaultReachabilityTargets(); tests and e2e point the same target
	// keys at local servers so no external service is contacted.
	targets []domain.ReachabilityTarget
	// afterExecute runs after a result is stored and its event published (used
	// to refresh the published service index). It must not block the check.
	afterExecute func(ctx context.Context)

	mu     sync.Mutex
	byNode map[domain.NodeKey]*reachabilityFlight
}

// Get returns the latest persisted reachability result of a node. ok is false
// when the node has never been checked or when its known exit IP/country
// changed after the result was measured (the old result no longer describes
// where traffic leaves from, so the panel asks for a re-check).
func (s *ReachabilityService) Get(ctx context.Context, key domain.NodeKey) (domain.NodeReachability, bool, error) {
	node, err := s.nodes.GetNode(ctx, key)
	if err != nil {
		return domain.NodeReachability{}, false, mapStoreErr(err)
	}
	rec, ok, err := s.store.GetNodeReachability(ctx, key)
	if err != nil {
		return domain.NodeReachability{}, false, mapStoreErr(err)
	}
	if !ok {
		return domain.NodeReachability{}, false, nil
	}
	if reachabilityExitChanged(rec, node) {
		// Keep showing the measured result, but mark it: the exit moved, so the
		// answer no longer describes the path the node uses now.
		rec.Stale = true
		rec.StaleReason = domain.ReachabilityStaleExitChanged
	}
	return rec, true, nil
}

// Check runs (or reuses) the reachability check of one node.
//
//   - A missing node is a not_found error. A disabled node is unavailable
//     locally: Check and every actual dial refuse it, so no target request is
//     sent even while the old engine generation still carries its outbound.
//     Previously measured results stay readable through Get.
//   - A result younger than reachabilityResultTTL is reused unless force is
//     true. Freshness is judged from the persisted checked_at, so it survives
//     a process restart.
//   - Concurrent checks of the same node share one execution; the follower
//     waits for the leader's result.
//   - At most one real check starts per node per reachabilityStartCooldown,
//     even with force=true. Inside the cooldown the call fails with a
//     retryable conflict instead of sending requests.
//   - A check only runs when the engine is ready and contains the node's
//     outbound; otherwise it fails with target_unavailable and nothing is
//     persisted. Four services are never reported as failed in that case.
//   - Only a check that actually completed writes the result and publishes
//     node.reachability_checked, exactly once.
func (s *ReachabilityService) Check(ctx context.Context, key domain.NodeKey, force bool) (domain.NodeReachability, error) {
	node, err := s.nodes.GetNode(ctx, key)
	if err != nil {
		return domain.NodeReachability{}, mapStoreErr(err)
	}
	if node.Disabled {
		return domain.NodeReachability{}, NewError(CodeTargetUnavailable, "node is disabled; reachability check is unavailable")
	}
	cached, hasCached, err := s.store.GetNodeReachability(ctx, key)
	if err != nil {
		return domain.NodeReachability{}, mapStoreErr(err)
	}
	if hasCached && reachabilityExitChanged(cached, node) {
		hasCached = false
	}

	s.mu.Lock()
	st := s.flightStateLocked(key)
	if st.inFlight != nil {
		call := st.inFlight
		s.mu.Unlock()
		return s.wait(ctx, call)
	}
	now := s.clock.Now()
	if !force && hasCached && reachabilityResultFresh(cached, now) {
		s.mu.Unlock()
		return cached, nil
	}
	if st.hasStart && now.Sub(st.lastStart) < reachabilityStartCooldown {
		elapsed := now.Sub(st.lastStart)
		s.mu.Unlock()
		return domain.NodeReachability{}, reachabilityCooldownError(elapsed)
	}
	call := &reachabilityCall{done: make(chan struct{})}
	st.inFlight = call
	s.mu.Unlock()

	return s.lead(ctx, key, node, call)
}

// flightStateLocked returns the coordinator state of one node. The caller
// holds s.mu.
func (s *ReachabilityService) flightStateLocked(key domain.NodeKey) *reachabilityFlight {
	if s.byNode == nil {
		s.byNode = make(map[domain.NodeKey]*reachabilityFlight)
	}
	st := s.byNode[key]
	if st == nil {
		st = &reachabilityFlight{}
		s.byNode[key] = st
	}
	return st
}

// wait blocks a follower until the leader finishes or its own context ends.
func (s *ReachabilityService) wait(ctx context.Context, call *reachabilityCall) (domain.NodeReachability, error) {
	select {
	case <-call.done:
		return call.result, call.err
	case <-ctx.Done():
		return domain.NodeReachability{}, reachabilityContextError(ctx.Err())
	}
}

// lead runs the real check as the leader of a flight and always completes the
// flight, so a waiting follower can never hang on a panic.
func (s *ReachabilityService) lead(ctx context.Context, key domain.NodeKey, node domain.Node, call *reachabilityCall) (rec domain.NodeReachability, err error) {
	defer func() {
		if r := recover(); r != nil {
			rec = domain.NodeReachability{}
			err = InternalError("reachability check panicked", fmt.Errorf("%v", r))
		}
		call.result = rec
		call.err = err
		s.mu.Lock()
		if st := s.byNode[key]; st != nil && st.inFlight == call {
			st.inFlight = nil
		}
		close(call.done)
		s.mu.Unlock()
	}()
	return s.execute(ctx, key, node)
}

// execute performs one real check outside the coordinator lock: it confirms
// the local conditions, probes the built-in targets through the node, and
// persists plus publishes the completed result.
func (s *ReachabilityService) execute(ctx context.Context, key domain.NodeKey, node domain.Node) (domain.NodeReachability, error) {
	// Re-read at execution start as well: a queued check must not run after
	// the node was disabled, and every dial re-checks the current policy.
	current, err := s.nodes.GetNode(ctx, key)
	if err != nil {
		return domain.NodeReachability{}, mapStoreErr(err)
	}
	if current.Disabled {
		return domain.NodeReachability{}, NewError(CodeTargetUnavailable, "node is disabled; reachability check is unavailable")
	}
	if err := s.localConditions(key); err != nil {
		return domain.NodeReachability{}, err
	}
	// Only a check that passes the local conditions is a real probe start and
	// consumes the per-node cooldown; a refused check sent no request at all.
	s.mu.Lock()
	if st := s.byNode[key]; st != nil {
		st.lastStart = s.clock.Now()
		st.hasStart = true
	}
	s.mu.Unlock()
	checkCtx, cancel := context.WithTimeout(ctx, reachabilityCheckTimeout)
	defer cancel()
	items, err := s.prober.ProbeNodeTargets(checkCtx, key, s.checkTargets(), reachabilityTargetConcurrency)
	if err != nil {
		return domain.NodeReachability{}, reachabilityContextError(err)
	}
	rec := domain.NodeReachability{
		NodeKey:   key,
		CheckedAt: s.clock.Now(),
		Status:    domain.AggregateReachability(items),
		Items:     items,
	}
	rec.ExitIP, rec.ExitCountry = reachabilityExitOf(node)
	if err := s.store.PutNodeReachability(ctx, rec); err != nil {
		return domain.NodeReachability{}, mapStoreErr(err)
	}
	publish(ctx, s.bus, s.clock, domain.EventNodeReachabilityChecked, map[string]any{
		"node_key":   string(key),
		"status":     string(rec.Status),
		"checked_at": rec.CheckedAt,
	})
	if s.afterExecute != nil {
		s.afterExecute(ctx)
	}
	return rec, nil
}

// checkTargets returns the targets one check probes. The built-in four are the
// production default; an injected list (e2e) must keep the same target keys so
// the aggregate and the classifier still describe the four AI entries.
func (s *ReachabilityService) checkTargets() []domain.ReachabilityTarget {
	if len(s.targets) == 0 {
		return domain.DefaultReachabilityTargets()
	}
	return s.targets
}

// localConditions reports whether the check can run through this node right
// now. It never falls back to a direct connection: an engine that is not
// ready or that has no outbound for the node means the local conditions are
// insufficient, not that the four services are unreachable.
func (s *ReachabilityService) localConditions(key domain.NodeKey) error {
	if s.engine == nil {
		return NewError(CodeTargetUnavailable, "reachability check requires a ready engine with the node outbound")
	}
	status := s.engine.Status()
	if status.State != EngineStateReady {
		state := status.State
		if state == "" {
			state = EngineStateEmpty
		}
		return NewError(CodeTargetUnavailable, "reachability check requires a ready engine; engine state is "+state)
	}
	outbounds, err := s.engine.NodeOutbounds()
	if err != nil {
		return NewError(CodeTargetUnavailable, "reachability check cannot confirm the node outbound in the active engine generation")
	}
	if !outbounds[key] {
		return NewError(CodeTargetUnavailable, "node has no outbound in the active engine generation")
	}
	return nil
}

// reachabilityResultFresh reports whether a persisted result is still within
// the reuse window. A zero or future checked_at (clock moved backwards) is not
// treated as fresh.
func reachabilityResultFresh(rec domain.NodeReachability, now time.Time) bool {
	return domain.ReachabilityResultFresh(rec.CheckedAt, now, reachabilityResultTTL)
}

// reachabilityExitOf returns the node's known exit IP and the exit country used
// for routing right now: the configured country when set, otherwise the
// measured one.
func reachabilityExitOf(node domain.Node) (exitIP, exitCountry string) {
	if node.Profile != nil {
		exitIP = strings.TrimSpace(node.Profile.ExitIP)
		exitCountry = strings.TrimSpace(node.Profile.Country)
	}
	if configured := strings.TrimSpace(node.Country); configured != "" {
		exitCountry = configured
	}
	return exitIP, exitCountry
}

// reachabilityExitChanged reports whether the node's known exit differs from
// the exit recorded with the result. Either field moving invalidates the old
// result and asks for a re-check.
func reachabilityExitChanged(rec domain.NodeReachability, node domain.Node) bool {
	currentIP, currentCountry := reachabilityExitOf(node)
	return !domain.ExitSignatureMatches(rec.ExitIP, rec.ExitCountry, currentIP, currentCountry)
}

// reachabilityCooldownError is the retryable answer for a check requested
// inside the per-node start cooldown.
func reachabilityCooldownError(elapsed time.Duration) error {
	remaining := reachabilityStartCooldown - elapsed
	if remaining < 0 {
		remaining = 0
	}
	secs := int((remaining + time.Second - 1) / time.Second)
	return &Error{
		Code:   CodeConflict,
		Detail: fmt.Sprintf("a reachability check for this node started less than %s ago; retry in %ds", reachabilityStartCooldown, secs),
	}
}

// reachabilityContextError turns a canceled or expired check into a stable
// coded error and preserves coded errors from the prober.
func reachabilityContextError(err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.DeadlineExceeded) {
		return &Error{Code: CodeOperationFailed, Detail: "reachability check did not finish in time"}
	}
	if errors.Is(err, context.Canceled) {
		return &Error{Code: CodeOperationFailed, Detail: "reachability check was canceled"}
	}
	var ae *Error
	if errors.As(err, &ae) {
		return ae
	}
	return err
}
