package app

import (
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessProbeReuseWindow is how long a completed manual landing probe
// result is reused instead of dialing again. The reuse is logged only; it does
// not change the Operation result contract.
const nodeAccessProbeReuseWindow = 5 * time.Second

// nodeAccessFlightStateRetention bounds how long an idle landing's schedule
// anchor is kept across invalidations before falling back to persisted health.
const nodeAccessFlightStateRetention = time.Hour

type nodeAccessProbeMode int

const (
	nodeAccessProbeManual nodeAccessProbeMode = iota
	nodeAccessProbeTier
)

type nodeAccessFlightResult struct {
	health      domain.Health
	completedAt time.Time
}

type nodeAccessFlightCall struct {
	done      chan struct{}
	startedAt time.Time
	mode      nodeAccessProbeMode
	health    domain.Health
	err       error
	sampled   bool
}

// NodeAccessProbeOutcome tells a manual caller whether its probe really
// measured samples, or whether it reused a valid shared result. A nil error
// alone cannot distinguish "engine not ready, zero samples" from "fresh
// samples already exist".
type NodeAccessProbeOutcome struct {
	Reused  bool
	Sampled bool
}

type nodeAccessFlightState struct {
	inFlight    *nodeAccessFlightCall
	last        *nodeAccessFlightResult
	lastStart   time.Time
	hasStart    bool
	overrideDue *time.Time
	discardLast bool
}

// nodeAccessFlightStart is the outcome of coordinator.start.
type nodeAccessFlightStart struct {
	leader bool
	call   *nodeAccessFlightCall
	reuse  *nodeAccessFlightResult
	skip   string // "" | "inflight" | "not_due"
}

// nodeAccessProbeCoordinator merges concurrent probes of the same landing and
// keeps short-lived results for manual reuse. Its mutex only guards map/state
// reads and writes: it is never held while loading snapshots, taking the
// per-landing lock, acquiring the probe limiter or waiting on a channel.
type nodeAccessProbeCoordinator struct {
	mu        sync.Mutex
	byLanding map[domain.NodeKey]*nodeAccessFlightState
}

func newNodeAccessProbeCoordinator() *nodeAccessProbeCoordinator {
	return &nodeAccessProbeCoordinator{byLanding: make(map[domain.NodeKey]*nodeAccessFlightState)}
}

func (c *nodeAccessProbeCoordinator) stateLocked(landing domain.NodeKey) *nodeAccessFlightState {
	if c.byLanding == nil {
		c.byLanding = make(map[domain.NodeKey]*nodeAccessFlightState)
	}
	st := c.byLanding[landing]
	if st == nil {
		st = &nodeAccessFlightState{}
		c.byLanding[landing] = st
	}
	return st
}

func (c *nodeAccessProbeCoordinator) dueLocked(landing domain.NodeKey, fallbackLast *time.Time, interval, tick time.Duration, now time.Time) bool {
	if st := c.byLanding[landing]; st != nil {
		if st.overrideDue != nil {
			return !now.Before(*st.overrideDue)
		}
		if st.hasStart {
			return domain.NodeAccessProbeDue(&st.lastStart, landing, interval, tick, now)
		}
	}
	return domain.NodeAccessProbeDue(fallbackLast, landing, interval, tick, now)
}

// due checks the in-memory schedule before falling back to persisted landing health.
func (c *nodeAccessProbeCoordinator) due(landing domain.NodeKey, fallbackLast *time.Time, interval, tick time.Duration, now time.Time) bool {
	if c == nil {
		return domain.NodeAccessProbeDue(fallbackLast, landing, interval, tick, now)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dueLocked(landing, fallbackLast, interval, tick, now)
}

// start resolves what a caller should do for one landing:
//   - manual: wait for an in-flight leader, reuse a manual result younger
//     than the reuse window, or become the leader. A tier flight only
//     serializes work; its partial result is not a manual result.
//   - tier: skip when in flight or not due, otherwise become the leader.
//   - forceDue lets a new landing run before its first scheduled slot.
func (c *nodeAccessProbeCoordinator) start(landing domain.NodeKey, mode nodeAccessProbeMode, now time.Time, interval, tick time.Duration, fallbackLast *time.Time, forceDue bool) nodeAccessFlightStart {
	if c == nil {
		call := &nodeAccessFlightCall{done: make(chan struct{}), startedAt: now, mode: mode}
		return nodeAccessFlightStart{leader: true, call: call}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	if mode == nodeAccessProbeManual {
		if st != nil && st.inFlight != nil {
			return nodeAccessFlightStart{call: st.inFlight}
		}
		if st != nil && st.last != nil && now.Sub(st.last.completedAt) < nodeAccessProbeReuseWindow {
			return nodeAccessFlightStart{reuse: st.last}
		}
	} else {
		if st != nil && st.inFlight != nil {
			return nodeAccessFlightStart{skip: "inflight"}
		}
		if !forceDue && !c.dueLocked(landing, fallbackLast, interval, tick, now) {
			return nodeAccessFlightStart{skip: "not_due"}
		}
	}
	st = c.stateLocked(landing)
	call := &nodeAccessFlightCall{done: make(chan struct{}), startedAt: now, mode: mode}
	st.inFlight = call
	st.overrideDue = nil
	return nodeAccessFlightStart{leader: true, call: call}
}

// complete finishes a leader flight, wakes waiters and records the result for
// manual reuse when a manual flight sampled paths. advanced reports whether the round counted
// as a real probe start (not an all-cooldown zero-probe round or a canceled
// attempt). nextDue is an optional override for the next tier due time.
func (c *nodeAccessProbeCoordinator) complete(landing domain.NodeKey, call *nodeAccessFlightCall, health domain.Health, err error, now time.Time, sampled, advanced bool, nextDue *time.Time) {
	if c == nil || call == nil {
		return
	}
	c.mu.Lock()
	st := c.byLanding[landing]
	if st != nil {
		if st.inFlight == call {
			st.inFlight = nil
		}
		if advanced {
			st.lastStart = call.startedAt
			st.hasStart = true
			st.overrideDue = nil
		} else if nextDue != nil {
			t := *nextDue
			st.overrideDue = &t
		}
		if st.discardLast {
			// Invalidation affects reuse, not the scheduling anchor above.
			st.discardLast = false
			st.last = nil
		} else if call.mode == nodeAccessProbeManual && sampled && err == nil {
			st.last = &nodeAccessFlightResult{health: health, completedAt: now}
		}
	}
	call.health = health
	call.err = err
	call.sampled = sampled
	close(call.done)
	c.mu.Unlock()
}

// forget invalidates one landing's reusable result. An in-flight probe is not
// canceled and its waiters still receive the result, but its completion will
// not be cached.
func (c *nodeAccessProbeCoordinator) forget(landing domain.NodeKey) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	if st == nil {
		return
	}
	if st.inFlight != nil {
		st.last = nil
		st.discardLast = true
		return
	}
	delete(c.byLanding, landing)
}

// forgetAll invalidates every landing's reusable result (catalog/node-health
// changes). In-flight probes finish normally but are never cached.
//
// The scheduling anchor (lastStart / overrideDue) is kept for idle landings: a
// node or catalog change invalidates reusable results, not the probe
// schedule. Without it the next due check would fall back to the persisted
// aggregate landing health, whose CheckedAt is the selected path's sample time
// and can be much older than the last probe start, making the landing look
// overdue on the very next tick. Idle anchors older than the retention are
// dropped so removed landings do not accumulate.
func (c *nodeAccessProbeCoordinator) forgetAll(now time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for id, st := range c.byLanding {
		st.last = nil
		if st.inFlight != nil {
			st.discardLast = true
			continue
		}
		if st.overrideDue == nil && (!st.hasStart || now.Sub(st.lastStart) > nodeAccessFlightStateRetention) {
			delete(c.byLanding, id)
		}
	}
}

func (c *nodeAccessProbeCoordinator) inFlight(landing domain.NodeKey) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	return st != nil && st.inFlight != nil
}
