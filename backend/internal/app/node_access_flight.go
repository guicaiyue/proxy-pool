package app

import (
	"sync"
	"time"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeChainProbeReuseWindow is how long a completed manual node-chain probe
// result is reused instead of dialing again. The reuse is logged only; it does
// not change the Operation result contract.
const nodeChainProbeReuseWindow = 5 * time.Second

// nodeChainFlightStateRetention bounds how long an idle landing's schedule
// anchor is kept across invalidations. A chain that has not been probed for
// this long (a removed chain, or one that never ran) drops its state and
// falls back to the persisted chain health for its next due time.
const nodeChainFlightStateRetention = time.Hour

type nodeChainProbeMode int

const (
	nodeChainProbeManual nodeChainProbeMode = iota
	nodeChainProbeTier
)

type nodeChainFlightResult struct {
	health      domain.Health
	err         error
	completedAt time.Time
	sampled     bool
}

type nodeChainFlightCall struct {
	done      chan struct{}
	startedAt time.Time
	health    domain.Health
	err       error
	sampled   bool
}

// nodeChainProbeOutcome tells a manual caller whether its probe really
// measured samples, or whether it reused a valid shared result. A nil error
// alone cannot distinguish "engine not ready, zero samples" from "fresh
// samples already exist".
type nodeChainProbeOutcome struct {
	Reused  bool
	Sampled bool
}

type nodeChainFlightState struct {
	inFlight    *nodeChainFlightCall
	last        *nodeChainFlightResult
	lastStart   time.Time
	hasStart    bool
	overrideDue *time.Time
	discardLast bool
}

// nodeChainFlightStart is the outcome of coordinator.start.
type nodeChainFlightStart struct {
	leader bool
	call   *nodeChainFlightCall
	reuse  *nodeChainFlightResult
	skip   string // "" | "inflight" | "not_due"
}

// nodeChainProbeCoordinator merges concurrent probes of the same landing and
// keeps short-lived results for manual reuse. Its mutex only guards map/state
// reads and writes: it is never held while loading snapshots, taking the
// per-landing lock, acquiring the probe limiter or waiting on a channel.
type nodeChainProbeCoordinator struct {
	mu        sync.Mutex
	byLanding map[domain.NodeKey]*nodeChainFlightState
}

func newNodeChainProbeCoordinator() *nodeChainProbeCoordinator {
	return &nodeChainProbeCoordinator{byLanding: make(map[domain.NodeKey]*nodeChainFlightState)}
}

func (c *nodeChainProbeCoordinator) stateLocked(landing domain.NodeKey) *nodeChainFlightState {
	if c.byLanding == nil {
		c.byLanding = make(map[domain.NodeKey]*nodeChainFlightState)
	}
	st := c.byLanding[landing]
	if st == nil {
		st = &nodeChainFlightState{}
		c.byLanding[landing] = st
	}
	return st
}

func (c *nodeChainProbeCoordinator) dueLocked(landing domain.NodeKey, fallbackLast *time.Time, interval, tick time.Duration, now time.Time) bool {
	if c != nil {
		if st := c.byLanding[landing]; st != nil {
			if st.overrideDue != nil {
				return !now.Before(*st.overrideDue)
			}
			if st.hasStart {
				last := st.lastStart
				return domain.NodeAccessProbeDue(&last, landing, interval, tick, now)
			}
		}
	}
	return domain.NodeAccessProbeDue(fallbackLast, landing, interval, tick, now)
}

// due reports whether a chain is due for a tier probe, consulting in-memory
// state first and falling back to the persisted chain health time.
func (c *nodeChainProbeCoordinator) due(landing domain.NodeKey, fallbackLast *time.Time, interval, tick time.Duration, now time.Time) bool {
	if c == nil {
		return domain.NodeAccessProbeDue(fallbackLast, landing, interval, tick, now)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dueLocked(landing, fallbackLast, interval, tick, now)
}

// start resolves what a caller should do for one landing:
//   - manual: wait for an in-flight leader, reuse a result younger than the
//     reuse window, or become the leader;
//   - tier: skip when in flight or not due, otherwise become the leader.
//   - forceDue bypasses the slot/due check for a managed chain's first probe so
//     a newly created node-access chain is probed promptly instead of waiting
//     for its deterministic tier slot.
func (c *nodeChainProbeCoordinator) start(landing domain.NodeKey, mode nodeChainProbeMode, now time.Time, interval, tick time.Duration, fallbackLast *time.Time, forceDue bool) nodeChainFlightStart {
	if c == nil {
		call := &nodeChainFlightCall{done: make(chan struct{}), startedAt: now}
		return nodeChainFlightStart{leader: true, call: call}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	if mode == nodeChainProbeManual {
		if st != nil && st.inFlight != nil {
			return nodeChainFlightStart{call: st.inFlight}
		}
		if st != nil && st.last != nil && now.Sub(st.last.completedAt) < nodeChainProbeReuseWindow {
			return nodeChainFlightStart{reuse: st.last}
		}
	} else {
		if st != nil && st.inFlight != nil {
			return nodeChainFlightStart{skip: "inflight"}
		}
		if !forceDue && !c.dueLocked(landing, fallbackLast, interval, tick, now) {
			return nodeChainFlightStart{skip: "not_due"}
		}
	}
	st = c.stateLocked(landing)
	call := &nodeChainFlightCall{done: make(chan struct{}), startedAt: now}
	st.inFlight = call
	st.overrideDue = nil
	return nodeChainFlightStart{leader: true, call: call}
}

// complete finishes a leader flight, wakes waiters and records the result for
// manual reuse when cache is true. advanced reports whether the round counted
// as a real probe start (not an all-cooldown zero-probe round or a canceled
// attempt). nextDue is an optional override for the next tier due time.
func (c *nodeChainProbeCoordinator) complete(landing domain.NodeKey, call *nodeChainFlightCall, health domain.Health, err error, now time.Time, cache, advanced bool, nextDue *time.Time) {
	if c == nil || call == nil {
		return
	}
	c.mu.Lock()
	st := c.byLanding[landing]
	if st != nil {
		if st.inFlight == call {
			st.inFlight = nil
		}
		if st.discardLast {
			// The in-flight result was invalidated: never cache it, but keep
			// the schedule anchor of the round that actually ran so the next
			// due check stays anchored to this probe start.
			st.discardLast = false
			st.last = nil
			if advanced {
				st.lastStart = call.startedAt
				st.hasStart = true
				st.overrideDue = nil
			} else if nextDue != nil {
				t := *nextDue
				st.overrideDue = &t
			}
		} else {
			if advanced {
				st.lastStart = call.startedAt
				st.hasStart = true
				st.overrideDue = nil
			} else if nextDue != nil {
				t := *nextDue
				st.overrideDue = &t
			}
			if cache {
				st.last = &nodeChainFlightResult{health: health, err: err, completedAt: now, sampled: true}
			}
		}
	}
	call.health = health
	call.err = err
	call.sampled = cache
	close(call.done)
	c.mu.Unlock()
}

// forget invalidates one landing's reusable result. An in-flight probe is not
// canceled and its waiters still receive the result, but its completion will
// not be cached.
func (c *nodeChainProbeCoordinator) forget(landing domain.NodeKey) {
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

// forgetAll invalidates every chain's reusable result (catalog/node-health
// changes). In-flight probes finish normally but are never cached.
//
// The scheduling anchor (lastStart / overrideDue) is kept for idle landings: a
// node or catalog change invalidates reusable results, not the probe
// schedule. Without it the next due check would fall back to the persisted
// aggregate chain health, whose CheckedAt is the selected path's sample time
// and can be much older than the last probe start, making the chain look
// overdue on the very next tick. Idle anchors older than the retention are
// dropped so removed landings do not accumulate.
func (c *nodeChainProbeCoordinator) forgetAll(now time.Time) {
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
		if st.overrideDue == nil && (!st.hasStart || now.Sub(st.lastStart) > nodeChainFlightStateRetention) {
			delete(c.byLanding, id)
		}
	}
}

func (c *nodeChainProbeCoordinator) inFlight(landing domain.NodeKey) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	return st != nil && st.inFlight != nil
}

func (c *nodeChainProbeCoordinator) lastCompletedAt(landing domain.NodeKey) (time.Time, bool) {
	if c == nil {
		return time.Time{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byLanding[landing]
	if st == nil || st.last == nil {
		return time.Time{}, false
	}
	return st.last.completedAt, true
}
