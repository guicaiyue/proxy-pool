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

// nodeChainFlightStateRetention bounds how long an idle chain's schedule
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
	// exemptGen marks the coordinator generation produced by an invalidation
	// the current in-flight leader itself triggered (catalog refresh during
	// slow candidate refresh). Such an invalidation must not discard its own
	// result.
	exemptGen uint64
}

// nodeChainFlightStart is the outcome of coordinator.start.
type nodeChainFlightStart struct {
	leader bool
	call   *nodeChainFlightCall
	reuse  *nodeChainFlightResult
	skip   string // "" | "inflight" | "not_due"
}

// nodeChainProbeCoordinator merges concurrent probes of the same node chain and
// keeps short-lived results for manual reuse. Its mutex only guards map/state
// reads and writes: it is never held while loading snapshots, taking the
// per-chain lock, acquiring the probe limiter or waiting on a channel.
type nodeChainProbeCoordinator struct {
	mu      sync.Mutex
	byChain map[int64]*nodeChainFlightState
	gen     uint64
}

func newNodeChainProbeCoordinator() *nodeChainProbeCoordinator {
	return &nodeChainProbeCoordinator{byChain: make(map[int64]*nodeChainFlightState)}
}

func (c *nodeChainProbeCoordinator) stateLocked(chainID int64) *nodeChainFlightState {
	if c.byChain == nil {
		c.byChain = make(map[int64]*nodeChainFlightState)
	}
	st := c.byChain[chainID]
	if st == nil {
		st = &nodeChainFlightState{}
		c.byChain[chainID] = st
	}
	return st
}

func (c *nodeChainProbeCoordinator) dueLocked(chainID int64, fallbackLast *time.Time, interval, tick time.Duration, now time.Time) bool {
	if c != nil {
		if st := c.byChain[chainID]; st != nil {
			if st.overrideDue != nil {
				return !now.Before(*st.overrideDue)
			}
			if st.hasStart {
				last := st.lastStart
				return domain.NodeChainProbeDue(&last, chainID, interval, tick, now)
			}
		}
	}
	return domain.NodeChainProbeDue(fallbackLast, chainID, interval, tick, now)
}

// due reports whether a chain is due for a tier probe, consulting in-memory
// state first and falling back to the persisted chain health time.
func (c *nodeChainProbeCoordinator) due(chainID int64, fallbackLast *time.Time, interval, tick time.Duration, now time.Time) bool {
	if c == nil {
		return domain.NodeChainProbeDue(fallbackLast, chainID, interval, tick, now)
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.dueLocked(chainID, fallbackLast, interval, tick, now)
}

// start resolves what a caller should do for one chain:
//   - manual: wait for an in-flight leader, reuse a result younger than the
//     reuse window, or become the leader;
//   - tier: skip when in flight or not due, otherwise become the leader.
//   - forceDue bypasses the slot/due check for a managed chain's first probe so
//     a newly created node-access chain is probed promptly instead of waiting
//     for its deterministic tier slot.
func (c *nodeChainProbeCoordinator) start(chainID int64, mode nodeChainProbeMode, now time.Time, interval, tick time.Duration, fallbackLast *time.Time, forceDue bool) nodeChainFlightStart {
	if c == nil {
		call := &nodeChainFlightCall{done: make(chan struct{}), startedAt: now}
		return nodeChainFlightStart{leader: true, call: call}
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byChain[chainID]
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
		if !forceDue && !c.dueLocked(chainID, fallbackLast, interval, tick, now) {
			return nodeChainFlightStart{skip: "not_due"}
		}
	}
	st = c.stateLocked(chainID)
	call := &nodeChainFlightCall{done: make(chan struct{}), startedAt: now}
	st.inFlight = call
	st.overrideDue = nil
	return nodeChainFlightStart{leader: true, call: call}
}

// complete finishes a leader flight, wakes waiters and records the result for
// manual reuse when cache is true. advanced reports whether the round counted
// as a real probe start (not an all-cooldown zero-probe round or a canceled
// attempt). nextDue is an optional override for the next tier due time.
func (c *nodeChainProbeCoordinator) complete(chainID int64, call *nodeChainFlightCall, health domain.Health, err error, now time.Time, cache, advanced bool, nextDue *time.Time) {
	if c == nil || call == nil {
		return
	}
	c.mu.Lock()
	st := c.byChain[chainID]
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

// forget invalidates one chain's reusable result. An in-flight probe is not
// canceled and its waiters still receive the result, but its completion will
// not be cached.
func (c *nodeChainProbeCoordinator) forget(chainID int64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byChain[chainID]
	if st == nil {
		return
	}
	if st.inFlight != nil {
		st.last = nil
		st.discardLast = true
		return
	}
	delete(c.byChain, chainID)
}

// forgetAll invalidates every chain's reusable result (catalog/node-health
// changes). In-flight probes finish normally but are not cached unless the
// leader itself exempted the next invalidation (slow-refresh self refresh).
//
// The scheduling anchor (lastStart / overrideDue) is kept for idle chains: a
// node or catalog change invalidates reusable results, not the probe
// schedule. Without it the next due check would fall back to the persisted
// aggregate chain health, whose CheckedAt is the selected path's sample time
// and can be much older than the last probe start, making the chain look
// overdue on the very next tick. Idle anchors older than the retention are
// dropped so removed chains do not accumulate.
func (c *nodeChainProbeCoordinator) forgetAll(now time.Time) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	c.gen++
	gen := c.gen
	for id, st := range c.byChain {
		st.last = nil
		if st.inFlight != nil {
			if st.exemptGen != gen {
				st.discardLast = true
			}
			continue
		}
		if st.overrideDue == nil && (!st.hasStart || now.Sub(st.lastStart) > nodeChainFlightStateRetention) {
			delete(c.byChain, id)
		}
	}
}

// exemptNextInvalidation lets the leader's own catalog refresh during a slow
// candidate refresh avoid discarding its own result. The exemption applies to
// exactly the next invalidation generation.
func (c *nodeChainProbeCoordinator) exemptNextInvalidation(chainID int64) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byChain[chainID]
	if st != nil && st.inFlight != nil {
		st.exemptGen = c.gen + 1
	}
}

func (c *nodeChainProbeCoordinator) inFlight(chainID int64) bool {
	if c == nil {
		return false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byChain[chainID]
	return st != nil && st.inFlight != nil
}

func (c *nodeChainProbeCoordinator) lastCompletedAt(chainID int64) (time.Time, bool) {
	if c == nil {
		return time.Time{}, false
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	st := c.byChain[chainID]
	if st == nil || st.last == nil {
		return time.Time{}, false
	}
	return st.last.completedAt, true
}
