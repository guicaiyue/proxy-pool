package app

import (
	"context"
	"sync"
)

// probePriority orders waiters of the global probe limiter. Node sweeps,
// T1/manual probes and fixed-chain probes are high priority; T2/auto-chain
// candidate probes are low priority. Low-priority waiters are never starved:
// after at most one capacity worth of high-priority grants while a low waiter
// is queued, the oldest low waiter is served (bounded FIFO fallback).
type probePriority int

const (
	probePriorityLow probePriority = iota
	probePriorityHigh
)

const defaultProbeConcurrency = 8

// probeLimiter caps the number of concurrent Prober.Probe calls across all
// probe entry points (node sweep, node-chain tier jobs, auto-chain jobs and
// manual probes). It is acquired only at the leaf around Prober.Probe, never
// while another slot is held, so it cannot deadlock with per-chain locks.
type probeLimiter struct {
	mu        sync.Mutex
	capacity  int
	active    int
	high      []*probeWaiter
	low       []*probeWaiter
	highBurst int
}

type probeWaiter struct {
	ready   chan struct{}
	granted bool
}

func (l *probeLimiter) effectiveCapacityLocked() int {
	if l.capacity <= 0 {
		return defaultProbeConcurrency
	}
	return l.capacity
}

// SetCapacity updates the concurrency cap (settings.ProbeConcurrency). A
// non-positive value falls back to the default. Waiters are dispatched when
// the cap grows.
func (l *probeLimiter) SetCapacity(n int) {
	if n <= 0 {
		n = defaultProbeConcurrency
	}
	l.mu.Lock()
	l.capacity = n
	l.dispatchLocked()
	l.mu.Unlock()
}

// Capacity returns the effective concurrency cap.
func (l *probeLimiter) Capacity() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return l.effectiveCapacityLocked()
}

// Acquire reserves one probe slot, blocking until a slot is available or ctx
// is done. The returned error is ctx.Err() when the context is canceled.
func (l *probeLimiter) Acquire(ctx context.Context, priority probePriority) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	l.mu.Lock()
	if l.active < l.effectiveCapacityLocked() && len(l.high) == 0 && len(l.low) == 0 {
		l.active++
		l.mu.Unlock()
		return nil
	}
	w := &probeWaiter{ready: make(chan struct{})}
	if priority == probePriorityHigh {
		l.high = append(l.high, w)
	} else {
		l.low = append(l.low, w)
	}
	// Defensive: if a slot is free (e.g. after a capacity change), dispatch
	// immediately instead of waiting for a Release.
	l.dispatchLocked()
	l.mu.Unlock()

	select {
	case <-w.ready:
		if err := ctx.Err(); err != nil {
			// Granted concurrently with cancellation: return the slot.
			l.Release()
			return err
		}
		return nil
	case <-ctx.Done():
		l.mu.Lock()
		if w.granted {
			// The slot was granted just as the context was canceled.
			l.mu.Unlock()
			l.Release()
			return ctx.Err()
		}
		l.removeLocked(w, priority)
		l.mu.Unlock()
		return ctx.Err()
	}
}

// Release returns one probe slot and dispatches the next waiter.
func (l *probeLimiter) Release() {
	l.mu.Lock()
	if l.active > 0 {
		l.active--
	}
	l.dispatchLocked()
	l.mu.Unlock()
}

func (l *probeLimiter) removeLocked(w *probeWaiter, priority probePriority) {
	q := &l.high
	if priority != probePriorityHigh {
		q = &l.low
	}
	for i, item := range *q {
		if item == w {
			*q = append((*q)[:i], (*q)[i+1:]...)
			return
		}
	}
}

func (l *probeLimiter) dispatchLocked() {
	limit := l.effectiveCapacityLocked()
	for l.active < limit && (len(l.high) > 0 || len(l.low) > 0) {
		pickLow := false
		switch {
		case len(l.high) == 0:
			pickLow = true
		case len(l.low) == 0:
			pickLow = false
		default:
			// Serve high priority first, but after a bounded burst serve the
			// oldest low-priority waiter so it cannot be starved.
			pickLow = l.highBurst >= limit
		}
		var w *probeWaiter
		if pickLow {
			w = l.low[0]
			l.low = l.low[1:]
			l.highBurst = 0
		} else {
			w = l.high[0]
			l.high = l.high[1:]
			if len(l.low) > 0 {
				l.highBurst++
			} else {
				l.highBurst = 0
			}
		}
		w.granted = true
		l.active++
		close(w.ready)
	}
}
