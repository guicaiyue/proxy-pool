package app

import (
	"sync"

	"github.com/guicaiyue/proxy-pool/backend/internal/domain"
)

// nodeAccessLocks is the single package-level per-landing lock map shared by
// ProbeService (probe/refresh) and NodeAccessService (create/delete/replace).
var nodeAccessLocks = struct {
	mu        sync.Mutex
	byLanding map[domain.NodeKey]*sync.Mutex
}{byLanding: make(map[domain.NodeKey]*sync.Mutex)}

// lockNodeAccessLanding acquires the shared per-landing mutex and returns its
// unlock function. Locks are non-reentrant: callers must never acquire the
// same landing lock a second time on the same goroutine stack.
func lockNodeAccessLanding(landing domain.NodeKey) func() {
	nodeAccessLocks.mu.Lock()
	mu, ok := nodeAccessLocks.byLanding[landing]
	if !ok {
		mu = &sync.Mutex{}
		nodeAccessLocks.byLanding[landing] = mu
	}
	nodeAccessLocks.mu.Unlock()
	mu.Lock()
	return mu.Unlock
}
