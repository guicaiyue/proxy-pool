package domain

import "time"

// NodeAccessCandidateCooldown backs off failed measurements, not route changes.
// Retry before the remaining healthy backup samples expire.
func NodeAccessCandidateCooldown(interval time.Duration, failures int, ttl time.Duration) time.Duration {
	if failures <= 0 || interval <= 0 {
		return 0
	}
	cap := 30 * time.Minute
	if ttl > 0 {
		cap = min(cap, ttl/2)
	}
	return min(cap, min(interval, cap)<<min(failures, 3))
}
