package source

import (
	"time"

	"github.com/cenkalti/backoff/v7"
)

// Source refresh retry bounds (REFACTOR §2.3): failures back off from 1 minute
// up to 30 minutes with jitter.
const (
	MinRetryDelay = time.Minute
	MaxRetryDelay = 30 * time.Minute
)

// RetryDelay returns the jittered backoff delay for the given zero-based
// attempt index (attempt 0 is the first failure). The result lies within
// ±20% of the exponential interval and never exceeds 1.2*MaxRetryDelay.
func RetryDelay(attempt int) time.Duration {
	if attempt < 0 {
		attempt = 0
	}
	b := backoff.NewExponentialBackOff()
	b.InitialInterval = MinRetryDelay
	b.MaxInterval = MaxRetryDelay
	b.Multiplier = 2
	b.RandomizationFactor = 0.2
	b.Reset()
	var d time.Duration
	for i := 0; i <= attempt; i++ {
		d = b.NextBackOff()
		if d == backoff.Stop {
			return MaxRetryDelay
		}
	}
	if d < 0 {
		return MinRetryDelay
	}
	return d
}

// NextAttempt returns now + RetryDelay(attempt).
func NextAttempt(now time.Time, attempt int) time.Time {
	return now.Add(RetryDelay(attempt))
}

// NextAttemptAfterFailure computes the next attempt time for a fetch error:
// permanent errors get no retry (zero time), retryable errors use attempt.
func NextAttemptAfterFailure(now time.Time, attempt int, err error) time.Time {
	if err == nil {
		return time.Time{}
	}
	if _, retryable := ClassifyFetchError(err); !retryable {
		return time.Time{}
	}
	return NextAttempt(now, attempt)
}
