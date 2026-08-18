package taskq

import (
	"math/rand/v2"
	"time"
)

// RetryDelayFunc computes the delay before retry attempt n+1. n is the
// number of failed attempts so far (0 for the first failure). err is the
// handler error that caused the failure.
type RetryDelayFunc func(n int, err error, task *ActiveTask) time.Duration

const (
	backoffBase = 2 * time.Second
	backoffMax  = 15 * time.Minute
)

// DefaultRetryDelay is exponential backoff with jitter: base 2s doubled per
// attempt, capped at 15m, then jittered to a uniformly random value in
// [d/2, d]. The jitter ("equal jitter") spreads retry storms after an
// outage so a thundering herd doesn't hit the backend in lockstep.
func DefaultRetryDelay(n int, _ error, _ *ActiveTask) time.Duration {
	return expBackoff(n, rand.Float64())
}

// expBackoff is the deterministic core of DefaultRetryDelay; r must be in
// [0, 1) and supplies the jitter. Split out for testability.
func expBackoff(n int, r float64) time.Duration {
	if n < 0 {
		n = 0
	}
	d := backoffBase
	for i := 0; i < n; i++ {
		d *= 2
		if d >= backoffMax {
			d = backoffMax
			break
		}
	}
	// Uniform in [d/2, d].
	half := d / 2
	return half + time.Duration(r*float64(half))
}
