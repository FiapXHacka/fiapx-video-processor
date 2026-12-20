package core

import (
	"context"
	"log/slog"
	"math/rand/v2"
	"time"
)

// DefaultRetryDelays is the in-process retry of one storage or broker operation (ADR-0018): ~6 min in total.
var DefaultRetryDelays = []time.Duration{
	5 * time.Second, 15 * time.Second, 30 * time.Second, 60 * time.Second, 120 * time.Second, 120 * time.Second,
}

// retryJitter spreads the retries of many pods hitting the same outage (±20%).
const retryJitter = 0.2

// retry runs op and, while it fails, runs it again after each delay. It retries only the operation that failed
// (an upload that fails does not run ffmpeg again). It gives up early when ctx ends or when permanent says so.
func (s *Service) retry(ctx context.Context, log *slog.Logger, what string, op func() error, permanent func(error) bool) error {
	err := op()
	for i, delay := range s.limits.RetryDelays {
		if err == nil || ctx.Err() != nil || (permanent != nil && permanent(err)) {
			return err
		}
		wait := jitter(delay)
		log.Warn("transient failure, retrying", "operation", what, "error", err,
			"retry", i+1, "of", len(s.limits.RetryDelays), "retry_in", wait)
		timer := time.NewTimer(wait)
		select {
		case <-ctx.Done():
			timer.Stop()
			return err
		case <-timer.C:
		}
		err = op()
	}
	return err
}

func jitter(d time.Duration) time.Duration {
	factor := 1 - retryJitter + 2*retryJitter*rand.Float64() //nolint:gosec // jitter, not security
	return time.Duration(float64(d) * factor)
}
