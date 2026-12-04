// Package retry implements bounded exponential backoff with full jitter.
//
// Every retry loop in StreamForge is bounded by attempts and by the caller's
// context deadline; there is no infinite retry. Callers classify errors: only
// errors for which the classifier returns true are retried, so permanent
// failures (validation, authorization) fail fast.
package retry

import (
	"context"
	"errors"
	"math/rand/v2"
	"time"
)

// Policy configures backoff. Zero values get safe defaults.
type Policy struct {
	Initial     time.Duration // first backoff ceiling (default 100ms)
	Max         time.Duration // backoff ceiling cap (default 5s)
	Multiplier  float64       // growth factor (default 2)
	MaxAttempts int           // total attempts including the first (default 5)
}

func (p Policy) withDefaults() Policy {
	if p.Initial <= 0 {
		p.Initial = 100 * time.Millisecond
	}
	if p.Max <= 0 {
		p.Max = 5 * time.Second
	}
	if p.Multiplier < 1 {
		p.Multiplier = 2
	}
	if p.MaxAttempts <= 0 {
		p.MaxAttempts = 5
	}
	return p
}

// Backoff returns the full-jitter delay before retry number attempt (1-based):
// uniform in [0, min(Max, Initial*Multiplier^(attempt-1))].
func (p Policy) Backoff(attempt int, rnd func() float64) time.Duration {
	p = p.withDefaults()
	ceil := float64(p.Initial)
	for i := 1; i < attempt && ceil < float64(p.Max); i++ {
		ceil *= p.Multiplier
	}
	ceil = min(ceil, float64(p.Max))
	if rnd == nil {
		rnd = rand.Float64
	}
	return time.Duration(rnd() * ceil)
}

// Sleeper waits for d or until ctx is done. Tests substitute a fake.
type Sleeper func(ctx context.Context, d time.Duration) error

// RealSleep waits using a timer that is always stopped.
func RealSleep(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

// ErrExhausted wraps the last error when attempts run out.
var ErrExhausted = errors.New("retry: attempts exhausted")

// Delay lets an error request a minimum wait (e.g. HTTP Retry-After).
type Delay interface{ RetryAfter() time.Duration }

// Do calls fn until it succeeds, returns a non-retryable error, attempts are
// exhausted or ctx ends. fn receives the 1-based attempt number.
func Do(ctx context.Context, p Policy, retryable func(error) bool, sleep Sleeper, fn func(attempt int) error) error {
	p = p.withDefaults()
	if sleep == nil {
		sleep = RealSleep
	}
	var last error
	for attempt := 1; attempt <= p.MaxAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			if last != nil {
				return errors.Join(err, last)
			}
			return err
		}
		last = fn(attempt)
		if last == nil {
			return nil
		}
		if !retryable(last) {
			return last
		}
		if attempt == p.MaxAttempts {
			break
		}
		d := p.Backoff(attempt, nil)
		var ra Delay
		if errors.As(last, &ra) && ra.RetryAfter() > d {
			d = ra.RetryAfter()
		}
		if err := sleep(ctx, d); err != nil {
			return errors.Join(err, last)
		}
	}
	return errors.Join(ErrExhausted, last)
}
