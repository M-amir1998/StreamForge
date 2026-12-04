// Package ratelimit provides process-local token buckets: one global bucket
// and one bucket per tenant, held in a map bounded by cardinality and idle TTL.
//
// Scope: limits are per process. With N ingress replicas the effective global
// rate is up to N times the configured value; this package never claims a
// cluster-wide quota.
package ratelimit

import (
	"errors"
	"sync"
	"time"
)

// Config for a Limiter.
type Config struct {
	GlobalRate  float64 // tokens per second across all tenants (0 = unlimited)
	GlobalBurst float64
	TenantRate  float64 // tokens per second per tenant (0 = unlimited)
	TenantBurst float64
	MaxTenants  int           // bound on tracked tenant buckets (default 10000)
	IdleTTL     time.Duration // idle buckets are evicted after this (default 10m)
	Now         func() time.Time
}

type bucket struct {
	tokens float64
	last   time.Time
}

func (b *bucket) refill(now time.Time, rate, burst float64) {
	if el := now.Sub(b.last).Seconds(); el > 0 {
		b.tokens = min(burst, b.tokens+el*rate)
	}
	b.last = now
}

// Limiter is safe for concurrent use.
type Limiter struct {
	mu      sync.Mutex
	cfg     Config
	global  bucket
	tenants map[string]*bucket
}

// Errors returned by Allow.
var (
	ErrTenantLimited  = errors.New("ratelimit: tenant rate exceeded")
	ErrGlobalLimited  = errors.New("ratelimit: global rate exceeded")
	ErrTooManyTenants = errors.New("ratelimit: tenant bucket capacity exhausted")
)

// New validates cfg.
func New(cfg Config) (*Limiter, error) {
	if cfg.GlobalRate < 0 || cfg.TenantRate < 0 || cfg.GlobalBurst < 0 || cfg.TenantBurst < 0 {
		return nil, errors.New("ratelimit: negative rate or burst")
	}
	if cfg.GlobalRate > 0 && cfg.GlobalBurst < 1 || cfg.TenantRate > 0 && cfg.TenantBurst < 1 {
		return nil, errors.New("ratelimit: burst must be >= 1 when a rate is set")
	}
	if cfg.MaxTenants <= 0 {
		cfg.MaxTenants = 10000
	}
	if cfg.IdleTTL <= 0 {
		cfg.IdleTTL = 10 * time.Minute
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	now := cfg.Now()
	return &Limiter{cfg: cfg, global: bucket{tokens: cfg.GlobalBurst, last: now}, tenants: map[string]*bucket{}}, nil
}

// Allow atomically takes n tokens from the tenant bucket and the global bucket,
// or takes nothing and returns an error plus a suggested wait.
func (l *Limiter) Allow(tenant string, n float64) (time.Duration, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	now := l.cfg.Now()
	var tb *bucket
	if l.cfg.TenantRate > 0 {
		tb = l.tenants[tenant]
		if tb == nil {
			if len(l.tenants) >= l.cfg.MaxTenants {
				l.evictIdle(now)
			}
			if len(l.tenants) >= l.cfg.MaxTenants {
				return time.Second, ErrTooManyTenants
			}
			tb = &bucket{tokens: l.cfg.TenantBurst, last: now}
			l.tenants[tenant] = tb
		}
		tb.refill(now, l.cfg.TenantRate, l.cfg.TenantBurst)
		if n > l.cfg.TenantBurst {
			return 0, ErrTenantLimited // can never succeed: request larger than burst
		}
		if tb.tokens < n {
			return wait(n-tb.tokens, l.cfg.TenantRate), ErrTenantLimited
		}
	}
	if l.cfg.GlobalRate > 0 {
		l.global.refill(now, l.cfg.GlobalRate, l.cfg.GlobalBurst)
		if n > l.cfg.GlobalBurst {
			return 0, ErrGlobalLimited
		}
		if l.global.tokens < n {
			return wait(n-l.global.tokens, l.cfg.GlobalRate), ErrGlobalLimited
		}
		l.global.tokens -= n
	}
	if tb != nil {
		tb.tokens -= n
	}
	return 0, nil
}

func wait(missing, rate float64) time.Duration {
	return time.Duration(missing / rate * float64(time.Second))
}

// evictIdle drops buckets idle longer than IdleTTL. Caller holds mu.
// Evicting an idle bucket is safe: a new bucket starts full, and an idle
// bucket would have refilled to full anyway once TTL >= burst/rate.
func (l *Limiter) evictIdle(now time.Time) {
	for k, b := range l.tenants {
		if now.Sub(b.last) > l.cfg.IdleTTL {
			delete(l.tenants, k)
		}
	}
}

// TrackedTenants returns the number of tenant buckets held.
func (l *Limiter) TrackedTenants() int {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.tenants)
}
