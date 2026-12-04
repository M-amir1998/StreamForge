package ratelimit

import (
	"errors"
	"fmt"
	"testing"
	"time"
)

type clock struct{ t time.Time }

func (c *clock) now() time.Time      { return c.t }
func (c *clock) add(d time.Duration) { c.t = c.t.Add(d) }
func newClock() *clock               { return &clock{t: time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)} }

func TestTenantBucket(t *testing.T) {
	c := newClock()
	l, err := New(Config{TenantRate: 10, TenantBurst: 5, Now: c.now})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := l.Allow("a", 5); err != nil {
		t.Fatal(err)
	}
	wait, err := l.Allow("a", 1)
	if !errors.Is(err, ErrTenantLimited) || wait != 100*time.Millisecond {
		t.Fatalf("wait=%v err=%v", wait, err)
	}
	if _, err := l.Allow("b", 5); err != nil {
		t.Fatal("tenants share a bucket")
	}
	c.add(100 * time.Millisecond)
	if _, err := l.Allow("a", 1); err != nil {
		t.Fatalf("refill: %v", err)
	}
	if _, err := l.Allow("a", 6); !errors.Is(err, ErrTenantLimited) {
		t.Fatal("request larger than burst accepted")
	}
}

func TestGlobalCapsAllTenants(t *testing.T) {
	c := newClock()
	l, _ := New(Config{GlobalRate: 1, GlobalBurst: 3, TenantRate: 100, TenantBurst: 100, Now: c.now})
	ok := 0
	for i := 0; i < 10; i++ {
		if _, err := l.Allow(fmt.Sprintf("t%d", i), 1); err == nil {
			ok++
		} else if !errors.Is(err, ErrGlobalLimited) {
			t.Fatal(err)
		}
	}
	if ok != 3 {
		t.Fatalf("global admitted %d", ok)
	}
}

// A failed global check must not consume tenant tokens.
func TestAtomicity(t *testing.T) {
	c := newClock()
	l, _ := New(Config{GlobalRate: 1, GlobalBurst: 1, TenantRate: 1, TenantBurst: 2, Now: c.now})
	_, _ = l.Allow("a", 1)
	if _, err := l.Allow("a", 1); !errors.Is(err, ErrGlobalLimited) {
		t.Fatal(err)
	}
	c.add(time.Second) // global refills 1; tenant has 1 + 1 refill = 2
	if _, err := l.Allow("a", 1); err != nil {
		t.Fatal(err)
	}
}

func TestBoundedCardinality(t *testing.T) {
	c := newClock()
	l, _ := New(Config{TenantRate: 1, TenantBurst: 1, MaxTenants: 3, IdleTTL: time.Minute, Now: c.now})
	for i := 0; i < 3; i++ {
		_, _ = l.Allow(fmt.Sprintf("t%d", i), 1)
	}
	if _, err := l.Allow("t9", 1); !errors.Is(err, ErrTooManyTenants) {
		t.Fatalf("capacity not enforced: %v", err)
	}
	c.add(2 * time.Minute)
	if _, err := l.Allow("t9", 1); err != nil {
		t.Fatalf("idle buckets not evicted: %v", err)
	}
	if n := l.TrackedTenants(); n != 1 {
		t.Fatalf("tracked %d", n)
	}
}

func TestConfigValidation(t *testing.T) {
	for _, c := range []Config{{TenantRate: -1}, {TenantRate: 1}, {GlobalRate: 1, GlobalBurst: 0.5}} {
		if _, err := New(c); err == nil {
			t.Errorf("accepted %+v", c)
		}
	}
}
