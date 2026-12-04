package retry

import (
	"context"
	"errors"
	"testing"
	"time"
)

var errTransient = errors.New("transient")
var errPermanent = errors.New("permanent")

func isTransient(err error) bool { return errors.Is(err, errTransient) }

func TestBackoffBounds(t *testing.T) {
	p := Policy{Initial: 100 * time.Millisecond, Max: time.Second, Multiplier: 2}
	one := func() float64 { return 0.999999 }
	want := []time.Duration{100, 200, 400, 800, 1000, 1000}
	for i, w := range want {
		got := p.Backoff(i+1, one)
		if got > w*time.Millisecond || got < (w*time.Millisecond)*99/100 {
			t.Errorf("attempt %d: %v want ~%vms", i+1, got, w)
		}
	}
	if p.Backoff(3, func() float64 { return 0 }) != 0 {
		t.Error("full jitter must allow zero delay")
	}
}

type recordSleep struct{ waits []time.Duration }

func (r *recordSleep) sleep(ctx context.Context, d time.Duration) error {
	r.waits = append(r.waits, d)
	return ctx.Err()
}

func TestDoStopsOnPermanent(t *testing.T) {
	rs := &recordSleep{}
	calls := 0
	err := Do(context.Background(), Policy{MaxAttempts: 5}, isTransient, rs.sleep, func(int) error {
		calls++
		if calls < 2 {
			return errTransient
		}
		return errPermanent
	})
	if !errors.Is(err, errPermanent) || calls != 2 || len(rs.waits) != 1 {
		t.Fatalf("err=%v calls=%d waits=%v", err, calls, rs.waits)
	}
}

func TestDoExhausts(t *testing.T) {
	rs := &recordSleep{}
	calls := 0
	err := Do(context.Background(), Policy{MaxAttempts: 3}, isTransient, rs.sleep, func(int) error { calls++; return errTransient })
	if !errors.Is(err, ErrExhausted) || !errors.Is(err, errTransient) || calls != 3 || len(rs.waits) != 2 {
		t.Fatalf("err=%v calls=%d waits=%d", err, calls, len(rs.waits))
	}
}

type raErr struct{}

func (raErr) Error() string             { return "slow down" }
func (raErr) RetryAfter() time.Duration { return 3 * time.Second }
func (raErr) Is(target error) bool      { return target == errTransient }

func TestDoHonorsRetryAfterAndContext(t *testing.T) {
	rs := &recordSleep{}
	_ = Do(context.Background(), Policy{MaxAttempts: 2, Max: time.Second}, isTransient, rs.sleep, func(int) error { return raErr{} })
	if len(rs.waits) != 1 || rs.waits[0] != 3*time.Second {
		t.Fatalf("waits %v", rs.waits)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	calls := 0
	err := Do(ctx, Policy{}, isTransient, rs.sleep, func(int) error { calls++; return nil })
	if !errors.Is(err, context.Canceled) || calls != 0 {
		t.Fatalf("cancelled context: err=%v calls=%d", err, calls)
	}
}

func TestRealSleepCancels(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := RealSleep(ctx, time.Hour); !errors.Is(err, context.Canceled) {
		t.Fatal(err)
	}
}
