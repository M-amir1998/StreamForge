package state_test

import (
	"context"
	"errors"
	"math/big"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
)

func TestMemoryContract(t *testing.T) {
	shared := state.NewMemory()
	statetest.Run(t, func(*testing.T) state.Store { return shared })
}

var tp = broker.TopicPartition{Topic: "sf.events.normalized", Partition: 0}

func TestAmbiguousCommitRetryChangesNothing(t *testing.T) {
	ctx := context.Background()
	m := state.NewMemory()
	statetest.Register(t, m, "agg", statetest.Lenient(time.Minute))
	ep, _ := m.Acquire(ctx, "agg", tp, "a")
	c := statetest.C("t1", "e1", "k", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), 0, state.Metric{Name: "v", Micro: 42})
	b := state.Batch{Stage: "agg", Partition: tp, Epoch: ep, Window: statetest.Lenient(time.Minute), MaxOpenWindows: 10, MaxPendingOutbox: 1_000_000, Contributions: []state.Contribution{c}, NextOffset: 1}
	lost := errors.New("connection lost during COMMIT")
	m.FailAfterCommit = func(state.Batch) error { return lost }
	if _, err := m.Apply(ctx, b); !errors.Is(err, lost) {
		t.Fatalf("want ambiguous failure, got %v", err)
	}
	m.FailAfterCommit = nil
	r, err := m.Apply(ctx, b) // the caller retries the same batch
	if err != nil || r.Applied != 0 || r.Duplicates != 1 {
		t.Fatalf("retry: %+v %v", r, err)
	}
	ws, _ := m.Windows(ctx, "agg", "t1", 0)
	if len(ws) != 1 || ws[0].Count != 1 || ws[0].Sum.Int64() != 42 || ws[0].Revision != 1 {
		t.Fatalf("windows after ambiguous commit + retry: %+v", ws)
	}
}

func TestFailureBeforeCommitLeavesNoState(t *testing.T) {
	ctx := context.Background()
	m := state.NewMemory()
	statetest.Register(t, m, "agg", statetest.Lenient(time.Minute))
	ep, _ := m.Acquire(ctx, "agg", tp, "a")
	c := statetest.C("t1", "e1", "k", time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), 0)
	b := state.Batch{Stage: "agg", Partition: tp, Epoch: ep, Window: statetest.Lenient(time.Minute), MaxOpenWindows: 10, MaxPendingOutbox: 1_000_000, Contributions: []state.Contribution{c}, NextOffset: 1}
	m.FailBeforeCommit = func(state.Batch) error { return errors.New("injected") }
	if _, err := m.Apply(ctx, b); err == nil {
		t.Fatal("want error")
	}
	if n, _ := m.InboxCount(ctx, "agg"); n != 0 {
		t.Fatalf("inbox %d", n)
	}
	if _, err := m.Progress(ctx, "agg", tp); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("progress written: %v", err)
	}
	m.FailBeforeCommit = nil
	if r, err := m.Apply(ctx, b); err != nil || r.Applied != 1 {
		t.Fatalf("retry: %+v %v", r, err)
	}
}

func TestDecimalRoundTrip(t *testing.T) {
	for _, s := range []string{"0.000000", "1.500000", "-0.000001", "123456789012345678901234567890.123456", "-7.000000"} {
		v, err := state.ParseDecimal(s)
		if err != nil {
			t.Fatal(err)
		}
		if got := state.FormatMicro(v); got != s {
			t.Fatalf("%s -> %s", s, got)
		}
	}
	for in, want := range map[string]int64{"1": 1_000_000, "0.5": 500_000, "-2.25": -2_250_000, "3.000001": 3_000_001} {
		v, err := state.ParseDecimal(in)
		if err != nil || v.Cmp(big.NewInt(want)) != 0 {
			t.Fatalf("%s: %v %v", in, v, err)
		}
	}
	for _, bad := range []string{"", "1.0000001", "abc", ".5", "1.2.3", "--1"} {
		if _, err := state.ParseDecimal(bad); err == nil {
			t.Fatalf("%q accepted", bad)
		}
	}
}

func TestToMicro(t *testing.T) {
	for in, want := range map[float64]int64{0.1: 100_000, 0.2: 200_000, -1.000001: -1_000_001, 21.5: 21_500_000} {
		if got, err := state.ToMicro(in); err != nil || got != want {
			t.Fatalf("%v: %d %v", in, got, err)
		}
	}
	for _, bad := range []float64{1e12, -1e12, 1e300} {
		if _, err := state.ToMicro(bad); !errors.Is(err, state.ErrData) {
			t.Fatalf("%v accepted", bad)
		}
	}
}

func TestWindowStart(t *testing.T) {
	at := time.Date(2026, 3, 1, 12, 34, 56, 789, time.FixedZone("X", 3600))
	if got := state.WindowStart(at, time.Minute); !got.Equal(time.Date(2026, 3, 1, 11, 34, 0, 0, time.UTC)) || got.Location() != time.UTC {
		t.Fatalf("got %v", got)
	}
	// 7s windows align to the Unix epoch, not to the minute.
	if got := state.WindowStart(time.Unix(15, 0), 7*time.Second); got.Unix() != 14 {
		t.Fatalf("got %v", got.Unix())
	}
	if got := state.WindowStart(time.Unix(-1, 0), 10*time.Second); got.Unix() != -10 {
		t.Fatalf("pre-epoch floor: %v", got.Unix())
	}
}
