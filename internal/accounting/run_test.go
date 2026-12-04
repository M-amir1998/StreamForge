package accounting

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

func TestRunSettlesThenObserves(t *testing.T) {
	ctx := context.Background()
	st := state.NewMemory()
	statetest.Register(t, st, "acc", statetest.Lenient(time.Minute))
	tp := broker.TopicPartition{Topic: statetest.Topic}
	ep, err := st.Acquire(ctx, "acc", tp, "t")
	if err != nil {
		t.Fatal(err)
	}
	var cs []state.Contribution
	var as []Attempt
	for i := range 20 {
		id := fmt.Sprintf("e%02d", i)
		as = append(as, Attempt{EventID: id, Outcome: Accepted})
		if i < 18 {
			cs = append(cs, statetest.C("t1", id, "k", cutoff, int64(i)))
		}
	}
	if _, err := st.Apply(ctx, state.Batch{Stage: "acc", Partition: tp, Epoch: ep, Window: statetest.Lenient(time.Minute), MaxOpenWindows: 100,
		MaxPendingOutbox: 1000, Contributions: cs, NextOffset: 18}); err != nil {
		t.Fatal(err)
	}
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topics.DLQ, 2); err != nil {
		t.Fatal(err)
	}
	d := &dlq.Record{Kind: dlq.KindDeadLetter, TenantID: "t1", EventID: "e18", Stage: "processor", ReasonCode: "invalid_payload", SourceTopic: topics.Raw}
	v, _ := d.Encode()
	b.Producer().Produce(ctx, &broker.Record{Topic: topics.DLQ, Key: d.Key(), Value: v})
	lags := []int64{3, 1, 0}
	calls := 0
	src := Sources{Lookup: st.Lookup, Windows: st.Windows, ReadDLQ: b.ReadTopic,
		Lag: func(context.Context) (int64, error) { calls++; return lags[min(calls-1, 2)], nil }}
	r, err := Run(ctx, src, "t1", "acc", as, time.Minute, time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	if !r.Settled || calls != 3 || r.Classes[ClassProcessed] != 18 || r.Classes[ClassDeadLettered] != 1 || r.Classes[ClassUnaccounted] != 1 ||
		r.ZeroLoss || r.Windows != 1 {
		t.Fatalf("report %+v (lag polls %d)", r, calls)
	}
	// Lag that never drains: the settle time bounds the wait, and missing
	// IDs are pending, not lost.
	src.Lag = func(context.Context) (int64, error) { return 7, nil }
	r, err = Run(ctx, src, "t1", "acc", as, 20*time.Millisecond, time.Millisecond)
	if err != nil || r.Settled || r.Lag != 7 || r.Classes[ClassPending] != 1 || r.Classes[ClassUnaccounted] != 0 {
		t.Fatalf("unsettled %+v %v", r, err)
	}
}
