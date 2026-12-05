//go:build exercise

package slowsink

import (
	"context"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
)

// Edit these and rerun.
const (
	produceEvery   = 10 * time.Millisecond
	producePerTick = 20 // 2000 records/s offered
	produceFor     = 1500 * time.Millisecond
	slowCallCost   = 20 * time.Millisecond // with maxBatch 10: at most 500 records/s handled
	maxBatch       = 10
	maxPoll        = 100
	highWatermark  = 400
	lowWatermark   = 200
)

func TestSlowSinkIsBoundedAndRecovers(t *testing.T) {
	const topic, group = "aggregates", "sink"
	tp := broker.TopicPartition{Topic: topic, Partition: 0}
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatal(err)
	}

	var slow atomic.Bool
	slow.Store(true)
	h := consumer.HandlerFunc(func(ctx context.Context, _ broker.TopicPartition, recs []*broker.Record) (int, error) {
		if slow.Load() {
			time.Sleep(slowCallCost) // a slow projection database
		}
		return len(recs), nil
	})
	cfg := consumer.Config{MaxPoll: maxPoll, PollWait: 20 * time.Millisecond, Lanes: 1, MaxBatch: maxBatch,
		HighWatermark: highWatermark, LowWatermark: lowWatermark, CommitInterval: 50 * time.Millisecond}
	rt := consumer.New(cfg, h, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return b.NewConsumer(group, []string{topic}, l, memory.ResetEarliest)
	})
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()

	// Producer: a steady rate faster than the slow handler.
	produced := make(chan int, 1)
	go func() {
		n := 0
		tick := time.NewTicker(produceEvery)
		defer tick.Stop()
		stop := time.After(produceFor)
		for {
			select {
			case <-stop:
				produced <- n
				return
			case <-tick.C:
				recs := make([]*broker.Record, producePerTick)
				for i := range recs {
					recs[i] = &broker.Record{Topic: topic, Key: fmt.Appendf(nil, "k%d", n%8), Value: []byte("revision")}
					n++
				}
				b.Producer().Produce(context.Background(), recs...)
			}
		}
	}()

	maxPending, sawPause := 0, false
	sample := func(phase string) {
		lag, _ := b.Lag(context.Background(), group, topic)
		for _, st := range rt.Status() {
			maxPending = max(maxPending, st.Pending)
			sawPause = sawPause || st.Paused
			t.Logf("%-8s pending=%-4d paused=%-5t committed=%-5d lag=%-5d oldest=%s",
				phase, st.Pending, st.Paused, st.Committed, lag[0].Lag, st.OldestPending)
		}
	}

	// Phase 1: slow handler while records arrive.
	var total int
	for waiting := true; waiting; {
		select {
		case total = <-produced:
			waiting = false
		case <-time.After(200 * time.Millisecond):
			sample("slow")
		}
	}
	sample("slow")

	// Phase 2: the database recovers.
	slow.Store(false)
	deadline := time.Now().Add(30 * time.Second)
	for b.Committed(group, tp) != int64(total) {
		if time.Now().After(deadline) {
			t.Fatalf("committed %d of %d", b.Committed(group, tp), total)
		}
		time.Sleep(5 * time.Millisecond) // polling an observable condition
	}
	sample("drained")
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	t.Logf("produced %d, handled %d, pauses %d, resumes %d, max pending %d (bound %d)",
		total, rt.Stats.Handled.Load(), rt.Stats.Pauses.Load(), rt.Stats.Resumes.Load(), maxPending, highWatermark+maxPoll)
	if maxPending > highWatermark+maxPoll {
		t.Fatalf("pending %d above the bound %d", maxPending, highWatermark+maxPoll)
	}
	if !sawPause {
		t.Fatal("the partition was never paused; is the handler slow enough?")
	}
	if got := rt.Stats.Handled.Load(); got != int64(total) {
		t.Fatalf("handled %d of %d", got, total)
	}
}
