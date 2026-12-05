//go:build exercise

package batchtune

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

// The cost model. Edit these and rerun.
const (
	records   = 2000
	callCost  = 1 * time.Millisecond  // fixed cost per handler call (one transaction)
	perRecord = 10 * time.Microsecond // cost per record inside a call
)

var batchSizes = []int{1, 8, 64, 512}

type result struct {
	batch    int
	calls    int64
	elapsed  time.Duration
	perSec   float64
	maxBatch int64
}

func TestBatchSizeThroughput(t *testing.T) {
	var results []result
	for _, size := range batchSizes {
		results = append(results, run(t, size))
	}
	for _, r := range results {
		t.Logf("max_batch=%-4d calls=%-5d largest batch=%-4d elapsed=%-8s throughput=%.0f records/s",
			r.batch, r.calls, r.maxBatch, r.elapsed.Round(time.Millisecond), r.perSec)
	}
	first, last := results[0], results[len(results)-1]
	if last.perSec <= first.perSec {
		t.Fatalf("max_batch=%d was not faster than max_batch=%d", last.batch, first.batch)
	}
}

func run(t *testing.T, maxBatch int) result {
	t.Helper()
	const topic, group = "in", "g"
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topic, 1); err != nil {
		t.Fatal(err)
	}
	recs := make([]*broker.Record, records)
	for i := range recs {
		recs[i] = &broker.Record{Topic: topic, Key: fmt.Appendf(nil, "k%d", i%16), Value: []byte("v")}
	}
	for _, r := range b.Producer().Produce(context.Background(), recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}

	var calls, largest atomic.Int64
	h := consumer.HandlerFunc(func(ctx context.Context, _ broker.TopicPartition, batch []*broker.Record) (int, error) {
		calls.Add(1)
		if n := int64(len(batch)); n > largest.Load() {
			largest.Store(n) // one lane: no concurrent writers
		}
		time.Sleep(callCost + time.Duration(len(batch))*perRecord)
		return len(batch), nil
	})
	cfg := consumer.Config{MaxPoll: 500, PollWait: 20 * time.Millisecond, Lanes: 1, MaxBatch: maxBatch,
		CommitInterval: 10 * time.Millisecond}
	rt := consumer.New(cfg, h, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return b.NewConsumer(group, []string{topic}, l, memory.ResetEarliest)
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	start := time.Now()
	go func() { done <- rt.Run(ctx) }()

	tp := broker.TopicPartition{Topic: topic, Partition: 0}
	deadline := time.Now().Add(60 * time.Second)
	for b.Committed(group, tp) != records {
		if time.Now().After(deadline) {
			t.Fatalf("max_batch=%d: committed %d of %d", maxBatch, b.Committed(group, tp), records)
		}
		time.Sleep(time.Millisecond) // polling an observable condition
	}
	elapsed := time.Since(start)
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return result{batch: maxBatch, calls: calls.Load(), elapsed: elapsed, perSec: records / elapsed.Seconds(), maxBatch: largest.Load()}
}
