package e2e

import (
	"context"
	"runtime"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// While the DLQ is unavailable, a partition with a bad record stops at that
// record (fail closed): its commit point never passes it, the status reports
// the failure, retries are paced by backoff (no hot loop), and other
// partitions keep flowing. When the DLQ recovers, everything completes and
// each bad record has exactly one dead letter.
func TestDLQOutageFailsClosedWithoutHotLoop(t *testing.T) {
	const partitions = 2
	b := newBroker(t, partitions)
	var dlqDown atomic.Bool
	dlqDown.Store(true)
	var dlqAttempts atomic.Int64
	b.SetFaults(memory.Faults{ProduceError: func(r *broker.Record) error {
		if r.Topic == topics.DLQ && dlqDown.Load() {
			dlqAttempts.Add(1)
			return broker.ErrUnavailable
		}
		return nil
	}})
	ids := rawEvents(t, b, "dlq-outage", 300, 50) // every 50th event has an unknown schema version
	cfg := consumer.Config{Lanes: 1, MaxBatch: 10, Retry: retry.Policy{Initial: 20 * time.Millisecond, Max: 40 * time.Millisecond}}
	m := startMember(t, b, memberOpts{cfg: cfg})

	waitFor(t, "a partition failing", 5*time.Second, func() bool {
		for _, st := range m.rt.Status() {
			if st.FailingSince != nil && st.Attempts >= 2 {
				return true
			}
		}
		return false
	})
	before := dlqAttempts.Load()
	window := 500 * time.Millisecond
	time.Sleep(window) // measuring the retry rate over a fixed window
	rate := dlqAttempts.Load() - before
	// Full-jitter backoff capped at 40ms averages ≥ 20ms per attempt per
	// failing partition; a hot loop would make thousands of attempts.
	if rate > int64(partitions)*int64(window/(5*time.Millisecond)) {
		t.Fatalf("%d DLQ attempts in %s: retry hot loop", rate, window)
	}
	for _, st := range m.rt.Status() {
		firstBad := firstBadOffset(t, b, st.Partition)
		if firstBad >= 0 && st.Committed > firstBad {
			t.Fatalf("partition %d committed %d past its failing record at %d", st.Partition, st.Committed, firstBad)
		}
	}

	dlqDown.Store(false)
	waitFor(t, "recovered and committed", 10*time.Second, allCommitted(b, partitions))
	m.stop(t, true)
	got := normalizedIDs(t, b)
	dead := map[string]int{}
	for _, r := range b.AllRecords(topics.DLQ) {
		d, err := dlq.Decode(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		dead[d.EventID]++
		// The first bad record of a partition is the one that hit the outage;
		// later ones were still queued and are dead-lettered on attempt 1.
		if d.SourceOffset == firstBadOffset(t, b, d.SourcePartition) && d.Attempts < 2 {
			t.Fatalf("dead letter for %s records %d attempts; the outage forced retries", d.EventID, d.Attempts)
		}
	}
	for i, id := range ids {
		bad := i%50 == 49
		if bad && dead[id] != 1 || !bad && got[id] == 0 {
			t.Fatalf("event %s (bad=%v): normalized %d dead letters %d", id, bad, got[id], dead[id])
		}
	}
	for _, st := range m.rt.Status() {
		if st.FailingSince != nil {
			t.Fatalf("partition %d still reported failing", st.Partition)
		}
	}
}

func firstBadOffset(t *testing.T, b *memory.Broker, p int32) int64 {
	t.Helper()
	for _, r := range b.Records(topics.Raw, p) {
		if string(r.Value) != "" && containsVersion9(r.Value) {
			return r.Offset
		}
	}
	return -1
}

func containsVersion9(v []byte) bool {
	for i := 0; i+18 <= len(v); i++ {
		if string(v[i:i+18]) == `"schema_version":9` {
			return true
		}
	}
	return false
}

// Shutting down while partitions are paused with full queues and the sink is
// stalled finishes within the drain bound and leaks no goroutines.
func TestShutdownUnderStalledSinkLeaksNothing(t *testing.T) {
	base := runtime.NumGoroutine()
	b := newBroker(t, 4)
	rawEvents(t, b, "stall", 2000, 0)
	stall := &gatedProducer{inner: b.Producer()}
	stall.before = func(ctx context.Context, _ []*broker.Record) { <-ctx.Done() }
	cfg := consumer.Config{Lanes: 2, HighWatermark: 50, LowWatermark: 10, MaxPoll: 20, DrainTimeout: 150 * time.Millisecond}
	m := startMember(t, b, memberOpts{producer: stall, cfg: cfg})
	waitFor(t, "all partitions paused", 5*time.Second, func() bool {
		n := 0
		for _, st := range m.rt.Status() {
			if st.Paused {
				n++
			}
		}
		return n == 4
	})
	start := time.Now()
	m.stop(t, true)
	if el := time.Since(start); el > 3*time.Second {
		t.Fatalf("shutdown took %s with a stalled sink", el)
	}
	if m.rt.Stats.DrainTimeouts.Load() == 0 {
		t.Fatal("expected the drain bound to fire")
	}
	waitFor(t, "goroutines released", 5*time.Second, func() bool { return runtime.NumGoroutine() <= base+2 })
}
