package sink

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/projtest"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

func newBroker(t *testing.T) *memory.Broker {
	t.Helper()
	b := memory.New(memory.Config{MaxRecordsPerPartition: 1 << 20})
	for _, s := range []string{topics.Aggregate, topics.DLQ, topics.Quarantine} {
		if err := b.CreateTopic(s, 3); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

// publish writes records to the aggregate topic keyed like the relay.
func publish(t *testing.T, b *memory.Broker, recs []*aggregate.Record) {
	t.Helper()
	var out []*broker.Record
	for _, r := range recs {
		v, err := r.Encode()
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, &broker.Record{Topic: topics.Aggregate, Key: r.Key(), Value: v})
	}
	for _, res := range b.Producer().Produce(context.Background(), out...) {
		if res.Err != nil {
			t.Fatal(res.Err)
		}
	}
}

// dropCommits loses every commit while armed (the member "died" before
// committing what it inserted).
type dropCommits struct {
	broker.GroupConsumer
	armed *atomic.Bool
}

func (d *dropCommits) Commit(ctx context.Context, o map[broker.TopicPartition]int64) error {
	if d.armed.Load() {
		return nil
	}
	return d.GroupConsumer.Commit(ctx, o)
}

func run(t *testing.T, b *memory.Broker, s *Sink, maxBatch int, armed *atomic.Bool, until func() bool) {
	t.Helper()
	rt := consumer.New(consumer.Config{PollWait: 10 * time.Millisecond, CommitInterval: 5 * time.Millisecond, MaxBatch: maxBatch, Lanes: 2,
		DrainTimeout: 200 * time.Millisecond, Retry: retry.Policy{Initial: time.Millisecond, Max: 10 * time.Millisecond}}, s,
		func(l broker.GroupListener) (broker.GroupConsumer, error) {
			c, err := b.NewConsumer("sink", []string{topics.Aggregate}, l, memory.ResetEarliest)
			if err != nil {
				return nil, err
			}
			return &dropCommits{GroupConsumer: c, armed: armed}, nil
		})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	deadline := time.Now().Add(20 * time.Second)
	for !until() {
		if time.Now().After(deadline) {
			cancel()
			t.Fatal("sink did not finish")
		}
		time.Sleep(2 * time.Millisecond) // polling sink counters
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func committed(b *memory.Broker) func() bool {
	return func() bool {
		for p := range int32(3) {
			end := int64(len(b.Records(topics.Aggregate, p)))
			if end > 0 && b.Committed("sink", broker.TopicPartition{Topic: topics.Aggregate, Partition: p}) != end {
				return false
			}
		}
		return true
	}
}

// A member inserts everything and dies before committing; the next member
// replays the whole topic with other batch boundaries. The projection ends
// equal to the state store, every replayed record counted as a duplicate.
func TestCrashBeforeOffsetCommitReplaysIdempotently(t *testing.T) {
	src, recs := projtest.History(t, "proj", 300, 11)
	b := newBroker(t)
	publish(t, b, recs)
	publish(t, b, recs[:len(recs)/4]) // relay duplicates after a failure
	total := int64(len(recs) + len(recs)/4)
	p := analytics.NewMemory()
	var armed atomic.Bool
	armed.Store(true)
	first := New(p, b.Producer(), nil)
	run(t, b, first, 7, &armed, func() bool { return first.Stats.Records.Load() >= total })
	if first.Stats.Inserted.Load() != int64(len(recs)) || first.Stats.Duplicates.Load() != int64(len(recs)/4) {
		t.Fatalf("first member: inserted %d duplicates %d", first.Stats.Inserted.Load(), first.Stats.Duplicates.Load())
	}
	armed.Store(false)
	second := New(p, b.Producer(), nil)
	run(t, b, second, 100, &armed, committed(b))
	if second.Stats.Inserted.Load() != 0 || second.Stats.Duplicates.Load() != total {
		t.Fatalf("replay: inserted %d duplicates %d of %d", second.Stats.Inserted.Load(), second.Stats.Duplicates.Load(), total)
	}
	rep, err := analytics.Reconcile(context.Background(), src, p, "proj")
	if err != nil || !rep.Consistent() || rep.Matching == 0 {
		t.Fatalf("reconcile %+v %v", rep, err)
	}
}

func deadLetters(t *testing.T, b *memory.Broker) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, topic := range []string{topics.DLQ, topics.Quarantine} {
		for _, r := range b.AllRecords(topic) {
			d, err := dlq.Decode(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			if d.Stage != Stage || d.ProcessingVersion != Version || (topic == topics.Quarantine) != (d.TenantID == "") {
				t.Fatalf("record on %s: %+v", topic, d)
			}
			out[d.ReasonCode]++
		}
	}
	return out
}

func TestInvalidAndDivergentRecordsAreDeadLettered(t *testing.T) {
	_, recs := projtest.History(t, "proj", 60, 4)
	b := newBroker(t)
	p := analytics.NewMemory()
	s := New(p, b.Producer(), nil)
	if _, err := p.Insert(context.Background(), projtest.Rows(recs[:1])); err != nil {
		t.Fatal(err)
	}
	bad := *recs[0]
	bad.Sum = "77.000000" // stored revision, other content
	bv, _ := bad.Encode()
	var in []*broker.Record
	for i, r := range recs[1:6] {
		v, _ := r.Encode()
		in = append(in, &broker.Record{Topic: topics.Aggregate, Value: v, Offset: int64(i)})
	}
	in = append(in, &broker.Record{Topic: topics.Aggregate, Value: []byte(`{"aggregate_version":1}`), Offset: 5},
		&broker.Record{Topic: topics.Aggregate, Value: bv, Offset: 6})
	n, err := s.Handle(context.Background(), broker.TopicPartition{Topic: topics.Aggregate}, in)
	if err != nil || n != len(in) {
		t.Fatalf("handled %d: %v", n, err)
	}
	if got := deadLetters(t, b); got[ReasonInvalid] != 1 || got[ReasonDivergent] != 1 || len(got) != 2 {
		t.Fatalf("dead letters %v", got)
	}
	if s.Stats.Inserted.Load() != 5 || s.Stats.Invalid.Load() != 1 || s.Stats.Divergent.Load() != 1 {
		t.Fatalf("stats inserted %d invalid %d divergent %d", s.Stats.Inserted.Load(), s.Stats.Invalid.Load(), s.Stats.Divergent.Load())
	}
	if c, _ := p.Counts(context.Background(), "proj"); c.Revisions != 6 {
		t.Fatalf("stored %d revisions", c.Revisions)
	}
}

type down struct{ analytics.Projection }

func (down) Insert(context.Context, []analytics.Row) (analytics.InsertResult, error) {
	return analytics.InsertResult{}, errors.New("connection refused")
}

type failing struct{ broker.Producer }

func (failing) Produce(_ context.Context, rs ...*broker.Record) []broker.ProduceResult {
	out := make([]broker.ProduceResult, len(rs))
	for i := range out {
		out[i].Err = broker.ErrUnavailable
	}
	return out
}

// Infrastructure failures fail the batch (nothing handled, nothing skipped);
// the retry after a DLQ outage repeats the insert harmlessly.
func TestInfrastructureFailuresFailClosed(t *testing.T) {
	_, recs := projtest.History(t, "proj", 30, 6)
	b := newBroker(t)
	v, _ := recs[0].Encode()
	in := []*broker.Record{{Topic: topics.Aggregate, Value: v}, {Topic: topics.Aggregate, Value: []byte("not json"), Offset: 1}}
	tp := broker.TopicPartition{Topic: topics.Aggregate}
	s := New(down{analytics.NewMemory()}, b.Producer(), nil)
	if n, err := s.Handle(context.Background(), tp, in); n != 0 || err == nil || s.Stats.StoreErrors.Load() != 1 {
		t.Fatalf("projection down: %d %v", n, err)
	}
	p := analytics.NewMemory()
	s = New(p, failing{}, nil)
	if n, err := s.Handle(context.Background(), tp, in); n != 0 || err == nil || s.Stats.DLQFailures.Load() != 1 {
		t.Fatalf("dlq down: %d %v", n, err)
	}
	s = New(p, b.Producer(), nil)
	if n, err := s.Handle(context.Background(), tp, in); n != 2 || err != nil || s.Stats.Duplicates.Load() != 1 {
		t.Fatalf("retry: %d %v dup %d", n, err, s.Stats.Duplicates.Load())
	}
}
