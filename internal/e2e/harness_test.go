package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

const group = "sf-processor"

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	waitForDetail(t, what, timeout, cond, nil)
}

// waitForDetail is waitFor that reports detail() (progress at the deadline)
// when it times out.
func waitForDetail(t *testing.T, what string, timeout time.Duration, cond func() bool, detail func() string) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			if detail != nil {
				t.Fatalf("timed out waiting for %s: %s", what, detail())
			}
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond) // polling an observable condition
	}
}

func newBroker(t *testing.T, partitions int32) *memory.Broker {
	t.Helper()
	b := memory.New(memory.Config{MaxRecordsPerPartition: 1 << 20})
	for _, s := range topics.Local(partitions) {
		if err := b.CreateTopic(s.Name, s.Partitions); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func newPipeline(t *testing.T) *pipeline.Pipeline {
	t.Helper()
	p, err := pipeline.New(pipeline.Config{Version: "v1"}, schema.Builtin(), event.DefaultTimePolicy)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// rawEvents writes n valid raw envelopes (and, if bad > 0, every bad-th one
// with an unknown schema version) directly to the raw topic.
func rawEvents(t *testing.T, b *memory.Broker, prefix string, n, bad int) []string {
	t.Helper()
	ids := make([]string, n)
	recs := make([]*broker.Record, n)
	for i := range recs {
		ids[i] = fmt.Sprintf("%s-%05d", prefix, i)
		v := 1
		if bad > 0 && i%bad == bad-1 {
			v = 9
		}
		src := fmt.Sprintf("dev-%d", i%13)
		env := &event.Envelope{EventID: ids[i], TenantID: "tenant-a", SourceID: src, EventType: "infra.health", SchemaVersion: v,
			EventTime: t0.Add(time.Duration(i) * time.Millisecond), ReceivedAt: t0, PartitionKey: "tenant-a/" + src,
			Payload: json.RawMessage(fmt.Sprintf(`{"host":"%s","cpu_pct":%d,"mem_pct":1,"healthy":true}`, src, i%100))}
		val, err := event.EncodeEnvelope(env)
		if err != nil {
			t.Fatal(err)
		}
		recs[i] = &broker.Record{Topic: topics.Raw, Key: []byte(env.PartitionKey), Value: val}
	}
	for _, r := range b.Producer().Produce(context.Background(), recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	return ids
}

// normalizedIDs counts normalized outputs per event ID (duplicates allowed).
func normalizedIDs(t *testing.T, b *memory.Broker) map[string]int {
	t.Helper()
	out := map[string]int{}
	for _, r := range b.AllRecords(topics.Normalized) {
		n, err := pipeline.DecodeNormalized(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		out[n.EventID]++
	}
	return out
}

func allCommitted(b *memory.Broker, partitions int32) func() bool {
	return func() bool {
		for p := range partitions {
			tp := broker.TopicPartition{Topic: topics.Raw, Partition: p}
			end := int64(len(b.Records(topics.Raw, p)))
			if end > 0 && b.Committed(group, tp) != end {
				return false
			}
		}
		return true
	}
}

// crashable wraps a memory consumer. After crash(), Poll and Commit fail as
// if the process had died: nothing more is committed by this member.
type crashable struct {
	broker.GroupConsumer
	mc      *memory.Consumer
	crashed atomic.Bool
}

var errCrashed = errors.New("member crashed")

func (c *crashable) Poll(ctx context.Context, n int) (broker.Fetch, error) {
	if c.crashed.Load() {
		return broker.Fetch{}, broker.ErrClosed
	}
	return c.GroupConsumer.Poll(ctx, n)
}

func (c *crashable) Commit(ctx context.Context, o map[broker.TopicPartition]int64) error {
	if c.crashed.Load() {
		return errCrashed
	}
	return c.GroupConsumer.Commit(ctx, o)
}

// member is one processor instance.
type member struct {
	rt     *consumer.Runtime
	proc   *processor.Processor
	cc     atomic.Pointer[crashable]
	cancel context.CancelFunc
	done   chan error
}

type memberOpts struct {
	producer broker.Producer // defaults to the broker's producer
	cfg      consumer.Config
}

func startMember(t *testing.T, b *memory.Broker, o memberOpts) *member {
	t.Helper()
	prod := o.producer
	if prod == nil {
		prod = b.Producer()
	}
	m := &member{done: make(chan error, 1), proc: processor.New(newPipeline(t), prod, nil)}
	cfg := o.cfg
	if cfg.PollWait == 0 {
		cfg.PollWait = 20 * time.Millisecond
	}
	if cfg.CommitInterval == 0 {
		cfg.CommitInterval = 10 * time.Millisecond
	}
	if cfg.Retry == (retry.Policy{}) {
		cfg.Retry = retry.Policy{Initial: 2 * time.Millisecond, Max: 20 * time.Millisecond}
	}
	if cfg.DrainTimeout == 0 {
		cfg.DrainTimeout = 200 * time.Millisecond
	}
	m.rt = consumer.New(cfg, m.proc, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		mc, err := b.NewConsumer(group, []string{topics.Raw}, l, memory.ResetEarliest)
		if err != nil {
			return nil, err
		}
		c := &crashable{GroupConsumer: mc, mc: mc}
		m.cc.Store(c)
		return c, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	go func() { m.done <- m.rt.Run(ctx) }()
	t.Cleanup(func() { m.stop(t, true) })
	return m
}

// crash simulates process death: no further polls or commits, and the
// session expires so the group reassigns the partitions.
func (m *member) crash(t *testing.T, b *memory.Broker) {
	t.Helper()
	c := m.cc.Load()
	c.crashed.Store(true)
	b.ExpireSession(c.mc)
	m.stop(t, false)
}

func (m *member) stop(t *testing.T, clean bool) {
	t.Helper()
	if m.cancel == nil {
		return
	}
	m.cancel()
	m.cancel = nil
	select {
	case err := <-m.done:
		if clean && err != nil {
			t.Errorf("run: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("member did not stop")
	}
}

// gatedProducer lets a test freeze publishing at a chosen point.
type gatedProducer struct {
	inner broker.Producer
	// hook runs before (when before=true) or after the inner Produce for
	// every call; it may block until ctx is done.
	before, after func(ctx context.Context, recs []*broker.Record)
}

func (g *gatedProducer) Produce(ctx context.Context, recs ...*broker.Record) []broker.ProduceResult {
	if g.before != nil {
		g.before(ctx, recs)
		if err := ctx.Err(); err != nil {
			res := make([]broker.ProduceResult, len(recs))
			for i := range res {
				res[i].Err = fmt.Errorf("%w: %w", broker.ErrAmbiguous, err)
			}
			return res
		}
	}
	res := g.inner.Produce(ctx, recs...)
	if g.after != nil {
		g.after(ctx, recs)
		if err := ctx.Err(); err != nil {
			// The effect was written, but the caller never learns it.
			for i := range res {
				res[i].Err = fmt.Errorf("%w: %w", broker.ErrAmbiguous, err)
			}
		}
	}
	return res
}

func (g *gatedProducer) Close() {}

func containsEvent(recs []*broker.Record, id string) bool {
	for _, r := range recs {
		if n, err := pipeline.DecodeNormalized(r.Value); err == nil && n.EventID == id {
			return true
		}
	}
	return false
}
