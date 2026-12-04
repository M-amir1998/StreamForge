//go:build integration

package consumer

import (
	"context"
	"fmt"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/kafka"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

type kenv struct {
	cfg   kafka.Config
	adm   *kafka.Admin
	prod  *kafka.Producer
	topic string
	group string
}

func newKafka(t *testing.T, partitions int32) *kenv {
	t.Helper()
	b := os.Getenv("SF_KAFKA_BROKERS")
	if b == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	cfg := kafka.Config{Brokers: strings.Split(b, ","), ClientID: "sf-it-consumer", ProduceTimeout: 15 * time.Second,
		MaxBufferedRecords: 5000, SessionTimeout: 10 * time.Second, RebalanceTimeout: 20 * time.Second, FetchMaxWait: 100 * time.Millisecond}
	adm, err := kafka.NewAdmin(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(adm.Close)
	prod, err := kafka.NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(prod.Close)
	name := fmt.Sprintf("it.consumer.%s.%d", strings.ToLower(t.Name()), time.Now().UnixNano())
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	spec := topics.Spec{Name: name, Partitions: partitions, ReplicationFactor: 1, RetentionMS: 3600_000, RetentionBytes: 8 << 20,
		SegmentBytes: 1 << 20, CleanupPolicy: "delete", MaxMessageBytes: 1 << 20, MinInSyncReplicas: 1}
	if err := adm.EnsureTopics(ctx, []topics.Spec{spec}); err != nil {
		t.Fatal(err)
	}
	return &kenv{cfg: cfg, adm: adm, prod: prod, topic: name, group: "g-" + name}
}

func (k *kenv) produce(t *testing.T, from, n, keys int) {
	t.Helper()
	recs := make([]*broker.Record, n)
	for i := range recs {
		recs[i] = &broker.Record{Topic: k.topic, Key: fmt.Appendf(nil, "k%d", (from+i)%keys), Value: fmt.Appendf(nil, "%d", from+i)}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, r := range k.prod.Produce(ctx, recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
}

func (k *kenv) start(t *testing.T, cfg Config, h Handler, rec *recorder) *member {
	t.Helper()
	m := &member{done: make(chan error, 1)}
	m.rt = New(cfg, h, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		c, err := kafka.NewConsumer(k.cfg, k.group, []string{k.topic}, l)
		if err != nil {
			return nil, err
		}
		m.cc = &checked{GroupConsumer: c, rec: rec}
		return m.cc, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	go func() { m.done <- m.rt.Run(ctx) }()
	t.Cleanup(func() { m.stop(t) })
	return m
}

// fullyCommitted reports whether the group's committed offset equals the log
// end on every partition.
func (k *kenv) fullyCommitted() bool {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	lag, err := k.adm.Lag(ctx, k.group, k.topic)
	if err != nil {
		return false
	}
	for _, pl := range lag {
		if pl.Committed != pl.End {
			return false
		}
	}
	return len(lag) > 0
}

func kafkaCfg() Config {
	return Config{MaxPoll: 200, PollWait: 100 * time.Millisecond, CommitInterval: 50 * time.Millisecond, DrainTimeout: 2 * time.Second,
		CommitTimeout: 5 * time.Second, Retry: retry.Policy{Initial: 5 * time.Millisecond, Max: 50 * time.Millisecond}}
}

func TestKafkaRuntimeRebalanceUnderLoad(t *testing.T) {
	k := newKafka(t, 6)
	k.produce(t, 0, 3000, 50)
	h := newRecorder()
	h.delay = 300 * time.Microsecond
	cfg := kafkaCfg()
	cfg.Lanes = 2
	m1 := k.start(t, cfg, h.as(1), h)
	waitFor(t, "progress", 30*time.Second, func() bool { return h.total() > 500 })
	m2 := k.start(t, cfg, h.as(2), h)
	waitFor(t, "m2 owns partitions", 30*time.Second, func() bool { return len(m2.rt.Assignment()) > 0 })
	k.produce(t, 3000, 1000, 50)
	m1.stop(t)
	k.produce(t, 4000, 500, 50)
	waitFor(t, "all committed", 60*time.Second, k.fullyCommitted)
	m2.stop(t)
	if h.overlap.Load() {
		t.Fatal("a partition was handled by two members concurrently")
	}
	if h.total() != 4500 {
		t.Fatalf("handled %d distinct records, want 4500", h.total())
	}
	if m1.rt.Stats.Revoked.Load() == 0 || m1.rt.Stats.NotOwned.Load() != 0 || m2.rt.Stats.NotOwned.Load() != 0 {
		t.Fatalf("revoked %d, not-owned %d/%d", m1.rt.Stats.Revoked.Load(), m1.rt.Stats.NotOwned.Load(), m2.rt.Stats.NotOwned.Load())
	}
	t.Logf("m1: assigned %d revoked %d commits %d; m2: assigned %d commits %d; redelivered %d",
		m1.rt.Stats.Assigned.Load(), m1.rt.Stats.Revoked.Load(), m1.rt.Stats.Commits.Load(),
		m2.rt.Stats.Assigned.Load(), m2.rt.Stats.Commits.Load(), m1.rt.Stats.Handled.Load()+m2.rt.Stats.Handled.Load()-4500)
}

// franz-go keeps a partition paused across revoke/reassign. A partition that
// m1 paused, lost to m2 and got back must be resumed by the new session.
func TestKafkaRuntimePauseRevokeReassign(t *testing.T) {
	k := newKafka(t, 2)
	k.produce(t, 0, 600, 20)
	h := newRecorder()
	gate := make(chan struct{})
	var gated atomic.Bool
	gated.Store(true)
	slow := HandlerFunc(func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
		if gated.Load() {
			select {
			case <-gate:
			case <-ctx.Done():
				return 0, ctx.Err()
			}
		}
		return h.handleAs(1, ctx, tp, recs)
	})
	cfg := kafkaCfg()
	cfg.HighWatermark, cfg.LowWatermark, cfg.MaxPoll, cfg.DrainTimeout = 40, 10, 20, 300*time.Millisecond
	m1 := k.start(t, cfg, slow, h)
	waitFor(t, "m1 paused both partitions", 30*time.Second, func() bool { return m1.rt.Stats.Pauses.Load() >= 2 })
	m2 := k.start(t, kafkaCfg(), h.as(2), h)
	waitFor(t, "m2 took a partition", 30*time.Second, func() bool { return len(m2.rt.Assignment()) == 1 })
	m2.stop(t) // the partition returns to m1, which had it paused
	waitFor(t, "m1 owns both again", 30*time.Second, func() bool { return len(m1.rt.Assignment()) == 2 })
	gated.Store(false)
	close(gate)
	waitFor(t, "all committed", 60*time.Second, k.fullyCommitted)
	m1.stop(t)
	if h.total() != 600 || h.overlap.Load() {
		t.Fatalf("handled %d overlap %v", h.total(), h.overlap.Load())
	}
}
