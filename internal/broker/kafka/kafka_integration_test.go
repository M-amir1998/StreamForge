//go:build integration

package kafka

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// These tests need a real broker: scripts/test/integration.sh starts one and
// sets SF_KAFKA_BROKERS. Every test uses unique topic and group names, so
// reruns against the same broker do not interfere.

func brokers(t *testing.T) []string {
	t.Helper()
	b := os.Getenv("SF_KAFKA_BROKERS")
	if b == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	return strings.Split(b, ",")
}

func testConfig(t *testing.T) Config {
	return Config{
		Brokers: brokers(t), ClientID: "sf-it", ProduceTimeout: 15 * time.Second, MaxBufferedRecords: 1000,
		SessionTimeout: 10 * time.Second, RebalanceTimeout: 15 * time.Second, FetchMaxWait: 200 * time.Millisecond,
	}
}

func unique(t *testing.T, prefix string) string {
	return fmt.Sprintf("it.%s.%s.%d", prefix, strings.ToLower(strings.ReplaceAll(t.Name(), "/", "-")), time.Now().UnixNano())
}

func spec(name string, partitions int32) topics.Spec {
	return topics.Spec{Name: name, Partitions: partitions, ReplicationFactor: 1, RetentionMS: 3600_000,
		RetentionBytes: 8 << 20, SegmentBytes: 1 << 20, CleanupPolicy: "delete", MaxMessageBytes: 1 << 20, MinInSyncReplicas: 1}
}

func setup(t *testing.T, partitions int32) (Config, *Admin, string) {
	t.Helper()
	cfg := testConfig(t)
	adm, err := NewAdmin(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(adm.Close)
	name := unique(t, "topic")
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := adm.EnsureTopics(ctx, []topics.Spec{spec(name, partitions)}); err != nil {
		t.Fatal(err)
	}
	return cfg, adm, name
}

func TestEnsureTopicsAppliesConfigAndIsIdempotent(t *testing.T) {
	cfg, adm, name := setup(t, 3)
	_ = cfg
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	got, err := adm.DescribeConfigs(ctx, name)
	if err != nil {
		t.Fatal(err)
	}
	for k, want := range map[string]string{"segment.bytes": "1048576", "retention.bytes": "8388608", "retention.ms": "3600000",
		"cleanup.policy": "delete", "max.message.bytes": "1048576", "min.insync.replicas": "1"} {
		if got[k] != want {
			t.Errorf("%s = %q, want %q", k, got[k], want)
		}
	}
	if n, err := adm.Partitions(ctx, name); err != nil || n != 3 {
		t.Fatalf("partitions %d %v", n, err)
	}
	if err := adm.EnsureTopics(ctx, []topics.Spec{spec(name, 3)}); err != nil {
		t.Fatalf("second ensure: %v", err)
	}
	if err := adm.EnsureTopics(ctx, []topics.Spec{spec(name, 5)}); !errors.Is(err, ErrPartitionMismatch) {
		t.Fatalf("expected partition mismatch, got %v", err)
	}
	if n, _ := adm.Partitions(ctx, name); n != 3 {
		t.Fatalf("topic was repartitioned to %d", n)
	}
}

// The real broker places keyed records exactly where broker.PartitionForKey
// (Kafka murmur2) says, so window ownership computed offline matches the log.
func TestProducePartitioningMatchesMurmur2(t *testing.T) {
	cfg, _, name := setup(t, 6)
	p, err := NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	var recs []*broker.Record
	for i := range 200 {
		recs = append(recs, &broker.Record{Topic: name, Key: fmt.Appendf(nil, "tenant-%d|temp|dev-%d", i%7, i), Value: []byte("v"),
			Headers: []broker.Header{{Key: "h", Value: []byte("x")}}})
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res := p.Produce(ctx, recs...)
	last := map[int32]int64{}
	for i, r := range res {
		if r.Err != nil {
			t.Fatalf("record %d: %v", i, r.Err)
		}
		if want := broker.PartitionForKey(recs[i].Key, 6); r.Partition != want {
			t.Fatalf("key %s: broker partition %d, murmur2 %d", recs[i].Key, r.Partition, want)
		}
		if prev, ok := last[r.Partition]; ok && r.Offset <= prev {
			t.Fatalf("offsets not increasing on partition %d", r.Partition)
		}
		last[r.Partition] = r.Offset
	}
}

func TestProduceUnknownTopicIsDefinite(t *testing.T) {
	cfg := testConfig(t)
	cfg.ProduceTimeout = 10 * time.Second
	p, err := NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res := p.Produce(ctx, &broker.Record{Topic: unique(t, "missing"), Key: []byte("k"), Value: []byte("v")})
	if !errors.Is(res[0].Err, broker.ErrUnknownTopic) || broker.IsAmbiguous(res[0].Err) {
		t.Fatalf("got %v", res[0].Err)
	}
}

func TestProduceTooLargeIsDefinite(t *testing.T) {
	cfg, _, name := setup(t, 1)
	p, err := NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	res := p.Produce(ctx, &broker.Record{Topic: name, Key: []byte("k"), Value: make([]byte, 2<<20)})
	if !errors.Is(res[0].Err, broker.ErrRecordTooLarge) || broker.IsAmbiguous(res[0].Err) {
		t.Fatalf("got %v", res[0].Err)
	}
}

type recListener struct {
	mu                      sync.Mutex
	assigned, revoked, lost []broker.TopicPartition
	onRevoked               func(broker.Assignment)
}

func (l *recListener) OnAssigned(_ context.Context, a broker.Assignment) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.assigned = append(l.assigned, a.TopicPartitions()...)
}

func (l *recListener) OnRevoked(_ context.Context, a broker.Assignment) {
	if l.onRevoked != nil {
		l.onRevoked(a)
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.revoked = append(l.revoked, a.TopicPartitions()...)
}

func (l *recListener) OnLost(_ context.Context, a broker.Assignment) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lost = append(l.lost, a.TopicPartitions()...)
}

func (l *recListener) counts() (int, int, int) {
	l.mu.Lock()
	defer l.mu.Unlock()
	return len(l.assigned), len(l.revoked), len(l.lost)
}

func produceN(t *testing.T, cfg Config, topic string, n int, tag string) {
	t.Helper()
	p, err := NewProducer(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	recs := make([]*broker.Record, n)
	for i := range recs {
		recs[i] = &broker.Record{Topic: topic, Key: fmt.Appendf(nil, "k%d", i), Value: fmt.Appendf(nil, "%s-%d", tag, i)}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	for _, r := range p.Produce(ctx, recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
}

func pollUntil(t *testing.T, c *Consumer, want int, timeout time.Duration) []*broker.Record {
	t.Helper()
	var got []*broker.Record
	deadline := time.Now().Add(timeout)
	for len(got) < want && time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Second)
		f, err := c.Poll(ctx, 500)
		cancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		got = append(got, f.Records...)
	}
	return got
}

// Committed offsets survive the member leaving: a new member of the same
// group resumes exactly after the committed prefix.
func TestCommitAndResume(t *testing.T) {
	cfg, adm, name := setup(t, 2)
	group := unique(t, "group")
	produceN(t, cfg, name, 40, "a")

	l := &recListener{}
	c1, err := NewConsumer(cfg, group, []string{name}, l)
	if err != nil {
		t.Fatal(err)
	}
	got := pollUntil(t, c1, 40, 30*time.Second)
	if len(got) != 40 {
		t.Fatalf("consumed %d of 40", len(got))
	}
	next := map[broker.TopicPartition]int64{}
	for _, r := range got {
		tp := broker.TopicPartition{Topic: r.Topic, Partition: r.Partition}
		next[tp] = max(next[tp], r.Offset+1)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	if err := c1.Commit(ctx, next); err != nil {
		t.Fatal(err)
	}
	if err := c1.Commit(ctx, map[broker.TopicPartition]int64{{Topic: name, Partition: 99}: 1}); !errors.Is(err, broker.ErrNotOwner) {
		t.Fatalf("commit of unowned partition: %v", err)
	}
	lag, err := adm.Lag(ctx, group, name)
	if err != nil {
		t.Fatal(err)
	}
	for p, pl := range lag {
		if pl.Lag != 0 || pl.Committed != pl.End {
			t.Fatalf("partition %d lag %+v", p, pl)
		}
	}
	if err := c1.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if a, _, _ := l.counts(); a != 2 {
		t.Fatalf("assigned %d partitions", a)
	}

	produceN(t, cfg, name, 10, "b")
	c2, err := NewConsumer(cfg, group, []string{name}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close(context.Background())
	got = pollUntil(t, c2, 10, 30*time.Second)
	if len(got) != 10 {
		t.Fatalf("resumed with %d records, want 10", len(got))
	}
	for _, r := range got {
		if !strings.HasPrefix(string(r.Value), "b-") {
			t.Fatalf("re-delivered committed record %s", r.Value)
		}
	}
}

// A second member joining triggers a cooperative rebalance: the first member
// gets OnRevoked for the moved partitions and can commit inside it.
func TestCooperativeRebalanceRevokesAndCommits(t *testing.T) {
	cfg, adm, name := setup(t, 4)
	group := unique(t, "group")
	produceN(t, cfg, name, 20, "a")

	var c1 *Consumer
	var commitErr error
	var commitOnce sync.Once
	l1 := &recListener{}
	l1.onRevoked = func(a broker.Assignment) {
		commitOnce.Do(func() {
			off := map[broker.TopicPartition]int64{}
			for _, tp := range a.TopicPartitions() {
				off[tp] = 0
			}
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			commitErr = c1.Commit(ctx, off)
		})
	}
	var err error
	c1, err = NewConsumer(cfg, group, []string{name}, l1)
	if err != nil {
		t.Fatal(err)
	}
	defer c1.Close(context.Background())
	pollUntil(t, c1, 20, 30*time.Second)

	l2 := &recListener{}
	c2, err := NewConsumer(cfg, group, []string{name}, l2)
	if err != nil {
		t.Fatal(err)
	}
	defer c2.Close(context.Background())
	deadline := time.Now().Add(45 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 500*time.Millisecond)
		_, _ = c1.Poll(ctx, 100)
		_, _ = c2.Poll(ctx, 100)
		cancel()
		if a, _, _ := l2.counts(); a > 0 {
			if _, r, _ := l1.counts(); r > 0 {
				break
			}
		}
	}
	a2, _, _ := l2.counts()
	_, r1, _ := l1.counts()
	if a2 == 0 || r1 == 0 || r1 != a2 {
		t.Fatalf("rebalance: member2 assigned %d, member1 revoked %d", a2, r1)
	}
	if commitErr != nil {
		t.Fatalf("commit inside OnRevoked failed: %v", commitErr)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if _, err := adm.Lag(ctx, group, name); err != nil {
		t.Fatal(err)
	}
}
