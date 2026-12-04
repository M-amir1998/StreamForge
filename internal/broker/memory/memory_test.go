package memory

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

type recListener struct {
	mu                      sync.Mutex
	assigned, revoked, lost []broker.Assignment
	onRevoked               func(a broker.Assignment)
}

func (l *recListener) OnAssigned(_ context.Context, a broker.Assignment) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.assigned = append(l.assigned, a)
}
func (l *recListener) OnRevoked(_ context.Context, a broker.Assignment) {
	l.mu.Lock()
	l.revoked = append(l.revoked, a)
	f := l.onRevoked
	l.mu.Unlock()
	if f != nil {
		f(a)
	}
}
func (l *recListener) OnLost(_ context.Context, a broker.Assignment) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.lost = append(l.lost, a)
}

func produceN(t *testing.T, b *Broker, topicName string, n int) {
	t.Helper()
	p := b.Producer()
	for i := 0; i < n; i++ {
		res := p.Produce(context.Background(), &broker.Record{Topic: topicName, Key: []byte(fmt.Sprintf("k%d", i)), Value: []byte(fmt.Sprintf("v%d", i))})
		if res[0].Err != nil {
			t.Fatal(res[0].Err)
		}
	}
}

func pollAll(t *testing.T, c *Consumer, want int) []*broker.Record {
	t.Helper()
	var out []*broker.Record
	for len(out) < want {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		f, err := c.Poll(ctx, 100)
		cancel()
		if err != nil {
			t.Fatalf("poll after %d/%d records: %v", len(out), want, err)
		}
		out = append(out, f.Records...)
	}
	return out
}

func TestKeyPartitioningMatchesKafka(t *testing.T) {
	// Vectors from Apache Kafka's UtilsTest.testMurmur2.
	cases := map[string]int32{
		"21":                         -973932308,
		"foobar":                     -790332482,
		"a-little-bit-long-string":   -985981536,
		"a-little-bit-longer-string": -1486304829,
		"lkjh234lh9fiuh90y23oiuhsafujhadof229phr9h19h89h8": -58897971,
		"abc": 479470107,
	}
	for k, want := range cases {
		if got := broker.Murmur2([]byte(k)); got != want {
			t.Errorf("murmur2(%q)=%d want %d", k, got, want)
		}
	}
	b := New(Config{})
	if err := b.CreateTopic("t", 4); err != nil {
		t.Fatal(err)
	}
	p := b.Producer()
	for i := 0; i < 3; i++ {
		r := p.Produce(context.Background(), &broker.Record{Topic: "t", Key: []byte("same")})
		if r[0].Partition != broker.PartitionForKey([]byte("same"), 4) || r[0].Offset != int64(i) {
			t.Fatalf("record %d at %+v", i, r[0])
		}
	}
}

func TestCreateTopicIdempotent(t *testing.T) {
	b := New(Config{})
	if err := b.CreateTopic("t", 2); err != nil {
		t.Fatal(err)
	}
	if err := b.CreateTopic("t", 2); err != nil {
		t.Fatal("not idempotent")
	}
	if err := b.CreateTopic("t", 3); err == nil {
		t.Fatal("silent repartition")
	}
}

func TestConsumeCommitResume(t *testing.T) {
	b := New(Config{})
	_ = b.CreateTopic("t", 2)
	produceN(t, b, "t", 10)
	c, err := b.NewConsumer("g", []string{"t"}, nil, ResetEarliest)
	if err != nil {
		t.Fatal(err)
	}
	recs := pollAll(t, c, 10)
	// Commit only partition 0 fully; partition 1 up to (excluding) its last record.
	next := map[int32]int64{}
	for _, r := range recs {
		next[r.Partition] = r.Offset + 1
	}
	offs := map[broker.TopicPartition]int64{{Topic: "t", Partition: 0}: next[0], {Topic: "t", Partition: 1}: next[1] - 1}
	if err := c.Commit(context.Background(), offs); err != nil {
		t.Fatal(err)
	}
	_ = c.Close(context.Background())
	// A new member resumes from committed offsets: exactly one record redelivered.
	c2, _ := b.NewConsumer("g", []string{"t"}, nil, ResetEarliest)
	got := pollAll(t, c2, 1)
	if len(got) != 1 || got[0].Partition != 1 || got[0].Offset != next[1]-1 {
		t.Fatalf("redelivery = %+v", got)
	}
	lag, _ := b.Lag(context.Background(), "g", "t")
	if lag[1].Lag != 1 || lag[0].Lag != 0 {
		t.Fatalf("lag = %+v", lag)
	}
}

func TestCooperativeRebalanceRevokesBeforeReassign(t *testing.T) {
	b := New(Config{})
	_ = b.CreateTopic("t", 4)
	produceN(t, b, "t", 40)
	l1 := &recListener{}
	c1, _ := b.NewConsumer("g", []string{"t"}, l1, ResetEarliest)
	pollAll(t, c1, 40)
	if n := len(c1.Assignment()["t"]); n != 4 {
		t.Fatalf("c1 owns %d partitions", n)
	}
	// c1 commits everything it processed inside OnRevoked.
	l1.onRevoked = func(a broker.Assignment) {
		offs := map[broker.TopicPartition]int64{}
		for _, tp := range a.TopicPartitions() {
			offs[tp] = b.Records("t", tp.Partition)[len(b.Records("t", tp.Partition))-1].Offset + 1
		}
		if err := c1.Commit(context.Background(), offs); err != nil {
			t.Errorf("commit in OnRevoked: %v", err)
		}
	}
	l2 := &recListener{}
	c2, _ := b.NewConsumer("g", []string{"t"}, l2, ResetEarliest)
	// c2 cannot take partitions until c1 revokes them.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, err := c2.Poll(ctx, 10)
	cancel()
	if !errors.Is(err, context.DeadlineExceeded) || len(c2.Assignment()) != 0 {
		t.Fatalf("c2 got partitions before revoke: %v %v", err, c2.Assignment())
	}
	// c1 polls: revokes two partitions (commits in callback).
	ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, _ = c1.Poll(ctx, 10)
	cancel()
	if len(l1.revoked) != 1 || len(l1.revoked[0]["t"]) != 2 {
		t.Fatalf("revoked = %v", l1.revoked)
	}
	produceN(t, b, "t", 8)
	got := 0
	for got < 8 {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
		f1, _ := c1.Poll(ctx, 100)
		cancel()
		ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
		f2, _ := c2.Poll(ctx, 100)
		cancel()
		got += len(f1.Records) + len(f2.Records)
	}
	if got != 8 {
		t.Fatalf("after rebalance got %d new records, want exactly 8 (no redelivery of committed data)", got)
	}
	if len(c2.Assignment()["t"]) != 2 || len(c1.Assignment()["t"]) != 2 {
		t.Fatalf("assignment c1=%v c2=%v", c1.Assignment(), c2.Assignment())
	}
}

func TestCommitFencing(t *testing.T) {
	b := New(Config{})
	_ = b.CreateTopic("t", 1)
	produceN(t, b, "t", 3)
	l := &recListener{}
	c1, _ := b.NewConsumer("g", []string{"t"}, l, ResetEarliest)
	pollAll(t, c1, 3)
	tp := broker.TopicPartition{Topic: "t", Partition: 0}
	b.ExpireSession(c1)
	// Zombie commit after session expiry is fenced.
	if err := c1.Commit(context.Background(), map[broker.TopicPartition]int64{tp: 3}); !errors.Is(err, broker.ErrStaleGeneration) {
		t.Fatalf("zombie commit: %v", err)
	}
	c2, _ := b.NewConsumer("g", []string{"t"}, nil, ResetEarliest)
	recs := pollAll(t, c2, 3) // c2 replays everything: nothing was committed
	if recs[0].Offset != 0 {
		t.Fatal("expected replay from 0")
	}
	if err := c2.Commit(context.Background(), map[broker.TopicPartition]int64{tp: 3}); err != nil {
		t.Fatal(err)
	}
	// c1's next poll reports the loss.
	ctx, cancel := context.WithTimeout(context.Background(), 50*time.Millisecond)
	_, _ = c1.Poll(ctx, 1)
	cancel()
	if len(l.lost) != 1 {
		t.Fatalf("lost callbacks = %v", l.lost)
	}
	// c1 owns nothing now (c2 kept the single partition) so its commit is rejected.
	if err := c1.Commit(context.Background(), map[broker.TopicPartition]int64{tp: 1}); !errors.Is(err, broker.ErrNotOwner) {
		t.Fatalf("non-owner commit: %v", err)
	}
	if got := b.Committed("g", tp); got != 3 {
		t.Fatalf("committed=%d", got)
	}
}

func TestFaultInjection(t *testing.T) {
	b := New(Config{})
	_ = b.CreateTopic("t", 1)
	p := b.Producer()
	b.SetFaults(Faults{AckLost: func(*broker.Record) bool { return true }})
	r := p.Produce(context.Background(), &broker.Record{Topic: "t", Key: []byte("k")})
	if !broker.IsAmbiguous(r[0].Err) {
		t.Fatalf("expected ambiguous, got %v", r[0].Err)
	}
	if len(b.Records("t", 0)) != 1 {
		t.Fatal("ack-lost record must still be written")
	}
	boom := errors.New("boom")
	b.SetFaults(Faults{ProduceError: func(*broker.Record) error { return boom }})
	r = p.Produce(context.Background(), &broker.Record{Topic: "t", Key: []byte("k")})
	if !errors.Is(r[0].Err, boom) || len(b.Records("t", 0)) != 1 {
		t.Fatal("failed produce wrote a record")
	}
	b.SetFaults(Faults{})
	if r := p.Produce(context.Background(), &broker.Record{Topic: "nope"}); !errors.Is(r[0].Err, broker.ErrUnknownTopic) {
		t.Fatal("unknown topic accepted")
	}
	if r := p.Produce(context.Background(), &broker.Record{Topic: "t", Value: make([]byte, 2<<20)}); !errors.Is(r[0].Err, broker.ErrRecordTooLarge) {
		t.Fatal("oversized record accepted")
	}
}

func TestRetentionAndPause(t *testing.T) {
	b := New(Config{MaxRecordsPerPartition: 5})
	_ = b.CreateTopic("t", 1)
	produceN(t, b, "t", 8)
	recs := b.Records("t", 0)
	if len(recs) != 5 || recs[0].Offset != 3 {
		t.Fatalf("retention: %d records starting at %d", len(recs), recs[0].Offset)
	}
	c, _ := b.NewConsumer("g", []string{"t"}, nil, ResetEarliest)
	tp := broker.TopicPartition{Topic: "t", Partition: 0}
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	_, _ = c.Poll(ctx, 1) // join; reads offset 3
	cancel()
	c.Pause(tp)
	ctx, cancel = context.WithTimeout(context.Background(), 50*time.Millisecond)
	f, err := c.Poll(ctx, 10)
	cancel()
	if len(f.Records) != 0 || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatal("paused partition delivered records")
	}
	c.Resume(tp)
	if got := pollAll(t, c, 4); got[0].Offset != 4 {
		t.Fatalf("resume from %d", got[0].Offset)
	}
}

func TestPollUnblocksOnProduce(t *testing.T) {
	b := New(Config{})
	_ = b.CreateTopic("t", 1)
	c, _ := b.NewConsumer("g", []string{"t"}, nil, ResetEarliest)
	done := make(chan int)
	go func() {
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		f, _ := c.Poll(ctx, 10)
		done <- len(f.Records)
	}()
	produceN(t, b, "t", 1)
	if n := <-done; n != 1 {
		t.Fatalf("poll returned %d", n)
	}
}
