package outbox

import (
	"context"
	"errors"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/window"
)

var spec = window.Spec{Size: 30 * time.Second, Slide: 10 * time.Second, OutOfOrder: 5 * time.Second, Lateness: 10 * time.Second}

// fill applies a disordered stream in batches of 7, producing many outbox
// rows (provisional and final revisions).
func fill(t *testing.T, s *state.Memory, stage string, n int) {
	t.Helper()
	ctx := context.Background()
	statetest.Register(t, s, stage, spec)
	tp := broker.TopicPartition{Topic: statetest.Topic}
	ep, err := s.Acquire(ctx, stage, tp, "agg")
	if err != nil {
		t.Fatal(err)
	}
	stream := statetest.DisorderedStream(rand.New(rand.NewPCG(9, 9)), n)
	for i := 0; i < len(stream); i += 7 {
		chunk := stream[i:min(i+7, len(stream))]
		if _, err := s.Apply(ctx, state.Batch{Stage: stage, Partition: tp, Epoch: ep, Window: spec, MaxOpenWindows: 10_000, MaxPendingOutbox: 1_000_000,
			Contributions: chunk, NextOffset: chunk[len(chunk)-1].Offset + 1}); err != nil {
			t.Fatal(err)
		}
	}
}

func newBroker(t *testing.T) *memory.Broker {
	t.Helper()
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topics.Aggregate, 2); err != nil {
		t.Fatal(err)
	}
	return b
}

func cfg(owner string) Config {
	return Config{Owner: owner, Topic: topics.Aggregate, Batch: 25, Lease: time.Minute, Interval: 5 * time.Millisecond,
		Retry: retry.Policy{Initial: time.Millisecond, Max: 5 * time.Millisecond}}
}

// reduce folds the topic into a view; it fails on divergent duplicates.
func reduce(t *testing.T, b *memory.Broker) (*aggregate.View, map[string]int) {
	t.Helper()
	v := aggregate.NewView()
	perID := map[string]int{}
	for _, r := range b.AllRecords(topics.Aggregate) {
		rec, err := aggregate.Decode(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		if string(r.Key) != string(rec.Key()) {
			t.Fatalf("record keyed %q, want %q", r.Key, rec.Key())
		}
		if _, err := v.Add(rec); err != nil {
			t.Fatal(err)
		}
		perID[rec.OutputID]++
	}
	return v, perID
}

// checkView: the latest revision of every window on the topic equals the
// store's window, byte for byte.
func checkView(t *testing.T, s state.Store, v *aggregate.View, stage string) {
	t.Helper()
	n := 0
	for _, tenant := range []string{"t1", "t2"} {
		ws, err := s.Windows(context.Background(), stage, tenant, 0)
		if err != nil {
			t.Fatal(err)
		}
		for _, w := range ws {
			n++
			got, ok := v.Latest(stage, tenant, w.Key.AggregationKey, w.Key.Metric, w.Key.Size, w.Key.Start)
			if !ok {
				t.Fatalf("window %+v never published", w.Key)
			}
			gb, _ := got.Encode()
			wb, _ := aggregate.FromWindow(w).Encode()
			if string(gb) != string(wb) {
				t.Fatalf("latest published revision differs from the store:\n%s\n%s", gb, wb)
			}
		}
	}
	if n == 0 || v.Len() != n {
		t.Fatalf("view has %d windows, store %d", v.Len(), n)
	}
}

func drainAll(t *testing.T, r *Relay) {
	t.Helper()
	for range 10_000 {
		n, err := r.Once(context.Background())
		if err != nil {
			t.Fatal(err)
		}
		if n == 0 {
			return
		}
	}
	t.Fatal("relay did not drain")
}

func TestRelayPublishesEveryRevisionOnce(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 300)
	r, err := New(cfg("r1"), s, b.Producer())
	if err != nil {
		t.Fatal(err)
	}
	drainAll(t, r)
	v, perID := reduce(t, b)
	checkView(t, s, v, "agg")
	for id, n := range perID {
		if n != 1 {
			t.Fatalf("%s published %d times without a failure", id, n)
		}
	}
	st, _ := s.OutboxStats(context.Background())
	if st.Pending != 0 || r.Stats.Published.Load() != int64(len(perID)) {
		t.Fatalf("stats %+v published %d of %d", st, r.Stats.Published.Load(), len(perID))
	}
}

// failMark fails MarkPublished while armed (the relay dies between the
// broker acknowledgement and the mark).
type failMark struct {
	*state.Memory
	armed atomic.Bool
}

func (f *failMark) MarkPublished(ctx context.Context, ids []int64) error {
	if f.armed.Load() {
		return errors.New("connection lost")
	}
	return f.Memory.MarkPublished(ctx, ids)
}

func TestCrashAfterPublishBeforeMarkRepublishesIdentically(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 200)
	fm := &failMark{Memory: s}
	fm.armed.Store(true)
	c := cfg("dying")
	c.Lease = 50 * time.Millisecond
	dying, _ := New(c, fm, b.Producer())
	if _, err := dying.Once(context.Background()); err == nil {
		t.Fatal("mark failure not reported")
	}
	published := len(b.AllRecords(topics.Aggregate))
	if published != c.Batch {
		t.Fatalf("published %d", published)
	}
	time.Sleep(100 * time.Millisecond) // the dead relay's lease expires
	next, _ := New(cfg("next"), s, b.Producer())
	drainAll(t, next)
	v, perID := reduce(t, b)
	checkView(t, s, v, "agg")
	dups := 0
	for _, n := range perID {
		dups += n - 1
	}
	// Every republished record is byte-identical to the first copy (reduce
	// fails on divergence); some arrive after a higher revision (stale).
	if dups != c.Batch || v.Duplicates+v.Stale < c.Batch {
		t.Fatalf("duplicates %d (view: %d equal, %d stale), want exactly the unmarked batch of %d", dups, v.Duplicates, v.Stale, c.Batch)
	}
}

// outage fails every produce while down.
type outage struct {
	broker.Producer
	down atomic.Bool
}

func (o *outage) Produce(ctx context.Context, rs ...*broker.Record) []broker.ProduceResult {
	if o.down.Load() {
		out := make([]broker.ProduceResult, len(rs))
		for i := range out {
			out[i].Err = broker.ErrUnavailable
		}
		return out
	}
	return o.Producer.Produce(ctx, rs...)
}

// Nothing is marked without an acknowledgement, so a broker outage loses
// nothing (a relay that marked before the acknowledgement would fail here).
func TestBrokerOutageLosesNothing(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 150)
	p := &outage{Producer: b.Producer()}
	p.down.Store(true)
	r, _ := New(cfg("r"), s, p)
	for range 5 {
		if _, err := r.Once(context.Background()); err == nil {
			t.Fatal("outage not reported")
		}
	}
	if st, _ := s.OutboxStats(context.Background()); st.Pending == 0 || r.Stats.ProduceErrors.Load() == 0 {
		t.Fatalf("stats %+v", st)
	}
	p.down.Store(false)
	drainAll(t, r) // released rows are claimed again at once
	v, _ := reduce(t, b)
	checkView(t, s, v, "agg")
}

func TestConcurrentRelaysDoDisjointWork(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 400)
	var wg sync.WaitGroup
	for i := range 3 {
		r, _ := New(cfg(string(rune('a'+i))), s, b.Producer())
		wg.Add(1)
		go func() {
			defer wg.Done()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			for {
				st, _ := s.OutboxStats(ctx)
				if st.Pending == 0 {
					return
				}
				if _, err := r.Once(ctx); err != nil {
					t.Error(err)
					return
				}
			}
		}()
	}
	wg.Wait()
	v, perID := reduce(t, b)
	checkView(t, s, v, "agg")
	for id, n := range perID {
		if n != 1 {
			t.Fatalf("%s published %d times by concurrent relays", id, n)
		}
	}
}

// tooLarge refuses one record permanently.
type tooLarge struct {
	broker.Producer
	victim string
}

func (p *tooLarge) Produce(ctx context.Context, rs ...*broker.Record) []broker.ProduceResult {
	out := make([]broker.ProduceResult, len(rs))
	var pass []*broker.Record
	var idx []int
	for i, r := range rs {
		rec, _ := aggregate.Decode(r.Value)
		if rec.OutputID == p.victim {
			out[i].Err = broker.ErrRecordTooLarge
			continue
		}
		pass, idx = append(pass, r), append(idx, i)
	}
	for j, res := range p.Producer.Produce(ctx, pass...) {
		out[idx[j]] = res
	}
	return out
}

func TestRefusedRecordIsParkedNotBlocking(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 60)
	rows, _ := s.Claim(context.Background(), "peek", 1, time.Nanosecond)
	victim := aggregate.FromWindow(rows[0].Window).OutputID
	time.Sleep(time.Millisecond)
	r, _ := New(cfg("r"), s, &tooLarge{Producer: b.Producer(), victim: victim})
	drainAll(t, r)
	st, _ := s.OutboxStats(context.Background())
	if r.Stats.Parked.Load() != 1 || st.Parked != 1 || st.Pending != 1 {
		t.Fatalf("parked %d, stats %+v", r.Stats.Parked.Load(), st)
	}
	_, perID := reduce(t, b)
	if perID[victim] != 0 || len(perID) == 0 {
		t.Fatalf("victim published %d times, %d others", perID[victim], len(perID))
	}
}

func TestRunStopsOnCancelAndPrunes(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 50)
	c := cfg("r")
	c.PruneEvery, c.PruneAfter, c.PruneBatch = time.Millisecond, 0, 1000
	r, _ := New(c, s, b.Producer())
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- r.Run(ctx) }()
	deadline := time.Now().Add(5 * time.Second)
	for r.Stats.Pruned.Load() == 0 || r.Stats.Published.Load() == 0 {
		if time.Now().After(deadline) {
			t.Fatal("relay did not publish and prune")
		}
		time.Sleep(5 * time.Millisecond) // polling counters of a running relay
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestConfigValidate(t *testing.T) {
	for _, c := range []Config{{}, {Owner: "o", Topic: "t", Batch: 0, Lease: time.Second, Interval: time.Second},
		{Owner: "o", Topic: "t", Batch: 1, Lease: 0, Interval: time.Second}, {Owner: "o", Topic: "t", Batch: 1, Lease: time.Second, Interval: time.Second, PruneEvery: time.Second}} {
		if c.Validate() == nil {
			t.Fatalf("%+v accepted", c)
		}
	}
}

// cancelAfter cancels the relay's context as soon as the broker acknowledged
// (a graceful stop between publish and mark).
type cancelAfter struct {
	broker.Producer
	cancel context.CancelFunc
}

func (p *cancelAfter) Produce(ctx context.Context, rs ...*broker.Record) []broker.ProduceResult {
	out := p.Producer.Produce(ctx, rs...)
	p.cancel()
	return out
}

// A stop right after the acknowledgement still marks the batch, so a
// restart does not republish it.
func TestStopAfterAcknowledgementStillMarks(t *testing.T) {
	s, b := state.NewMemory(), newBroker(t)
	fill(t, s, "agg", 100)
	before, _ := s.OutboxStats(context.Background())
	ctx, cancel := context.WithCancel(context.Background())
	r, _ := New(cfg("r"), s, &cancelAfter{Producer: b.Producer(), cancel: cancel})
	n, err := r.Once(ctx)
	if err != nil || n != 25 {
		t.Fatalf("published %d: %v", n, err)
	}
	after, _ := s.OutboxStats(context.Background())
	if before.Pending-after.Pending != 25 {
		t.Fatalf("pending %d -> %d after a stop following the acknowledgement", before.Pending, after.Pending)
	}
}
