package consumer

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/retry"
)

const topic = "t"

func waitFor(t *testing.T, what string, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for !cond() {
		if time.Now().After(deadline) {
			t.Fatalf("timed out waiting for %s", what)
		}
		time.Sleep(2 * time.Millisecond) // polling an observable condition
	}
}

func newBroker(t *testing.T, partitions int32) *memory.Broker {
	t.Helper()
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topic, partitions); err != nil {
		t.Fatal(err)
	}
	return b
}

func produce(t *testing.T, b *memory.Broker, from, n, keys int) {
	t.Helper()
	recs := make([]*broker.Record, n)
	for i := range recs {
		recs[i] = &broker.Record{Topic: topic, Key: fmt.Appendf(nil, "k%d", (from+i)%keys), Value: fmt.Appendf(nil, "%d", from+i)}
	}
	for _, r := range b.Producer().Produce(context.Background(), recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
}

// recorder is a Handler that records every handled offset and detects two
// members handling the same partition at the same time.
type recorder struct {
	mu      sync.Mutex
	handled map[broker.TopicPartition]map[int64]int
	keyLast map[string]int64                      // per (partition,key) last handled offset
	active  map[broker.TopicPartition]map[int]int // member -> in-flight handles
	overlap atomic.Bool
	reorder atomic.Bool
	delay   time.Duration
	fail    func(tp broker.TopicPartition, r *broker.Record) error
}

func newRecorder() *recorder {
	return &recorder{handled: map[broker.TopicPartition]map[int64]int{}, keyLast: map[string]int64{}, active: map[broker.TopicPartition]map[int]int{}}
}

func (h *recorder) Handle(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
	return h.handleAs(0, ctx, tp, recs)
}

// as returns a Handler that identifies itself as member id: two members
// handling one partition at the same time is an ownership violation (lanes
// of one member legitimately run concurrently).
func (h *recorder) as(id int) Handler {
	return HandlerFunc(func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
		return h.handleAs(id, ctx, tp, recs)
	})
}

func (h *recorder) handleAs(id int, ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) { //nolint:revive // test helper
	h.mu.Lock()
	if h.active[tp] == nil {
		h.active[tp] = map[int]int{}
	}
	h.active[tp][id]++
	for other, n := range h.active[tp] {
		if other != id && n > 0 {
			h.overlap.Store(true)
		}
	}
	h.mu.Unlock()
	defer func() { h.mu.Lock(); h.active[tp][id]--; h.mu.Unlock() }()
	if h.delay > 0 {
		time.Sleep(h.delay)
	}
	for i, r := range recs {
		if h.fail != nil {
			if err := h.fail(tp, r); err != nil {
				return i, err
			}
		}
		h.mu.Lock()
		if h.handled[tp] == nil {
			h.handled[tp] = map[int64]int{}
		}
		h.handled[tp][r.Offset]++
		k := fmt.Sprintf("%d/%s", tp.Partition, r.Key)
		if last, ok := h.keyLast[k]; ok && r.Offset <= last && h.handled[tp][r.Offset] == 1 {
			h.reorder.Store(true)
		}
		h.keyLast[k] = r.Offset
		h.mu.Unlock()
	}
	return len(recs), ctx.Err()
}

func (h *recorder) count(tp broker.TopicPartition, off int64) int {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.handled[tp][off]
}

func (h *recorder) total() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	n := 0
	for _, m := range h.handled {
		n += len(m)
	}
	return n
}

// checked wraps a consumer and verifies, at every commit, that all offsets
// below the committed one were handled: the core safety property.
type checked struct {
	broker.GroupConsumer
	rec     *recorder
	bad     atomic.Value // string
	commits atomic.Int64
}

func (c *checked) Commit(ctx context.Context, offs map[broker.TopicPartition]int64) error {
	for tp, next := range offs {
		for o := int64(0); o < next; o++ {
			if c.rec.count(tp, o) == 0 {
				c.bad.Store(fmt.Sprintf("commit %s@%d before offset %d was handled", tp, next, o))
			}
		}
	}
	c.commits.Add(1)
	return c.GroupConsumer.Commit(ctx, offs)
}

func (c *checked) violation(t *testing.T) {
	t.Helper()
	if v := c.bad.Load(); v != nil {
		t.Fatal(v)
	}
}

type member struct {
	rt     *Runtime
	cc     *checked
	mc     atomic.Pointer[memory.Consumer]
	cancel context.CancelFunc
	done   chan error
}

var memberSeq atomic.Int64

func start(t *testing.T, b *memory.Broker, group string, cfg Config, h *recorder) *member {
	t.Helper()
	m := &member{done: make(chan error, 1)}
	m.rt = New(cfg, h.as(int(memberSeq.Add(1))), func(l broker.GroupListener) (broker.GroupConsumer, error) {
		c, err := b.NewConsumer(group, []string{topic}, l, memory.ResetEarliest)
		if err != nil {
			return nil, err
		}
		m.mc.Store(c)
		m.cc = &checked{GroupConsumer: c, rec: h}
		return m.cc, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	go func() { m.done <- m.rt.Run(ctx) }()
	t.Cleanup(func() { m.stop(t) })
	return m
}

func (m *member) stop(t *testing.T) {
	t.Helper()
	if m.cancel == nil {
		return
	}
	m.cancel()
	m.cancel = nil
	select {
	case err := <-m.done:
		if err != nil {
			t.Errorf("run: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("runtime did not stop")
	}
	if m.cc != nil {
		m.cc.violation(t)
	}
}

func allCommitted(b *memory.Broker, group string, partitions int32, end func(int32) int64) func() bool {
	return func() bool {
		for p := range partitions {
			if b.Committed(group, broker.TopicPartition{Topic: topic, Partition: p}) != end(p) {
				return false
			}
		}
		return true
	}
}

func endOf(b *memory.Broker) func(int32) int64 {
	return func(p int32) int64 { return int64(len(b.Records(topic, p))) }
}

func fastCfg() Config {
	return Config{MaxPoll: 50, PollWait: 20 * time.Millisecond, CommitInterval: 10 * time.Millisecond,
		Retry: retry.Policy{Initial: time.Millisecond, Max: 5 * time.Millisecond}}
}

func TestRuntimeLanesHandleEverythingInKeyOrder(t *testing.T) {
	b := newBroker(t, 4)
	produce(t, b, 0, 2000, 37)
	h := newRecorder()
	cfg := fastCfg()
	cfg.Lanes, cfg.MaxBatch = 4, 7
	m := start(t, b, "g", cfg, h)
	waitFor(t, "all committed", 10*time.Second, allCommitted(b, "g", 4, endOf(b)))
	m.stop(t)
	if h.total() != 2000 || h.reorder.Load() || h.overlap.Load() {
		t.Fatalf("handled %d reorder %v overlap %v", h.total(), h.reorder.Load(), h.overlap.Load())
	}
	for p := range int32(4) {
		for _, r := range b.Records(topic, p) {
			if n := h.count(broker.TopicPartition{Topic: topic, Partition: p}, r.Offset); n != 1 {
				t.Fatalf("p%d@%d handled %d times without failures", p, r.Offset, n)
			}
		}
	}
}

// A failing record blocks the commit point (other lanes keep going) until it
// succeeds; nothing is skipped.
func TestRuntimeRetriesAndNeverCommitsPastFailure(t *testing.T) {
	b := newBroker(t, 1)
	produce(t, b, 0, 300, 10)
	h := newRecorder()
	var fails atomic.Int32
	h.fail = func(_ broker.TopicPartition, r *broker.Record) error {
		if r.Offset == 120 && fails.Add(1) <= 4 {
			return errors.New("transient")
		}
		return nil
	}
	cfg := fastCfg()
	cfg.Lanes = 3
	m := start(t, b, "g", cfg, h)
	waitFor(t, "all committed", 10*time.Second, allCommitted(b, "g", 1, endOf(b)))
	m.stop(t)
	if m.rt.Stats.HandlerErrors.Load() < 4 || m.rt.Stats.Retries.Load() < 4 {
		t.Fatalf("errors %d retries %d", m.rt.Stats.HandlerErrors.Load(), m.rt.Stats.Retries.Load())
	}
}

// A slow handler fills the partition: fetching pauses at the high watermark
// (memory stays bounded), and resumes once drained.
func TestRuntimeBackpressurePausesAndResumes(t *testing.T) {
	b := newBroker(t, 1)
	produce(t, b, 0, 1000, 5)
	h := newRecorder()
	gate := make(chan struct{})
	h.fail = func(broker.TopicPartition, *broker.Record) error { <-gate; return nil }
	cfg := fastCfg()
	cfg.HighWatermark, cfg.LowWatermark, cfg.MaxPoll = 60, 20, 25
	m := start(t, b, "g", cfg, h)
	waitFor(t, "pause", 5*time.Second, func() bool { return m.rt.Stats.Pauses.Load() >= 1 })
	time.Sleep(100 * time.Millisecond) // give the poll loop time to (wrongly) keep fetching
	if d := m.rt.Stats.Dispatched.Load(); d > int64(cfg.HighWatermark+cfg.MaxPoll) {
		t.Fatalf("dispatched %d records while paused; bound %d", d, cfg.HighWatermark+cfg.MaxPoll)
	}
	close(gate)
	waitFor(t, "all committed", 10*time.Second, allCommitted(b, "g", 1, endOf(b)))
	m.stop(t)
	if m.rt.Stats.Resumes.Load() < 2 { // fresh-session resume + watermark resume
		t.Fatalf("resumes %d", m.rt.Stats.Resumes.Load())
	}
}

// Two members, one joining and then the other leaving under load: partitions
// move only after the previous owner drained and committed, no partition is
// handled by two members at once, and every record is handled.
func TestRuntimeRebalanceUnderLoad(t *testing.T) {
	b := newBroker(t, 6)
	produce(t, b, 0, 3000, 50)
	h := newRecorder()
	h.delay = 200 * time.Microsecond
	cfg := fastCfg()
	cfg.Lanes = 2
	m1 := start(t, b, "g", cfg, h)
	waitFor(t, "progress", 10*time.Second, func() bool { return h.total() > 300 })
	m2 := start(t, b, "g", cfg, h)
	waitFor(t, "m2 owns partitions", 10*time.Second, func() bool { return len(m2.rt.Assignment()) > 0 })
	produce(t, b, 3000, 1000, 50)
	waitFor(t, "more progress", 10*time.Second, func() bool { return h.total() > 2000 })
	m1.stop(t)
	produce(t, b, 4000, 500, 50)
	waitFor(t, "all committed", 20*time.Second, allCommitted(b, "g", 6, endOf(b)))
	m2.stop(t)
	if h.overlap.Load() {
		t.Fatal("a partition was handled by two members concurrently")
	}
	if h.total() != 4500 {
		t.Fatalf("handled %d distinct records, want 4500", h.total())
	}
	if m1.rt.Stats.Revoked.Load() == 0 || m2.rt.Stats.Assigned.Load() < 6 {
		t.Fatalf("m1 revoked %d, m2 assigned %d", m1.rt.Stats.Revoked.Load(), m2.rt.Stats.Assigned.Load())
	}
}

// Shutdown waits DrainTimeout for a stuck handler, cancels it, and commits
// only the completed prefix.
func TestRuntimeShutdownDrainTimeout(t *testing.T) {
	b := newBroker(t, 1)
	produce(t, b, 0, 10, 1)
	h := newRecorder()
	var cancelled atomic.Bool
	stuck := HandlerFunc(func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
		if recs[0].Offset == 5 {
			<-ctx.Done()
			cancelled.Store(true)
			return 0, ctx.Err()
		}
		return h.Handle(ctx, tp, recs)
	})
	cfg := fastCfg()
	cfg.MaxBatch, cfg.DrainTimeout = 1, 100*time.Millisecond
	rt := New(cfg, stuck, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return b.NewConsumer("g", []string{topic}, l, memory.ResetEarliest)
	})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	waitFor(t, "first five", 5*time.Second, func() bool { return h.total() == 5 })
	start := time.Now()
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if el := time.Since(start); el > 5*time.Second {
		t.Fatalf("shutdown took %s", el)
	}
	waitFor(t, "handler cancelled", 5*time.Second, cancelled.Load)
	tp := broker.TopicPartition{Topic: topic, Partition: 0}
	if got := b.Committed("g", tp); got != 5 || rt.Stats.DrainTimeouts.Load() != 1 {
		t.Fatalf("committed %d cancelled %v drain timeouts %d", got, cancelled.Load(), rt.Stats.DrainTimeouts.Load())
	}
}

// A lost session (expired membership) is abandoned without committing; the
// member rejoins and the uncommitted records are handled again.
func TestRuntimeLostSessionRedoesWork(t *testing.T) {
	b := newBroker(t, 2)
	produce(t, b, 0, 400, 7)
	h := newRecorder()
	gate := make(chan struct{})
	var once sync.Once
	h.fail = func(_ broker.TopicPartition, r *broker.Record) error {
		if r.Offset == 150 {
			once.Do(func() { <-gate })
		}
		return nil
	}
	cfg := fastCfg()
	cfg.CommitInterval = time.Hour // nothing committed before the loss
	m := start(t, b, "g", cfg, h)
	waitFor(t, "progress", 5*time.Second, func() bool { return h.total() >= 150 })
	b.ExpireSession(m.mc.Load())
	close(gate)
	waitFor(t, "lost", 5*time.Second, func() bool { return m.rt.Stats.Lost.Load() >= 1 })
	waitFor(t, "new sessions caught up", 10*time.Second, func() bool {
		ps := m.rt.liveParts()
		if len(ps) != 2 {
			return false
		}
		for _, p := range ps {
			if p.committable() != int64(len(b.Records(topic, p.tp.Partition))) {
				return false
			}
		}
		return true
	})
	m.stop(t) // shutdown commits the new sessions' progress
	for p := range int32(2) {
		tp := broker.TopicPartition{Topic: topic, Partition: p}
		if got := b.Committed("g", tp); got != int64(len(b.Records(topic, p))) {
			t.Fatalf("p%d committed %d", p, got)
		}
	}
	if m.rt.Stats.Assigned.Load() < 4 {
		t.Fatalf("expected rejoin, assigned %d", m.rt.Stats.Assigned.Load())
	}
}

// fake is a scripted consumer: each Poll step may fire listener callbacks
// (inside Poll, as both real implementations do) and return records.
type fake struct {
	mu      sync.Mutex
	l       broker.GroupListener
	steps   []func(ctx context.Context) []*broker.Record
	resumed []broker.TopicPartition
	commits []map[broker.TopicPartition]int64
}

func (f *fake) Poll(ctx context.Context, _ int) (broker.Fetch, error) {
	f.mu.Lock()
	if len(f.steps) == 0 {
		f.mu.Unlock()
		<-ctx.Done()
		return broker.Fetch{}, ctx.Err()
	}
	step := f.steps[0]
	f.steps = f.steps[1:]
	f.mu.Unlock()
	return broker.Fetch{Records: step(ctx)}, nil
}

func (f *fake) Commit(_ context.Context, o map[broker.TopicPartition]int64) error {
	f.mu.Lock()
	defer f.mu.Unlock()
	cp := map[broker.TopicPartition]int64{}
	for k, v := range o {
		cp[k] = v
	}
	f.commits = append(f.commits, cp)
	return nil
}
func (f *fake) Pause(...broker.TopicPartition) {}
func (f *fake) Resume(tps ...broker.TopicPartition) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.resumed = append(f.resumed, tps...)
}
func (f *fake) Close(ctx context.Context) error { return nil }

func recs(p int32, offs ...int64) []*broker.Record {
	out := make([]*broker.Record, len(offs))
	for i, o := range offs {
		out[i] = &broker.Record{Topic: topic, Partition: p, Offset: o, Key: []byte("k")}
	}
	return out
}

// A revoke + reassign inside one Poll starts a new session whose records are
// dispatched (not dropped as stale), the new session is resumed even if the
// client kept it paused, records for an unowned partition are counted, and
// commits never move backwards.
func TestRuntimeSessionsAcrossRevokeReassign(t *testing.T) {
	tp0 := broker.TopicPartition{Topic: topic, Partition: 0}
	a0 := broker.Assignment{topic: {0}}
	h := newRecorder()
	f := &fake{}
	var rt *Runtime
	f.steps = []func(context.Context) []*broker.Record{
		func(ctx context.Context) []*broker.Record { f.l.OnAssigned(ctx, a0); return recs(0, 0, 1, 2) },
		func(ctx context.Context) []*broker.Record {
			// wait until the first session finished, so the revoke commit is deterministic
			for h.count(tp0, 2) == 0 {
				time.Sleep(time.Millisecond)
			}
			f.l.OnRevoked(ctx, a0)
			f.l.OnAssigned(ctx, a0)
			return append(recs(0, 3, 4), recs(1, 0)...)
		},
	}
	cfg := fastCfg()
	rt = New(cfg, h, func(l broker.GroupListener) (broker.GroupConsumer, error) { f.l = l; return f, nil })
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	waitFor(t, "second session handled", 5*time.Second, func() bool { return h.count(tp0, 4) == 1 })
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	for o := range int64(5) {
		if h.count(tp0, o) != 1 {
			t.Fatalf("offset %d handled %d times", o, h.count(tp0, o))
		}
	}
	if rt.Stats.NotOwned.Load() != 1 {
		t.Fatalf("not-owned %d", rt.Stats.NotOwned.Load())
	}
	n := 0
	for _, tp := range f.resumed {
		if tp == tp0 {
			n++
		}
	}
	if n != 2 {
		t.Fatalf("partition resumed %d times, want once per session", n)
	}
	last := int64(-1)
	for _, c := range f.commits {
		if off, ok := c[tp0]; ok {
			if off < last {
				t.Fatalf("commit went backwards: %v", f.commits)
			}
			last = off
		}
	}
	if last != 5 {
		t.Fatalf("final commit %d, commits %v", last, f.commits)
	}
}

func TestConfigValidateAgainstRebalanceTimeout(t *testing.T) {
	c := Config{DrainTimeout: 20 * time.Second, CommitTimeout: 10 * time.Second}
	if err := c.Validate(30 * time.Second); err == nil {
		t.Fatal("drain+commit equal to rebalance timeout accepted")
	}
	if err := c.Validate(60 * time.Second); err != nil {
		t.Fatal(err)
	}
}
