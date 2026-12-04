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
)

// sessHandler is a Sessions-aware handler around a recorder.
type sessHandler struct {
	rec       *recorder
	id        int
	seq       *atomic.Int64 // shared epoch source
	startFail func(attempt int64) error
	starts    atomic.Int64
	ends      atomic.Int64
	missing   atomic.Bool // a handler call without a session value
	mu        sync.Mutex
	live      map[broker.TopicPartition]int64
	fenceAt   func(tp broker.TopicPartition, off int64, epoch int64) bool
}

func (h *sessHandler) StartSession(_ context.Context, tp broker.TopicPartition) (any, error) {
	n := h.starts.Add(1)
	if h.startFail != nil {
		if err := h.startFail(n); err != nil {
			return nil, err
		}
	}
	ep := h.seq.Add(1)
	h.mu.Lock()
	h.live[tp] = ep
	h.mu.Unlock()
	return ep, nil
}

func (h *sessHandler) EndSession(tp broker.TopicPartition, v any) {
	h.ends.Add(1)
	h.mu.Lock()
	if h.live[tp] == v.(int64) {
		delete(h.live, tp)
	}
	h.mu.Unlock()
}

func (h *sessHandler) Handle(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
	ep, ok := SessionValue(ctx).(int64)
	if !ok {
		h.missing.Store(true)
	}
	for i, r := range recs {
		if h.fenceAt != nil && h.fenceAt(tp, r.Offset, ep) {
			if i > 0 {
				if _, err := h.rec.handleAs(h.id, ctx, tp, recs[:i]); err != nil {
					return 0, err
				}
			}
			return i, fmt.Errorf("store: epoch %d superseded: %w", ep, ErrFenced)
		}
	}
	return h.rec.handleAs(h.id, ctx, tp, recs)
}

func startSessions(t *testing.T, b *memory.Broker, group string, cfg Config, h *sessHandler) *member {
	t.Helper()
	m := &member{done: make(chan error, 1)}
	m.rt = New(cfg, h, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		c, err := b.NewConsumer(group, []string{topic}, l, memory.ResetEarliest)
		if err != nil {
			return nil, err
		}
		m.mc.Store(c)
		m.cc = &checked{GroupConsumer: c, rec: h.rec}
		return m.cc, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	go func() { m.done <- m.rt.Run(ctx) }()
	return m
}

func newSess(rec *recorder, seq *atomic.Int64, id int) *sessHandler {
	return &sessHandler{rec: rec, id: id, seq: seq, live: map[broker.TopicPartition]int64{}}
}

func TestSessionsStartBeforeDispatchAndEndAfterRelease(t *testing.T) {
	b := newBroker(t, 4)
	produce(t, b, 0, 1200, 37)
	rec := newRecorder()
	var seq atomic.Int64
	h1, h2 := newSess(rec, &seq, 1), newSess(rec, &seq, 2)
	cfg := fastCfg()
	cfg.Lanes = 2
	m1 := startSessions(t, b, "g", cfg, h1)
	waitFor(t, "first member assigned", 5*time.Second, func() bool { return len(m1.rt.Assignment()) == 4 })
	m2 := startSessions(t, b, "g", cfg, h2) // rebalance: sessions end on m1, start on m2
	produce(t, b, 1200, 800, 37)
	waitFor(t, "all committed", 15*time.Second, allCommitted(b, "g", 4, endOf(b)))
	m1.stop(t)
	m2.stop(t)
	for _, h := range []*sessHandler{h1, h2} {
		if h.missing.Load() {
			t.Fatal("handler ran without a session value")
		}
		if h.starts.Load() == 0 || h.starts.Load() != h.ends.Load() {
			t.Fatalf("member %d: %d starts, %d ends", h.id, h.starts.Load(), h.ends.Load())
		}
	}
	if rec.overlap.Load() || rec.total() != 2000 {
		t.Fatalf("overlap %v handled %d", rec.overlap.Load(), rec.total())
	}
}

func TestSessionStartIsRetried(t *testing.T) {
	b := newBroker(t, 1)
	produce(t, b, 0, 100, 3)
	rec := newRecorder()
	var seq atomic.Int64
	h := newSess(rec, &seq, 1)
	h.startFail = func(n int64) error {
		if n <= 2 {
			return errors.New("database unavailable")
		}
		return nil
	}
	m := startSessions(t, b, "g", fastCfg(), h)
	waitFor(t, "all committed", 5*time.Second, allCommitted(b, "g", 1, endOf(b)))
	m.stop(t)
	if m.rt.Stats.SessionStartErrors.Load() != 2 {
		t.Fatalf("start errors %d", m.rt.Stats.SessionStartErrors.Load())
	}
}

// Without a session (e.g. no fencing epoch) nothing may be handled or
// committed: Run fails closed.
func TestSessionStartFailureFailsClosed(t *testing.T) {
	b := newBroker(t, 2)
	produce(t, b, 0, 100, 3)
	rec := newRecorder()
	var seq atomic.Int64
	h := newSess(rec, &seq, 1)
	h.startFail = func(int64) error { return errors.New("database unavailable") }
	m := startSessions(t, b, "g", fastCfg(), h)
	select {
	case err := <-m.done:
		if err == nil || m.rt.Stats.SessionStartErrors.Load() != 3 {
			t.Fatalf("run: %v (start errors %d)", err, m.rt.Stats.SessionStartErrors.Load())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("runtime kept running without a session")
	}
	m.cancel()
	if rec.total() != 0 {
		t.Fatalf("handled %d records without a session", rec.total())
	}
	for p := range int32(2) {
		if c := b.Committed("g", broker.TopicPartition{Topic: topic, Partition: p}); c > 0 {
			t.Fatalf("partition %d committed %d", p, c)
		}
	}
}

// A fenced session stops for good: no retry, nothing after the fence is
// handled, only the prefix before it is committed, the partition stays paused.
func TestFencedSessionStops(t *testing.T) {
	b := newBroker(t, 1)
	produce(t, b, 0, 400, 7)
	rec := newRecorder()
	var seq atomic.Int64
	h := newSess(rec, &seq, 1)
	h.fenceAt = func(_ broker.TopicPartition, off, _ int64) bool { return off >= 150 }
	cfg := fastCfg()
	cfg.Lanes, cfg.HighWatermark = 1, 100
	m := startSessions(t, b, "g", cfg, h)
	tp := broker.TopicPartition{Topic: topic, Partition: 0}
	waitFor(t, "fenced", 5*time.Second, func() bool { return m.rt.Stats.FencedSessions.Load() == 1 })
	waitFor(t, "prefix committed and paused", 5*time.Second, func() bool {
		st := m.rt.Status()
		return b.Committed("g", tp) == 150 && len(st) == 1 && st[0].Fenced && st[0].Paused
	})
	produce(t, b, 400, 50, 7)
	time.Sleep(100 * time.Millisecond) // give a broken runtime the chance to misbehave
	m.stop(t)
	if got := b.Committed("g", tp); got != 150 {
		t.Fatalf("committed %d, want 150", got)
	}
	for off := int64(150); off < 450; off++ {
		if rec.count(tp, off) != 0 {
			t.Fatalf("offset %d handled after the fence", off)
		}
	}
	if m.rt.Stats.Retries.Load() != 0 {
		t.Fatalf("fenced handler retried %d times", m.rt.Stats.Retries.Load())
	}
	if h.starts.Load() != h.ends.Load() {
		t.Fatalf("starts %d ends %d", h.starts.Load(), h.ends.Load())
	}
}
