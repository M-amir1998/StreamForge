// Package statetest is the behavioral contract every state.Store must meet.
// The same cases run against the in-memory fake (unit tests) and PostgreSQL
// (integration tests), so the fake cannot drift from the real store.
//
// Expected results come from an independent oracle in this file: it replays
// the stream one event at a time in offset order with plain int64
// microsecond arithmetic and brute-force window assignment. It does not call
// the state or window packages' planning helpers.
package statetest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Open returns a store for one test. Stores may be shared between tests:
// every case uses its own stage name, so cases never see each other's rows.
type Open func(t *testing.T) state.Store

var stageSeq struct {
	sync.Mutex
	n int
}

// Stage returns a stage name unique to this process run.
func Stage(t *testing.T) string {
	stageSeq.Lock()
	defer stageSeq.Unlock()
	stageSeq.n++
	return fmt.Sprintf("ct-%d-%d-%d", time.Now().UnixNano()%1_000_000_000, rand.IntN(1_000_000), stageSeq.n)
}

// Topic is the input topic the contract registers stages for.
const Topic = "sf.events.normalized"

// Lenient is a tumbling spec whose 24h out-of-order bound makes nothing late
// in tests whose events span less than a day.
func Lenient(size time.Duration) window.Spec { return window.Tumbling(size, 24*time.Hour, 0) }

// Register registers stage with spec on Topic or fails the test.
func Register(t *testing.T, s state.Store, stage string, spec window.Spec) {
	t.Helper()
	if err := s.Register(context.Background(), state.StageDef{Name: stage, Topic: Topic, Window: spec}); err != nil {
		t.Fatalf("Register: %v", err)
	}
}

// Hash returns a deterministic 64-hex semantic hash for a test payload.
func Hash(s string) string {
	h := sha256.Sum256([]byte(s))
	return hex.EncodeToString(h[:])
}

var base = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// C builds a valid contribution.
func C(tenant, id, key string, at time.Time, off int64, metrics ...state.Metric) state.Contribution {
	if len(metrics) == 0 {
		metrics = []state.Metric{{Name: "value", Micro: 1_000_000}}
	}
	return state.Contribution{TenantID: tenant, EventID: id, SemanticHash: Hash(id + key + fmt.Sprint(metrics)), NormalizedID: "n-" + id,
		EventType: "reading", Entity: "device", AggregationKey: key, EventTime: at, IngestedAt: at.Add(time.Second), Metrics: metrics, Offset: off}
}

// Oracle is an independent reference model of the store: identities
// (first writer wins), per-(partition, tenant) watermarks, the late policy
// and the accumulators.
type Oracle struct {
	Spec window.Spec
	// Ended models an explicit end of input: every window is final.
	Ended bool
	// AnyPartition skips the window partition check, for callers that cannot
	// know the input partition (e.g. a real broker's partitioner). Only
	// meaningful with a spec under which nothing becomes late (Lenient).
	AnyPartition bool
	seen         map[[2]string]string
	max          map[oracleStream]int64 // max applied event time, µs
	acc          map[OracleKey]*OracleWindow
	// Counters over everything added.
	Applied, Duplicates, Conflicts, Late, Drops int
}

type oracleStream struct {
	part   int32
	tenant string
}

// OracleKey identifies an expected window.
type OracleKey struct {
	Tenant, Key, Metric string
	StartUnixMicro      int64
}

// OracleWindow is an expected accumulator.
type OracleWindow struct {
	Part          int32
	Count         int64
	Sum, Min, Max int64
}

// NewOracle returns an oracle for Lenient(size).
func NewOracle(size time.Duration) *Oracle { return NewSpecOracle(Lenient(size)) }

// NewSpecOracle returns an empty oracle for spec.
func NewSpecOracle(spec window.Spec) *Oracle {
	return &Oracle{Spec: spec, seen: map[[2]string]string{}, max: map[oracleStream]int64{}, acc: map[OracleKey]*OracleWindow{}}
}

func (o *Oracle) final(part int32, tenant string, startUS int64) bool {
	if o.Ended {
		return true
	}
	mx, ok := o.max[oracleStream{part, tenant}]
	end := startUS + o.Spec.Size.Microseconds()
	return ok && mx-o.Spec.OutOfOrder.Microseconds() >= end+o.Spec.Lateness.Microseconds()
}

func (o *Oracle) closed(part int32, tenant string, startUS int64) bool {
	if o.Ended {
		return true
	}
	mx, ok := o.max[oracleStream{part, tenant}]
	return ok && mx-o.Spec.OutOfOrder.Microseconds() >= startUS+o.Spec.Size.Microseconds()
}

// Add is AddPart(0, c).
func (o *Oracle) Add(c state.Contribution) string { return o.AddPart(0, c) }

// AddPart processes one contribution read from partition part and returns
// its outcome: "applied", "duplicate", "conflict" or "late".
func (o *Oracle) AddPart(part int32, c state.Contribution) string {
	id := [2]string{c.TenantID, c.EventID}
	if h, ok := o.seen[id]; ok {
		if h == c.SemanticHash {
			o.Duplicates++
			return "duplicate"
		}
		o.Conflicts++
		return "conflict"
	}
	us := c.EventTime.UnixMicro() // event times are after 1970
	size, slide := o.Spec.Size.Microseconds(), o.Spec.Slide.Microseconds()
	var starts []int64
	for s := us / slide * slide; s > us-size; s -= slide { // brute force: every slide-aligned start whose window contains us
		if o.final(part, c.TenantID, s) {
			o.Drops++
			continue
		}
		starts = append(starts, s)
	}
	if len(starts) == 0 {
		o.Late++
		return "late"
	}
	o.seen[id] = c.SemanticHash
	o.Applied++
	st := oracleStream{part, c.TenantID}
	if mx, ok := o.max[st]; !ok || us > mx {
		o.max[st] = us
	}
	for _, s := range starts {
		for _, m := range c.Metrics {
			k := OracleKey{c.TenantID, c.AggregationKey, m.Name, s}
			w := o.acc[k]
			if w == nil {
				o.acc[k] = &OracleWindow{Part: part, Count: 1, Sum: m.Micro, Min: m.Micro, Max: m.Micro}
				continue
			}
			w.Count++
			w.Sum += m.Micro
			w.Min = min(w.Min, m.Micro)
			w.Max = max(w.Max, m.Micro)
		}
	}
	return "applied"
}

// Status is the expected status of a window.
func (o *Oracle) Status(k OracleKey) window.Status {
	w := o.acc[k]
	switch {
	case o.final(w.Part, k.Tenant, k.StartUnixMicro):
		return window.Final
	case o.closed(w.Part, k.Tenant, k.StartUnixMicro):
		return window.Closed
	}
	return window.Open
}

// OpenWindows is the expected number of non-final window rows of a stream.
func (o *Oracle) OpenWindows(part int32, tenant string) int64 {
	var n int64
	for k, w := range o.acc {
		if k.Tenant == tenant && w.Part == part && !o.final(part, tenant, k.StartUnixMicro) {
			n++
		}
	}
	return n
}

// Check compares the store's windows of (stage, tenant) with the oracle:
// values, partition and status.
func (o *Oracle) Check(t *testing.T, s state.Store, stage, tenant string) {
	t.Helper()
	ws, err := s.Windows(context.Background(), stage, tenant, 0)
	if err != nil {
		t.Fatalf("Windows: %v", err)
	}
	want := 0
	for k := range o.acc {
		if k.Tenant == tenant {
			want++
		}
	}
	if len(ws) != want {
		t.Fatalf("tenant %s: %d windows, want %d", tenant, len(ws), want)
	}
	for _, w := range ws {
		k := OracleKey{tenant, w.Key.AggregationKey, w.Key.Metric, w.Key.Start.UnixMicro()}
		e := o.acc[k]
		if e == nil {
			t.Fatalf("unexpected window %+v", w.Key)
		}
		if w.Key.Size != o.Spec.Size || w.Key.Start.Location() != time.UTC || !w.End.Equal(w.Key.Start.Add(o.Spec.Size)) || (!o.AnyPartition && w.Partition != e.Part) {
			t.Fatalf("window %+v: size/location/end/partition (end %v part %d)", w.Key, w.End, w.Partition)
		}
		if w.Count != e.Count || w.Sum.Int64() != e.Sum || w.Min.Int64() != e.Min || w.Max.Int64() != e.Max || !w.Sum.IsInt64() {
			t.Fatalf("window %+v: got count %d sum %s min %s max %s, want %+v", w.Key, w.Count, w.Sum, w.Min, w.Max, *e)
		}
		if st := o.Status(k); w.Status != st {
			t.Fatalf("window %+v: status %s, want %s", w.Key, w.Status, st)
		}
		if (w.Status == window.Final) != (w.FinalizedBy != "") {
			t.Fatalf("window %+v: status %s but finalized_by %q", w.Key, w.Status, w.FinalizedBy)
		}
	}
}

// Run executes the contract.
func Run(t *testing.T, open Open) {
	ctx := context.Background()
	tp := broker.TopicPartition{Topic: Topic, Partition: 0}
	const size = time.Minute
	lenient := Lenient(size)

	setupSpec := func(t *testing.T, spec window.Spec) (state.Store, string, int64) {
		s := open(t)
		stage := Stage(t)
		Register(t, s, stage, spec)
		ep, err := s.Acquire(ctx, stage, tp, "owner-a")
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		return s, stage, ep
	}
	setup := func(t *testing.T) (state.Store, string, int64) { return setupSpec(t, lenient) }
	bs := func(stage string, spec window.Spec, ep int64, next int64, cs ...state.Contribution) state.Batch {
		return state.Batch{Stage: stage, Partition: tp, Epoch: ep, Window: spec, MaxOpenWindows: 10_000, Contributions: cs, NextOffset: next}
	}
	batch := func(stage string, ep int64, next int64, cs ...state.Contribution) state.Batch {
		return bs(stage, lenient, ep, next, cs...)
	}
	mustApply := func(t *testing.T, s state.Store, b state.Batch) state.ApplyResult {
		t.Helper()
		r, err := s.Apply(ctx, b)
		if err != nil {
			t.Fatalf("Apply: %v", err)
		}
		return r
	}

	t.Run("ApplyThenReplayIsNoOp", func(t *testing.T) {
		s, stage, ep := setup(t)
		o := NewOracle(size)
		var cs []state.Contribution
		for i := range 50 {
			c := C("t1", fmt.Sprintf("e%03d", i), fmt.Sprintf("k%d", i%3), base.Add(time.Duration(i)*7*time.Second), int64(i),
				state.Metric{Name: "temp", Micro: int64(i*1_234_567 - 20_000_000)}, state.Metric{Name: "hum", Micro: int64(i % 7)})
			cs = append(cs, c)
			o.Add(c)
		}
		r, err := s.Apply(ctx, batch(stage, ep, 50, cs...))
		if err != nil || r.Applied != 50 || r.Duplicates != 0 || len(r.Conflicts) != 0 || len(r.Late) != 0 {
			t.Fatalf("first apply: %+v %v", r, err)
		}
		o.Check(t, s, stage, "t1")
		before, _ := s.Windows(ctx, stage, "t1", 0)
		// Replay (e.g. crash after the state commit, before the offset commit).
		r, err = s.Apply(ctx, batch(stage, ep, 50, cs...))
		if err != nil || r.Applied != 0 || r.Duplicates != 50 || len(r.Conflicts) != 0 {
			t.Fatalf("replay: %+v %v", r, err)
		}
		o.Check(t, s, stage, "t1")
		after, _ := s.Windows(ctx, stage, "t1", 0)
		for i := range before {
			if before[i].Revision != after[i].Revision {
				t.Fatalf("replay changed revision of %+v", before[i].Key)
			}
		}
		if n, _ := s.InboxCount(ctx, stage); n != 50 {
			t.Fatalf("inbox %d", n)
		}
	})

	t.Run("InBatchDuplicatesAndConflicts", func(t *testing.T) {
		s, stage, ep := setup(t)
		a := C("t1", "dup", "k", base, 0)
		b := a
		b.Offset = 1
		c := a
		c.SemanticHash, c.Metrics, c.Offset = Hash("other"), []state.Metric{{Name: "value", Micro: 99}}, 2
		// Out of offset order on purpose: the store sorts by offset, so the
		// first writer is offset 0 regardless of slice order.
		r, err := s.Apply(ctx, batch(stage, ep, 3, c, b, a))
		if err != nil || r.Applied != 1 || r.Duplicates != 1 || len(r.Conflicts) != 1 {
			t.Fatalf("got %+v %v", r, err)
		}
		if cf := r.Conflicts[0]; cf.ExistingHash != a.SemanticHash || cf.NewHash != c.SemanticHash || cf.Offset != 2 {
			t.Fatalf("conflict %+v", cf)
		}
		o := NewOracle(size)
		o.Add(a)
		o.Check(t, s, stage, "t1")
	})

	t.Run("CrossBatchConflictIsNotApplied", func(t *testing.T) {
		s, stage, ep := setup(t)
		a := C("t1", "x", "k", base, 0, state.Metric{Name: "value", Micro: 5})
		mustApply(t, s, batch(stage, ep, 1, a))
		b := C("t1", "x", "k", base, 1, state.Metric{Name: "value", Micro: 7})
		r, err := s.Apply(ctx, batch(stage, ep, 2, b))
		if err != nil || r.Applied != 0 || len(r.Conflicts) != 1 || r.Conflicts[0].ExistingHash != a.SemanticHash {
			t.Fatalf("got %+v %v", r, err)
		}
		// Reporting the same conflict again is idempotent.
		if r, err = s.Apply(ctx, batch(stage, ep, 2, b)); err != nil || len(r.Conflicts) != 1 {
			t.Fatalf("repeat: %+v %v", r, err)
		}
		o := NewOracle(size)
		o.Add(a)
		o.Check(t, s, stage, "t1")
	})

	t.Run("TenantsAreIsolated", func(t *testing.T) {
		s, stage, ep := setup(t)
		a := C("t1", "same-id", "k", base, 0, state.Metric{Name: "value", Micro: 1})
		b := C("t2", "same-id", "k", base, 1, state.Metric{Name: "value", Micro: 2})
		r, err := s.Apply(ctx, batch(stage, ep, 2, a, b))
		if err != nil || r.Applied != 2 {
			t.Fatalf("got %+v %v", r, err)
		}
		o := NewOracle(size)
		o.Add(a)
		o.Add(b)
		o.Check(t, s, stage, "t1")
		o.Check(t, s, stage, "t2")
	})

	t.Run("FencedOwnerChangesNothing", func(t *testing.T) {
		s, stage, ep1 := setup(t)
		ep2, err := s.Acquire(ctx, stage, tp, "owner-b")
		if err != nil || ep2 <= ep1 {
			t.Fatalf("second acquire: %d %v", ep2, err)
		}
		if _, err := s.Apply(ctx, batch(stage, ep1, 1, C("t1", "z", "k", base, 0))); !errors.Is(err, state.ErrFenced) {
			t.Fatalf("stale epoch: %v", err)
		}
		if n, _ := s.InboxCount(ctx, stage); n != 0 {
			t.Fatalf("fenced apply wrote %d inbox rows", n)
		}
		if _, err := s.Progress(ctx, stage, tp); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("fenced apply wrote progress: %v", err)
		}
		if ms, _ := s.Watermarks(ctx, stage); len(ms) != 0 {
			t.Fatalf("fenced apply wrote watermarks: %+v", ms)
		}
		mustApply(t, s, batch(stage, ep2, 1, C("t1", "z", "k", base, 0)))
		other := broker.TopicPartition{Topic: tp.Topic, Partition: 9}
		b := batch(stage, 1, 1, C("t1", "w", "k", base, 0))
		b.Partition = other
		if _, err := s.Apply(ctx, b); !errors.Is(err, state.ErrFenced) {
			t.Fatalf("never acquired: %v", err)
		}
	})

	t.Run("ProgressIsMonotonic", func(t *testing.T) {
		s, stage, ep := setup(t)
		if _, err := s.Progress(ctx, stage, tp); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("empty progress: %v", err)
		}
		later := base.Add(time.Hour)
		mustApply(t, s, batch(stage, ep, 10, C("t1", "p1", "k", later, 9)))
		mustApply(t, s, batch(stage, ep, 5, C("t1", "p2", "k", base, 4)))
		p, err := s.Progress(ctx, stage, tp)
		if err != nil || p.NextOffset != 10 || !p.MaxEventTime.Equal(later) {
			t.Fatalf("progress %+v %v", p, err)
		}
		// An empty batch (all records filtered) still advances progress.
		mustApply(t, s, batch(stage, ep, 20))
		if p, _ = s.Progress(ctx, stage, tp); p.NextOffset != 20 || !p.MaxEventTime.Equal(later) {
			t.Fatalf("progress after empty batch %+v", p)
		}
	})

	t.Run("ExactDecimalArithmetic", func(t *testing.T) {
		s, stage, ep := setup(t)
		// Values a float accumulator gets wrong (0.1+0.2) and values at the
		// edge of the supported range.
		vals := []int64{100_000, 200_000, -300_000, 999_999_999_999_999_999, -999_999_999_999_999_999, 1, -1}
		o := NewOracle(size)
		var cs []state.Contribution
		for i, v := range vals {
			c := C("t1", fmt.Sprintf("d%d", i), "k", base.Add(time.Second), int64(i), state.Metric{Name: "v", Micro: v})
			cs = append(cs, c)
			o.Add(c)
		}
		mustApply(t, s, batch(stage, ep, int64(len(vals)), cs...))
		o.Check(t, s, stage, "t1")
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		if len(ws) != 1 || state.FormatMicro(ws[0].Sum) != "0.000000" || state.FormatMicro(ws[0].Min) != "-999999999999.999999" {
			t.Fatalf("decimal window %+v sum %s min %s", ws, ws[0].Sum, ws[0].Min)
		}
	})

	t.Run("WindowBoundariesAreHalfOpen", func(t *testing.T) {
		s, stage, ep := setup(t)
		start := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
		cs := []state.Contribution{
			C("t1", "b0", "k", start.Add(-time.Microsecond), 0),
			C("t1", "b1", "k", start, 1),
			C("t1", "b2", "k", start.Add(size-time.Microsecond), 2),
			C("t1", "b3", "k", start.Add(size), 3),
		}
		mustApply(t, s, batch(stage, ep, 4, cs...))
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		got := []string{}
		for _, w := range ws {
			got = append(got, fmt.Sprintf("%s=%d", w.Key.Start.Format("15:04:05"), w.Count))
		}
		if fmt.Sprint(got) != "[11:59:00=1 12:00:00=2 12:01:00=1]" {
			t.Fatalf("windows %v", got)
		}
	})

	t.Run("SlidingWindowsExactBoundaries", func(t *testing.T) {
		spec := window.Spec{Size: 10 * time.Second, Slide: 5 * time.Second, OutOfOrder: time.Hour}
		s, stage, ep := setupSpec(t, spec)
		o := NewSpecOracle(spec)
		cs := []state.Contribution{
			C("t1", "s0", "k", base, 0),                                     // windows [-5s,5s) and [0,10s)
			C("t1", "s1", "k", base.Add(5*time.Second-time.Microsecond), 1), // same two windows
			C("t1", "s2", "k", base.Add(10*time.Second), 2),                 // [5s,15s) and [10s,20s)
		}
		for _, c := range cs {
			o.Add(c)
		}
		mustApply(t, s, bs(stage, spec, ep, 3, cs...))
		o.Check(t, s, stage, "t1")
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		var got []string
		for _, w := range ws {
			got = append(got, fmt.Sprintf("%s=%d", w.Key.Start.Format("15:04:05"), w.Count))
		}
		if fmt.Sprint(got) != "[11:59:55=2 12:00:00=2 12:00:05=1 12:00:10=1]" {
			t.Fatalf("sliding windows %v", got)
		}
	})

	t.Run("OutOfOrderWithinBoundIsOnTime", func(t *testing.T) {
		spec := window.Tumbling(time.Minute, 10*time.Second, 0)
		s, stage, ep := setupSpec(t, spec)
		o := NewSpecOracle(spec)
		steps := []struct {
			c    state.Contribution
			late bool
		}{
			{C("t1", "a", "k", base.Add(65*time.Second), 0), false}, // wm 55s
			{C("t1", "b", "k", base.Add(58*time.Second), 1), false}, // [0,60) not final yet: on time
			{C("t1", "c", "k", base.Add(70*time.Second), 2), false}, // wm 60s: [0,60) final
			{C("t1", "d", "k", base.Add(59*time.Second), 3), true},  // late: its only window is final
		}
		for i, st := range steps {
			o.Add(st.c)
			r := mustApply(t, s, bs(stage, spec, ep, int64(i+1), st.c))
			if (len(r.Late) == 1) != st.late || (r.Applied == 1) == st.late {
				t.Fatalf("step %d: %+v", i, r)
			}
			if st.late && (r.LateWindowDrops != 1 || r.Late[0].Contribution.EventID != "d" || !r.Late[0].Watermark.Equal(base.Add(60*time.Second)) || r.Late[0].EndOfInput) {
				t.Fatalf("late record %+v drops %d", r.Late[0], r.LateWindowDrops)
			}
		}
		o.Check(t, s, stage, "t1")
		// A late event is not recorded as seen: it stays late on replay.
		if n, _ := s.InboxCount(ctx, stage); n != 3 {
			t.Fatalf("inbox %d", n)
		}
		r := mustApply(t, s, bs(stage, spec, ep, 4, steps[3].c))
		if len(r.Late) != 1 || r.Duplicates != 0 {
			t.Fatalf("late replay %+v", r)
		}
	})

	t.Run("AllowedLatenessThenFinal", func(t *testing.T) {
		spec := window.Tumbling(time.Minute, 0, 30*time.Second)
		s, stage, ep := setupSpec(t, spec)
		o := NewSpecOracle(spec)
		apply := func(c state.Contribution) state.ApplyResult {
			o.Add(c)
			return mustApply(t, s, bs(stage, spec, ep, c.Offset+1, c))
		}
		apply(C("t1", "a", "k", base.Add(70*time.Second), 0)) // wm 70s: [0,60) closed, final at 90s
		if r := apply(C("t1", "b", "k", base.Add(10*time.Second), 1)); r.Applied != 1 || r.Finalized != 0 {
			t.Fatalf("within lateness %+v", r)
		}
		o.Check(t, s, stage, "t1") // [0,60) closed with 1 event, [60,120) open
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		rev := ws[0].Revision
		if ws[0].Status != window.Closed {
			t.Fatalf("status %s", ws[0].Status)
		}
		if r := apply(C("t1", "c", "k", base.Add(90*time.Second), 2)); r.Finalized != 1 {
			t.Fatalf("finalize at end+lateness %+v", r)
		}
		if r := apply(C("t1", "d", "k", base.Add(20*time.Second), 3)); len(r.Late) != 1 {
			t.Fatalf("beyond lateness %+v", r)
		}
		o.Check(t, s, stage, "t1")
		// Replaying everything changes no final window.
		var all []state.Contribution
		for i, id := range []string{"a", "b", "c", "d"} {
			at := []time.Duration{70, 10, 90, 20}[i] * time.Second
			all = append(all, C("t1", id, "k", base.Add(at), int64(i)))
		}
		r := mustApply(t, s, bs(stage, spec, ep, 4, all...))
		if r.Applied != 0 || r.Duplicates != 3 || len(r.Late) != 1 {
			t.Fatalf("replay %+v", r)
		}
		ws, _ = s.Windows(ctx, stage, "t1", 0)
		if ws[0].Revision != rev || ws[0].FinalizedBy != state.FinalizedByWatermark {
			t.Fatalf("final window changed: %+v", ws[0])
		}
		o.Check(t, s, stage, "t1")
	})

	t.Run("WatermarksArePerTenant", func(t *testing.T) {
		spec := window.Tumbling(time.Minute, 0, 0)
		s, stage, ep := setupSpec(t, spec)
		o := NewSpecOracle(spec)
		cs := []state.Contribution{
			C("ta", "a1", "k", base.Add(5*time.Minute), 0),
			C("tb", "b1", "k", base.Add(10*time.Second), 1), // tenant A being 5 minutes ahead does not make B late
			C("ta", "a2", "k", base.Add(10*time.Second), 2), // but A's own old event is late
		}
		for _, c := range cs {
			o.Add(c)
		}
		r := mustApply(t, s, bs(stage, spec, ep, 3, cs...))
		if r.Applied != 2 || len(r.Late) != 1 || r.Late[0].Contribution.EventID != "a2" {
			t.Fatalf("got %+v", r)
		}
		o.Check(t, s, stage, "ta")
		o.Check(t, s, stage, "tb")
		ms, err := s.Watermarks(ctx, stage)
		if err != nil || len(ms) != 2 || ms[0].TenantID != "ta" || !ms[0].Mark.MaxEventTime.Equal(base.Add(5*time.Minute)) ||
			ms[1].TenantID != "tb" || !ms[1].Mark.MaxEventTime.Equal(base.Add(10*time.Second)) || ms[0].OpenWindows != 1 || ms[1].OpenWindows != 1 {
			t.Fatalf("watermarks %+v %v", ms, err)
		}
	})

	t.Run("WindowOwnedByOnePartition", func(t *testing.T) {
		s, stage, ep := setup(t)
		mustApply(t, s, batch(stage, ep, 1, C("t1", "o1", "k", base, 0)))
		tp1 := broker.TopicPartition{Topic: tp.Topic, Partition: 1}
		ep1, err := s.Acquire(ctx, stage, tp1, "owner-a")
		if err != nil {
			t.Fatal(err)
		}
		b := batch(stage, ep1, 1, C("t1", "o2", "other", base, 0), C("t1", "o3", "k", base, 1))
		b.Partition = tp1
		if _, err := s.Apply(ctx, b); !errors.Is(err, state.ErrOwnership) {
			t.Fatalf("want ErrOwnership, got %v", err)
		}
		if n, _ := s.InboxCount(ctx, stage); n != 1 {
			t.Fatalf("rejected batch wrote inbox rows: %d", n)
		}
		if _, err := s.Progress(ctx, stage, tp1); !errors.Is(err, state.ErrNotFound) {
			t.Fatalf("rejected batch wrote progress: %v", err)
		}
		o := NewOracle(size)
		o.Add(C("t1", "o1", "k", base, 0))
		o.Check(t, s, stage, "t1")
	})

	t.Run("OpenWindowLimit", func(t *testing.T) {
		s, stage, ep := setup(t) // lenient: nothing becomes final
		var cs []state.Contribution
		for i := range 4 {
			cs = append(cs, C("t1", fmt.Sprintf("w%d", i), "k", base.Add(time.Duration(i)*time.Minute), int64(i)))
		}
		b := batch(stage, ep, 4, cs...)
		b.MaxOpenWindows = 3
		if _, err := s.Apply(ctx, b); !errors.Is(err, state.ErrStateLimit) {
			t.Fatalf("want ErrStateLimit, got %v", err)
		}
		if n, _ := s.InboxCount(ctx, stage); n != 0 {
			t.Fatalf("rejected batch wrote %d inbox rows", n)
		}
		b.Contributions, b.NextOffset = cs[:3], 3
		mustApply(t, s, b)
		// Finalization frees capacity: with no disorder allowed each window is
		// final once the next one starts, so a long stream fits in 2.
		spec := window.Tumbling(time.Minute, 0, 0)
		s2, stage2, ep2 := setupSpec(t, spec)
		var long []state.Contribution
		for i := range 30 {
			long = append(long, C("t1", fmt.Sprintf("l%d", i), "k", base.Add(time.Duration(i)*time.Minute), int64(i)))
		}
		b2 := bs(stage2, spec, ep2, 30, long...)
		b2.MaxOpenWindows = 2
		r := mustApply(t, s2, b2)
		if r.Applied != 30 || r.Finalized != 29 {
			t.Fatalf("got %+v", r)
		}
		if ms, _ := s2.Watermarks(ctx, stage2); len(ms) != 1 || ms[0].OpenWindows != 1 {
			t.Fatalf("watermarks %+v", ms)
		}
	})

	t.Run("EndOfInputFinalizesEverything", func(t *testing.T) {
		spec := window.Tumbling(time.Minute, time.Minute, 0)
		s, stage, ep := setupSpec(t, spec)
		o := NewSpecOracle(spec)
		cs := []state.Contribution{C("t1", "e1", "k", base, 0), C("t1", "e2", "k", base.Add(3*time.Minute), 1), C("t2", "e3", "k", base, 2)}
		for _, c := range cs {
			o.Add(c)
		}
		r := mustApply(t, s, bs(stage, spec, ep, 3, cs...))
		if r.Finalized != 1 { // t1 [0,1m) is final once t1's watermark reaches 2m
			t.Fatalf("got %+v", r)
		}
		n, err := s.EndOfInput(ctx, stage)
		if err != nil || n != 2 {
			t.Fatalf("EndOfInput %d %v", n, err)
		}
		o.Ended = true
		o.Check(t, s, stage, "t1")
		o.Check(t, s, stage, "t2")
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		if ws[0].FinalizedBy != state.FinalizedByWatermark || ws[1].FinalizedBy != state.FinalizedByEndOfInput {
			t.Fatalf("finalized_by %q %q", ws[0].FinalizedBy, ws[1].FinalizedBy)
		}
		ms, _ := s.Watermarks(ctx, stage)
		for _, m := range ms {
			if !m.Mark.EndOfInput || m.OpenWindows != 0 {
				t.Fatalf("watermark after end of input %+v", m)
			}
		}
		// Afterwards every new event is late; replays are still duplicates.
		r = mustApply(t, s, bs(stage, spec, ep, 5, C("t1", "e1", "k", base, 0), C("t1", "e4", "k", base.Add(10*time.Minute), 4)))
		if r.Duplicates != 1 || len(r.Late) != 1 || !r.Late[0].EndOfInput {
			t.Fatalf("after end of input %+v", r)
		}
		if n, err = s.EndOfInput(ctx, stage); err != nil || n != 0 {
			t.Fatalf("second EndOfInput %d %v", n, err)
		}
		if _, err := s.EndOfInput(ctx, Stage(t)); !errors.Is(err, state.ErrNotRegistered) {
			t.Fatalf("unknown stage: %v", err)
		}
	})

	t.Run("StageDefinitionIsImmutable", func(t *testing.T) {
		s, stage, ep := setup(t)
		Register(t, s, stage, lenient) // same definition: idempotent
		other := lenient
		other.Lateness = time.Second
		if err := s.Register(ctx, state.StageDef{Name: stage, Topic: Topic, Window: other}); !errors.Is(err, state.ErrStageMismatch) {
			t.Fatalf("different window: %v", err)
		}
		if err := s.Register(ctx, state.StageDef{Name: stage, Topic: "other.topic", Window: lenient}); !errors.Is(err, state.ErrStageMismatch) {
			t.Fatalf("different topic: %v", err)
		}
		if _, err := s.Apply(ctx, bs(stage, other, ep, 1, C("t1", "m", "k", base, 0))); !errors.Is(err, state.ErrStageMismatch) {
			t.Fatalf("batch with a different window: %v", err)
		}
		unregistered := Stage(t)
		uep, err := s.Acquire(ctx, unregistered, tp, "owner-a")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Apply(ctx, batch(unregistered, uep, 1, C("t1", "m", "k", base, 0))); !errors.Is(err, state.ErrNotRegistered) {
			t.Fatalf("unregistered stage: %v", err)
		}
		if n, _ := s.InboxCount(ctx, stage); n != 0 {
			t.Fatalf("rejected batches wrote %d inbox rows", n)
		}
	})

	t.Run("ResultsIndependentOfBatchBoundaries", func(t *testing.T) {
		spec := window.Spec{Size: 30 * time.Second, Slide: 10 * time.Second, OutOfOrder: 5 * time.Second, Lateness: 10 * time.Second}
		stream := DisorderedStream(rand.New(rand.NewPCG(7, 11)), 400)
		o := NewSpecOracle(spec)
		for _, c := range stream {
			o.Add(c)
		}
		if o.Late == 0 || o.Duplicates == 0 || o.Conflicts == 0 || o.Drops <= o.Late*spec.Overlap() {
			t.Fatalf("stream does not exercise the policy: %+v", *o)
		}
		var reference []state.Window
		for _, n := range []int{1, 7, 100, len(stream)} {
			s, stage, ep := setupSpec(t, spec)
			var got Oracle
			for i := 0; i < len(stream); i += n {
				chunk := stream[i:min(i+n, len(stream))]
				r := mustApply(t, s, bs(stage, spec, ep, chunk[len(chunk)-1].Offset+1, chunk...))
				got.Applied += r.Applied
				got.Duplicates += r.Duplicates
				got.Conflicts += len(r.Conflicts)
				got.Late += len(r.Late)
				got.Drops += r.LateWindowDrops
			}
			if got.Applied != o.Applied || got.Duplicates != o.Duplicates || got.Conflicts != o.Conflicts || got.Late != o.Late || got.Drops != o.Drops {
				t.Fatalf("batch size %d: counters %d/%d/%d/%d/%d, oracle %d/%d/%d/%d/%d", n,
					got.Applied, got.Duplicates, got.Conflicts, got.Late, got.Drops, o.Applied, o.Duplicates, o.Conflicts, o.Late, o.Drops)
			}
			for _, tenant := range []string{"t1", "t2"} {
				o.Check(t, s, stage, tenant)
			}
			ms, _ := s.Watermarks(ctx, stage)
			if len(ms) != 2 {
				t.Fatalf("watermarks %+v", ms)
			}
			for _, m := range ms {
				if want := o.OpenWindows(0, m.TenantID); m.OpenWindows != want {
					t.Fatalf("batch size %d: %s open windows %d, want %d", n, m.TenantID, m.OpenWindows, want)
				}
			}
			ws, _ := s.Windows(ctx, stage, "t1", 0)
			if reference == nil {
				reference = ws
				continue
			}
			for i := range ws {
				if ws[i].Count != reference[i].Count || ws[i].Sum.Cmp(reference[i].Sum) != 0 || ws[i].Status != reference[i].Status {
					t.Fatalf("batch size %d differs at %+v", n, ws[i].Key)
				}
			}
			// Replaying the whole stream adds nothing.
			r := mustApply(t, s, bs(stage, spec, ep, int64(len(stream)), stream...))
			if r.Applied != 0 {
				t.Fatalf("replay applied %d", r.Applied)
			}
			o.Check(t, s, stage, "t1")
		}
	})

	t.Run("InvalidContributionRejectsWholeBatch", func(t *testing.T) {
		s, stage, ep := setup(t)
		good := C("t1", "ok", "k", base, 0)
		bad := C("t1", "bad", "k", base, 1)
		bad.SemanticHash = "short"
		if _, err := s.Apply(ctx, batch(stage, ep, 2, good, bad)); !errors.Is(err, state.ErrData) {
			t.Fatalf("want ErrData, got %v", err)
		}
		if n, _ := s.InboxCount(ctx, stage); n != 0 {
			t.Fatalf("partial batch applied: %d inbox rows", n)
		}
		b := batch(stage, ep, 0)
		b.Window.Size = 1500 * time.Millisecond
		if _, err := s.Apply(ctx, b); err == nil {
			t.Fatal("fractional window size accepted")
		}
		b = batch(stage, ep, 0)
		b.MaxOpenWindows = 0
		if _, err := s.Apply(ctx, b); err == nil {
			t.Fatal("zero open-window limit accepted")
		}
	})

	t.Run("WindowsOrderedAndLimited", func(t *testing.T) {
		s, stage, ep := setup(t)
		keys := []string{"b", "B", "a", "a-1", "Z"}
		var cs []state.Contribution
		for i, k := range keys {
			cs = append(cs, C("t1", "o"+fmt.Sprint(i), k, base, int64(i)))
		}
		mustApply(t, s, batch(stage, ep, 5, cs...))
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		var got []string
		for _, w := range ws {
			got = append(got, w.Key.AggregationKey)
		}
		if fmt.Sprint(got) != "[B Z a a-1 b]" { // byte order
			t.Fatalf("order %v", got)
		}
		if ws, _ = s.Windows(ctx, stage, "t1", 2); len(ws) != 2 {
			t.Fatalf("limit: %d", len(ws))
		}
	})

	t.Run("ConcurrentPartitions", func(t *testing.T) {
		s := open(t)
		stage := Stage(t)
		Register(t, s, stage, lenient)
		const parts, perPart, batches = 4, 60, 6
		o := NewOracle(size)
		var omu sync.Mutex
		var wg sync.WaitGroup
		var retries, conflicts atomic.Int64
		errs := make(chan error, parts)
		for p := range parts {
			wg.Add(1)
			go func() {
				defer wg.Done()
				ptp := broker.TopicPartition{Topic: tp.Topic, Partition: int32(p)}
				ep, err := s.Acquire(ctx, stage, ptp, "owner")
				if err != nil {
					errs <- err
					return
				}
				for b := range batches {
					var cs []state.Contribution
					for i := range perPart / batches {
						n := b*(perPart/batches) + i
						// Keys belong to one partition (as with keyed
						// partitioning); every 5th id is shared across
						// partitions, so identities race across partitions
						// (first writer wins, the others see a conflict).
						id := fmt.Sprintf("p%d-%d", p, n)
						if n%5 == 0 {
							id = fmt.Sprintf("shared-%d", n)
						}
						cs = append(cs, C("t1", id, fmt.Sprintf("p%d-k%d", p, n%2), base.Add(time.Duration(n)*time.Second), int64(n), state.Metric{Name: "v", Micro: int64(n)}))
					}
					bt := state.Batch{Stage: stage, Partition: ptp, Epoch: ep, Window: lenient, MaxOpenWindows: 100, Contributions: cs, NextOffset: int64((b + 1) * (perPart / batches))}
					var r state.ApplyResult
					for attempt := 0; ; attempt++ {
						r, err = s.Apply(ctx, bt)
						if err == nil || attempt == 10 || errors.Is(err, state.ErrData) || errors.Is(err, state.ErrFenced) || errors.Is(err, state.ErrOwnership) {
							break
						}
						retries.Add(1)
						t.Logf("partition %d batch %d attempt %d: transient: %v", p, b, attempt, err)
						time.Sleep(time.Duration(attempt+1) * 5 * time.Millisecond) // transient (lock wait, concurrent identity)
					}
					if err != nil {
						errs <- fmt.Errorf("partition %d batch %d: %w", p, b, err)
						return
					}
					rejected := map[string]bool{}
					conflicts.Add(int64(len(r.Conflicts)))
					for _, cf := range r.Conflicts {
						rejected[cf.EventID] = true
					}
					omu.Lock()
					for _, c := range cs {
						if !rejected[c.EventID] {
							if out := o.AddPart(int32(p), c); out != "applied" {
								errs <- fmt.Errorf("partition %d: store applied %s, oracle says %s", p, c.EventID, out)
							}
						}
					}
					omu.Unlock()
				}
			}()
		}
		wg.Wait()
		close(errs)
		for err := range errs {
			t.Fatal(err)
		}
		o.Check(t, s, stage, "t1")
		if n, _ := s.InboxCount(ctx, stage); n != int64(len(o.seen)) {
			t.Fatalf("inbox %d, want %d", n, len(o.seen))
		}
		t.Logf("concurrent partitions: %d transient errors retried, %d conflicts across partitions", retries.Load(), conflicts.Load())
	})
}

// DisorderedStream returns n contributions for tenants t1 and t2 on
// partition 0 with offsets 0..n-1: event times advance about one second per
// record with disorder of up to 60s back (some events beyond any small
// lateness), exact redeliveries and same-id conflicting payloads.
func DisorderedStream(r *rand.Rand, n int) []state.Contribution {
	var out []state.Contribution
	for i := range n {
		off := int64(i)
		if i > 10 && r.IntN(100) < 6 { // redelivery of an earlier record
			c := out[r.IntN(len(out))]
			c.Offset = off
			out = append(out, c)
			continue
		}
		tenant := []string{"t1", "t2"}[r.IntN(2)]
		at := base.Add(time.Duration(i) * time.Second)
		switch x := r.IntN(100); {
		case x < 15:
			at = at.Add(-time.Duration(r.IntN(60_000)) * time.Millisecond)
		case x < 40:
			at = at.Add(-time.Duration(r.IntN(5_000)) * time.Millisecond)
		}
		id := fmt.Sprintf("e%05d", i)
		if i > 10 && r.IntN(100) < 3 { // same id, different payload
			id = out[r.IntN(len(out))].EventID
		}
		c := C(tenant, id, fmt.Sprintf("k%d", r.IntN(3)), at, off, state.Metric{Name: "v", Micro: int64(r.IntN(2_000_000) - 1_000_000)})
		out = append(out, c)
	}
	return out
}
