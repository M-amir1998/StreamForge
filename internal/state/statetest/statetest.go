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
		return state.Batch{Stage: stage, Partition: tp, Epoch: ep, Window: spec, MaxOpenWindows: 10_000, MaxPendingOutbox: 1_000_000, Contributions: cs, NextOffset: next}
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
		ws, _ = s.Windows(ctx, stage, "t1", 0)
		if rev != 1 || ws[0].Revision != 2 { // count while provisional, count+1 once final
			t.Fatalf("revisions %d then %d", rev, ws[0].Revision)
		}
		rev = ws[0].Revision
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
				if ws[i].Count != reference[i].Count || ws[i].Sum.Cmp(reference[i].Sum) != 0 || ws[i].Status != reference[i].Status || ws[i].Revision != reference[i].Revision {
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

	outboxOf := func(t *testing.T, s state.Store) state.Outbox {
		t.Helper()
		ob, ok := s.(state.Outbox)
		if !ok {
			t.Fatalf("%T does not implement state.Outbox", s)
		}
		return ob
	}
	// drain claims and publishes every claimable row (stores are shared
	// between cases, so this also clears earlier cases' rows) and returns
	// the rows of stage, in claim (ID) order.
	drain := func(t *testing.T, ob state.Outbox, stage string) []state.OutboxRow {
		t.Helper()
		var mine []state.OutboxRow
		for {
			rows, err := ob.Claim(ctx, "drain", 10_000, time.Hour)
			if err != nil {
				t.Fatalf("Claim: %v", err)
			}
			if len(rows) == 0 {
				return mine
			}
			ids := make([]int64, len(rows))
			for i, r := range rows {
				ids[i] = r.ID
				if r.Window.Key.Stage == stage {
					mine = append(mine, r)
				}
			}
			if err := ob.MarkPublished(ctx, ids); err != nil {
				t.Fatalf("MarkPublished: %v", err)
			}
		}
	}
	sameSnapshot := func(a, b state.Window) bool {
		return a.Key == b.Key && a.End.Equal(b.End) && a.Partition == b.Partition && a.EventType == b.EventType && a.Entity == b.Entity &&
			a.Count == b.Count && a.Sum.Cmp(b.Sum) == 0 && a.Min.Cmp(b.Min) == 0 && a.Max.Cmp(b.Max) == 0 && a.Revision == b.Revision &&
			a.FinalizedBy == b.FinalizedBy && (a.Status == window.Final) == (b.Status == window.Final)
	}
	pending := func(t *testing.T, s state.Store, stage string) int64 {
		t.Helper()
		p, err := s.Progress(ctx, stage, tp)
		if err != nil {
			t.Fatalf("Progress: %v", err)
		}
		return p.OutboxPending
	}

	t.Run("OutboxSnapshotPerChangedWindow", func(t *testing.T) {
		spec := window.Tumbling(time.Minute, 0, 0)
		s, stage, ep := setupSpec(t, spec)
		ob := outboxOf(t, s)
		drain(t, ob, stage)
		b1 := []state.Contribution{C("t1", "e1", "k", base, 0), C("t1", "e2", "k", base.Add(10*time.Second), 1), C("t1", "e3", "k2", base.Add(20*time.Second), 2)}
		if r := mustApply(t, s, bs(stage, spec, ep, 3, b1...)); r.Emitted != 2 {
			t.Fatalf("emitted %d", r.Emitted)
		}
		if n := pending(t, s, stage); n != 2 {
			t.Fatalf("pending %d", n)
		}
		rows := drain(t, ob, stage)
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		if len(rows) != 2 || rows[0].ID >= rows[1].ID || !sameSnapshot(rows[0].Window, ws[0]) || !sameSnapshot(rows[1].Window, ws[1]) ||
			rows[0].Window.Revision != 2 || rows[1].Window.Revision != 1 || rows[0].Attempts != 1 {
			t.Fatalf("rows %+v\nwindows %+v", rows, ws)
		}
		if n := pending(t, s, stage); n != 0 {
			t.Fatalf("pending after publish %d", n)
		}
		// A replay changes no window, so it emits nothing.
		if r := mustApply(t, s, bs(stage, spec, ep, 3, b1...)); r.Emitted != 0 || len(drain(t, ob, stage)) != 0 {
			t.Fatalf("replay emitted %+v", r)
		}
		// Advancing the watermark finalizes both windows: final snapshots
		// (revision count+1) next to the new window's first one.
		if r := mustApply(t, s, bs(stage, spec, ep, 4, C("t1", "e4", "k", base.Add(70*time.Second), 3))); r.Emitted != 3 || r.Finalized != 2 {
			t.Fatalf("finalizing batch %+v", r)
		}
		rows = drain(t, ob, stage)
		var got []string
		for _, r := range rows {
			got = append(got, fmt.Sprintf("%s@%s:r%d:%s", r.Window.Key.AggregationKey, r.Window.Key.Start.Format("15:04"), r.Window.Revision, r.Window.Status))
		}
		if fmt.Sprint(got) != "[k@12:00:r3:final k@12:01:r1: k2@12:00:r2:final]" {
			t.Fatalf("snapshots %v", got)
		}
	})

	t.Run("OutboxClaimsAreLeases", func(t *testing.T) {
		s, stage, ep := setup(t)
		ob := outboxOf(t, s)
		drain(t, ob, stage)
		base0, _ := ob.OutboxStats(ctx)
		var cs []state.Contribution
		for i := range 5 {
			cs = append(cs, C("t1", fmt.Sprintf("l%d", i), fmt.Sprintf("k%d", i), base, int64(i)))
		}
		mustApply(t, s, batch(stage, ep, 5, cs...))
		a, _ := ob.Claim(ctx, "a", 2, time.Hour)
		b, _ := ob.Claim(ctx, "b", 10, time.Hour)
		if len(a) != 2 || len(b) != 3 || a[1].ID >= b[0].ID {
			t.Fatalf("claims a=%d b=%d", len(a), len(b))
		}
		if c, _ := ob.Claim(ctx, "c", 10, time.Hour); len(c) != 0 {
			t.Fatalf("leased rows claimed again: %d", len(c))
		}
		// Release makes a row claimable at once; the claim counts attempts.
		if err := ob.Release(ctx, "b", []int64{b[0].ID}); err != nil {
			t.Fatal(err)
		}
		c, _ := ob.Claim(ctx, "c", 10, time.Hour)
		if len(c) != 1 || c[0].ID != b[0].ID || c[0].Attempts != 2 {
			t.Fatalf("after release %+v", c)
		}
		// Marking is idempotent and decrements the partition backlog once.
		ids := []int64{a[0].ID, a[1].ID}
		if err := ob.MarkPublished(ctx, ids); err != nil {
			t.Fatal(err)
		}
		if err := ob.MarkPublished(ctx, ids); err != nil {
			t.Fatal(err)
		}
		if n := pending(t, s, stage); n != 3 {
			t.Fatalf("pending %d", n)
		}
		// An expired lease is claimed again (the first owner died).
		mustApply(t, s, batch(stage, ep, 6, C("t1", "l5", "k5", base, 5)))
		e, _ := ob.Claim(ctx, "e", 10, 50*time.Millisecond)
		time.Sleep(150 * time.Millisecond) // let the 50 ms lease expire
		f, _ := ob.Claim(ctx, "f", 10, time.Hour)
		if len(e) != 1 || len(f) != 1 || f[0].ID != e[0].ID || f[0].Attempts != 2 {
			t.Fatalf("expired lease: e=%+v f=%+v", e, f)
		}
		// A parked row stays unpublished and is never claimed again.
		if err := ob.Park(ctx, c[0].ID, "record too large"); err != nil {
			t.Fatal(err)
		}
		if err := ob.Release(ctx, "c", []int64{c[0].ID}); err != nil {
			t.Fatal(err)
		}
		if g, _ := ob.Claim(ctx, "g", 10, time.Hour); len(g) != 0 {
			t.Fatalf("parked row claimed: %+v", g)
		}
		if err := ob.MarkPublished(ctx, []int64{b[1].ID, b[2].ID, f[0].ID}); err != nil {
			t.Fatal(err)
		}
		st, _ := ob.OutboxStats(ctx)
		if st.Pending != base0.Pending+1 || st.Parked != base0.Parked+1 || pending(t, s, stage) != 1 {
			t.Fatalf("stats %+v (before %+v), partition pending %d", st, base0, pending(t, s, stage))
		}
		// Pruning deletes published rows only.
		if n, err := ob.Prune(ctx, time.Hour, 1000); err != nil || n != 0 {
			t.Fatalf("prune of recent rows: %d %v", n, err)
		}
		if n, err := ob.Prune(ctx, 0, 100_000); err != nil || n < 5 {
			t.Fatalf("prune: %d %v", n, err)
		}
		if st2, _ := ob.OutboxStats(ctx); st2.Pending != st.Pending || st2.Parked != st.Parked {
			t.Fatalf("prune removed unpublished rows: %+v -> %+v", st, st2)
		}
	})

	t.Run("OutboxBacklogLimit", func(t *testing.T) {
		s, stage, ep := setup(t)
		ob := outboxOf(t, s)
		drain(t, ob, stage)
		win := func(i int) state.Contribution {
			return C("t1", fmt.Sprintf("b%d", i), fmt.Sprintf("k%d", i), base, int64(i))
		}
		b := batch(stage, ep, 4, win(0), win(1), win(2), win(3))
		b.MaxPendingOutbox = 3
		if _, err := s.Apply(ctx, b); !errors.Is(err, state.ErrOutboxFull) {
			t.Fatalf("want ErrOutboxFull, got %v", err)
		}
		if n, _ := s.InboxCount(ctx, stage); n != 0 {
			t.Fatalf("rejected batch wrote %d inbox rows", n)
		}
		b.Contributions, b.NextOffset = b.Contributions[:3], 3
		mustApply(t, s, b)
		b.Contributions, b.NextOffset = []state.Contribution{win(3)}, 4
		if _, err := s.Apply(ctx, b); !errors.Is(err, state.ErrOutboxFull) {
			t.Fatalf("full backlog: %v", err)
		}
		drain(t, ob, stage) // the relay catches up
		if r := mustApply(t, s, b); r.Applied != 1 || pending(t, s, stage) != 1 {
			t.Fatalf("after drain %+v", r)
		}
	})

	t.Run("OutboxEndOfInputEmitsFinalSnapshots", func(t *testing.T) {
		s, stage, ep := setup(t)
		ob := outboxOf(t, s)
		mustApply(t, s, batch(stage, ep, 2, C("t1", "f1", "k", base, 0), C("t2", "f2", "k", base, 1)))
		drain(t, ob, stage)
		if n, err := s.EndOfInput(ctx, stage); err != nil || n != 2 {
			t.Fatalf("EndOfInput %d %v", n, err)
		}
		if n := pending(t, s, stage); n != 2 {
			t.Fatalf("pending %d", n)
		}
		rows := drain(t, ob, stage)
		if len(rows) != 2 {
			t.Fatalf("rows %+v", rows)
		}
		for _, r := range rows {
			if r.Window.Status != window.Final || r.Window.FinalizedBy != state.FinalizedByEndOfInput || r.Window.Revision != r.Window.Count+1 {
				t.Fatalf("row %+v", r.Window)
			}
		}
	})

	// Revisions come from content: the same revision of a window has the
	// same snapshot whatever the batch boundaries, so a consumer keeping
	// the highest revision converges on Windows().
	t.Run("OutboxRevisionsIndependentOfBatchBoundaries", func(t *testing.T) {
		spec := window.Spec{Size: 30 * time.Second, Slide: 10 * time.Second, OutOfOrder: 5 * time.Second, Lateness: 10 * time.Second}
		stream := DisorderedStream(rand.New(rand.NewPCG(3, 5)), 300)
		type rk struct {
			k   state.WindowKey
			rev int64
		}
		runs := map[int]map[rk]state.Window{}
		for _, n := range []int{1, 100} {
			s, stage, ep := setupSpec(t, spec)
			ob := outboxOf(t, s)
			drain(t, ob, stage)
			snaps := map[rk]state.Window{}
			latest := map[state.WindowKey]state.Window{}
			for i := 0; i < len(stream); i += n {
				chunk := stream[i:min(i+n, len(stream))]
				mustApply(t, s, bs(stage, spec, ep, chunk[len(chunk)-1].Offset+1, chunk...))
				for _, r := range drain(t, ob, stage) {
					k := r.Window.Key
					k.Stage = ""
					if _, dup := snaps[rk{k, r.Window.Revision}]; dup {
						t.Fatalf("batch size %d: revision %d of %+v emitted twice", n, r.Window.Revision, k)
					}
					snaps[rk{k, r.Window.Revision}] = r.Window
					if l, ok := latest[k]; !ok || r.Window.Revision > l.Revision {
						latest[k] = r.Window
					}
				}
			}
			for _, tenant := range []string{"t1", "t2"} {
				ws, _ := s.Windows(ctx, stage, tenant, 0)
				for _, w := range ws {
					k := w.Key
					k.Stage = ""
					l, ok := latest[k]
					l.Key.Stage, l.Status = w.Key.Stage, w.Status
					if !ok || !sameSnapshot(l, w) {
						t.Fatalf("batch size %d: latest revision %+v != window %+v", n, l, w)
					}
				}
			}
			runs[n] = snaps
		}
		for k, w := range runs[100] {
			w1, ok := runs[1][k]
			w1.Key.Stage = w.Key.Stage
			if !ok || !sameSnapshot(w, w1) {
				t.Fatalf("revision %d of %+v differs between batch sizes 100 and 1:\n%+v\n%+v", k.rev, k.k, w, w1)
			}
		}
		if len(runs[1]) <= len(runs[100]) {
			t.Fatalf("batch size 1 emitted %d revisions, 100 emitted %d", len(runs[1]), len(runs[100]))
		}
	})

	t.Run("WindowsAfterPagesInKeyOrder", func(t *testing.T) {
		s, stage, ep := setup(t)
		var cs []state.Contribution
		for i := range 30 {
			cs = append(cs, C("t1", fmt.Sprintf("e%d", i), fmt.Sprintf("k%d", i%4), base.Add(time.Duration(i)*time.Minute), int64(i)))
		}
		cs = append(cs, C("t2", "x", "k0", base, 30))
		mustApply(t, s, batch(stage, ep, 31, cs...))
		pager, ok := s.(interface {
			WindowsAfter(ctx context.Context, stage, tenant string, after *state.WindowKey, limit int) ([]state.Window, error)
		})
		if !ok {
			t.Skip("store has no WindowsAfter")
		}
		full, _ := s.Windows(ctx, stage, "t1", 0)
		var paged []state.Window
		var after *state.WindowKey
		for {
			ws, err := pager.WindowsAfter(ctx, stage, "t1", after, 4)
			if err != nil {
				t.Fatal(err)
			}
			if len(ws) == 0 {
				break
			}
			paged = append(paged, ws...)
			k := ws[len(ws)-1].Key
			after = &k
		}
		if len(full) != 30 || len(paged) != len(full) {
			t.Fatalf("paged %d of %d windows", len(paged), len(full))
		}
		for i := range full {
			if full[i].Key != paged[i].Key {
				t.Fatalf("page order differs at %d: %+v vs %+v", i, full[i].Key, paged[i].Key)
			}
		}
	})

	t.Run("EventsPageInByteOrder", func(t *testing.T) {
		s, stage, ep := setup(t)
		// Mixed case and punctuation: byte order differs from most
		// linguistic collations ("B" < "a", "_" between them).
		ids := []string{"a-2", "B-1", "a_1", "Z", "a-10", "b", "_x", "A"}
		var cs []state.Contribution
		for i, id := range ids {
			cs = append(cs, C("t1", id, "k", base.Add(time.Duration(i)*time.Second), int64(i)))
		}
		cs = append(cs, C("t2", "a-3", "k", base, int64(len(ids))))
		mustApply(t, s, batch(stage, ep, int64(len(ids)+1), cs...))
		ev, ok := s.(interface {
			Events(ctx context.Context, stage, tenant, after string, limit int) ([]state.InboxEntry, error)
		})
		if !ok {
			t.Skip("store has no Events")
		}
		var got []string
		after := ""
		for {
			es, err := ev.Events(ctx, stage, "t1", after, 3)
			if err != nil {
				t.Fatal(err)
			}
			if len(es) == 0 {
				break
			}
			for _, e := range es {
				if e.SourceTopic != Topic || e.EventTime.IsZero() || e.IngestedAt.Sub(e.EventTime) != time.Second || e.ProcessedAt.IsZero() {
					t.Fatalf("entry %+v", e)
				}
				got = append(got, e.EventID)
			}
			after = es[len(es)-1].EventID
		}
		want := []string{"A", "B-1", "Z", "_x", "a-10", "a-2", "a_1", "b"}
		if fmt.Sprint(got) != fmt.Sprint(want) {
			t.Fatalf("events %v, want %v", got, want)
		}
	})

	t.Run("LookupByIdentity", func(t *testing.T) {
		s, stage, ep := setup(t)
		a := C("t1", "x-1", "k", base, 0)
		conflict := a
		conflict.SemanticHash = Hash("other")
		conflict.Offset = 2
		mustApply(t, s, batch(stage, ep, 3, a, C("t1", "x-2", "k", base, 1), conflict, C("t2", "x-3", "k", base, 3)))
		lk, ok := s.(interface {
			Lookup(ctx context.Context, stage, tenant string, ids []string) ([]string, []string, error)
		})
		if !ok {
			t.Skip("store has no Lookup")
		}
		applied, conflicted, err := lk.Lookup(ctx, stage, "t1", []string{"x-3", "x-2", "x-1", "missing", "x-1"})
		if err != nil || fmt.Sprint(applied) != "[x-1 x-2]" || fmt.Sprint(conflicted) != "[x-1]" {
			t.Fatalf("lookup %v %v %v", applied, conflicted, err)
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
					bt := state.Batch{Stage: stage, Partition: ptp, Epoch: ep, Window: lenient, MaxOpenWindows: 100, MaxPendingOutbox: 1_000_000, Contributions: cs, NextOffset: int64((b + 1) * (perPart / batches))}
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
