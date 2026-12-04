// Package statetest is the behavioral contract every state.Store must meet.
// The same cases run against the in-memory fake (unit tests) and PostgreSQL
// (integration tests), so the fake cannot drift from the real store.
//
// Expected window values come from an independent oracle in this file that
// uses plain int64 arithmetic and Unix-second window alignment; it does not
// call the state package's aggregation helpers.
package statetest

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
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

// Oracle is an independent reference model of the accumulators.
type Oracle struct {
	Size time.Duration
	seen map[[2]string]string
	acc  map[OracleKey]*OracleWindow
}

// OracleKey identifies an expected window.
type OracleKey struct {
	Tenant, Key, Metric string
	StartUnix           int64
}

// OracleWindow is an expected accumulator.
type OracleWindow struct {
	Count         int64
	Sum, Min, Max int64
}

// NewOracle returns an empty oracle for tumbling windows of size.
func NewOracle(size time.Duration) *Oracle {
	return &Oracle{Size: size, seen: map[[2]string]string{}, acc: map[OracleKey]*OracleWindow{}}
}

// Add applies a contribution with first-writer-wins identity semantics.
func (o *Oracle) Add(c state.Contribution) {
	id := [2]string{c.TenantID, c.EventID}
	if _, ok := o.seen[id]; ok {
		return
	}
	o.seen[id] = c.SemanticHash
	sz := int64(o.Size / time.Second)
	start := c.EventTime.Unix() / sz * sz // event times are after 1970
	for _, m := range c.Metrics {
		k := OracleKey{c.TenantID, c.AggregationKey, m.Name, start}
		w := o.acc[k]
		if w == nil {
			o.acc[k] = &OracleWindow{Count: 1, Sum: m.Micro, Min: m.Micro, Max: m.Micro}
			continue
		}
		w.Count++
		w.Sum += m.Micro
		w.Min = min(w.Min, m.Micro)
		w.Max = max(w.Max, m.Micro)
	}
}

// Check compares the store's windows of (stage, tenant) with the oracle.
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
		k := OracleKey{tenant, w.Key.AggregationKey, w.Key.Metric, w.Key.Start.Unix()}
		e := o.acc[k]
		if e == nil {
			t.Fatalf("unexpected window %+v", w.Key)
		}
		if w.Key.Size != o.Size || w.Key.Start.Location() != time.UTC {
			t.Fatalf("window %+v: size/location", w.Key)
		}
		if w.Count != e.Count || w.Sum.Int64() != e.Sum || w.Min.Int64() != e.Min || w.Max.Int64() != e.Max || !w.Sum.IsInt64() {
			t.Fatalf("window %+v: got count %d sum %s min %s max %s, want %+v", w.Key, w.Count, w.Sum, w.Min, w.Max, *e)
		}
	}
}

// Run executes the contract.
func Run(t *testing.T, open Open) {
	ctx := context.Background()
	tp := broker.TopicPartition{Topic: "sf.events.normalized", Partition: 0}
	const size = time.Minute

	setup := func(t *testing.T) (state.Store, string, int64) {
		s := open(t)
		stage := Stage(t)
		ep, err := s.Acquire(ctx, stage, tp, "owner-a")
		if err != nil {
			t.Fatalf("Acquire: %v", err)
		}
		return s, stage, ep
	}
	batch := func(stage string, ep int64, next int64, cs ...state.Contribution) state.Batch {
		return state.Batch{Stage: stage, Partition: tp, Epoch: ep, WindowSize: size, Contributions: cs, NextOffset: next}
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
		if err != nil || r.Applied != 50 || r.Duplicates != 0 || len(r.Conflicts) != 0 {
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
		r, err := s.Apply(ctx, batch(stage, ep, 3, a, b, c))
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
		if _, err := s.Apply(ctx, batch(stage, ep, 1, a)); err != nil {
			t.Fatal(err)
		}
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
		if _, err := s.Apply(ctx, batch(stage, ep2, 1, C("t1", "z", "k", base, 0))); err != nil {
			t.Fatalf("current epoch: %v", err)
		}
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
		late := base.Add(time.Hour)
		if _, err := s.Apply(ctx, batch(stage, ep, 10, C("t1", "p1", "k", late, 9))); err != nil {
			t.Fatal(err)
		}
		if _, err := s.Apply(ctx, batch(stage, ep, 5, C("t1", "p2", "k", base, 4))); err != nil {
			t.Fatal(err)
		}
		p, err := s.Progress(ctx, stage, tp)
		if err != nil || p.NextOffset != 10 || !p.MaxEventTime.Equal(late) {
			t.Fatalf("progress %+v %v", p, err)
		}
		// An empty batch (all records filtered) still advances progress.
		if _, err := s.Apply(ctx, batch(stage, ep, 20)); err != nil {
			t.Fatal(err)
		}
		if p, _ = s.Progress(ctx, stage, tp); p.NextOffset != 20 || !p.MaxEventTime.Equal(late) {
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
		if _, err := s.Apply(ctx, batch(stage, ep, int64(len(vals)), cs...)); err != nil {
			t.Fatal(err)
		}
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
		if _, err := s.Apply(ctx, batch(stage, ep, 4, cs...)); err != nil {
			t.Fatal(err)
		}
		ws, _ := s.Windows(ctx, stage, "t1", 0)
		got := []string{}
		for _, w := range ws {
			got = append(got, fmt.Sprintf("%s=%d", w.Key.Start.Format("15:04:05"), w.Count))
		}
		if fmt.Sprint(got) != "[11:59:00=1 12:00:00=2 12:01:00=1]" {
			t.Fatalf("windows %v", got)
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
		if _, err := s.Apply(ctx, state.Batch{Stage: stage, Partition: tp, Epoch: ep, WindowSize: 1500 * time.Millisecond}); err == nil {
			t.Fatal("fractional window size accepted")
		}
	})

	t.Run("WindowsOrderedAndLimited", func(t *testing.T) {
		s, stage, ep := setup(t)
		keys := []string{"b", "B", "a", "a-1", "Z"}
		var cs []state.Contribution
		for i, k := range keys {
			cs = append(cs, C("t1", "o"+fmt.Sprint(i), k, base, int64(i)))
		}
		if _, err := s.Apply(ctx, batch(stage, ep, 5, cs...)); err != nil {
			t.Fatal(err)
		}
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

	t.Run("ConcurrentPartitionsShareWindows", func(t *testing.T) {
		s := open(t)
		stage := Stage(t)
		const parts, perPart, batches = 4, 60, 6
		o := NewOracle(size)
		var omu sync.Mutex
		var wg sync.WaitGroup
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
						// All partitions hit the same few windows (row contention);
						// every 5th id is shared across partitions (cross-partition dedupe).
						id := fmt.Sprintf("p%d-%d", p, n)
						if n%5 == 0 {
							id = fmt.Sprintf("shared-%d", n)
						}
						c := C("t1", id, fmt.Sprintf("k%d", n%2), base.Add(time.Duration(n)*time.Second), int64(n), state.Metric{Name: "v", Micro: int64(n)})
						cs = append(cs, c)
					}
					if _, err := s.Apply(ctx, state.Batch{Stage: stage, Partition: ptp, Epoch: ep, WindowSize: size, Contributions: cs, NextOffset: int64((b + 1) * (perPart / batches))}); err != nil {
						errs <- fmt.Errorf("partition %d batch %d: %w", p, b, err)
						return
					}
					omu.Lock()
					for _, c := range cs {
						o.Add(c)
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
	})
}
