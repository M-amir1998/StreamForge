// Package projtest is the contract suite every analytics.Projection must
// pass (the in-memory projection and PostgreSQL run the same cases).
package projtest

import (
	"context"
	"errors"
	"math/big"
	"math/rand/v2"
	"reflect"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Open returns an empty projection.
type Open func(t *testing.T) analytics.Projection

// Spec is the window definition of the generated history.
var Spec = window.Spec{Size: 30 * time.Second, Slide: 10 * time.Second, OutOfOrder: 5 * time.Second, Lateness: 10 * time.Second}

// History applies a disordered stream of n records to a fresh in-memory
// state store in batches of 7, ends the input, and returns the store and
// every outbox revision in emission order (provisional and final), as the
// relay would publish them.
func History(t *testing.T, stage string, n int, seed uint64) (*state.Memory, []*aggregate.Record) {
	t.Helper()
	ctx := context.Background()
	s := state.NewMemory()
	statetest.Register(t, s, stage, Spec)
	tp := broker.TopicPartition{Topic: statetest.Topic}
	ep, err := s.Acquire(ctx, stage, tp, "projtest")
	if err != nil {
		t.Fatal(err)
	}
	stream := statetest.DisorderedStream(rand.New(rand.NewPCG(seed, seed)), n)
	for i := 0; i < len(stream); i += 7 {
		chunk := stream[i:min(i+7, len(stream))]
		if _, err := s.Apply(ctx, state.Batch{Stage: stage, Partition: tp, Epoch: ep, Window: Spec, MaxOpenWindows: 100_000,
			MaxPendingOutbox: 10_000_000, Contributions: chunk, NextOffset: chunk[len(chunk)-1].Offset + 1}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.EndOfInput(ctx, stage); err != nil {
		t.Fatal(err)
	}
	var out []*aggregate.Record
	for {
		rows, err := s.Claim(ctx, "projtest", 500, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			return s, out
		}
		ids := make([]int64, len(rows))
		for i, r := range rows {
			ids[i] = r.ID
			out = append(out, aggregate.FromWindow(r.Window))
		}
		if err := s.MarkPublished(ctx, ids); err != nil {
			t.Fatal(err)
		}
	}
}

// Rows wraps records as rows of the aggregate topic.
func Rows(recs []*aggregate.Record) []analytics.Row {
	out := make([]analytics.Row, len(recs))
	for i, r := range recs {
		out[i] = analytics.Row{Record: r, Topic: "sf.aggregate.v1", Partition: int32(i % 3), Offset: int64(i)}
	}
	return out
}

func insert(t *testing.T, p analytics.Projection, rows []analytics.Row, batch int) (ins, dup int) {
	t.Helper()
	for i := 0; i < len(rows); i += batch {
		res, err := p.Insert(context.Background(), rows[i:min(i+batch, len(rows))])
		if err != nil {
			t.Fatal(err)
		}
		ins, dup = ins+res.Inserted, dup+res.Duplicates
	}
	return ins, dup
}

func latest(t *testing.T, p analytics.Projection, q analytics.Query) []string {
	t.Helper()
	rs, err := p.Latest(context.Background(), q)
	if err != nil {
		t.Fatal(err)
	}
	out := make([]string, len(rs))
	for i, r := range rs {
		b, err := r.Encode()
		if err != nil {
			t.Fatal(err)
		}
		out[i] = string(b)
	}
	return out
}

func rec(tenant, key string, start time.Time, count int64, final bool) *aggregate.Record {
	w := state.Window{Key: state.WindowKey{Stage: "proj", TenantID: tenant, AggregationKey: key, Metric: "v", Size: time.Minute, Start: start},
		End: start.Add(time.Minute), EventType: "infra.health", Entity: key, Partition: 1, Count: count, Revision: count,
		Sum: big.NewInt(count * 1_500_000), Min: big.NewInt(-2_000_000), Max: big.NewInt(3_250_000)}
	if final {
		w.Revision, w.FinalizedBy = count+1, state.FinalizedByWatermark
	}
	return aggregate.FromWindow(w)
}

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

// Run runs the contract cases.
func Run(t *testing.T, open Open) {
	ctx := context.Background()

	t.Run("InsertIsIdempotent", func(t *testing.T) {
		p := open(t)
		rows := Rows([]*aggregate.Record{rec("ta", "k1", t0, 1, false), rec("ta", "k1", t0, 2, false), rec("ta", "k2", t0, 1, true)})
		if ins, dup := insert(t, p, rows, 10); ins != 3 || dup != 0 {
			t.Fatalf("first insert %d/%d", ins, dup)
		}
		before := latest(t, p, analytics.Query{Stage: "proj", TenantID: "ta"})
		if ins, dup := insert(t, p, append(rows, rows[0]), 10); ins != 0 || dup != 4 {
			t.Fatalf("replayed insert %d/%d", ins, dup)
		}
		if after := latest(t, p, analytics.Query{Stage: "proj", TenantID: "ta"}); !reflect.DeepEqual(before, after) {
			t.Fatal("replay changed the projection")
		}
		if c, _ := p.Counts(ctx, "proj"); c != (analytics.Counts{Revisions: 3, Windows: 2, Final: 1}) {
			t.Fatalf("counts %+v", c)
		}
	})

	t.Run("DivergentRevisionRejectsWholeBatch", func(t *testing.T) {
		p := open(t)
		good := rec("ta", "k1", t0, 2, false)
		insert(t, p, Rows([]*aggregate.Record{good}), 1)
		bad := *good
		bad.Sum = "99.000000" // same window and revision, different content
		fresh := rec("ta", "k9", t0, 1, false)
		if _, err := p.Insert(ctx, Rows([]*aggregate.Record{fresh, &bad})); !errors.Is(err, analytics.ErrDivergent) {
			t.Fatalf("divergent insert: %v", err)
		}
		if _, err := p.Insert(ctx, Rows([]*aggregate.Record{fresh, &bad, good})[1:]); !errors.Is(err, analytics.ErrDivergent) {
			t.Fatalf("divergent pair in one batch: %v", err)
		}
		got := latest(t, p, analytics.Query{Stage: "proj", TenantID: "ta"})
		want, _ := good.Encode()
		if len(got) != 1 || got[0] != string(want) {
			t.Fatalf("after rejected batches: %v", got)
		}
	})

	t.Run("LatestRevisionWinsWhateverTheArrivalOrder", func(t *testing.T) {
		p := open(t)
		r1, r2, r3 := rec("ta", "k", t0, 1, false), rec("ta", "k", t0, 2, false), rec("ta", "k", t0, 2, true)
		insert(t, p, Rows([]*aggregate.Record{r2}), 1)
		insert(t, p, Rows([]*aggregate.Record{r3}), 1)
		insert(t, p, Rows([]*aggregate.Record{r1, r2}), 2) // late, lower revisions
		want, _ := r3.Encode()
		if got := latest(t, p, analytics.Query{Stage: "proj", TenantID: "ta"}); len(got) != 1 || got[0] != string(want) {
			t.Fatalf("latest %v", got)
		}
		if c, _ := p.Counts(ctx, "proj"); c != (analytics.Counts{Revisions: 3, Windows: 1, Final: 1}) {
			t.Fatalf("counts %+v", c)
		}
	})

	t.Run("QueriesFilterAndIsolateTenants", func(t *testing.T) {
		p := open(t)
		var recs []*aggregate.Record
		for i := range 4 {
			recs = append(recs, rec("ta", "k1", t0.Add(time.Duration(i)*time.Minute), int64(i+1), i < 2))
			recs = append(recs, rec("ta", "k2", t0.Add(time.Duration(i)*time.Minute), 1, false))
			recs = append(recs, rec("tb", "k1", t0.Add(time.Duration(i)*time.Minute), 5, true))
		}
		insert(t, p, Rows(recs), 5)
		count := func(q analytics.Query) int { return len(latest(t, p, q)) }
		q := analytics.Query{Stage: "proj", TenantID: "ta"}
		if n := count(q); n != 8 {
			t.Fatalf("all of ta: %d", n)
		}
		if n := count(analytics.Query{Stage: "proj", TenantID: "tb"}); n != 4 {
			t.Fatalf("tb: %d", n)
		}
		if n := count(analytics.Query{Stage: "proj", TenantID: "tc"}); n != 0 {
			t.Fatalf("unknown tenant: %d", n)
		}
		q.AggregationKey = "k1"
		if n := count(q); n != 4 {
			t.Fatalf("key filter: %d", n)
		}
		q.FinalOnly = true
		if n := count(q); n != 2 {
			t.Fatalf("final only: %d", n)
		}
		q = analytics.Query{Stage: "proj", TenantID: "ta", From: t0.Add(time.Minute), To: t0.Add(3 * time.Minute)}
		if n := count(q); n != 4 { // [12:01, 12:03): two starts, two keys
			t.Fatalf("time range: %d", n)
		}
		q.Limit = 3
		if got := latest(t, p, q); len(got) != 3 {
			t.Fatalf("limit: %d", len(got))
		}
		if n := count(analytics.Query{Stage: "proj", TenantID: "ta", Metric: "other"}); n != 0 {
			t.Fatalf("metric filter: %d", n)
		}
		// Ordered by key, metric, size, start.
		rs, _ := p.Latest(ctx, analytics.Query{Stage: "proj", TenantID: "ta"})
		for i := 1; i < len(rs); i++ {
			a, b := rs[i-1], rs[i]
			if a.AggregationKey > b.AggregationKey || (a.AggregationKey == b.AggregationKey && !a.WindowStart.Before(b.WindowStart)) {
				t.Fatalf("order: %s %s / %s %s", a.AggregationKey, a.WindowStart, b.AggregationKey, b.WindowStart)
			}
		}
		if ts, err := p.Tenants(ctx, "proj"); err != nil || !reflect.DeepEqual(ts, []string{"ta", "tb"}) {
			t.Fatalf("tenants %v %v", ts, err)
		}
		if _, err := p.Latest(ctx, analytics.Query{Stage: "proj"}); err == nil {
			t.Fatal("query without a tenant accepted")
		}
	})

	t.Run("KeysetPagesAreStableWhileRevisionsArrive", func(t *testing.T) {
		_, recs := History(t, "proj", 300, 17)
		p := open(t)
		half := len(recs) / 2
		insert(t, p, Rows(recs[:half]), 50)
		full := latest(t, p, analytics.Query{Stage: "proj", TenantID: "t1"})
		var paged []*aggregate.Record
		var after *analytics.Cursor
		for page := 0; ; page++ {
			rs, err := p.Latest(ctx, analytics.Query{Stage: "proj", TenantID: "t1", After: after, Limit: 7})
			if err != nil {
				t.Fatal(err)
			}
			if len(rs) == 0 {
				break
			}
			paged = append(paged, rs...)
			after = analytics.CursorOf(rs[len(rs)-1])
			if page == 2 { // newer revisions (and new windows) arrive between pages
				insert(t, p, Rows(recs[half:]), 50)
			}
		}
		seen := map[string]bool{}
		for i, r := range paged {
			if seen[r.WindowID()] {
				t.Fatalf("window %s returned twice", r.WindowID())
			}
			seen[r.WindowID()] = true
			if i > 0 && !lessOrder(paged[i-1], r) {
				t.Fatalf("pages out of order at %d", i)
			}
		}
		// Every window present before paging started is returned once (at
		// its newest revision when it was read).
		for _, f := range full {
			r, _ := aggregate.Decode([]byte(f))
			if !seen[r.WindowID()] {
				t.Fatalf("window %s skipped by pagination", r.WindowID())
			}
		}
		q := analytics.Query{Stage: "proj", TenantID: "t1", SizeMS: Spec.Size.Milliseconds()}
		if n := len(latest(t, p, q)); n == 0 {
			t.Fatal("size filter matched nothing")
		}
		q.SizeMS = 1
		if n := len(latest(t, p, q)); n != 0 {
			t.Fatalf("size filter: %d", n)
		}
	})

	t.Run("FreshnessAndPruningKeepLatest", func(t *testing.T) {
		_, recs := History(t, "proj", 200, 19)
		p := open(t)
		if f, err := p.Freshness(ctx, "proj", "t1"); err != nil || !f.IsZero() {
			t.Fatalf("empty freshness %v %v", f, err)
		}
		insert(t, p, Rows(recs), 100)
		f1, err := p.Freshness(ctx, "proj", "t1")
		if err != nil || f1.IsZero() {
			t.Fatalf("freshness %v %v", f1, err)
		}
		before := map[string][]string{}
		for _, tenant := range []string{"t1", "t2"} {
			before[tenant] = latest(t, p, analytics.Query{Stage: "proj", TenantID: tenant})
		}
		c0, _ := p.Counts(ctx, "proj")
		if n, err := p.PruneSuperseded(ctx, time.Hour, 0); err != nil || n != 0 {
			t.Fatalf("pruned recent revisions: %d %v", n, err)
		}
		time.Sleep(20 * time.Millisecond)
		pruned := int64(0)
		for {
			n, err := p.PruneSuperseded(ctx, time.Millisecond, 50)
			if err != nil {
				t.Fatal(err)
			}
			if n == 0 {
				break
			}
			pruned += n
		}
		c1, _ := p.Counts(ctx, "proj")
		if pruned == 0 || pruned != c0.Revisions-c0.Windows || c1.Revisions != c1.Windows || c1.Windows != c0.Windows || c1.Final != c0.Final {
			t.Fatalf("pruned %d: before %+v after %+v", pruned, c0, c1)
		}
		for _, tenant := range []string{"t1", "t2"} {
			if !reflect.DeepEqual(before[tenant], latest(t, p, analytics.Query{Stage: "proj", TenantID: tenant})) {
				t.Fatalf("pruning changed the latest revisions of %s", tenant)
			}
		}
		// A replayed old revision is stored again and pruned again; the
		// latest stays.
		insert(t, p, Rows(recs[:5]), 5)
		if !reflect.DeepEqual(before["t1"], latest(t, p, analytics.Query{Stage: "proj", TenantID: "t1"})) {
			t.Fatal("a replayed old revision changed the latest")
		}
	})

	// The real revision history of a disordered stream, inserted with
	// different batch boundaries, duplicated and shuffled, gives the same
	// projection, and it equals the state store.
	t.Run("BatchBoundariesReplaysAndOrderDoNotMatter", func(t *testing.T) {
		src, recs := History(t, "proj", 400, 21)
		rows := Rows(recs)
		a := open(t)
		insA, _ := insert(t, a, rows, 1)
		r := rand.New(rand.NewPCG(5, 5))
		shuffled := append([]analytics.Row(nil), rows...)
		shuffled = append(shuffled, rows[:len(rows)/3]...) // replayed prefix
		r.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
		b := open(t)
		insB, dupB := insert(t, b, shuffled, 7)
		if insA != len(recs) || insB != len(recs) || dupB != len(rows)/3 {
			t.Fatalf("inserted %d and %d of %d revisions, %d duplicates", insA, insB, len(recs), dupB)
		}
		for _, tenant := range []string{"t1", "t2"} {
			q := analytics.Query{Stage: "proj", TenantID: tenant}
			if !reflect.DeepEqual(latest(t, a, q), latest(t, b, q)) {
				t.Fatalf("tenant %s: projections differ with batch boundaries", tenant)
			}
		}
		for _, p := range []analytics.Projection{a, b} {
			rep, err := analytics.Reconcile(ctx, src, p, "proj")
			if err != nil {
				t.Fatal(err)
			}
			if !rep.Consistent() || rep.Matching == 0 || rep.Matching != rep.StateWindows {
				t.Fatalf("reconcile: %+v", rep)
			}
		}
	})
}

func lessOrder(a, b *aggregate.Record) bool {
	switch {
	case a.AggregationKey != b.AggregationKey:
		return a.AggregationKey < b.AggregationKey
	case a.Metric != b.Metric:
		return a.Metric < b.Metric
	case a.WindowSizeMS != b.WindowSizeMS:
		return a.WindowSizeMS < b.WindowSizeMS
	default:
		return a.WindowStart.Before(b.WindowStart)
	}
}
