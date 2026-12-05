package e2e

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/outbox"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/sink"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/window"
)

const aggGroup = "sf-aggregator"

// aggStage returns a state stage unique to the test (stores may be shared).
func aggStage(t *testing.T) string { return statetest.Stage(t) }

// genEvent is one synthetic infra.health reading with integer-derived values,
// so expected aggregates can be computed exactly without floating point.
type genEvent struct {
	tenant, id, host string
	cpu              int64 // percent, integer
	memHalf          int64 // mem_pct = memHalf + 0.5
	unhealthy        bool
	at               time.Time
}

func genEvents(prefix string, n int) []genEvent {
	out := make([]genEvent, n)
	for i := range out {
		tenant := "tenant-a"
		if i%2 == 1 {
			tenant = "tenant-b"
		}
		out[i] = genEvent{tenant: tenant, id: fmt.Sprintf("%s-%05d", prefix, i), host: fmt.Sprintf("host-%d", i%7),
			cpu: int64(i*37) % 100, memHalf: int64(i*11) % 99, unhealthy: i%9 == 0, at: t0.Add(time.Duration(i) * 450 * time.Millisecond)}
	}
	return out
}

// genDisordered is genEvents with event-time disorder: about a fifth of the
// events are up to 4s early, one in twenty up to 40s early (late for small
// lateness), deterministic per index.
func genDisordered(prefix string, n int) []genEvent {
	gs := genEvents(prefix, n)
	for i := range gs {
		switch h := (i * 7919) % 100; {
		case h < 5:
			gs[i].at = gs[i].at.Add(-time.Duration((i*104729)%40_000) * time.Millisecond)
		case h < 25:
			gs[i].at = gs[i].at.Add(-time.Duration((i*1299709)%4_000) * time.Millisecond)
		}
	}
	return gs
}

func (g genEvent) metrics(cpu int64) []state.Metric {
	unhealthy := int64(0)
	if g.unhealthy {
		unhealthy = 1_000_000
	}
	return []state.Metric{{Name: "cpu_pct", Micro: cpu * 1_000_000}, {Name: "mem_pct", Micro: g.memHalf*1_000_000 + 500_000}, {Name: "unhealthy", Micro: unhealthy}}
}

func (g genEvent) envelope(cpuOverride int64) *event.Envelope {
	cpu := g.cpu
	if cpuOverride >= 0 {
		cpu = cpuOverride
	}
	return &event.Envelope{EventID: g.id, TenantID: g.tenant, SourceID: g.host, EventType: "infra.health", SchemaVersion: 1,
		EventTime: g.at, ReceivedAt: g.at, PartitionKey: g.tenant + "/" + g.host,
		Payload: json.RawMessage(fmt.Sprintf(`{"host":%q,"cpu_pct":%d,"mem_pct":%d.5,"healthy":%v}`, g.host, cpu, g.memHalf, !g.unhealthy))}
}

// normalize runs the real pipeline to obtain the normalized record exactly as
// the processor would publish it.
func normalize(t *testing.T, p *pipeline.Pipeline, env *event.Envelope) *broker.Record {
	t.Helper()
	raw, err := event.EncodeEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	o := p.Process(raw, pipeline.Lineage{SourceTopic: topics.Raw})
	if o.Disposition != pipeline.Accepted {
		t.Fatalf("pipeline: %s", o)
	}
	v, err := o.Output.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return &broker.Record{Topic: topics.Normalized, Key: o.Output.PartitionKey(), Value: v}
}

// expectedFromLog replays the normalized log through the oracle the way the
// store sees it: per partition, in offset order, with watermarks per
// (partition, tenant). Values come from the generator's integers; only the
// identity (event id) and semantic hash are read from the records, to tell
// an original from a conflicting version (which aggInput publishes with
// cpu+1). It returns the oracle and the ids it judged late.
func expectedFromLog(t *testing.T, b *memory.Broker, gs []genEvent, spec window.Spec) (*statetest.Oracle, map[string]bool) {
	t.Helper()
	byID := map[string]genEvent{}
	for _, g := range gs {
		byID[g.id] = g
	}
	o := statetest.NewSpecOracle(spec)
	late := map[string]bool{}
	first := map[string]string{} // id -> semantic hash of the first (original) record
	for p := range int32(2) {
		for _, r := range b.Records(topics.Normalized, p) {
			n, err := pipeline.DecodeNormalized(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			g := byID[n.EventID]
			cpu := g.cpu
			if h, ok := first[n.EventID]; !ok {
				first[n.EventID] = n.SemanticHash
			} else if h != n.SemanticHash {
				cpu = (g.cpu + 1) % 100
			}
			c := state.Contribution{TenantID: g.tenant, EventID: g.id, SemanticHash: n.SemanticHash, AggregationKey: "infra.health|" + g.host,
				EventTime: g.at, Metrics: g.metrics(cpu), Offset: r.Offset}
			if o.AddPart(p, c) == "late" {
				late[g.id] = true
			}
		}
	}
	return o, late
}

// aggInput publishes the normalized stream: every event once, every 10th
// again later (the processor's at-least-once output), and conflicting
// versions (same identity, different content) of three events.
func aggInput(t *testing.T, b *memory.Broker, gs []genEvent) (conflicts int) {
	t.Helper()
	p := newPipeline(t)
	var recs []*broker.Record
	for _, g := range gs {
		recs = append(recs, normalize(t, p, g.envelope(-1)))
	}
	for i := 0; i < len(gs); i += 10 {
		recs = append(recs, normalize(t, p, gs[i].envelope(-1)))
	}
	for _, i := range []int{3, 50, 101} {
		recs = append(recs, normalize(t, p, gs[i].envelope((gs[i].cpu+1)%100)))
		conflicts++
	}
	for _, r := range b.Producer().Produce(context.Background(), recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	return conflicts
}

type aggMember struct {
	rt     *consumer.Runtime
	agg    *aggregator.Aggregator
	cc     atomic.Pointer[crashable]
	cancel context.CancelFunc
	done   chan error
}

func startAggregator(t *testing.T, b *memory.Broker, store state.Store, stage string) *aggMember {
	t.Helper()
	return startAggregatorWith(t, b, store, stage, statetest.Lenient(time.Minute), 40)
}

// aggConfig is the aggregator configuration of the scenarios.
func aggConfig(t *testing.T, stage string, spec window.Spec) aggregator.Config {
	return aggregator.Config{StateStage: stage, Topic: topics.Normalized, Window: spec, MaxOpenWindows: 1000, MaxPendingOutbox: 1_000_000,
		MaxFutureSkew: 24 * time.Hour, Owner: t.Name()}
}

func startAggregatorWith(t *testing.T, b *memory.Broker, store state.Store, stage string, spec window.Spec, maxBatch int) *aggMember {
	t.Helper()
	// The generator's event times are fixed in 2026, so "now" is pinned to
	// keep the future-skew check deterministic.
	return startAggregatorClock(t, b, store, stage, spec, maxBatch, func() time.Time { return t0.Add(time.Hour) })
}

func startAggregatorClock(t *testing.T, b *memory.Broker, store state.Store, stage string, spec window.Spec, maxBatch int, now func() time.Time) *aggMember {
	t.Helper()
	agg, err := aggregator.New(aggConfig(t, stage, spec), store, b.Producer(), now)
	if err != nil {
		t.Fatal(err)
	}
	if err := agg.Register(context.Background()); err != nil {
		t.Fatal(err)
	}
	m := &aggMember{agg: agg, done: make(chan error, 1)}
	cfg := consumer.Config{PollWait: 20 * time.Millisecond, CommitInterval: 10 * time.Millisecond, MaxBatch: maxBatch,
		DrainTimeout: 200 * time.Millisecond, Retry: retry.Policy{Initial: 2 * time.Millisecond, Max: 20 * time.Millisecond}}
	m.rt = consumer.New(cfg, agg, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		mc, err := b.NewConsumer(aggGroup, []string{topics.Normalized}, l, memory.ResetEarliest)
		if err != nil {
			return nil, err
		}
		c := &crashable{GroupConsumer: mc, mc: mc}
		m.cc.Store(c)
		return c, nil
	})
	ctx, cancel := context.WithCancel(context.Background())
	m.cancel = cancel
	go func() { m.done <- m.rt.Run(ctx) }()
	t.Cleanup(func() { m.stop(t, true) })
	return m
}

func (m *aggMember) crash(t *testing.T, b *memory.Broker) {
	t.Helper()
	c := m.cc.Load()
	c.crashed.Store(true)
	b.ExpireSession(c.mc)
	m.stop(t, false)
}

func (m *aggMember) stop(t *testing.T, clean bool) {
	t.Helper()
	if m.cancel == nil {
		return
	}
	m.cancel()
	m.cancel = nil
	select {
	case err := <-m.done:
		if clean && err != nil {
			t.Errorf("run: %v", err)
		}
	case <-time.After(20 * time.Second):
		t.Fatal("aggregator did not stop")
	}
}

func aggCommitted(b *memory.Broker) func() bool {
	return func() bool {
		for p := range int32(2) {
			end := int64(len(b.Records(topics.Normalized, p)))
			if end > 0 && b.Committed(aggGroup, broker.TopicPartition{Topic: topics.Normalized, Partition: p}) != end {
				return false
			}
		}
		return true
	}
}

// aggProgress lists committed/end offsets of the aggregator group per partition.
func aggProgress(b *memory.Broker) string {
	s := ""
	for p := range int32(2) {
		end := int64(len(b.Records(topics.Normalized, p)))
		if s != "" {
			s += ", "
		}
		s += fmt.Sprintf("p%d committed %d of %d", p, b.Committed(aggGroup, broker.TopicPartition{Topic: topics.Normalized, Partition: p}), end)
	}
	return s
}

// hookStore runs hooks around Apply for batches containing a target event.
type hookStore struct {
	state.Store
	target        string
	before, after func(ctx context.Context) error
}

func (h *hookStore) Apply(ctx context.Context, b state.Batch) (state.ApplyResult, error) {
	hit := false
	for _, c := range b.Contributions {
		hit = hit || c.EventID == h.target
	}
	if hit && h.before != nil {
		if err := h.before(ctx); err != nil {
			return state.ApplyResult{}, err
		}
	}
	res, err := h.Store.Apply(ctx, b)
	if hit && err == nil && h.after != nil {
		if err := h.after(ctx); err != nil {
			return state.ApplyResult{}, err
		}
	}
	return res, err
}

func checkAggregates(t *testing.T, b *memory.Broker, store state.Store, stage string, gs []genEvent, conflicts int) {
	t.Helper()
	o, _ := expectedFromLog(t, b, gs, statetest.Lenient(time.Minute))
	o.Check(t, store, stage, "tenant-a")
	o.Check(t, store, stage, "tenant-b")
	if n, _ := store.InboxCount(context.Background(), stage); n != int64(len(gs)) {
		t.Fatalf("inbox %d, want %d", n, len(gs))
	}
	got := 0
	for _, r := range b.AllRecords(topics.DLQ) {
		d, err := dlq.Decode(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		if d.ReasonCode != aggregator.ReasonIdentityConflict || d.Stage != aggregator.Stage {
			t.Fatalf("unexpected dead letter %s/%s", d.Stage, d.ReasonCode)
		}
		got++
	}
	// Conflicts are dead-lettered at least once (a replayed batch reports them again).
	if got < conflicts {
		t.Fatalf("%d conflict dead letters, want >= %d", got, conflicts)
	}
}

// AggregationScenarios runs the aggregation fault scenarios against a store.
// They run here with the in-memory store and, in the integration build,
// against PostgreSQL.
func aggregationScenarios(t *testing.T, open func(t *testing.T) state.Store) {
	const n = 600

	// Disordered input with late events, a crash after a state commit, a
	// takeover and a rebalance, with members using different batch sizes
	// (7, 1 and 100): results must equal the per-partition sequential oracle,
	// i.e. not depend on batch boundaries, crashes or ownership changes.
	t.Run("event_time_late_events_crash_rebalance", func(t *testing.T) {
		store := open(t)
		stage := aggStage(t)
		spec := window.Spec{Size: 30 * time.Second, Slide: 10 * time.Second, OutOfOrder: 2 * time.Second, Lateness: 3 * time.Second}
		b := newBroker(t, 2)
		gs := genDisordered("late", n)
		aggInput(t, b, gs)
		o, late := expectedFromLog(t, b, gs, spec)
		if len(late) == 0 || o.Drops <= o.Late*spec.Overlap() {
			t.Fatalf("input does not exercise the late policy: late %d drops %d", len(late), o.Drops)
		}
		frozen := make(chan struct{})
		var once sync.Once
		hs := &hookStore{Store: store, target: gs[n/2].id, after: func(ctx context.Context) error {
			once.Do(func() { close(frozen) })
			<-ctx.Done()
			return ctx.Err()
		}}
		stopRelays := startRelays(t, b, store, 2)
		m1 := startAggregatorWith(t, b, hs, stage, spec, 7)
		select {
		case <-frozen:
		case <-time.After(10 * time.Second):
			t.Fatal("crash point not reached")
		}
		m1.crash(t, b)
		m2 := startAggregatorWith(t, b, store, stage, spec, 1)
		waitFor(t, "m2 progressing", 5*time.Second, func() bool { return m2.agg.Stats.Applied.Load() > 0 })
		m3 := startAggregatorWith(t, b, store, stage, spec, 100) // rebalance
		// Stalled once in a full integration run (M16; not reproduced in 45
		// reruns); the detail says where progress stops if it happens again.
		waitForDetail(t, "all committed", 30*time.Second, aggCommitted(b), func() string {
			return fmt.Sprintf("%s; applied m2 %d, m3 %d", aggProgress(b), m2.agg.Stats.Applied.Load(), m3.agg.Stats.Applied.Load())
		})
		m2.stop(t, true)
		m3.stop(t, true)
		o.Check(t, store, stage, "tenant-a")
		o.Check(t, store, stage, "tenant-b")
		if n, _ := store.InboxCount(context.Background(), stage); n != int64(o.Applied) {
			t.Fatalf("inbox %d, want %d", n, o.Applied)
		}
		ms, err := store.Watermarks(context.Background(), stage)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range ms {
			if want := o.OpenWindows(m.Partition, m.TenantID); m.OpenWindows != want {
				t.Fatalf("stream %d/%s: %d open windows, want %d", m.Partition, m.TenantID, m.OpenWindows, want)
			}
		}
		// Every late event is dead-lettered at least once; nothing else is
		// dead-lettered as late.
		gotLate := map[string]bool{}
		for _, r := range b.AllRecords(topics.DLQ) {
			d, err := dlq.Decode(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			if d.ReasonCode == aggregator.ReasonLateEvent {
				gotLate[d.EventID] = true
			}
		}
		if len(gotLate) != len(late) {
			t.Fatalf("%d distinct late dead letters, oracle judged %d late", len(gotLate), len(late))
		}
		for id := range late {
			if !gotLate[id] {
				t.Fatalf("late event %s not dead-lettered", id)
			}
		}
		// The relays publish every window revision; the latest revision of
		// each window on the aggregate topic equals the store.
		waitFor(t, "outbox drained", 20*time.Second, func() bool {
			st, err := store.(state.Outbox).OutboxStats(context.Background())
			return err == nil && st.Pending == 0
		})
		stopRelays()
		checkAggregateTopic(t, b, store, stage, []string{"tenant-a", "tenant-b"})
		// The sink projects the topic (duplicates and all); the projection
		// reconciles exactly with the state store.
		proj := projectionFor(t, store)
		sk := runSink(t, b, proj)
		rep, err := analytics.Reconcile(context.Background(), store.(analytics.WindowSource), proj, stage)
		if err != nil || !rep.Consistent() || rep.Matching == 0 {
			t.Fatalf("reconcile: %+v %v", rep, err)
		}
		if sk.Stats.Invalid.Load()+sk.Stats.Divergent.Load() != 0 || sk.Stats.Records.Load() != int64(len(b.AllRecords(topics.Aggregate))) {
			t.Fatalf("sink stats: records %d invalid %d divergent %d", sk.Stats.Records.Load(), sk.Stats.Invalid.Load(), sk.Stats.Divergent.Load())
		}
	})

	t.Run("steady_with_duplicates_and_rebalance", func(t *testing.T) {
		store := open(t)
		stage := aggStage(t)
		b := newBroker(t, 2)
		gs := genEvents("steady", n)
		conflicts := aggInput(t, b, gs)
		m1 := startAggregator(t, b, store, stage)
		waitFor(t, "m1 started", 5*time.Second, func() bool { return m1.agg.Stats.Applied.Load() > 0 })
		m2 := startAggregator(t, b, store, stage) // rebalance mid-stream
		waitFor(t, "all committed", 20*time.Second, aggCommitted(b))
		m1.stop(t, true)
		m2.stop(t, true)
		checkAggregates(t, b, store, stage, gs, conflicts)
		if dups := m1.agg.Stats.Duplicates.Load() + m2.agg.Stats.Duplicates.Load(); dups < int64(n/10) {
			t.Fatalf("duplicates %d, want >= %d", dups, n/10)
		}
	})

	// Crash after the state transaction committed but before the offsets
	// were committed: the takeover replays the batch; the inbox makes the
	// replay a no-op.
	t.Run("crash_after_state_commit_before_offset_commit", func(t *testing.T) {
		store := open(t)
		stage := aggStage(t)
		b := newBroker(t, 2)
		gs := genEvents("crash", n)
		conflicts := aggInput(t, b, gs)
		frozen := make(chan struct{})
		var once sync.Once
		hs := &hookStore{Store: store, target: gs[n/2].id, after: func(ctx context.Context) error {
			once.Do(func() { close(frozen) })
			<-ctx.Done() // committed; the process dies before acknowledging
			return ctx.Err()
		}}
		m1 := startAggregator(t, b, hs, stage)
		select {
		case <-frozen:
		case <-time.After(10 * time.Second):
			t.Fatal("crash point not reached")
		}
		m1.crash(t, b)
		m2 := startAggregator(t, b, store, stage)
		waitFor(t, "takeover committed everything", 20*time.Second, aggCommitted(b))
		m2.stop(t, true)
		checkAggregates(t, b, store, stage, gs, conflicts)
		if m2.agg.Stats.Duplicates.Load() == 0 {
			t.Fatal("takeover saw no replayed contributions; the crash point was not exercised")
		}
	})

	// A member stalls inside a transaction (GC pause, network partition),
	// loses its partitions, and resumes after the new owner took over: the
	// stale transaction must be fenced and change nothing.
	t.Run("zombie_owner_is_fenced", func(t *testing.T) {
		store := open(t)
		stage := aggStage(t)
		b := newBroker(t, 2)
		gs := genEvents("zombie", n)
		conflicts := aggInput(t, b, gs)
		frozen, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		hs := &hookStore{Store: store, target: gs[n/2].id}
		hs.before = func(context.Context) error {
			first := false
			once.Do(func() { first = true; close(frozen) })
			if !first {
				return nil
			}
			<-release
			return errZombieResumed
		}
		// Capture the stalled batch (with the epoch of m1's session).
		var zombieBatch atomic.Pointer[state.Batch]
		m1 := startAggregator(t, b, &captureStore{Store: hs, target: gs[n/2].id, captured: &zombieBatch}, stage)
		select {
		case <-frozen:
		case <-time.After(10 * time.Second):
			t.Fatal("stall point not reached")
		}
		m1.crash(t, b)
		m2 := startAggregator(t, b, store, stage)
		waitFor(t, "takeover committed everything", 20*time.Second, aggCommitted(b))
		m2.stop(t, true)
		close(release)
		zb := zombieBatch.Load()
		if zb == nil {
			t.Fatal("zombie batch not captured")
		}
		// The stalled transaction resumes with its original epoch.
		if _, err := store.Apply(context.Background(), *zb); !errors.Is(err, state.ErrFenced) {
			t.Fatalf("zombie transaction: want ErrFenced, got %v", err)
		}
		checkAggregates(t, b, store, stage, gs, conflicts)
	})
}

var errZombieResumed = errors.New("zombie resumed")

// captureStore records the batch that contains the target before passing it on.
type captureStore struct {
	state.Store
	target   string
	captured *atomic.Pointer[state.Batch]
}

func (c *captureStore) Apply(ctx context.Context, b state.Batch) (state.ApplyResult, error) {
	for _, x := range b.Contributions {
		if x.EventID == c.target {
			cp := b
			c.captured.CompareAndSwap(nil, &cp)
		}
	}
	return c.Store.Apply(ctx, b)
}

func TestAggregationScenariosMemoryStore(t *testing.T) {
	aggregationScenarios(t, func(*testing.T) state.Store { return state.NewMemory() })
}

// startRelays runs n outbox relays against store until the returned stop
// function is called.
func startRelays(t *testing.T, b *memory.Broker, store state.Store, n int) func() {
	t.Helper()
	ob, ok := store.(state.Outbox)
	if !ok {
		t.Fatalf("%T does not implement state.Outbox", store)
	}
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	for i := range n {
		r, err := outbox.New(outbox.Config{Owner: fmt.Sprintf("relay-%d", i), Topic: topics.Aggregate, Batch: 50, Lease: 10 * time.Second,
			Interval: 5 * time.Millisecond, Retry: retry.Policy{Initial: time.Millisecond, Max: 10 * time.Millisecond}}, ob, b.Producer())
		if err != nil {
			t.Fatal(err)
		}
		wg.Add(1)
		go func() {
			defer wg.Done()
			_ = r.Run(ctx)
		}()
	}
	var once sync.Once
	stop := func() { once.Do(func() { cancel(); wg.Wait() }) }
	t.Cleanup(stop)
	return stop
}

// checkAggregateTopic reduces the aggregate topic to the highest revision
// per window and compares it with the store, byte for byte.
func checkAggregateTopic(t *testing.T, b *memory.Broker, store state.Store, stage string, tenants []string) {
	t.Helper()
	var recs []*broker.Record
	for _, r := range b.AllRecords(topics.Aggregate) {
		recs = append(recs, &r)
	}
	checkAggregateRecords(t, recs, store, stage, tenants)
}

// checkAggregateRecords reduces aggregate records to the highest revision per
// window (failing on divergent duplicates or wrong keys) and compares the
// result with the store, byte for byte. It returns the view.
func checkAggregateRecords(t *testing.T, recs []*broker.Record, store state.Store, stage string, tenants []string) *aggregate.View {
	t.Helper()
	v := aggregate.NewView()
	for _, r := range recs {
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
	}
	n := 0
	for _, tenant := range tenants {
		ws, err := store.Windows(context.Background(), stage, tenant, 0)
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
				t.Fatalf("aggregate topic differs from the store:\n%s\n%s", gb, wb)
			}
		}
	}
	if n == 0 || v.Len() != n {
		t.Fatalf("aggregate topic has %d windows, store %d", v.Len(), n)
	}
	return v
}

// projectionFor returns a projection next to store: the PostgreSQL
// projection (schema sf_analytics) in the store's database, or an
// in-memory one.
func projectionFor(t *testing.T, store state.Store) analytics.Projection {
	t.Helper()
	ps, ok := store.(*postgres.Store)
	if !ok {
		return analytics.NewMemory()
	}
	if _, err := pgproj.Migrate(context.Background(), ps.Pool()); err != nil {
		t.Fatal(err)
	}
	return pgproj.New(ps.Pool(), 5*time.Second)
}

// runSink consumes the aggregate topic into proj until every partition is
// committed.
func runSink(t *testing.T, b *memory.Broker, proj analytics.Projection) *sink.Sink {
	t.Helper()
	const group = "sf-sink-e2e"
	sk := sink.New(proj, b.Producer(), nil)
	rt := consumer.New(consumer.Config{PollWait: 20 * time.Millisecond, CommitInterval: 10 * time.Millisecond, MaxBatch: 50, Lanes: 2,
		DrainTimeout: time.Second, Retry: retry.Policy{Initial: 2 * time.Millisecond, Max: 20 * time.Millisecond}}, sk,
		func(l broker.GroupListener) (broker.GroupConsumer, error) {
			return b.NewConsumer(group, []string{topics.Aggregate}, l, memory.ResetEarliest)
		})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	parts, err := b.Partitions(topics.Aggregate)
	if err != nil {
		t.Fatal(err)
	}
	waitFor(t, "sink committed", 30*time.Second, func() bool {
		for p := range parts {
			end := int64(len(b.Records(topics.Aggregate, p)))
			if end > 0 && b.Committed(group, broker.TopicPartition{Topic: topics.Aggregate, Partition: p}) != end {
				return false
			}
		}
		return true
	})
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	return sk
}
