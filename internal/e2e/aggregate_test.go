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

	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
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

// expected computes the windows from the generator's integers (independent of
// the pipeline, the aggregator's conversion and the store).
func expected(gs []genEvent, size time.Duration) *statetest.Oracle {
	o := statetest.NewOracle(size)
	for _, g := range gs {
		unhealthy := int64(0)
		if g.unhealthy {
			unhealthy = 1_000_000
		}
		o.Add(state.Contribution{TenantID: g.tenant, EventID: g.id, SemanticHash: "x", AggregationKey: "infra.health|" + g.host, EventTime: g.at,
			Metrics: []state.Metric{{Name: "cpu_pct", Micro: g.cpu * 1_000_000}, {Name: "mem_pct", Micro: g.memHalf*1_000_000 + 500_000}, {Name: "unhealthy", Micro: unhealthy}}})
	}
	return o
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
	agg, err := aggregator.New(aggregator.Config{StateStage: stage, WindowSize: time.Minute, Owner: t.Name()}, store, b.Producer(), nil)
	if err != nil {
		t.Fatal(err)
	}
	m := &aggMember{agg: agg, done: make(chan error, 1)}
	cfg := consumer.Config{PollWait: 20 * time.Millisecond, CommitInterval: 10 * time.Millisecond, MaxBatch: 40,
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
	o := expected(gs, time.Minute)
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
