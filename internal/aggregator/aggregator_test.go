package aggregator

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/window"
)

var (
	tp   = broker.TopicPartition{Topic: topics.Normalized, Partition: 0}
	base = time.Date(2026, 3, 1, 10, 0, 0, 0, time.UTC)
)

func normalized(t testing.TB, tenant, id, entity string, at time.Time, vals ...float64) []byte {
	t.Helper()
	n := pipeline.Normalized{NormalizedID: "n-" + id, TenantID: tenant, EventID: id, SourceID: "src", EventType: "device.temperature",
		SchemaVersion: 1, EventTime: at, ReceivedAt: at, Entity: entity, AggregationKey: "device.temperature|" + entity,
		Payload: []byte(`{}`), SemanticHash: statetest.Hash(fmt.Sprint(id, entity, vals)), TransformVersion: "v1"}
	for i, v := range vals {
		n.Metrics = append(n.Metrics, pipeline.Metric{Name: fmt.Sprintf("m%d", i), Value: v})
	}
	b, err := n.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return b
}

type env struct {
	agg   *Aggregator
	store state.Store
	b     *memory.Broker
	ctx   context.Context
}

// testConfig: 1-minute tumbling windows, 10s disorder, 30s allowed lateness.
func testConfig() Config {
	return Config{StateStage: "agg.v1", Topic: topics.Normalized, Window: window.Tumbling(time.Minute, 10*time.Second, 30*time.Second),
		MaxOpenWindows: 100, MaxPendingOutbox: 1_000, MaxFutureSkew: 5 * time.Minute, Owner: "test"}
}

func setup(t testing.TB, store state.Store, prod func(broker.Producer) broker.Producer) *env {
	t.Helper()
	return setupCfg(t, testConfig(), store, prod)
}

func setupCfg(t testing.TB, cfg Config, store state.Store, prod func(broker.Producer) broker.Producer) *env {
	t.Helper()
	b := memory.New(memory.Config{})
	for _, name := range []string{topics.Normalized, topics.DLQ, topics.Quarantine} {
		if err := b.CreateTopic(name, 1); err != nil {
			t.Fatal(err)
		}
	}
	p := b.Producer()
	if prod != nil {
		p = prod(p)
	}
	a, err := New(cfg, store, p, func() time.Time { return base })
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Register(context.Background()); err != nil {
		t.Fatal(err)
	}
	ep, err := a.StartSession(context.Background(), tp)
	if err != nil {
		t.Fatal(err)
	}
	return &env{agg: a, store: store, b: b, ctx: consumer.WithSessionValue(context.Background(), ep)}
}

func recs(vals ...[]byte) []*broker.Record {
	out := make([]*broker.Record, len(vals))
	for i, v := range vals {
		out[i] = &broker.Record{Topic: tp.Topic, Partition: tp.Partition, Offset: int64(i), Value: v}
	}
	return out
}

// dlq returns dead letters and quarantined records in source-offset order.
// Records without a trustworthy tenant (undecodable) are quarantined; the
// rest are dead letters.
func (e *env) dlq(t *testing.T) []*dlq.Record {
	t.Helper()
	var out []*dlq.Record
	for _, topic := range []string{topics.DLQ, topics.Quarantine} {
		for _, r := range e.b.Records(topic, 0) {
			d, err := dlq.Decode(r.Value)
			if err != nil {
				t.Fatal(err)
			}
			if (topic == topics.Quarantine) != (d.TenantID == "") || (topic == topics.Quarantine) != (d.Kind == dlq.KindQuarantine) {
				t.Fatalf("record on %s: kind %s tenant %q", topic, d.Kind, d.TenantID)
			}
			out = append(out, d)
		}
	}
	sort.SliceStable(out, func(i, j int) bool { return out[i].SourceOffset < out[j].SourceOffset })
	return out
}

func (e *env) window(t *testing.T, tenant string) []state.Window {
	t.Helper()
	ws, err := e.store.Windows(context.Background(), "agg.v1", tenant, 0)
	if err != nil {
		t.Fatal(err)
	}
	return ws
}

func TestAggregatesAndDeadLettersInvalidRecords(t *testing.T) {
	e := setup(t, state.NewMemory(), nil)
	batch := recs(
		normalized(t, "t1", "e1", "dev-1", base.Add(5*time.Second), 21.5),
		[]byte(`{not json`),
		normalized(t, "t1", "e2", "dev-1", base.Add(50*time.Second), 22.25),
		normalized(t, "t1", "e3", "dev-1", base.Add(70*time.Second), 1e13), // out of range
		normalized(t, "t1", "e1", "dev-1", base.Add(5*time.Second), 21.5),  // duplicate in batch
	)
	n, err := e.agg.Handle(e.ctx, tp, batch)
	if err != nil || n != len(batch) {
		t.Fatalf("handle: %d %v", n, err)
	}
	ws := e.window(t, "t1")
	if len(ws) != 1 || ws[0].Count != 2 || state.FormatMicro(ws[0].Sum) != "43.750000" {
		t.Fatalf("windows %+v", ws)
	}
	ls := e.dlq(t)
	if len(ls) != 2 || ls[0].ReasonCode != ReasonInvalidNormalized || ls[1].ReasonCode != ReasonInvalidContribution || ls[1].EventID != "e3" || ls[0].Stage != Stage {
		t.Fatalf("dead letters %+v", ls)
	}
	p, _ := e.store.Progress(context.Background(), "agg.v1", tp)
	if p.NextOffset != 5 {
		t.Fatalf("progress %+v", p)
	}
	// Replay of the whole batch (crash before the offset commit): no state change.
	if n, err = e.agg.Handle(e.ctx, tp, batch); err != nil || n != len(batch) {
		t.Fatal(err)
	}
	if ws2 := e.window(t, "t1"); ws2[0].Count != 2 || ws2[0].Revision != ws[0].Revision {
		t.Fatalf("replay changed state: %+v", ws2)
	}
}

func TestIdentityConflictIsDeadLetteredNotApplied(t *testing.T) {
	e := setup(t, state.NewMemory(), nil)
	if _, err := e.agg.Handle(e.ctx, tp, recs(normalized(t, "t1", "e1", "dev-1", base, 1))); err != nil {
		t.Fatal(err)
	}
	r := recs(normalized(t, "t1", "e1", "dev-1", base, 999))
	r[0].Offset = 1
	if n, err := e.agg.Handle(e.ctx, tp, r); err != nil || n != 1 {
		t.Fatalf("%d %v", n, err)
	}
	ws := e.window(t, "t1")
	if ws[0].Count != 1 || state.FormatMicro(ws[0].Sum) != "1.000000" {
		t.Fatalf("conflict applied: %+v", ws)
	}
	ls := e.dlq(t)
	if len(ls) != 1 || ls[0].ReasonCode != ReasonIdentityConflict || ls[0].SourceOffset != 1 || !strings.Contains(ls[0].ErrorDetail, "semantic hash") {
		t.Fatalf("dead letters %+v", ls)
	}
	if e.agg.Stats.Conflicts.Load() != 1 {
		t.Fatalf("conflicts %d", e.agg.Stats.Conflicts.Load())
	}
}

func TestNoSessionFailsClosed(t *testing.T) {
	e := setup(t, state.NewMemory(), nil)
	if n, err := e.agg.Handle(context.Background(), tp, recs(normalized(t, "t1", "e1", "d", base, 1))); err == nil || n != 0 {
		t.Fatalf("%d %v", n, err)
	}
}

func TestSupersededOwnerIsFenced(t *testing.T) {
	store := state.NewMemory()
	e := setup(t, store, nil)
	if _, err := store.Acquire(context.Background(), "agg.v1", tp, "other"); err != nil {
		t.Fatal(err)
	}
	n, err := e.agg.Handle(e.ctx, tp, recs(normalized(t, "t1", "e1", "d", base, 1)))
	if n != 0 || !errors.Is(err, consumer.ErrFenced) {
		t.Fatalf("%d %v", n, err)
	}
	if len(e.window(t, "t1")) != 0 || e.agg.Stats.Fenced.Load() != 1 {
		t.Fatal("fenced owner changed state")
	}
}

// failingStore makes Apply fail as configured.
type failingStore struct {
	state.Store
	fail func(b state.Batch) error
}

func (f *failingStore) Apply(ctx context.Context, b state.Batch) (state.ApplyResult, error) {
	if f.fail != nil {
		if err := f.fail(b); err != nil {
			return state.ApplyResult{}, err
		}
	}
	return f.Store.Apply(ctx, b)
}

func TestStoreUnavailableFailsClosed(t *testing.T) {
	fs := &failingStore{Store: state.NewMemory(), fail: func(state.Batch) error { return errors.New("connection refused") }}
	e := setup(t, fs, nil)
	batch := recs(normalized(t, "t1", "e1", "d", base, 1), []byte(`garbage`))
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 0 || err == nil {
		t.Fatalf("%d %v", n, err)
	}
	if len(e.dlq(t)) != 0 {
		t.Fatal("dead letters published although the batch was not handled")
	}
	fs.fail = nil
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 2 || err != nil {
		t.Fatalf("retry: %d %v", n, err)
	}
	if ws := e.window(t, "t1"); len(ws) != 1 || ws[0].Count != 1 {
		t.Fatalf("windows %+v", ws)
	}
}

func TestAmbiguousCommitThenRetry(t *testing.T) {
	m := state.NewMemory()
	e := setup(t, m, nil)
	failed := false
	m.FailAfterCommit = func(state.Batch) error {
		if !failed {
			failed = true
			return errors.New("connection reset during COMMIT")
		}
		return nil
	}
	batch := recs(normalized(t, "t1", "e1", "d", base, 2), normalized(t, "t1", "e2", "d", base, 3))
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 0 || err == nil {
		t.Fatalf("%d %v", n, err)
	}
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 2 || err != nil {
		t.Fatalf("retry: %d %v", n, err)
	}
	if ws := e.window(t, "t1"); ws[0].Count != 2 || state.FormatMicro(ws[0].Sum) != "5.000000" {
		t.Fatalf("windows %+v", ws)
	}
}

// failingProducer fails every produce while down is true.
type failingProducer struct {
	broker.Producer
	down bool
}

func (f *failingProducer) Produce(ctx context.Context, rs ...*broker.Record) []broker.ProduceResult {
	if f.down {
		out := make([]broker.ProduceResult, len(rs))
		for i := range out {
			out[i].Err = broker.ErrUnavailable
		}
		return out
	}
	return f.Producer.Produce(ctx, rs...)
}

func TestDLQUnavailableFailsClosedAndRetryIsIdempotent(t *testing.T) {
	var fp *failingProducer
	e := setup(t, state.NewMemory(), func(p broker.Producer) broker.Producer { fp = &failingProducer{Producer: p, down: true}; return fp })
	batch := recs(normalized(t, "t1", "e1", "d", base, 1), []byte(`garbage`),
		normalized(t, "t1", "e2", "d", base.Add(2*time.Minute), 1),  // finalizes [0,1m)
		normalized(t, "t1", "e3", "d", base.Add(10*time.Second), 1)) // late
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 0 || err == nil {
		t.Fatalf("%d %v", n, err)
	}
	// The state commit happened; the late event was not recorded, so the
	// retry judges it late again and republishes its dead letter.
	fp.down = false
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 4 || err != nil {
		t.Fatalf("retry: %d %v", n, err)
	}
	if ws := e.window(t, "t1"); ws[0].Count != 1 || ws[0].Status != window.Final {
		t.Fatalf("applied twice: %+v", ws)
	}
	ls := e.dlq(t)
	if len(ls) != 2 || ls[0].ReasonCode != ReasonInvalidNormalized || ls[1].ReasonCode != ReasonLateEvent || ls[1].EventID != "e3" {
		t.Fatalf("dead letters %+v", ls)
	}
}

// The store rejects one record (e.g. a constraint the Go validation does not
// know): only that record is dead-lettered, the rest is applied, progress
// covers the whole batch.
func TestStateRejectedRecordIsIsolated(t *testing.T) {
	fs := &failingStore{Store: state.NewMemory()}
	fs.fail = func(b state.Batch) error {
		for _, c := range b.Contributions {
			if c.Entity == "poison" {
				return fmt.Errorf("%w: numeric field overflow (22003)", state.ErrData)
			}
		}
		return nil
	}
	e := setup(t, fs, nil)
	batch := recs(normalized(t, "t1", "e1", "ok", base, 1), normalized(t, "t1", "e2", "poison", base, 2), normalized(t, "t1", "e3", "ok", base, 3))
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 3 || err != nil {
		t.Fatalf("%d %v", n, err)
	}
	ws := e.window(t, "t1")
	if len(ws) != 1 || ws[0].Count != 2 || state.FormatMicro(ws[0].Sum) != "4.000000" {
		t.Fatalf("windows %+v", ws)
	}
	ls := e.dlq(t)
	if len(ls) != 1 || ls[0].ReasonCode != ReasonStateRejected || ls[0].EventID != "e2" {
		t.Fatalf("dead letters %+v", ls)
	}
	if p, _ := fs.Progress(context.Background(), "agg.v1", tp); p.NextOffset != 3 {
		t.Fatalf("progress %+v", p)
	}
}

func TestConfigValidate(t *testing.T) {
	if err := testConfig().Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(*Config){
		"stage":    func(c *Config) { c.StateStage = "" },
		"topic":    func(c *Config) { c.Topic = "" },
		"window":   func(c *Config) { c.Window.Size = 1500 * time.Millisecond },
		"slide":    func(c *Config) { c.Window.Slide = 7 * time.Second },
		"open":     func(c *Config) { c.MaxOpenWindows = 0 },
		"skew":     func(c *Config) { c.MaxFutureSkew = 0 },
		"skew-max": func(c *Config) { c.MaxFutureSkew = 25 * time.Hour },
		"owner":    func(c *Config) { c.Owner = "" },
	} {
		c := testConfig()
		mut(&c)
		if c.Validate() == nil {
			t.Fatalf("%s: %+v accepted", name, c)
		}
	}
}

// sizeLimitProducer refuses records larger than limit permanently.
type sizeLimitProducer struct {
	broker.Producer
	limit int
}

func (s *sizeLimitProducer) Produce(ctx context.Context, rs ...*broker.Record) []broker.ProduceResult {
	out := make([]broker.ProduceResult, len(rs))
	var ok []*broker.Record
	var idx []int
	for i, r := range rs {
		if len(r.Value) > s.limit {
			out[i].Err = broker.ErrRecordTooLarge
			continue
		}
		ok, idx = append(ok, r), append(idx, i)
	}
	for j, res := range s.Producer.Produce(ctx, ok...) {
		out[idx[j]] = res
	}
	return out
}

// A dead letter the broker refuses as too large is published without the
// original instead of blocking the partition.
func TestOversizedDeadLetterFallsBackWithoutOriginal(t *testing.T) {
	e := setup(t, state.NewMemory(), func(p broker.Producer) broker.Producer { return &sizeLimitProducer{Producer: p, limit: 700} })
	big := []byte(`{"not":"a normalized event","pad":"` + strings.Repeat("x", 800) + `"}`)
	if n, err := e.agg.Handle(e.ctx, tp, recs(big)); n != 1 || err != nil {
		t.Fatalf("%d %v", n, err)
	}
	ls := e.dlq(t)
	if len(ls) != 1 || !ls[0].OriginalTruncated || ls[0].Original != nil || ls[0].ReasonCode != ReasonInvalidNormalized {
		t.Fatalf("dead letters %+v", ls)
	}
}

func TestLateEventsAreDeadLetteredNotApplied(t *testing.T) {
	e := setup(t, state.NewMemory(), nil)
	batch := recs(
		normalized(t, "t1", "e1", "d", base.Add(5*time.Second), 1),
		normalized(t, "t1", "e2", "d", base.Add(65*time.Second), 2),  // wm 55s
		normalized(t, "t1", "e3", "d", base.Add(50*time.Second), 4),  // out of order, on time
		normalized(t, "t1", "e4", "d", base.Add(100*time.Second), 8), // wm 90s: [0,1m) final (end 60s + lateness 30s)
		normalized(t, "t1", "e5", "d", base.Add(59*time.Second), 16), // late
	)
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 5 || err != nil {
		t.Fatalf("%d %v", n, err)
	}
	ws := e.window(t, "t1")
	if len(ws) != 2 || ws[0].Count != 2 || state.FormatMicro(ws[0].Sum) != "5.000000" || ws[0].Status != window.Final || ws[1].Status != window.Open {
		t.Fatalf("windows %+v", ws)
	}
	ls := e.dlq(t)
	if len(ls) != 1 || ls[0].ReasonCode != ReasonLateEvent || ls[0].EventID != "e5" || ls[0].SourceOffset != 4 ||
		!strings.Contains(ls[0].ErrorDetail, "watermark 2026-03-01T10:01:30Z") || ls[0].Original == nil {
		t.Fatalf("dead letters %+v", ls)
	}
	if e.agg.Stats.Late.Load() != 1 || e.agg.Stats.Finalized.Load() != 1 || e.agg.Stats.LateWindowDrops.Load() != 1 {
		t.Fatalf("stats late %d finalized %d drops %d", e.agg.Stats.Late.Load(), e.agg.Stats.Finalized.Load(), e.agg.Stats.LateWindowDrops.Load())
	}
	// Replay (crash before the offset commit): state unchanged, the late
	// event is dead-lettered again (at-least-once, same identity and offset).
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 5 || err != nil {
		t.Fatalf("replay %d %v", n, err)
	}
	if ws2 := e.window(t, "t1"); ws2[0].Revision != ws[0].Revision || ws2[1].Revision != ws[1].Revision {
		t.Fatalf("replay changed state %+v", ws2)
	}
	if ls = e.dlq(t); len(ls) != 2 || ls[1].EventID != "e5" {
		t.Fatalf("dead letters after replay %+v", ls)
	}
}

func TestFutureEventTimeIsDeadLettered(t *testing.T) {
	e := setup(t, state.NewMemory(), nil)
	batch := recs(
		normalized(t, "t1", "e1", "d", base.Add(time.Hour), 1), // now is base, skew 5m
		normalized(t, "t1", "e2", "d", base.Add(5*time.Second), 2),
	)
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 2 || err != nil {
		t.Fatalf("%d %v", n, err)
	}
	// The rejected event did not advance the watermark: e2 is on time.
	if ws := e.window(t, "t1"); len(ws) != 1 || ws[0].Count != 1 || ws[0].Status != window.Open {
		t.Fatalf("windows %+v", ws)
	}
	ls := e.dlq(t)
	if len(ls) != 1 || ls[0].ReasonCode != ReasonFutureEventTime || ls[0].EventID != "e1" || e.agg.Stats.FutureEvents.Load() != 1 {
		t.Fatalf("dead letters %+v", ls)
	}
}

func TestOpenWindowLimitStallsThePartition(t *testing.T) {
	cfg := testConfig()
	cfg.MaxOpenWindows = 2
	e := setupCfg(t, cfg, state.NewMemory(), nil)
	// Three open window rows (one per device) for one tenant.
	batch := recs(normalized(t, "t1", "e1", "d1", base, 1), normalized(t, "t1", "e2", "d2", base, 1), normalized(t, "t1", "e3", "d3", base, 1))
	n, err := e.agg.Handle(e.ctx, tp, batch)
	if n != 0 || !errors.Is(err, state.ErrStateLimit) || e.agg.Stats.LimitErrors.Load() != 1 {
		t.Fatalf("%d %v", n, err)
	}
	if len(e.window(t, "t1")) != 0 || len(e.dlq(t)) != 0 {
		t.Fatal("a rejected batch changed state")
	}
}

func TestChangedWindowDefinitionIsRefused(t *testing.T) {
	store := state.NewMemory()
	setup(t, store, nil)
	cfg := testConfig()
	cfg.Window.Lateness = time.Minute
	a, err := New(cfg, store, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := a.Register(context.Background()); !errors.Is(err, state.ErrStageMismatch) {
		t.Fatalf("want ErrStageMismatch, got %v", err)
	}
}

func TestOutboxBacklogStallsThePartition(t *testing.T) {
	cfg := testConfig()
	cfg.MaxPendingOutbox = 2
	e := setupCfg(t, cfg, state.NewMemory(), nil)
	batch := recs(normalized(t, "t1", "e1", "d1", base, 1), normalized(t, "t1", "e2", "d2", base, 1))
	// 2 devices x 1 metric = 2 windows: fits; a third would not.
	if n, err := e.agg.Handle(e.ctx, tp, batch); n != 2 || err != nil || e.agg.Stats.Emitted.Load() != 2 {
		t.Fatalf("%d %v emitted %d", n, err, e.agg.Stats.Emitted.Load())
	}
	more := recs(normalized(t, "t1", "e3", "d3", base, 1))
	more[0].Offset = 2
	n, err := e.agg.Handle(e.ctx, tp, more)
	if n != 0 || !errors.Is(err, state.ErrOutboxFull) || e.agg.Stats.OutboxFull.Load() != 1 {
		t.Fatalf("%d %v", n, err)
	}
}

// Ingest-to-commit latency is reported for every contribution with a durable
// result (applied, or already applied), never for conflicts or late events.
func TestCommitLatencyOnlyForDurableResults(t *testing.T) {
	cfg := testConfig()
	var got []time.Duration
	cfg.CommitLatency = func(d time.Duration) { got = append(got, d) }
	e := setupCfg(t, cfg, state.NewMemory(), nil)
	first := recs(normalized(t, "t1", "e1", "dev-1", base.Add(-3*time.Second), 1), normalized(t, "t1", "e1", "dev-1", base.Add(-3*time.Second), 1))
	if _, err := e.agg.Handle(e.ctx, tp, first); err != nil {
		t.Fatal(err)
	}
	second := recs(
		normalized(t, "t1", "e1", "dev-1", base.Add(-3*time.Second), 999), // identity conflict
		normalized(t, "t1", "e2", "dev-1", base.Add(-time.Second), 2),
		normalized(t, "t1", "e3", "dev-1", base.Add(-10*time.Minute), 3), // every window final: late
		[]byte(`{not json`),
	)
	for i := range second {
		second[i].Offset = int64(2 + i)
	}
	if _, err := e.agg.Handle(e.ctx, tp, second); err != nil {
		t.Fatal(err)
	}
	if e.agg.Stats.Conflicts.Load() != 1 || e.agg.Stats.Late.Load() != 1 {
		t.Fatalf("fixture: conflicts %d late %d", e.agg.Stats.Conflicts.Load(), e.agg.Stats.Late.Load())
	}
	want := []time.Duration{3 * time.Second, 3 * time.Second, time.Second}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("latencies %v, want %v", got, want)
	}
}
