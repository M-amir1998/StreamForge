//go:build integration

package e2e

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/kafka"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/outbox"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/sink"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// The in-process scenarios again, with PostgreSQL as the state store.
func TestAggregationScenariosPostgres(t *testing.T) {
	aggregationScenarios(t, func(t *testing.T) state.Store { return pgtest.Open(t, pgtest.FreshDB(t, "e2e")) })
}

// commitGate drops every commit once closed (the process "died" there).
type commitGate struct {
	broker.GroupConsumer
	closed atomic.Bool
}

func (g *commitGate) Commit(ctx context.Context, o map[broker.TopicPartition]int64) error {
	if g.closed.Load() {
		return errCrashed
	}
	return g.GroupConsumer.Commit(ctx, o)
}

// Real Kafka and real PostgreSQL: the first member commits a state
// transaction and then stops committing offsets (crash point); it leaves the
// group, the second member replays from the last committed offsets, and the
// final windows must equal the oracle exactly.
func TestKafkaPostgresCrashReplay(t *testing.T) {
	brokers := os.Getenv("SF_KAFKA_BROKERS")
	if brokers == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	store := pgtest.Open(t, pgtest.FreshDB(t, "kafka_e2e"))
	kcfg := kafka.Config{Brokers: strings.Split(brokers, ","), ClientID: "sf-it-agg", ProduceTimeout: 15 * time.Second,
		MaxBufferedRecords: 5000, SessionTimeout: 10 * time.Second, RebalanceTimeout: 20 * time.Second, FetchMaxWait: 100 * time.Millisecond}
	adm, err := kafka.NewAdmin(kcfg)
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	prod, err := kafka.NewProducer(kcfg)
	if err != nil {
		t.Fatal(err)
	}
	defer prod.Close()
	topic := fmt.Sprintf("it.agg.%d", time.Now().UnixNano())
	group := "g-" + topic
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	in := topics.Spec{Name: topic, Partitions: 2, ReplicationFactor: 1, RetentionMS: 3600_000, RetentionBytes: 8 << 20,
		SegmentBytes: 1 << 20, CleanupPolicy: "delete", MaxMessageBytes: 1 << 20, MinInSyncReplicas: 1}
	var dlqSpec topics.Spec
	for _, s := range topics.Local(4) {
		if s.Name == topics.DLQ {
			dlqSpec = s
		}
	}
	if err := adm.EnsureTopics(ctx, []topics.Spec{in, dlqSpec}); err != nil && !errors.Is(err, kafka.ErrPartitionMismatch) {
		t.Fatal(err)
	}

	const n = 1500
	gs := genEvents("kpg", n)
	p := newPipeline(t)
	var recs []*broker.Record
	for _, g := range gs {
		r := normalize(t, p, g.envelope(-1))
		r.Topic = topic
		recs = append(recs, r)
	}
	for i := 0; i < n; i += 10 { // at-least-once duplicates from upstream
		r := normalize(t, p, gs[i].envelope(-1))
		r.Topic = topic
		recs = append(recs, r)
	}
	for _, r := range prod.Produce(ctx, recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	stage := aggStage(t)
	start := func(st state.Store, gate *commitGate) (*consumer.Runtime, *aggregator.Aggregator, context.CancelFunc, chan error) {
		acfg := aggConfig(t, stage, statetest.Lenient(time.Minute))
		acfg.Topic = topic // the stage is registered for this test's input topic
		agg, err := aggregator.New(acfg, st, prod, func() time.Time { return t0.Add(time.Hour) })
		if err != nil {
			t.Fatal(err)
		}
		if err := agg.Register(context.Background()); err != nil {
			t.Fatal(err)
		}
		rt := consumer.New(consumer.Config{MaxBatch: 100, CommitInterval: 50 * time.Millisecond, DrainTimeout: time.Second,
			Retry: retry.Policy{Initial: 5 * time.Millisecond, Max: 100 * time.Millisecond}}, agg,
			func(l broker.GroupListener) (broker.GroupConsumer, error) {
				c, err := kafka.NewConsumer(kcfg, group, []string{topic}, l)
				if err != nil {
					return nil, err
				}
				gate.GroupConsumer = c
				return gate, nil
			})
		rctx, rcancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- rt.Run(rctx) }()
		return rt, agg, rcancel, done
	}

	frozen := make(chan struct{})
	var once sync.Once
	gate1 := &commitGate{}
	hs := &hookStore{Store: store, target: gs[n/2].id, after: func(ctx context.Context) error {
		once.Do(func() { gate1.closed.Store(true); close(frozen) })
		<-ctx.Done()
		return ctx.Err()
	}}
	_, agg1, stop1, done1 := start(hs, gate1)
	select {
	case <-frozen:
	case <-time.After(60 * time.Second):
		t.Fatal("crash point not reached")
	}
	stop1()
	<-done1
	rt2, agg2, stop2, done2 := start(store, &commitGate{})
	deadline := time.Now().Add(90 * time.Second)
	for {
		lag, err := adm.Lag(context.Background(), group, topic)
		if err == nil {
			ok := true
			for _, pl := range lag {
				ok = ok && (pl.End == 0 || pl.Committed == pl.End)
			}
			if ok && len(lag) == 2 {
				break
			}
		}
		if time.Now().After(deadline) {
			t.Fatalf("takeover did not commit everything: %+v %v", lag, err)
		}
		time.Sleep(100 * time.Millisecond) // polling broker-side committed offsets
	}
	stop2()
	if err := <-done2; err != nil {
		t.Fatalf("second member: %v", err)
	}
	expected(gs, time.Minute).Check(t, store, stage, "tenant-a")
	expected(gs, time.Minute).Check(t, store, stage, "tenant-b")
	if c, _ := store.InboxCount(context.Background(), stage); c != n {
		t.Fatalf("inbox %d, want %d", c, n)
	}
	if agg2.Stats.Duplicates.Load() == 0 {
		t.Fatal("the takeover replayed nothing; crash point not exercised")
	}
	t.Logf("kafka+postgres crash replay: %d records (%d unique), member 1 applied %d before the crash, member 2 applied %d and skipped %d replayed duplicates, %d commits; windows equal the oracle",
		len(recs), n, agg1.Stats.Applied.Load(), agg2.Stats.Applied.Load(), agg2.Stats.Duplicates.Load(), rt2.Stats.Commits.Load())
	relayToKafka(t, kcfg, adm, prod, store, stage)
}

// failMark fails MarkPublished while armed: the relay dies after the broker
// acknowledged a batch and before it recorded that.
type failMark struct {
	state.Outbox
	armed atomic.Bool
}

func (f *failMark) MarkPublished(ctx context.Context, ids []int64) error {
	if f.armed.Load() {
		return errors.New("relay died before marking")
	}
	return f.Outbox.MarkPublished(ctx, ids)
}

// relayToKafka publishes the stage's outbox to a real Kafka topic: one relay
// publishes a batch and dies before marking it, two relays take over after
// its lease expires. The topic, reduced to the highest revision per window,
// equals the PostgreSQL windows byte for byte; the only duplicates are the
// dead relay's batch, and they are identical to the first copies.
func relayToKafka(t *testing.T, kcfg kafka.Config, adm *kafka.Admin, prod *kafka.Producer, store state.Store, stage string) {
	t.Helper()
	ob := store.(state.Outbox)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	out := fmt.Sprintf("it.aggout.%d", time.Now().UnixNano())
	var spec topics.Spec
	for _, s := range topics.Local(3) {
		if s.Name == topics.Aggregate {
			spec = s
		}
	}
	spec.Name = out
	if err := adm.EnsureTopics(ctx, []topics.Spec{spec}); err != nil {
		t.Fatal(err)
	}
	const batch = 50
	rcfg := func(owner string, lease time.Duration) outbox.Config {
		return outbox.Config{Owner: owner, Topic: out, Batch: batch, Lease: lease, Interval: 20 * time.Millisecond,
			Retry: retry.Policy{Initial: 10 * time.Millisecond, Max: 200 * time.Millisecond}}
	}
	fm := &failMark{Outbox: ob}
	fm.armed.Store(true)
	dying, err := outbox.New(rcfg("it-dying", 2*time.Second), fm, prod)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := dying.Once(ctx); err == nil {
		t.Fatal("the dying relay's mark failure was not reported")
	}
	before, _ := ob.OutboxStats(ctx)
	var relays []*outbox.Relay
	rctx, rcancel := context.WithCancel(ctx)
	var wg sync.WaitGroup
	for _, owner := range []string{"it-a", "it-b"} {
		r, err := outbox.New(rcfg(owner, 30*time.Second), ob, prod)
		if err != nil {
			t.Fatal(err)
		}
		relays = append(relays, r)
		wg.Add(1)
		go func() { defer wg.Done(); _ = r.Run(rctx) }()
	}
	waitFor(t, "outbox drained", 90*time.Second, func() bool {
		st, err := ob.OutboxStats(ctx)
		return err == nil && st.Pending == 0
	})
	rcancel()
	wg.Wait()
	published := int64(0)
	for _, r := range relays {
		published += r.Stats.Published.Load()
		if e := r.Stats.ProduceErrors.Load() + r.Stats.MarkErrors.Load() + r.Stats.Parked.Load(); e != 0 {
			t.Fatalf("relay errors: %d", e)
		}
	}
	want := int(published) + batch // the dead relay's batch appears twice
	c, err := kafka.NewConsumer(kcfg, "g-"+out, []string{out}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	var got []*broker.Record
	deadline := time.Now().Add(60 * time.Second)
	for len(got) < want && time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(ctx, time.Second)
		f, err := c.Poll(pctx, 1000)
		pcancel()
		if err != nil && !errors.Is(err, context.DeadlineExceeded) {
			t.Fatal(err)
		}
		got = append(got, f.Records...)
	}
	if len(got) != want {
		t.Fatalf("read %d aggregate records, want %d (%d marked + %d republished)", len(got), want, published, batch)
	}
	v := checkAggregateRecords(t, got, store, stage, []string{"tenant-a", "tenant-b"})
	perID := map[string]int{}
	for _, r := range got {
		rec, _ := aggregate.Decode(r.Value)
		perID[rec.OutputID]++
	}
	dups := 0
	for _, k := range perID {
		dups += k - 1
	}
	if dups != batch || v.Duplicates+v.Stale < batch {
		t.Fatalf("%d duplicate records (view: %d equal, %d stale), want exactly the dead relay's batch of %d", dups, v.Duplicates, v.Stale, batch)
	}
	t.Logf("outbox relay to kafka: %d pending before takeover, %d published by two relays after the dead relay's lease expired, %d records read, %d windows; %d byte-identical duplicates (the unmarked batch); latest revisions equal the store",
		before.Pending, published, len(got), v.Len(), dups)
	sinkFromKafka(t, kcfg, adm, prod, store, stage, out, want)
}

// sinkFromKafka projects the real aggregate topic into PostgreSQL: a first
// sink member inserts everything and dies before any offset commit, a
// second member replays the whole topic with other batch boundaries. The
// projection reconciles exactly with the state store.
func sinkFromKafka(t *testing.T, kcfg kafka.Config, adm *kafka.Admin, prod *kafka.Producer, store state.Store, stage, topic string, records int) {
	t.Helper()
	proj := projectionFor(t, store)
	group := "sink-" + topic
	member := func(maxBatch int, gate *commitGate, until func(*sink.Sink) bool) *sink.Sink {
		sk := sink.New(proj, prod, nil)
		rt := consumer.New(consumer.Config{MaxBatch: maxBatch, Lanes: 2, CommitInterval: 50 * time.Millisecond, DrainTimeout: 2 * time.Second,
			Retry: retry.Policy{Initial: 5 * time.Millisecond, Max: 100 * time.Millisecond}}, sk,
			func(l broker.GroupListener) (broker.GroupConsumer, error) {
				c, err := kafka.NewConsumer(kcfg, group, []string{topic}, l)
				if err != nil {
					return nil, err
				}
				gate.GroupConsumer = c
				return gate, nil
			})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan error, 1)
		go func() { done <- rt.Run(ctx) }()
		waitFor(t, "sink member", 90*time.Second, func() bool { return until(sk) })
		cancel()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
		return sk
	}
	dead := &commitGate{}
	dead.closed.Store(true)
	first := member(37, dead, func(sk *sink.Sink) bool { return sk.Stats.Records.Load() >= int64(records) })
	second := member(500, &commitGate{}, func(*sink.Sink) bool {
		lag, err := adm.Lag(context.Background(), group, topic)
		if err != nil || len(lag) == 0 {
			return false
		}
		for _, pl := range lag {
			if pl.End != 0 && pl.Committed != pl.End {
				return false
			}
		}
		return true
	})
	rep, err := analytics.Reconcile(context.Background(), store.(analytics.WindowSource), proj, stage)
	if err != nil || !rep.Consistent() {
		t.Fatalf("reconcile: %+v %v", rep, err)
	}
	if second.Stats.Inserted.Load() != 0 || second.Stats.Duplicates.Load() != int64(records) {
		t.Fatalf("replay inserted %d, %d duplicates of %d records", second.Stats.Inserted.Load(), second.Stats.Duplicates.Load(), records)
	}
	c, err := proj.Counts(context.Background(), stage)
	if err != nil || c.Windows != int64(rep.StateWindows) {
		t.Fatalf("counts %+v %v", c, err)
	}
	t.Logf("sink from kafka: member 1 inserted %d revisions (%d duplicates) and died before committing; member 2 replayed all %d records (0 inserted); projection: %d revisions, %d windows; reconcile: %d matching, 0 missing/behind/ahead/mismatched/extra",
		first.Stats.Inserted.Load(), first.Stats.Duplicates.Load(), records, c.Revisions, c.Windows, rep.Matching)
}

// expected computes the windows from the generator's integers (independent of
// the pipeline, the aggregator's conversion and the store), for lenient
// windows when the input partitions are unknown.
func expected(gs []genEvent, size time.Duration) *statetest.Oracle {
	o := statetest.NewOracle(size)
	o.AnyPartition = true
	for _, g := range gs {
		o.Add(state.Contribution{TenantID: g.tenant, EventID: g.id, SemanticHash: "x", AggregationKey: "infra.health|" + g.host, EventTime: g.at, Metrics: g.metrics(g.cpu)})
	}
	return o
}
