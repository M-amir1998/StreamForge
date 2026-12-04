package e2e

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/replay"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Events the aggregator dead-lettered as future_event_time while its clock
// was behind are replayed, tenant by tenant, once the clock caught up: each
// is applied exactly once and the windows equal the oracle. A second replay
// of the same dead letters (another execution, another replay ID) changes no
// window: the inbox turns it into duplicates. No consumer offset is reset.
func TestReplayAppliesDeadLettersExactlyOnce(t *testing.T) {
	ctx := context.Background()
	store := state.NewMemory()
	stage := aggStage(t)
	spec := statetest.Lenient(time.Minute)
	b := newBroker(t, 2)
	gs := genEvents("rp", 120)
	p := newPipeline(t)
	var recs []*broker.Record
	for _, g := range gs {
		recs = append(recs, normalize(t, p, g.envelope(-1)))
	}
	for _, r := range b.Producer().Produce(ctx, recs...) {
		if r.Err != nil {
			t.Fatal(r.Err)
		}
	}
	// The aggregator's clock is more than max_future_skew (24h) behind the
	// events: every event is dead-lettered.
	var clock atomic.Int64
	clock.Store(t0.Add(-25 * time.Hour).UnixNano())
	now := func() time.Time { return time.Unix(0, clock.Load()).UTC() }
	m1 := startAggregatorClock(t, b, store, stage, spec, 40, now)
	waitFor(t, "aggregator committed", 20*time.Second, aggCommitted(b))
	m1.stop(t, true)
	if n, _ := store.InboxCount(ctx, stage); n != 0 || len(b.AllRecords(topics.DLQ)) != len(gs) {
		t.Fatalf("inbox %d, dead letters %d", n, len(b.AllRecords(topics.DLQ)))
	}
	committedBefore := map[int32]int64{}
	for part := range int32(2) {
		committedBefore[part] = b.Committed(aggGroup, broker.TopicPartition{Topic: topics.Normalized, Partition: part})
	}

	clock.Store(t0.Add(time.Hour).UnixNano())
	m2 := startAggregatorClock(t, b, store, stage, spec, 40, now)
	defer m2.stop(t, true)
	run := func() {
		t.Helper()
		for _, tenant := range []string{"tenant-a", "tenant-b"} {
			s, err := replay.Read(ctx, b.ReadTopic, topics.DLQ, replay.Filter{TenantID: tenant, Stage: aggregator.Stage,
				Reason: aggregator.ReasonFutureEventTime, MaxRecords: 1000, MaxBytes: 16 << 20})
			if err != nil || len(s.Entries) != len(gs)/2 || s.Limited {
				t.Fatalf("scan %s: %+v %v", tenant, s, err)
			}
			res, err := replay.Execute(ctx, b.Producer(), replay.Request{ReplayID: replay.NewReplayID(now()), Actor: "ops", TenantID: tenant,
				Reason: "aggregator clock corrected"}, replay.Plan(s.Entries))
			if err != nil || res.Replayed != len(gs)/2 || res.Skipped != 0 {
				t.Fatalf("execute %s: %+v %v", tenant, res, err)
			}
		}
		waitFor(t, "aggregator committed", 20*time.Second, aggCommitted(b))
	}
	run()
	o := statetest.NewSpecOracle(spec)
	o.AnyPartition = true
	for _, g := range gs {
		o.Add(state.Contribution{TenantID: g.tenant, EventID: g.id, SemanticHash: "h", AggregationKey: "infra.health|" + g.host, EventTime: g.at, Metrics: g.metrics(g.cpu)})
	}
	o.Check(t, store, stage, "tenant-a")
	o.Check(t, store, stage, "tenant-b")
	if n, _ := store.InboxCount(ctx, stage); n != int64(len(gs)) {
		t.Fatalf("inbox %d", n)
	}
	before := map[string]int64{}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		ws, _ := store.Windows(ctx, stage, tenant, 0)
		for _, w := range ws {
			before[tenant+w.Key.AggregationKey+w.Key.Metric+w.Key.Start.String()] = w.Revision
		}
	}
	dups := m2.agg.Stats.Duplicates.Load()

	run() // the same dead letters again
	if d := m2.agg.Stats.Duplicates.Load() - dups; d != int64(len(gs)) {
		t.Fatalf("second replay: %d duplicates, want %d", d, len(gs))
	}
	for _, tenant := range []string{"tenant-a", "tenant-b"} {
		ws, _ := store.Windows(ctx, stage, tenant, 0)
		for _, w := range ws {
			if before[tenant+w.Key.AggregationKey+w.Key.Metric+w.Key.Start.String()] != w.Revision {
				t.Fatalf("second replay changed %+v", w.Key)
			}
		}
		o.Check(t, store, stage, tenant)
	}
	// Replayed records carry their replay ID; no new dead letters; offsets
	// only moved forward through the replayed records (never reset).
	replayed := 0
	for _, r := range b.AllRecords(topics.Normalized) {
		if id, _ := dlq.ReplayOf(&r); id != "" {
			replayed++
		}
	}
	if replayed != 2*len(gs) || len(b.AllRecords(topics.DLQ)) != len(gs) {
		t.Fatalf("replayed records %d, dead letters %d", replayed, len(b.AllRecords(topics.DLQ)))
	}
	for part := range int32(2) {
		if c := b.Committed(aggGroup, broker.TopicPartition{Topic: topics.Normalized, Partition: part}); c < committedBefore[part] {
			t.Fatalf("offset of partition %d went back from %d to %d", part, committedBefore[part], c)
		}
	}
	if len(b.AllRecords(topics.Audit)) != 8 {
		t.Fatalf("audit records %d, want 8 (intent and result per execution)", len(b.AllRecords(topics.Audit)))
	}
}
