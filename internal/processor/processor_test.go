package processor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

var t0 = time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)

func setup(t *testing.T) (*memory.Broker, *Processor) {
	t.Helper()
	b := memory.New(memory.Config{})
	for _, s := range topics.Local(2) {
		if err := b.CreateTopic(s.Name, s.Partitions); err != nil {
			t.Fatal(err)
		}
	}
	p, err := pipeline.New(pipeline.Config{Version: "v1"}, schema.Builtin(), event.DefaultTimePolicy)
	if err != nil {
		t.Fatal(err)
	}
	return b, New(p, b.Producer(), func() time.Time { return t0 })
}

func rawRecord(t *testing.T, id string, offset int64, valid bool) *broker.Record {
	t.Helper()
	payload := `{"host":"h1","cpu_pct":10,"mem_pct":20,"healthy":true}`
	version := 1
	if !valid {
		version = 3
	}
	env := &event.Envelope{EventID: id, TenantID: "tenant-a", SourceID: "s", EventType: "infra.health", SchemaVersion: version,
		EventTime: t0, ReceivedAt: t0, PartitionKey: "tenant-a/s", Payload: json.RawMessage(payload)}
	v, err := event.EncodeEnvelope(env)
	if err != nil {
		t.Fatal(err)
	}
	return &broker.Record{Topic: topics.Raw, Partition: 0, Offset: offset, Value: v}
}

func TestHandleBatchEffects(t *testing.T) {
	b, p := setup(t)
	recs := []*broker.Record{
		rawRecord(t, "e1", 0, true),
		rawRecord(t, "e2", 1, false),
		{Topic: topics.Raw, Partition: 0, Offset: 2, Value: []byte("garbage")},
	}
	res, err := p.HandleBatch(context.Background(), recs)
	if err != nil || res.Handled != 3 {
		t.Fatalf("handled=%d err=%v", res.Handled, err)
	}
	if n := len(b.AllRecords(topics.Normalized)); n != 1 {
		t.Fatalf("normalized=%d", n)
	}
	d := b.AllRecords(topics.DLQ)
	if len(d) != 1 {
		t.Fatalf("dlq=%d", len(d))
	}
	rec, err := dlq.Decode(d[0].Value)
	if err != nil {
		t.Fatal(err)
	}
	if rec.TenantID != "tenant-a" || rec.EventID != "e2" || rec.ReasonCode != string(event.CodeUnknownSchemaVersion) ||
		rec.SourceOffset != 1 || rec.Attempts != 1 || len(rec.Original) == 0 || string(d[0].Key) != "tenant-a/e2" {
		t.Fatalf("dlq record %+v", rec)
	}
	q := b.AllRecords(topics.Quarantine)
	if len(q) != 1 {
		t.Fatalf("quarantine=%d", len(q))
	}
	qr, _ := dlq.Decode(q[0].Value)
	if qr.Kind != dlq.KindQuarantine || qr.TenantID != "" || string(qr.OriginalBase64) != "garbage" {
		t.Fatalf("quarantine record %+v", qr)
	}
}

// A failed or ambiguous publish stops the safe prefix at the failed record:
// nothing at or after it may be committed.
func TestPublishFailureStopsPrefix(t *testing.T) {
	b, p := setup(t)
	b.SetFaults(memory.Faults{AckLost: func(r *broker.Record) bool { return r.Topic == topics.DLQ }})
	recs := []*broker.Record{rawRecord(t, "e1", 0, true), rawRecord(t, "e2", 1, false), rawRecord(t, "e3", 2, true)}
	res, err := p.HandleBatch(context.Background(), recs)
	if !errors.Is(err, ErrPublish) || !broker.IsAmbiguous(err) {
		t.Fatalf("err=%v", err)
	}
	if res.Handled != 1 {
		t.Fatalf("handled=%d want 1", res.Handled)
	}
	// Retry after the fault clears: effects are re-published (at-least-once);
	// the normalized duplicate has the same deterministic id.
	b.SetFaults(memory.Faults{})
	res, err = p.HandleBatch(context.Background(), recs[res.Handled:])
	if err != nil || res.Handled != 2 {
		t.Fatalf("retry handled=%d err=%v", res.Handled, err)
	}
	norm := b.AllRecords(topics.Normalized)
	ids := map[string]int{}
	for _, r := range norm {
		n, _ := pipeline.DecodeNormalized(r.Value)
		ids[n.EventID]++
	}
	// e3 was published in the first attempt (same produce call as the
	// ambiguous DLQ write) but lies after the safe prefix, so it is
	// re-published on retry: a duplicate with an identical normalized id.
	if ids["e1"] != 1 || ids["e3"] != 2 {
		t.Fatalf("normalized publications %v", ids)
	}
	if len(b.AllRecords(topics.DLQ)) != 2 {
		t.Fatal("ambiguous DLQ write must be retried (written twice)")
	}
}

func TestRunSequentialCommitsOnlyAfterEffects(t *testing.T) {
	b, p := setup(t)
	prod := b.Producer()
	for i := 0; i < 20; i++ {
		r := rawRecord(t, fmt.Sprintf("e%d", i), 0, i%5 != 0)
		prod.Produce(context.Background(), &broker.Record{Topic: topics.Raw, Key: []byte(fmt.Sprintf("k%d", i)), Value: r.Value})
	}
	// Fail every DLQ publish: records before the first invalid one in each
	// partition commit; nothing after it does.
	b.SetFaults(memory.Faults{ProduceError: func(r *broker.Record) error {
		if r.Topic == topics.DLQ {
			return broker.ErrUnavailable
		}
		return nil
	}})
	c, _ := b.NewConsumer("g", []string{topics.Raw}, nil, memory.ResetEarliest)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()
	err := RunSequential(ctx, c, p, 100, nil)
	if !errors.Is(err, broker.ErrUnavailable) {
		t.Fatalf("err=%v", err)
	}
	_ = c.Close(context.Background())
	for part := int32(0); part < 2; part++ {
		tp := broker.TopicPartition{Topic: topics.Raw, Partition: part}
		committed := b.Committed("g", tp)
		for _, r := range b.Records(topics.Raw, part) {
			env, _ := event.DecodeEnvelope(r.Value)
			if env.SchemaVersion != 1 {
				if committed > r.Offset {
					t.Fatalf("committed %d past failed record at %d", committed, r.Offset)
				}
				break
			}
		}
	}
	// After the fault clears a new member drains everything; every invalid
	// record ends in the DLQ and every valid one in the normalized topic.
	b.SetFaults(memory.Faults{})
	c2, _ := b.NewConsumer("g", []string{topics.Raw}, nil, memory.ResetEarliest)
	drained := func() bool {
		lag, _ := b.Lag(context.Background(), "g", topics.Raw)
		return lag[0].Lag == 0 && lag[1].Lag == 0
	}
	if err := RunSequential(ctx, c2, p, 100, drained); err != nil {
		t.Fatal(err)
	}
	dl := map[string]bool{}
	for _, r := range b.AllRecords(topics.DLQ) {
		d, _ := dlq.Decode(r.Value)
		dl[d.EventID] = true
	}
	norm := map[string]bool{}
	for _, r := range b.AllRecords(topics.Normalized) {
		n, _ := pipeline.DecodeNormalized(r.Value)
		norm[n.EventID] = true
	}
	for i := 0; i < 20; i++ {
		id := fmt.Sprintf("e%d", i)
		if (i%5 == 0) != dl[id] || (i%5 != 0) != norm[id] {
			t.Errorf("%s: dlq=%v normalized=%v", id, dl[id], norm[id])
		}
	}
}
