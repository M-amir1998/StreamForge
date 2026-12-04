package replay

import (
	"context"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/sink"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func envelope(tenant, id string) *event.Envelope {
	return &event.Envelope{EventID: id, TenantID: tenant, SourceID: "h1", EventType: "infra.health", SchemaVersion: 1,
		EventTime: t0, ReceivedAt: t0, PartitionKey: tenant + "/h1",
		Payload: json.RawMessage(`{"host":"h1","cpu_pct":12.5,"mem_pct":40,"healthy":true}`)}
}

func raw(t *testing.T, tenant, id string) []byte {
	t.Helper()
	v, err := event.EncodeEnvelope(envelope(tenant, id))
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func normalized(t *testing.T, tenant, id string) []byte {
	t.Helper()
	p, err := pipeline.New(pipeline.Config{Version: "v1"}, schema.Builtin(), event.TimePolicy{MaxFutureSkew: 100 * 365 * 24 * time.Hour, MaxPastAge: 100 * 365 * 24 * time.Hour})
	if err != nil {
		t.Fatal(err)
	}
	o := p.Process(raw(t, tenant, id), pipeline.Lineage{SourceTopic: topics.Raw})
	if o.Disposition != pipeline.Accepted {
		t.Fatalf("pipeline: %s", o)
	}
	v, err := o.Output.Encode()
	if err != nil {
		t.Fatal(err)
	}
	return v
}

type letter struct {
	stage, tenant, id, typ, reason string
	at                             time.Time
	original                       []byte
	truncated                      bool
	replayID                       string
}

func newBroker(t *testing.T) *memory.Broker {
	t.Helper()
	b := memory.New(memory.Config{})
	for _, s := range []string{topics.DLQ, topics.Quarantine, topics.Raw, topics.Normalized, topics.Audit} {
		if err := b.CreateTopic(s, 3); err != nil {
			t.Fatal(err)
		}
	}
	return b
}

func publish(t *testing.T, b *memory.Broker, ls ...letter) {
	t.Helper()
	for _, l := range ls {
		d := &dlq.Record{Kind: dlq.KindDeadLetter, TenantID: l.tenant, EventID: l.id, EventType: l.typ, SourceTopic: topics.Raw,
			Stage: l.stage, ProcessingVersion: "v1", ReasonCode: l.reason, Attempts: 1, FirstFailureAt: l.at, LastFailureAt: l.at, ReplayID: l.replayID}
		topic := topics.DLQ
		if l.tenant == "" {
			d.Kind, topic = dlq.KindQuarantine, topics.Quarantine
		}
		d.SetOriginal(l.original)
		d.OriginalTruncated = d.OriginalTruncated || l.truncated
		v, err := d.Encode()
		if err != nil {
			t.Fatal(err)
		}
		if res := b.Producer().Produce(context.Background(), &broker.Record{Topic: topic, Key: d.Key(), Value: v}); res[0].Err != nil {
			t.Fatal(res[0].Err)
		}
	}
}

func filter(mut func(*Filter)) Filter {
	f := Filter{MaxRecords: 1000, MaxBytes: 1 << 20}
	if mut != nil {
		mut(&f)
	}
	return f
}

func TestReadFiltersAndBounds(t *testing.T) {
	b := newBroker(t)
	var ls []letter
	for i := range 20 {
		tenant := []string{"t1", "t2"}[i%2]
		stage := []string{processor.Stage, aggregator.Stage}[i%4/2]
		reason := []string{"invalid_payload", "future_event_time", "late_event"}[i%3]
		ls = append(ls, letter{stage: stage, tenant: tenant, id: fmt.Sprintf("e%02d", i), typ: "infra.health", reason: reason,
			at: t0.Add(time.Duration(i) * time.Minute), original: raw(t, tenant, fmt.Sprintf("e%02d", i))})
	}
	publish(t, b, ls...)
	if res := b.Producer().Produce(context.Background(), &broker.Record{Topic: topics.DLQ, Value: []byte("not a dead letter")}); res[0].Err != nil {
		t.Fatal(res[0].Err)
	}
	ctx := context.Background()
	count := func(f Filter) *Scan {
		t.Helper()
		s, err := Read(ctx, b.ReadTopic, topics.DLQ, f)
		if err != nil {
			t.Fatal(err)
		}
		return s
	}
	if s := count(filter(nil)); len(s.Entries) != 20 || s.Read != 21 || s.Undecodable != 1 || s.Limited {
		t.Fatalf("all: %d entries, read %d, undecodable %d", len(s.Entries), s.Read, s.Undecodable)
	}
	for name, c := range map[string]struct {
		f    Filter
		want int
	}{
		"tenant":   {filter(func(f *Filter) { f.TenantID = "t1" }), 10},
		"stage":    {filter(func(f *Filter) { f.TenantID, f.Stage = "t1", aggregator.Stage }), 5},
		"reason":   {filter(func(f *Filter) { f.Reason = "late_event" }), 6},
		"ids":      {filter(func(f *Filter) { f.EventIDs = []string{"e03", "e04", "nope"} }), 2},
		"time":     {filter(func(f *Filter) { f.From, f.To = t0.Add(5*time.Minute), t0.Add(10*time.Minute) }), 5},
		"type":     {filter(func(f *Filter) { f.EventType = "http.request" }), 0},
		"injected": {filter(func(f *Filter) { f.TenantID = "t1' OR '1'='1" }), 0},
	} {
		if s := count(c.f); len(s.Entries) != c.want || s.Limited {
			t.Fatalf("%s: %d entries, want %d", name, len(s.Entries), c.want)
		}
	}
	if s := count(filter(func(f *Filter) { f.MaxRecords = 3 })); len(s.Entries) != 3 || !s.Limited {
		t.Fatalf("max records: %d limited %v", len(s.Entries), s.Limited)
	}
	one := int64(len(raw(t, "t1", "e00")))
	if s := count(filter(func(f *Filter) { f.MaxBytes = 2*one + 1 })); len(s.Entries) != 2 || !s.Limited || s.Bytes > 2*one+1 {
		t.Fatalf("max bytes: %d entries, %d bytes", len(s.Entries), s.Bytes)
	}
	for _, bad := range []Filter{filter(func(f *Filter) { f.MaxRecords = 0 }), filter(func(f *Filter) { f.MaxBytes = MaxBytesLimit + 1 }),
		filter(func(f *Filter) { f.From, f.To = t0, t0 })} {
		if _, err := Read(ctx, b.ReadTopic, topics.DLQ, bad); err == nil {
			t.Fatalf("accepted %+v", bad)
		}
	}
}

func TestPlanTargetsAndRefusals(t *testing.T) {
	b := newBroker(t)
	publish(t, b,
		letter{stage: processor.Stage, tenant: "t1", id: "p1", original: raw(t, "t1", "p1"), at: t0},
		letter{stage: aggregator.Stage, tenant: "t1", id: "a1", original: normalized(t, "t1", "a1"), at: t0},
		letter{stage: aggregator.Stage, tenant: "t1", id: "a2", original: normalized(t, "t1", "a2"), at: t0, truncated: true},
		letter{stage: processor.Stage, tenant: "t1", id: "x1", original: raw(t, "t2", "x1"), at: t0}, // original says t2
		letter{stage: sink.Stage, tenant: "t1", id: "s1", original: []byte(`{"aggregate_version":1}`), at: t0},
		letter{stage: processor.Stage, tenant: "t1", id: "bad", original: []byte(`[1,2]`), at: t0},
		letter{stage: processor.Stage, tenant: "t1", id: "r1", original: raw(t, "t1", "r1"), at: t0},
		letter{stage: processor.Stage, tenant: "t1", id: "r1", original: raw(t, "t1", "r1"), at: t0.Add(time.Hour), replayID: "rp-earlier"},
	)
	s, err := Read(context.Background(), b.ReadTopic, topics.DLQ, filter(nil))
	if err != nil {
		t.Fatal(err)
	}
	publish(t, b, letter{stage: processor.Stage, id: "q1", original: []byte("garbage"), at: t0})
	q, err := Read(context.Background(), b.ReadTopic, topics.Quarantine, filter(nil))
	if err != nil || len(q.Entries) != 1 {
		t.Fatalf("quarantine scan %v", err)
	}
	got := map[string]string{}
	for _, a := range Plan(append(s.Entries, q.Entries...)) {
		k := a.Record.EventID + "@" + a.Record.ReplayID
		if a.Target != "" {
			got[k] = "->" + a.Target
			if a.Target == topics.Raw && string(a.Key) != "t1/h1" || a.Target == topics.Normalized && !strings.HasPrefix(string(a.Key), "t1|") {
				t.Fatalf("%s key %q", k, a.Key)
			}
		} else {
			got[k] = a.Skip
		}
	}
	want := map[string]string{
		"p1@": "->" + topics.Raw, "a1@": "->" + topics.Normalized, "a2@": SkipOriginal, "x1@": SkipTenant, "s1@": SkipStage,
		"bad@": SkipUndecodable, "r1@": SkipRepeated, "r1@rp-earlier": "->" + topics.Raw, "q1@": SkipQuarantine,
	}
	if fmt.Sprint(got) != fmt.Sprint(want) {
		t.Fatalf("plan\n got %v\nwant %v", got, want)
	}
}

type failAudit struct{ broker.Producer }

func (f failAudit) Produce(ctx context.Context, rs ...*broker.Record) []broker.ProduceResult {
	if rs[0].Topic == topics.Audit {
		return []broker.ProduceResult{{Err: broker.ErrUnavailable}}
	}
	return f.Producer.Produce(ctx, rs...)
}

func TestExecuteAuditsAndCarriesLineage(t *testing.T) {
	b := newBroker(t)
	publish(t, b,
		letter{stage: processor.Stage, tenant: "t1", id: "p1", original: raw(t, "t1", "p1"), at: t0, replayID: "rp-first"},
		letter{stage: aggregator.Stage, tenant: "t1", id: "a1", original: normalized(t, "t1", "a1"), at: t0},
		letter{stage: sink.Stage, tenant: "t1", id: "s1", original: []byte(`{}`), at: t0},
	)
	ctx := context.Background()
	s, err := Read(ctx, b.ReadTopic, topics.DLQ, filter(func(f *Filter) { f.TenantID = "t1" }))
	if err != nil {
		t.Fatal(err)
	}
	actions := Plan(s.Entries)
	req := Request{ReplayID: NewReplayID(t0), Actor: "ops", TenantID: "t1", Reason: "schema fix deployed", Filter: filter(nil)}

	// No intent audit, no replay.
	if _, err := Execute(ctx, failAudit{b.Producer()}, req, actions); err == nil || len(b.AllRecords(topics.Raw)) != 0 {
		t.Fatalf("replayed without audit: %v", err)
	}
	short := req
	short.Reason = "x"
	if _, err := Execute(ctx, b.Producer(), short, actions); err == nil {
		t.Fatal("short reason accepted")
	}
	other := req
	other.TenantID = "t2"
	if _, err := Execute(ctx, b.Producer(), other, actions); err == nil {
		t.Fatal("cross-tenant replay accepted")
	}
	if len(b.AllRecords(topics.Raw))+len(b.AllRecords(topics.Normalized)) != 0 {
		t.Fatal("refused executions published records")
	}

	res, err := Execute(ctx, b.Producer(), req, actions)
	if err != nil || res.Replayed != 2 || res.Skipped != 1 || res.Failed != 0 {
		t.Fatalf("execute %+v %v", res, err)
	}
	rawRecs, normRecs := b.AllRecords(topics.Raw), b.AllRecords(topics.Normalized)
	if len(rawRecs) != 1 || len(normRecs) != 1 {
		t.Fatalf("raw %d normalized %d", len(rawRecs), len(normRecs))
	}
	id, lineage := dlq.ReplayOf(&rawRecs[0])
	if id != req.ReplayID || fmt.Sprint(lineage) != "[rp-first]" {
		t.Fatalf("raw replay headers %q %v", id, lineage)
	}
	if id, lineage := dlq.ReplayOf(&normRecs[0]); id != req.ReplayID || len(lineage) != 0 {
		t.Fatalf("normalized replay headers %q %v", id, lineage)
	}
	audits := b.AllRecords(topics.Audit)
	var phases []string
	for _, r := range audits {
		var a AuditRecord
		if err := json.Unmarshal(r.Value, &a); err != nil {
			t.Fatal(err)
		}
		if a.ReplayID == req.ReplayID {
			phases = append(phases, fmt.Sprintf("%s:%d/%d/%d", a.Phase, a.Planned, a.Replayed, a.Skipped))
			if a.Actor != "ops" || a.Reason != req.Reason || a.TenantID != "t1" {
				t.Fatalf("audit %+v", a)
			}
		}
	}
	if fmt.Sprint(phases) != "[intent:2/0/1 result:2/2/1]" {
		t.Fatalf("audit trail %v", phases)
	}
	if !dlq.ValidReplayID(req.ReplayID) || NewReplayID(t0) == req.ReplayID {
		t.Fatal("replay IDs are not valid and distinct")
	}
}
