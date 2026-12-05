package telemetry

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/codes"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
	"go.opentelemetry.io/otel/trace"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

func recorder(ratio float64) (*Tracing, *tracetest.SpanRecorder) {
	rec := tracetest.NewSpanRecorder()
	return NewTestTracing(rec, ratio), rec
}

func TestRecordHeadersCarryTheProducingSpan(t *testing.T) {
	tr, _ := recorder(1)
	ctx, span := tr.Tracer().Start(context.Background(), "produce")
	defer span.End()
	orig := []broker.Header{{Key: "sf-tenant", Value: []byte("t1")}, {Key: TraceHeader, Value: []byte("00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")}}
	r := &broker.Record{Headers: orig}
	InjectRecord(ctx, r)
	if got := ExtractRecord(r); got.SpanID() != span.SpanContext().SpanID() || got.TraceID() != span.SpanContext().TraceID() {
		t.Fatalf("extracted %v, want the producing span %v", got, span.SpanContext())
	}
	if len(r.Headers) != 2 || r.Headers[0].Key != "sf-tenant" || string(orig[1].Value) != "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01" {
		t.Fatalf("headers %v; caller's slice changed: %v", r.Headers, orig)
	}
	// Without a span nothing changes (tracing disabled).
	r2 := &broker.Record{Headers: orig}
	InjectRecord(context.Background(), r2)
	if len(r2.Headers) != 2 || string(r2.Headers[1].Value) != string(orig[1].Value) {
		t.Fatal("header changed without a span")
	}
	// Malformed or oversized headers are ignored.
	for _, v := range []string{"garbage", "00-" + strings.Repeat("a", 60), "00-00000000000000000000000000000000-00f067aa0ba902b7-01"} {
		if ExtractRecord(&broker.Record{Headers: []broker.Header{{Key: TraceHeader, Value: []byte(v)}}}).IsValid() {
			t.Fatalf("accepted %q", v)
		}
	}
}

func TestConsumerSpanLinksBoundedAndNewRoot(t *testing.T) {
	tr, rec := recorder(1)
	var recs []*broker.Record
	var producers []trace.SpanContext
	for i := range MaxLinks + 8 {
		ctx, s := tr.Tracer().Start(context.Background(), fmt.Sprintf("p%d", i))
		r := &broker.Record{Offset: int64(i)}
		InjectRecord(ctx, r)
		recs = append(recs, r, &broker.Record{Offset: int64(i), Headers: r.Headers}) // two records per producer span
		producers = append(producers, s.SpanContext())
		s.End()
	}
	parentCtx, parent := tr.Tracer().Start(context.Background(), "unrelated caller")
	ctx, end := ConsumerAround(tr.Tracer(), "aggregator")(parentCtx, broker.TopicPartition{Topic: "sf.normalized.v1", Partition: 2}, recs)
	inner := trace.SpanContextFromContext(ctx)
	end(3, errors.New("store down"))
	parent.End()
	var got sdktrace.ReadOnlySpan
	for _, s := range rec.Ended() {
		if s.Name() == "aggregator process" {
			got = s
		}
	}
	if got == nil || got.SpanContext().SpanID() != inner.SpanID() {
		t.Fatal("no consumer span, or the handler did not get its context")
	}
	if got.Parent().IsValid() || got.SpanContext().TraceID() == parent.SpanContext().TraceID() {
		t.Fatal("consumer span is a child, not a new root")
	}
	if len(got.Links()) != MaxLinks || got.Links()[0].SpanContext.SpanID() != producers[0].SpanID() {
		t.Fatalf("%d links", len(got.Links()))
	}
	attrs := map[string]string{}
	for _, a := range got.Attributes() {
		attrs[string(a.Key)] = a.Value.String()
	}
	if attrs["streamforge.links_dropped"] != "8" || attrs["messaging.batch.message_count"] != fmt.Sprint(len(recs)) || attrs["streamforge.handled"] != "3" ||
		got.Status().Code != codes.Error || got.SpanKind() != trace.SpanKindConsumer {
		t.Fatalf("attributes %v status %v", attrs, got.Status())
	}
}

func TestSamplingFollowsLinksOnlyForConsumers(t *testing.T) {
	tr, rec := recorder(0) // sample no new trace on its own
	sampled := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{1}, SpanID: trace.SpanID{1}, TraceFlags: trace.FlagsSampled})
	r := &broker.Record{}
	InjectRecord(trace.ContextWithSpanContext(context.Background(), sampled), r)
	_, end := ConsumerAround(tr.Tracer(), "processor")(context.Background(), broker.TopicPartition{}, []*broker.Record{r})
	end(1, nil)
	_, end = ConsumerAround(tr.Tracer(), "processor")(context.Background(), broker.TopicPartition{}, []*broker.Record{{}})
	end(1, nil)
	if n := len(rec.Ended()); n != 1 {
		t.Fatalf("%d consumer spans recorded, want only the one linked to a sampled span", n)
	}
	// A client's sampled traceparent does not force an API span to be recorded.
	h := NewMetrics("svc", "v").NewHTTP().WithTracer(tr.Tracer()).Wrap("api", http.NotFoundHandler())
	req := httptest.NewRequest(http.MethodGet, "/x", nil)
	req.Header.Set(TraceHeader, "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01")
	h.ServeHTTP(httptest.NewRecorder(), req)
	if n := len(rec.Ended()); n != 1 {
		t.Fatal("the client's sampling flag decided")
	}
}

func TestHTTPSpanLinksTheClientAndKeepsTheRoute(t *testing.T) {
	tr, rec := recorder(1)
	m := NewMetrics("svc", "v")
	mux := http.NewServeMux()
	var inner trace.SpanContext
	mux.HandleFunc("POST /v1/events/batch", func(w http.ResponseWriter, r *http.Request) {
		inner = trace.SpanContextFromContext(r.Context())
		w.WriteHeader(http.StatusAccepted)
	})
	h := m.NewHTTP().WithTracer(tr.Tracer()).Wrap("ingest", mux)
	client := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	req := httptest.NewRequest(http.MethodPost, "/v1/events/batch", strings.NewReader("{}"))
	req.Header.Set(TraceHeader, client)
	h.ServeHTTP(httptest.NewRecorder(), req)
	spans := rec.Ended()
	if len(spans) != 1 || spans[0].Name() != "POST /v1/events/batch" || spans[0].SpanContext().SpanID() != inner.SpanID() {
		t.Fatalf("spans %v", spans)
	}
	s := spans[0]
	if s.Parent().IsValid() || s.SpanContext().TraceID().String() == "4bf92f3577b34da6a3ce929d0e0e4736" ||
		len(s.Links()) != 1 || s.Links()[0].SpanContext.TraceID().String() != "4bf92f3577b34da6a3ce929d0e0e4736" {
		t.Fatalf("client context adopted as parent or not linked: parent %v links %v", s.Parent(), s.Links())
	}
	// The route label still comes from the mux despite the request copy.
	if samples(t, m)["streamforge_http_requests_total{code=202,route=POST /v1/events/batch,server=ingest}"] != 1 {
		t.Fatalf("%v", samples(t, m))
	}
}

func TestPgxTracerNeverStartsARoot(t *testing.T) {
	tr, rec := recorder(1)
	pt := PgxTracer{Tracer: tr.Tracer()}
	ctx := pt.TraceQueryStart(context.Background(), nil, pgx.TraceQueryStartData{SQL: "SELECT 1"})
	pt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{})
	if len(rec.Ended()) != 0 {
		t.Fatal("statement outside a span was traced")
	}
	pctx, parent := tr.Tracer().Start(context.Background(), "handler")
	ctx = pt.TraceQueryStart(pctx, nil, pgx.TraceQueryStartData{SQL: "-- note\n  insert into t values ($1)", Args: []any{"secret-value"}})
	pt.TraceQueryEnd(ctx, nil, pgx.TraceQueryEndData{Err: errors.New("boom")})
	parent.End()
	spans := rec.Ended()
	if len(spans) != 2 || spans[0].Name() != "db INSERT" || spans[0].Parent().SpanID() != parent.SpanContext().SpanID() || spans[0].Status().Code != codes.Error {
		t.Fatalf("%v", spans)
	}
	for _, a := range spans[0].Attributes() {
		if strings.Contains(a.Value.String(), "secret-value") {
			t.Fatal("statement argument recorded")
		}
	}
}

func TestFileExporterIsBounded(t *testing.T) {
	path := filepath.Join(t.TempDir(), "spans.jsonl")
	tr, err := NewTracing("svc", "v", TraceConfig{Exporter: "file", File: path, MaxBytes: 4096, SampleRatio: 1})
	if err != nil {
		t.Fatal(err)
	}
	for i := range 200 {
		_, s := tr.Tracer().Start(context.Background(), fmt.Sprintf("span-%d", i))
		s.End()
	}
	if err := tr.Shutdown(context.Background()); err != nil {
		t.Fatal(err)
	}
	st, err := os.Stat(path)
	if err != nil || st.Size() == 0 || st.Size() > 4096 || tr.Dropped() == 0 {
		t.Fatalf("size %v dropped %d err %v", st, tr.Dropped(), err)
	}
	b, _ := os.ReadFile(path)
	lines := strings.Count(string(b), "\n")
	if int64(lines)+tr.Dropped() != 200 {
		t.Fatalf("%d written + %d dropped != 200", lines, tr.Dropped())
	}
	if _, err := NewTracing("svc", "v", TraceConfig{Exporter: "otlp"}); err == nil {
		t.Fatal("unknown exporter accepted")
	}
	if off, err := NewTracing("svc", "v", TraceConfig{}); err != nil || off.Enabled() {
		t.Fatal("default is not the no-op provider")
	}
}
