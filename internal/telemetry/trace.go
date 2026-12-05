package telemetry

import (
	"context"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/exporters/stdout/stdouttrace"
	"go.opentelemetry.io/otel/propagation"
	"go.opentelemetry.io/otel/sdk/resource"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/trace"
	"go.opentelemetry.io/otel/trace/noop"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// Tracing design (see docs/architecture/observability.md):
//
//   - A service's spans are roots of its own traces. Work that arrives
//     asynchronously (a consumed batch, an outbox publication, an API
//     request carrying a client traceparent) links to the context it came
//     from instead of pretending to be its synchronous child.
//   - The broker header "traceparent" carries the producing StreamForge
//     span's context (injected by the instrumented producer). A client's own
//     traceparent stays in the event envelope, unchanged; it is linked from
//     the ingest span, never adopted as a parent.
//   - Links per span are bounded (MaxLinks); the rest are counted.
//   - Exporters never block the data path: spans go through a bounded
//     queue and are dropped when it is full; the file exporter stops writing
//     at its size bound and counts what it dropped.

// MaxLinks bounds the links of one span (a consumed batch links to the
// distinct producer contexts of its records).
const MaxLinks = 32

// TraceHeader is the broker header carrying a W3C trace context.
const TraceHeader = "traceparent"

// TraceConfig selects tracing.
type TraceConfig struct {
	// Exporter is "none" (default: no spans are recorded) or "file" (JSON,
	// one span per line).
	Exporter string
	File     string
	// MaxBytes bounds the file; spans beyond it are dropped and counted.
	MaxBytes int64
	// SampleRatio is the share of new traces recorded, in (0, 1]. A
	// consumer span is also recorded when one of its links was (so a
	// sampled event stays visible downstream); API requests never follow a
	// client's sampling flag.
	SampleRatio float64
}

// Validate checks a configuration.
func (c TraceConfig) Validate() error {
	switch c.Exporter {
	case "", "none":
		return nil
	case "file":
		if c.File == "" || c.MaxBytes <= 0 {
			return errors.New("telemetry: the file exporter needs a file and a positive size bound")
		}
	default:
		return fmt.Errorf("telemetry: trace exporter %q (none or file)", c.Exporter)
	}
	if c.SampleRatio <= 0 || c.SampleRatio > 1 {
		return errors.New("telemetry: trace sample ratio must be in (0,1]")
	}
	return nil
}

// Tracing is a service's tracer provider.
type Tracing struct {
	provider trace.TracerProvider
	sdk      *sdktrace.TracerProvider // nil when disabled
	file     *limitedFile
}

// NewTracing builds a tracer provider; with Exporter "none" every span is a
// no-op.
func NewTracing(service, version string, cfg TraceConfig) (*Tracing, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.Exporter == "" || cfg.Exporter == "none" {
		return &Tracing{provider: noop.NewTracerProvider()}, nil
	}
	f, err := os.OpenFile(cfg.File, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o600)
	if err != nil {
		return nil, fmt.Errorf("telemetry: trace file: %w", err)
	}
	lf := &limitedFile{f: f, max: cfg.MaxBytes}
	if st, err := f.Stat(); err == nil {
		lf.n = st.Size()
	}
	exp, err := stdouttrace.New(stdouttrace.WithWriter(lf))
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	res := resource.NewSchemaless(attribute.String("service.name", "streamforge-"+service), attribute.String("service.version", version))
	return newTracing(sdktrace.NewBatchSpanProcessor(exp, sdktrace.WithMaxQueueSize(2048), sdktrace.WithMaxExportBatchSize(256),
		sdktrace.WithBatchTimeout(time.Second)), res, cfg.SampleRatio, lf), nil
}

// NewTestTracing records into processor (tests).
func NewTestTracing(processor sdktrace.SpanProcessor, ratio float64) *Tracing {
	return newTracing(processor, resource.Empty(), ratio, nil)
}

func newTracing(sp sdktrace.SpanProcessor, res *resource.Resource, ratio float64, lf *limitedFile) *Tracing {
	tp := sdktrace.NewTracerProvider(
		sdktrace.WithSpanProcessor(sp),
		sdktrace.WithResource(res),
		sdktrace.WithSampler(linkAware{sdktrace.ParentBased(sdktrace.TraceIDRatioBased(ratio))}),
		sdktrace.WithRawSpanLimits(sdktrace.SpanLimits{AttributeCountLimit: 32, EventCountLimit: 8, LinkCountLimit: MaxLinks,
			AttributePerEventCountLimit: 8, AttributePerLinkCountLimit: 4, AttributeValueLengthLimit: 512}),
	)
	return &Tracing{provider: tp, sdk: tp, file: lf}
}

// Enabled reports whether spans are recorded.
func (t *Tracing) Enabled() bool { return t != nil && t.sdk != nil }

// Tracer returns the service's tracer.
func (t *Tracing) Tracer() trace.Tracer {
	if t == nil {
		return noop.NewTracerProvider().Tracer("")
	}
	return t.provider.Tracer("github.com/M-amir1998/StreamForge")
}

// Dropped returns the spans the file exporter did not write (size bound).
func (t *Tracing) Dropped() int64 {
	if t == nil || t.file == nil {
		return 0
	}
	return t.file.dropped.Load()
}

// Shutdown flushes queued spans (bounded by ctx) and closes the file.
func (t *Tracing) Shutdown(ctx context.Context) error {
	if !t.Enabled() {
		return nil
	}
	err := t.sdk.Shutdown(ctx)
	if t.file != nil {
		err = errors.Join(err, t.file.close())
	}
	return err
}

// linkAware samples a consumer span whose parentless start links to a
// sampled context; otherwise it defers to the base sampler.
type linkAware struct{ base sdktrace.Sampler }

func (s linkAware) ShouldSample(p sdktrace.SamplingParameters) sdktrace.SamplingResult {
	if p.Kind == trace.SpanKindConsumer && !trace.SpanContextFromContext(p.ParentContext).IsValid() {
		for _, l := range p.Links {
			if l.SpanContext.IsSampled() {
				return sdktrace.SamplingResult{Decision: sdktrace.RecordAndSample}
			}
		}
	}
	return s.base.ShouldSample(p)
}

func (s linkAware) Description() string { return "LinkAware{" + s.base.Description() + "}" }

// limitedFile writes whole spans (the exporter writes one span per call)
// until max bytes, then drops and counts them.
type limitedFile struct {
	mu      sync.Mutex
	f       *os.File
	n, max  int64
	dropped atomic.Int64
}

func (l *limitedFile) Write(p []byte) (int, error) {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil || l.n+int64(len(p)) > l.max {
		l.dropped.Add(1)
		return len(p), nil
	}
	n, err := l.f.Write(p)
	l.n += int64(n)
	return n, err
}

func (l *limitedFile) close() error {
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.f == nil {
		return nil
	}
	err := l.f.Close()
	l.f = nil
	return err
}

var traceContext = propagation.TraceContext{}

// headerCarrier adapts broker headers to the propagator; only the
// traceparent header is read or written.
type headerCarrier struct{ hs *[]broker.Header }

func (c headerCarrier) Get(k string) string {
	if k != TraceHeader {
		return ""
	}
	for _, h := range *c.hs {
		if h.Key == TraceHeader && len(h.Value) <= 55 {
			return string(h.Value)
		}
	}
	return ""
}

func (c headerCarrier) Set(k, v string) {
	if k != TraceHeader {
		return // tracestate is not propagated
	}
	hs := make([]broker.Header, 0, len(*c.hs)+1)
	for _, h := range *c.hs {
		if h.Key != TraceHeader {
			hs = append(hs, h)
		}
	}
	*c.hs = append(hs, broker.Header{Key: TraceHeader, Value: []byte(v)})
}

func (c headerCarrier) Keys() []string { return []string{TraceHeader} }

// InjectRecord sets r's traceparent header to the span context in ctx, if
// any (a copy of the header slice: the caller's is not modified in place).
func InjectRecord(ctx context.Context, r *broker.Record) {
	if !trace.SpanContextFromContext(ctx).IsValid() {
		return
	}
	traceContext.Inject(ctx, headerCarrier{&r.Headers})
}

// ExtractRecord returns the span context in r's traceparent header (invalid
// if absent or malformed).
func ExtractRecord(r *broker.Record) trace.SpanContext {
	return trace.SpanContextFromContext(traceContext.Extract(context.Background(), headerCarrier{&r.Headers}))
}

// ClientLink returns a link to a client-supplied traceparent (already
// validated by the API), or false.
func ClientLink(traceparent string) (trace.Link, bool) {
	if traceparent == "" || len(traceparent) > 55 {
		return trace.Link{}, false
	}
	sc := trace.SpanContextFromContext(traceContext.Extract(context.Background(), propagation.MapCarrier{TraceHeader: traceparent}))
	if !sc.IsValid() {
		return trace.Link{}, false
	}
	return trace.Link{SpanContext: sc, Attributes: []attribute.KeyValue{attribute.String("streamforge.link", "client")}}, true
}

// errText bounds an error message recorded on a span.
func errText(err error) string {
	s := err.Error()
	if len(s) > 300 {
		s = s[:300]
	}
	return s
}

// ConsumerAround returns a consumer.Config.Around hook: each handler attempt
// is a new trace's root span linked to the distinct producer contexts of
// its records (at most MaxLinks; the rest are counted).
func ConsumerAround(tr trace.Tracer, stage string) func(context.Context, broker.TopicPartition, []*broker.Record) (context.Context, func(int, error)) {
	return func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (context.Context, func(int, error)) {
		var links []trace.Link
		seen := map[trace.SpanID]bool{}
		dropped := 0
		for _, r := range recs {
			sc := ExtractRecord(r)
			if !sc.IsValid() || seen[sc.SpanID()] {
				continue
			}
			seen[sc.SpanID()] = true // distinct producing spans, linked or not
			if len(links) == MaxLinks {
				dropped++
				continue
			}
			links = append(links, trace.Link{SpanContext: sc})
		}
		attrs := []attribute.KeyValue{
			attribute.String("messaging.system", "kafka"), attribute.String("messaging.operation.type", "process"),
			attribute.String("messaging.destination.name", tp.Topic), attribute.Int("messaging.destination.partition.id", int(tp.Partition)),
			attribute.Int("messaging.batch.message_count", len(recs)), attribute.Int("streamforge.links_dropped", dropped),
		}
		if len(recs) > 0 {
			attrs = append(attrs, attribute.Int64("messaging.kafka.offset", recs[0].Offset))
		}
		ctx, span := tr.Start(ctx, stage+" process", trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindConsumer), trace.WithLinks(links...),
			trace.WithAttributes(attrs...))
		return ctx, func(handled int, err error) {
			span.SetAttributes(attribute.Int("streamforge.handled", handled))
			if err != nil {
				span.SetStatus(codes.Error, errText(err))
			}
			span.End()
		}
	}
}

// RelayAround returns an outbox.Config.Around hook: each publication of
// claimed outbox rows is a new trace (a window revision aggregates many
// events, so it has no single upstream context to link to).
func RelayAround(tr trace.Tracer) func(context.Context, int) (context.Context, func(int, error)) {
	return func(ctx context.Context, rows int) (context.Context, func(int, error)) {
		ctx, span := tr.Start(ctx, "outbox publish", trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindProducer),
			trace.WithAttributes(attribute.String("messaging.system", "kafka"), attribute.String("messaging.operation.type", "send"),
				attribute.Int("streamforge.outbox.rows", rows)))
		return ctx, func(published int, err error) {
			span.SetAttributes(attribute.Int("streamforge.outbox.published", published))
			if err != nil {
				span.SetStatus(codes.Error, errText(err))
			}
			span.End()
		}
	}
}

// PgxTracer creates a client span per SQL statement run inside a recording
// span (never a root span of its own). The span carries the operation (the
// statement's first keyword), never the statement's arguments.
type PgxTracer struct{ Tracer trace.Tracer }

type pgxSpanKey struct{}

// TraceQueryStart implements pgx.QueryTracer.
func (t PgxTracer) TraceQueryStart(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryStartData) context.Context {
	if !trace.SpanFromContext(ctx).IsRecording() {
		return ctx
	}
	op := strings.ToUpper(firstWord(d.SQL))
	ctx, span := t.Tracer.Start(ctx, "db "+op, trace.WithSpanKind(trace.SpanKindClient),
		trace.WithAttributes(attribute.String("db.system.name", "postgresql"), attribute.String("db.operation.name", op)))
	return context.WithValue(ctx, pgxSpanKey{}, span)
}

// TraceQueryEnd implements pgx.QueryTracer.
func (t PgxTracer) TraceQueryEnd(ctx context.Context, _ *pgx.Conn, d pgx.TraceQueryEndData) {
	span, ok := ctx.Value(pgxSpanKey{}).(trace.Span)
	if !ok {
		return
	}
	span.SetAttributes(attribute.Int64("db.response.rows_affected", d.CommandTag.RowsAffected()))
	if d.Err != nil {
		span.SetStatus(codes.Error, errText(d.Err))
	}
	span.End()
}

func firstWord(sql string) string {
	sql = strings.TrimSpace(sql)
	for strings.HasPrefix(sql, "--") { // leading comment lines
		_, rest, ok := strings.Cut(sql, "\n")
		if !ok {
			return ""
		}
		sql = strings.TrimSpace(rest)
	}
	if i := strings.IndexFunc(sql, func(r rune) bool { return r == ' ' || r == '\n' || r == '\t' || r == '(' || r == ';' }); i >= 0 {
		return sql[:i]
	}
	return sql
}
