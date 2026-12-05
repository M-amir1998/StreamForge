package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"go.opentelemetry.io/otel/trace"

	"github.com/M-amir1998/StreamForge/internal/buildinfo"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/storageguard"
	"github.com/M-amir1998/StreamForge/internal/telemetry"
)

// probeTimeout bounds one telemetry probe observation.
const probeTimeout = 5 * time.Second

// svcTelemetry is a service's metrics registry and tracer.
type svcTelemetry struct {
	*telemetry.Metrics
	tracing *telemetry.Tracing
	disk    *telemetry.Probe // nil without disk_path
}

// newTelemetry creates a service's own registry (with its readiness gauge)
// and tracer provider.
func newTelemetry(service string, c config.Common, health *lifecycle.Health, log *slog.Logger) (*svcTelemetry, error) {
	tracing, err := telemetry.NewTracing(service, buildinfo.Get().Version, telemetry.TraceConfig{
		Exporter: c.TraceExporter, File: c.TraceFile, MaxBytes: c.TraceMaxBytes, SampleRatio: c.TraceSampleRatio})
	if err != nil {
		return nil, err
	}
	m := telemetry.NewMetrics(service, buildinfo.Get().Version)
	m.GaugeFunc("ready", "1 while the service reports ready (/readyz without dependency checks).", nil, func() float64 {
		if health.Ready() {
			return 1
		}
		return 0
	})
	m.CounterFunc("trace_spans_dropped_total", "Spans the file exporter did not write because the file reached trace_max_bytes.",
		func() float64 { return float64(tracing.Dropped()) })
	t := &svcTelemetry{Metrics: m, tracing: tracing}
	if c.DiskPath != "" {
		path := c.DiskPath
		t.disk = m.DiskProbe(func() (uint64, uint64, error) { return storageguard.DiskFree(path) }, c.DiskReserveBytes,
			c.ProbeInterval.Duration, probeTimeout, log)
	}
	return t, nil
}

// wrapProducer instruments the transport's producer: produce metrics and
// trace propagation.
func (t *svcTelemetry) wrapProducer(tr *Transport) {
	tr.Producer = t.NewProducerMetrics()(tr.Producer)
}

// Tracer returns the service's tracer, or nil when tracing is disabled (the
// instrumentation then adds nothing).
func (t *svcTelemetry) Tracer() trace.Tracer {
	if !t.tracing.Enabled() {
		return nil
	}
	return t.tracing.Tracer()
}

// pgxTracer returns the statement tracer for database pools, or nil.
func (t *svcTelemetry) pgxTracer() pgx.QueryTracer {
	if tr := t.Tracer(); tr != nil {
		return telemetry.PgxTracer{Tracer: tr}
	}
	return nil
}

// shutdown flushes spans (bounded).
func (t *svcTelemetry) shutdown(log *slog.Logger) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := t.tracing.Shutdown(ctx); err != nil {
		log.Warn("trace flush failed", "err", err)
	}
}

// commitLatency observes the aggregator's ingest-to-commit latency; values
// below zero (gateway clock ahead of the aggregator's) are counted, not
// observed.
func commitLatency(m *svcTelemetry) func(time.Duration) {
	h := m.Histogram("aggregator_ingest_to_commit_seconds",
		"Commit wall clock minus the gateway's received_at, per contribution with a durable result (redeliveries included).",
		telemetry.LatencyBuckets).WithLabelValues()
	skew := m.Counter("aggregator_ingest_clock_skew_total", "Contributions whose received_at was after the aggregator's commit clock.").WithLabelValues()
	return func(d time.Duration) {
		if d < 0 {
			skew.Inc()
			return
		}
		h.Observe(d.Seconds())
	}
}

// runProbes runs the service's own probes (disk) and ps until ctx ends.
func (t *svcTelemetry) runProbes(ctx context.Context, ps ...*telemetry.Probe) {
	for _, p := range append(ps, t.disk) {
		if p != nil {
			go p.Run(ctx)
		}
	}
}

// lagProbe observes a group's lag on its input topic, if the transport can
// report lag.
func lagProbe(m *svcTelemetry, tr *Transport, c config.Common, group, topic string, log *slog.Logger) *telemetry.Probe {
	if tr.Admin == nil {
		return nil
	}
	return m.LagProbe(group, topic, tr.Admin.Lag, c.ProbeInterval.Duration, probeTimeout, log)
}
