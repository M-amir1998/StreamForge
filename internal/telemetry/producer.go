package telemetry

import (
	"context"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// Producer instruments a broker.Producer: records published by topic and
// outcome (ok, error, ambiguous), and the duration of each Produce call
// (one call waits for every record's acknowledgement). Topics are the
// pipeline's own (a closed set), never request data. It also propagates the
// caller's span context in the traceparent header.
type Producer struct {
	inner    broker.Producer
	records  *prometheus.CounterVec
	duration *prometheus.HistogramVec
}

// NewProducerMetrics registers the producer metrics and returns a wrapper
// factory. A service has one producer, so it registers once.
func (m *Metrics) NewProducerMetrics() func(broker.Producer) broker.Producer {
	records := m.Counter("broker_produce_records_total", "Records produced by topic and outcome (ok, error, ambiguous).", "topic", "outcome")
	duration := m.Histogram("broker_produce_duration_seconds", "Duration of a produce call until every record is acknowledged or failed.", DurationBuckets, "outcome")
	return func(p broker.Producer) broker.Producer {
		w := &Producer{inner: p, records: records, duration: duration}
		if b, ok := p.(broker.BufferReporter); ok {
			return &bufferedProducer{Producer: w, b: b}
		}
		return w
	}
}

// Produce implements broker.Producer. Each record's traceparent header is
// set to the span context in ctx, if there is one (tracing enabled).
func (p *Producer) Produce(ctx context.Context, recs ...*broker.Record) []broker.ProduceResult {
	for _, r := range recs {
		if r != nil {
			InjectRecord(ctx, r)
		}
	}
	start := time.Now()
	res := p.inner.Produce(ctx, recs...)
	outcome := "ok"
	for i, r := range res {
		o := "ok"
		switch {
		case r.Err == nil:
		case broker.IsAmbiguous(r.Err):
			o = "ambiguous"
		default:
			o = "error"
		}
		if o != "ok" {
			outcome = "error"
		}
		topic := ""
		if i < len(recs) && recs[i] != nil {
			topic = recs[i].Topic
		}
		p.records.WithLabelValues(topic, o).Inc()
	}
	p.duration.WithLabelValues(outcome).Observe(time.Since(start).Seconds())
	return res
}

// Close implements broker.Producer.
func (p *Producer) Close() { p.inner.Close() }

type bufferedProducer struct {
	*Producer
	b broker.BufferReporter
}

func (p *bufferedProducer) Buffered() int64       { return p.b.Buffered() }
func (p *bufferedProducer) BufferCapacity() int64 { return p.b.BufferCapacity() }
