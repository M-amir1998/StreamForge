// Package telemetry exposes Prometheus metrics for StreamForge services.
//
// Every service owns one Metrics (its own registry, never the global one),
// so several services can run in one process (tests) without colliding.
// Counters read the components' own atomic Stats at scrape time: /status and
// /metrics report the same numbers. Values that need a backend round trip
// (consumer lag, outbox backlog, watermarks) come from background probes;
// a scrape never touches Kafka or PostgreSQL.
//
// Labels take values from closed sets only (route patterns, outcomes, reason
// codes, configured topic and group names); never tenant IDs, event IDs,
// source IDs or raw paths.
package telemetry

import (
	"net/http"
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/collectors"
	"github.com/prometheus/client_golang/prometheus/promhttp"
)

// Namespace prefixes every StreamForge metric.
const Namespace = "streamforge"

// DurationBuckets are histogram buckets in seconds, from 1 ms to 30 s.
var DurationBuckets = []float64{0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30}

// LatencyBuckets are histogram buckets in seconds for end-to-end latency
// across services and batching, from 5 ms to 10 min.
var LatencyBuckets = []float64{0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600}

// SizeBuckets are histogram buckets in bytes, from 256 B to 16 MiB.
var SizeBuckets = prometheus.ExponentialBuckets(256, 4, 9)

// CountBuckets are histogram buckets for records per batch, 1 to 4096.
var CountBuckets = prometheus.ExponentialBuckets(1, 2, 13)

// Metrics is one service's registry.
type Metrics struct {
	reg     *prometheus.Registry
	service string
}

// NewMetrics returns a registry with the Go runtime and process collectors
// and a streamforge_build_info gauge.
func NewMetrics(service, version string) *Metrics {
	reg := prometheus.NewRegistry()
	reg.MustRegister(collectors.NewGoCollector(), collectors.NewProcessCollector(collectors.ProcessCollectorOpts{}))
	bi := prometheus.NewGauge(prometheus.GaugeOpts{
		Namespace: Namespace, Name: "build_info", Help: "Build information; always 1.",
		ConstLabels: prometheus.Labels{"service": service, "version": version},
	})
	bi.Set(1)
	reg.MustRegister(bi)
	return &Metrics{reg: reg, service: service}
}

// Registry returns the underlying registry.
func (m *Metrics) Registry() *prometheus.Registry { return m.reg }

// Service is the service name given to NewMetrics.
func (m *Metrics) Service() string { return m.service }

// Handler serves the registry in the Prometheus text format. Concurrent
// scrapes are bounded; a collector error degrades the scrape instead of
// failing it.
func (m *Metrics) Handler() http.Handler {
	if m == nil {
		return nil
	}
	return promhttp.HandlerFor(m.reg, promhttp.HandlerOpts{
		MaxRequestsInFlight: 4, Timeout: 5 * time.Second, ErrorHandling: promhttp.ContinueOnError,
	})
}

// Counters registers a counter family whose samples are read from atomics
// at scrape time. label names the one variable label ("" for none, then
// values has the single key ""). Counters never reset while the process
// lives; a restart resets them, which rate() handles.
func (m *Metrics) Counters(name, help, label string, values map[string]*atomic.Int64) {
	m.reg.MustRegister(newAtomicSet(name, help, label, values, prometheus.CounterValue))
}

// Gauges is Counters for gauges.
func (m *Metrics) Gauges(name, help, label string, values map[string]*atomic.Int64) {
	m.reg.MustRegister(newAtomicSet(name, help, label, values, prometheus.GaugeValue))
}

// GaugeFunc registers a gauge computed at scrape time. f must be cheap and
// must not block (no I/O).
func (m *Metrics) GaugeFunc(name, help string, labels prometheus.Labels, f func() float64) {
	m.reg.MustRegister(prometheus.NewGaugeFunc(prometheus.GaugeOpts{Namespace: Namespace, Name: name, Help: help, ConstLabels: labels}, f))
}

// CounterFunc registers a counter read at scrape time. f must be cheap.
func (m *Metrics) CounterFunc(name, help string, f func() float64) {
	m.reg.MustRegister(prometheus.NewCounterFunc(prometheus.CounterOpts{Namespace: Namespace, Name: name, Help: help}, f))
}

// Histogram registers a histogram with the given variable labels.
func (m *Metrics) Histogram(name, help string, buckets []float64, labels ...string) *prometheus.HistogramVec {
	h := prometheus.NewHistogramVec(prometheus.HistogramOpts{Namespace: Namespace, Name: name, Help: help, Buckets: buckets}, labels)
	m.reg.MustRegister(h)
	return h
}

// Counter registers a counter vector with the given variable labels.
func (m *Metrics) Counter(name, help string, labels ...string) *prometheus.CounterVec {
	c := prometheus.NewCounterVec(prometheus.CounterOpts{Namespace: Namespace, Name: name, Help: help}, labels)
	m.reg.MustRegister(c)
	return c
}

type labeled struct {
	value string
	v     *atomic.Int64
}

type atomicSet struct {
	desc  *prometheus.Desc
	label string
	vals  []labeled
	kind  prometheus.ValueType
}

func newAtomicSet(name, help, label string, values map[string]*atomic.Int64, kind prometheus.ValueType) *atomicSet {
	var vars []string
	if label != "" {
		vars = []string{label}
	}
	s := &atomicSet{desc: prometheus.NewDesc(prometheus.BuildFQName(Namespace, "", name), help, vars, nil), label: label, kind: kind}
	for k, v := range values {
		if v == nil || (label == "" && k != "") {
			panic("telemetry: " + name + ": bad value set")
		}
		s.vals = append(s.vals, labeled{k, v})
	}
	return s
}

func (s *atomicSet) Describe(ch chan<- *prometheus.Desc) { ch <- s.desc }

func (s *atomicSet) Collect(ch chan<- prometheus.Metric) {
	for _, l := range s.vals {
		if s.label == "" {
			ch <- prometheus.MustNewConstMetric(s.desc, s.kind, float64(l.v.Load()))
			continue
		}
		ch <- prometheus.MustNewConstMetric(s.desc, s.kind, float64(l.v.Load()), l.value)
	}
}
