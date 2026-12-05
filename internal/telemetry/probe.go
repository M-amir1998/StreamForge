package telemetry

import (
	"context"
	"log/slog"
	"sync"
	"time"

	"github.com/prometheus/client_golang/prometheus"
)

// ProbeGauge declares one gauge a probe reports.
type ProbeGauge struct {
	Name, Help string
	Labels     []string
}

// Sample is one observed value of a probe gauge.
type Sample struct {
	Gauge  string // ProbeGauge.Name
	Labels []string
	Value  float64
}

// Probe runs an observation in the background, every interval and bounded
// by a timeout, and serves its last successful result at scrape time.
//
// A value that could not be observed is absent, never 0 or -1: the probe
// reports it through a separate gauge (for example a "known" gauge) or
// leaves the sample out. streamforge_probe_up says whether the last run
// succeeded, and streamforge_probe_age_seconds how old the served values
// are, so a stale observation is never mistaken for a fresh one.
type Probe struct {
	name           string
	every, timeout time.Duration
	run            func(context.Context) ([]Sample, error)
	log            *slog.Logger
	now            func() time.Time

	descs        map[string]*prometheus.Desc
	up, age, err *prometheus.Desc

	mu       sync.Mutex
	last     []Sample
	at       time.Time // time of the last successful run
	ok       bool      // the last run succeeded
	failures int64
}

// Probe registers a probe named name. Call Run to start it.
func (m *Metrics) Probe(name string, every, timeout time.Duration, gauges []ProbeGauge, run func(context.Context) ([]Sample, error), log *slog.Logger) *Probe {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	pl := prometheus.Labels{"probe": name}
	p := &Probe{name: name, every: every, timeout: timeout, run: run, log: log, now: time.Now, descs: map[string]*prometheus.Desc{},
		up:  prometheus.NewDesc(Namespace+"_probe_up", "1 if the probe's last observation succeeded.", nil, pl),
		age: prometheus.NewDesc(Namespace+"_probe_age_seconds", "Age of the values the probe serves (since its last successful observation).", nil, pl),
		err: prometheus.NewDesc(Namespace+"_probe_failures_total", "Failed probe observations.", nil, pl),
	}
	for _, g := range gauges {
		p.descs[g.Name] = prometheus.NewDesc(prometheus.BuildFQName(Namespace, "", g.Name), g.Help, g.Labels, nil)
	}
	m.reg.MustRegister(p)
	return p
}

// Run observes once immediately and then every interval until ctx ends.
func (p *Probe) Run(ctx context.Context) {
	t := time.NewTicker(p.every)
	defer t.Stop()
	for {
		p.Once(ctx)
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
	}
}

// Once runs one observation.
func (p *Probe) Once(ctx context.Context) {
	octx, cancel := context.WithTimeout(ctx, p.timeout)
	samples, err := p.run(octx)
	cancel()
	p.mu.Lock()
	defer p.mu.Unlock()
	if err != nil {
		if ctx.Err() == nil {
			p.failures++
			p.ok = false
			p.log.Warn("telemetry probe failed", "probe", p.name, "err", err)
		}
		return
	}
	p.last, p.at, p.ok = samples, p.now(), true
}

// Describe implements prometheus.Collector.
func (p *Probe) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range p.descs {
		ch <- d
	}
	ch <- p.up
	ch <- p.age
	ch <- p.err
}

// Collect implements prometheus.Collector.
func (p *Probe) Collect(ch chan<- prometheus.Metric) {
	p.mu.Lock()
	defer p.mu.Unlock()
	up := 0.0
	if p.ok {
		up = 1
	}
	ch <- prometheus.MustNewConstMetric(p.up, prometheus.GaugeValue, up)
	ch <- prometheus.MustNewConstMetric(p.err, prometheus.CounterValue, float64(p.failures))
	if p.at.IsZero() {
		return // never observed: no values, no age
	}
	ch <- prometheus.MustNewConstMetric(p.age, prometheus.GaugeValue, p.now().Sub(p.at).Seconds())
	for _, s := range p.last {
		d, ok := p.descs[s.Gauge]
		if !ok {
			continue
		}
		m, err := prometheus.NewConstMetric(d, prometheus.GaugeValue, s.Value, s.Labels...)
		if err != nil {
			ch <- prometheus.NewInvalidMetric(d, err)
			continue
		}
		ch <- m
	}
}
