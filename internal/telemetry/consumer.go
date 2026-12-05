package telemetry

import (
	"sync/atomic"
	"time"

	"github.com/prometheus/client_golang/prometheus"

	"github.com/M-amir1998/StreamForge/internal/consumer"
)

// consumerObserver implements consumer.Observer with histograms.
type consumerObserver struct {
	handle, commit *prometheus.HistogramVec
	batch          prometheus.Observer
	group          string
}

func outcome(err error) string {
	if err != nil {
		return "error"
	}
	return "ok"
}

func (o *consumerObserver) Handled(batch, _ int, d time.Duration, err error) {
	o.handle.WithLabelValues(o.group, outcome(err)).Observe(d.Seconds())
	o.batch.Observe(float64(batch))
}

func (o *consumerObserver) Committed(_ int, d time.Duration, err error) {
	o.commit.WithLabelValues(o.group, outcome(err)).Observe(d.Seconds())
}

// ConsumerObserver registers the consumer timing histograms for group (the
// configured consumer group: a constant per service) and returns the
// observer to put in consumer.Config.
func (m *Metrics) ConsumerObserver(group string) consumer.Observer {
	return &consumerObserver{
		handle: m.Histogram("consumer_handle_duration_seconds", "Duration of one handler attempt over a batch (stage processing, including its database transaction and publishes).", DurationBuckets, "group", "outcome"),
		commit: m.Histogram("consumer_commit_duration_seconds", "Duration of one offset commit call.", DurationBuckets, "group", "outcome"),
		batch:  m.Histogram("consumer_batch_records", "Records per handler attempt.", CountBuckets, "group").WithLabelValues(group),
		group:  group,
	}
}

// RegisterConsumer exposes a runtime's cumulative Stats as counters and its
// partition sessions as gauges (queue depth, oldest queued age, paused,
// failing and assigned partitions), read at scrape time without I/O.
func (m *Metrics) RegisterConsumer(group string, rt *consumer.Runtime) {
	m.reg.MustRegister(&consumerCollector{group: group, rt: rt,
		events: prometheus.NewDesc(Namespace+"_consumer_events_total",
			"Consumer runtime events: polled, dispatched, handled records; duplicate, not_owned records dropped; handler_error, retry; commit, commit_error; pause, resume; assigned, revoked, lost partitions; drain_timeout; session_start_error; fenced_session (sessions superseded by a newer owner) and fenced_record (records left to it).",
			[]string{"event"}, prometheus.Labels{"group": group}),
		pending: prometheus.NewDesc(Namespace+"_consumer_queued_records", "Records polled but not yet committable (in queues or being handled), all partitions.", nil, prometheus.Labels{"group": group}),
		oldest:  prometheus.NewDesc(Namespace+"_consumer_oldest_queued_seconds", "Age of the oldest queued record over all partitions (0 if none).", nil, prometheus.Labels{"group": group}),
		parts: prometheus.NewDesc(Namespace+"_consumer_partitions",
			"Partition sessions by state: assigned (live sessions), paused (fetching stopped by the high watermark), failing (handler retrying).",
			[]string{"state"}, prometheus.Labels{"group": group}),
	})
}

type consumerCollector struct {
	group                          string
	rt                             *consumer.Runtime
	events, pending, oldest, parts *prometheus.Desc
}

func (c *consumerCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.events
	ch <- c.pending
	ch <- c.oldest
	ch <- c.parts
}

func (c *consumerCollector) Collect(ch chan<- prometheus.Metric) {
	s := &c.rt.Stats
	for name, v := range map[string]*atomic.Int64{
		"polled": &s.Polled, "dispatched": &s.Dispatched, "handled": &s.Handled, "duplicate": &s.Duplicates, "not_owned": &s.NotOwned,
		"handler_error": &s.HandlerErrors, "retry": &s.Retries, "commit": &s.Commits, "commit_error": &s.CommitErrors,
		"pause": &s.Pauses, "resume": &s.Resumes, "assigned": &s.Assigned, "revoked": &s.Revoked, "lost": &s.Lost,
		"drain_timeout": &s.DrainTimeouts, "session_start_error": &s.SessionStartErrors, "fenced_session": &s.FencedSessions, "fenced_record": &s.Fenced,
	} {
		ch <- prometheus.MustNewConstMetric(c.events, prometheus.CounterValue, float64(v.Load()), name)
	}
	var pending, paused, failing int
	var oldest time.Duration
	st := c.rt.Status()
	for _, p := range st {
		pending += p.Pending
		oldest = max(oldest, p.OldestAge)
		if p.Paused {
			paused++
		}
		if p.FailingSince != nil {
			failing++
		}
	}
	ch <- prometheus.MustNewConstMetric(c.pending, prometheus.GaugeValue, float64(pending))
	ch <- prometheus.MustNewConstMetric(c.oldest, prometheus.GaugeValue, oldest.Seconds())
	ch <- prometheus.MustNewConstMetric(c.parts, prometheus.GaugeValue, float64(len(st)), "assigned")
	ch <- prometheus.MustNewConstMetric(c.parts, prometheus.GaugeValue, float64(paused), "paused")
	ch <- prometheus.MustNewConstMetric(c.parts, prometheus.GaugeValue, float64(failing), "failing")
}
