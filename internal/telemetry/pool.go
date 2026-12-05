package telemetry

import (
	"context"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// PoolNames is the closed set of database pool names (the pool label).
var PoolNames = []string{"state", "projection"}

// Pools registers PostgreSQL connection pool metrics read from pgxpool's
// in-memory statistics at scrape time (no I/O). pools is keyed by a name
// from PoolNames.
func (m *Metrics) Pools(pools map[string]*pgxpool.Pool) {
	for name := range pools {
		if !contains(PoolNames, name) {
			panic("telemetry: pool name " + name + " is not in PoolNames")
		}
	}
	m.reg.MustRegister(&poolCollector{pools: pools,
		conns: prometheus.NewDesc(Namespace+"_db_pool_connections", "Pool connections by state: acquired, idle, constructing.",
			[]string{"pool", "state"}, nil),
		max: prometheus.NewDesc(Namespace+"_db_pool_max_connections", "Configured maximum pool size.", []string{"pool"}, nil),
		acquires: prometheus.NewDesc(Namespace+"_db_pool_acquires_total", "Successful connection acquisitions.",
			[]string{"pool"}, nil),
		empty: prometheus.NewDesc(Namespace+"_db_pool_empty_acquires_total", "Acquisitions that had to wait because no idle connection was available.",
			[]string{"pool"}, nil),
		wait: prometheus.NewDesc(Namespace+"_db_pool_empty_acquire_wait_seconds_total", "Total time acquisitions waited for a connection.",
			[]string{"pool"}, nil),
		canceled: prometheus.NewDesc(Namespace+"_db_pool_canceled_acquires_total", "Acquisitions canceled by their context while waiting.",
			[]string{"pool"}, nil),
	})
}

func contains(set []string, s string) bool {
	for _, v := range set {
		if v == s {
			return true
		}
	}
	return false
}

type poolCollector struct {
	pools                                       map[string]*pgxpool.Pool
	conns, max, acquires, empty, wait, canceled *prometheus.Desc
}

func (c *poolCollector) Describe(ch chan<- *prometheus.Desc) {
	for _, d := range []*prometheus.Desc{c.conns, c.max, c.acquires, c.empty, c.wait, c.canceled} {
		ch <- d
	}
}

func (c *poolCollector) Collect(ch chan<- prometheus.Metric) {
	for name, p := range c.pools {
		s := p.Stat()
		ch <- prometheus.MustNewConstMetric(c.conns, prometheus.GaugeValue, float64(s.AcquiredConns()), name, "acquired")
		ch <- prometheus.MustNewConstMetric(c.conns, prometheus.GaugeValue, float64(s.IdleConns()), name, "idle")
		ch <- prometheus.MustNewConstMetric(c.conns, prometheus.GaugeValue, float64(s.ConstructingConns()), name, "constructing")
		ch <- prometheus.MustNewConstMetric(c.max, prometheus.GaugeValue, float64(s.MaxConns()), name)
		ch <- prometheus.MustNewConstMetric(c.acquires, prometheus.CounterValue, float64(s.AcquireCount()), name)
		ch <- prometheus.MustNewConstMetric(c.empty, prometheus.CounterValue, float64(s.EmptyAcquireCount()), name)
		ch <- prometheus.MustNewConstMetric(c.wait, prometheus.CounterValue, s.EmptyAcquireWaitTime().Seconds(), name)
		ch <- prometheus.MustNewConstMetric(c.canceled, prometheus.CounterValue, float64(s.CanceledAcquireCount()), name)
	}
}

// DiskFunc reports free and total bytes of the filesystem holding a path.
type DiskFunc func() (free, total uint64, err error)

// DiskProbe observes free disk space against reserve. The path is not a
// label (it may be private); one service watches one filesystem.
func (m *Metrics) DiskProbe(f DiskFunc, reserve int64, every, timeout time.Duration, log *slog.Logger) *Probe {
	m.GaugeFunc("disk_reserve_bytes", "Free-disk reserve: free space below this is an alert.", nil, func() float64 { return float64(reserve) })
	free := ProbeGauge{Name: "disk_free_bytes", Help: "Free bytes available to the service on the filesystem of disk_path."}
	total := ProbeGauge{Name: "disk_total_bytes", Help: "Total bytes of the filesystem of disk_path."}
	return m.Probe("disk", every, timeout, []ProbeGauge{free, total}, func(context.Context) ([]Sample, error) {
		fr, tot, err := f()
		if err != nil {
			return nil, err
		}
		return []Sample{{Gauge: "disk_free_bytes", Value: float64(fr)}, {Gauge: "disk_total_bytes", Value: float64(tot)}}, nil
	}, log)
}
