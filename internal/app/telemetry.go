package app

import (
	"context"
	"log/slog"
	"time"

	"github.com/M-amir1998/StreamForge/internal/buildinfo"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/telemetry"
)

// probeTimeout bounds one telemetry probe observation.
const probeTimeout = 5 * time.Second

// serviceMetrics creates a service's own registry with its readiness gauge
// and wraps the transport's producer (if any) with produce metrics.
func serviceMetrics(service string, health *lifecycle.Health, tr *Transport) *telemetry.Metrics {
	m := telemetry.NewMetrics(service, buildinfo.Get().Version)
	m.GaugeFunc("ready", "1 while the service reports ready (/readyz without dependency checks).", nil, func() float64 {
		if health.Ready() {
			return 1
		}
		return 0
	})
	if tr != nil && tr.Producer != nil {
		tr.Producer = m.NewProducerMetrics()(tr.Producer)
	}
	return m
}

// runProbes runs the probes until ctx ends.
func runProbes(ctx context.Context, ps ...*telemetry.Probe) {
	for _, p := range ps {
		if p != nil {
			go p.Run(ctx)
		}
	}
}

// lagProbe observes a group's lag on its input topic, if the transport can
// report lag.
func lagProbe(m *telemetry.Metrics, tr *Transport, c config.Common, group, topic string, log *slog.Logger) *telemetry.Probe {
	if tr.Admin == nil {
		return nil
	}
	return m.LagProbe(group, topic, tr.Admin.Lag, c.ProbeInterval.Duration, probeTimeout, log)
}
