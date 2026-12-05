package telemetry

import (
	"context"
	"log/slog"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
)

// LagFunc reports a group's lag on a topic, per partition.
type LagFunc func(ctx context.Context, group, topic string) (map[int32]broker.PartitionLag, error)

// LagProbe observes the consumer lag of group on topic from the broker's
// end offsets and the group's committed offsets. consumer_lag_records is
// the sum over partitions and is reported only when every partition's lag
// is known; consumer_lag_known says whether it is (0 means "unknown", not
// "no lag").
func (m *Metrics) LagProbe(group, topic string, lag LagFunc, every, timeout time.Duration, log *slog.Logger) *Probe {
	return m.Probe("lag_"+group, every, timeout, []ProbeGauge{
		{Name: "consumer_lag_records", Help: "Records between the group's committed offsets and the topic's end offsets, all partitions (absent when unknown).", Labels: []string{"group", "topic"}},
		{Name: "consumer_lag_known", Help: "1 if every partition's lag is known.", Labels: []string{"group", "topic"}},
		{Name: "consumer_lag_partitions", Help: "Partitions of the topic.", Labels: []string{"group", "topic"}},
	}, func(ctx context.Context) ([]Sample, error) {
		ls, err := lag(ctx, group, topic)
		if err != nil {
			return nil, err
		}
		var total int64
		known := 1.0
		for _, l := range ls {
			if l.Lag < 0 {
				known = 0
				continue
			}
			total += l.Lag
		}
		lb := []string{group, topic}
		out := []Sample{{Gauge: "consumer_lag_known", Labels: lb, Value: known}, {Gauge: "consumer_lag_partitions", Labels: lb, Value: float64(len(ls))}}
		if known == 1 {
			out = append(out, Sample{Gauge: "consumer_lag_records", Labels: lb, Value: float64(total)})
		}
		return out, nil
	}, log)
}

// OutboxStatser reports the outbox backlog (state.Outbox does).
type OutboxStatser interface {
	OutboxStats(ctx context.Context) (state.OutboxStats, error)
}

// OutboxProbe observes the transactional outbox backlog.
func (m *Metrics) OutboxProbe(o OutboxStatser, now func() time.Time, every, timeout time.Duration, log *slog.Logger) *Probe {
	return m.Probe("outbox", every, timeout, []ProbeGauge{
		{Name: "outbox_pending_rows", Help: "Unpublished outbox rows, parked ones included."},
		{Name: "outbox_parked_rows", Help: "Outbox rows the broker refused permanently."},
		{Name: "outbox_oldest_pending_seconds", Help: "Age of the oldest unpublished outbox row (0 when none is pending)."},
	}, func(ctx context.Context) ([]Sample, error) {
		st, err := o.OutboxStats(ctx)
		if err != nil {
			return nil, err
		}
		age := 0.0
		if !st.OldestPending.IsZero() {
			age = max(0, now().Sub(st.OldestPending).Seconds())
		}
		return []Sample{{Gauge: "outbox_pending_rows", Value: float64(st.Pending)}, {Gauge: "outbox_parked_rows", Value: float64(st.Parked)},
			{Gauge: "outbox_oldest_pending_seconds", Value: age}}, nil
	}, log)
}

// WatermarkFunc reports a stage's event-time streams.
type WatermarkFunc func(ctx context.Context, stage string) ([]state.StreamMark, error)

// WatermarkProbe observes a stage's event-time state, aggregated over its
// streams (partition and tenant; tenants are never labels):
//   - window_state_open: open windows (window state cardinality);
//   - eventtime_streams: streams, and those with open windows;
//   - eventtime_lag_seconds: wall clock minus the oldest maximum event time
//     among streams with open windows, i.e. how far event time trails real
//     time for the slowest stream still holding windows open (absent when
//     no stream does). With replayed or historical synthetic data this is
//     large by construction; it is meaningful against live traffic.
func (m *Metrics) WatermarkProbe(stage string, marks WatermarkFunc, now func() time.Time, every, timeout time.Duration, log *slog.Logger) *Probe {
	return m.Probe("watermarks", every, timeout, []ProbeGauge{
		{Name: "window_state_open", Help: "Open (not final) windows of the stage.", Labels: []string{"stage"}},
		{Name: "eventtime_streams", Help: "Event-time streams (partition, tenant) by state: all, or with_open_windows.", Labels: []string{"stage", "state"}},
		{Name: "eventtime_lag_seconds", Help: "Wall clock minus the oldest maximum event time among streams with open windows.", Labels: []string{"stage"}},
	}, func(ctx context.Context) ([]Sample, error) {
		ms, err := marks(ctx, stage)
		if err != nil {
			return nil, err
		}
		var open int64
		var withOpen int
		var oldest time.Time
		for _, s := range ms {
			open += s.OpenWindows
			if s.OpenWindows > 0 {
				withOpen++
				if oldest.IsZero() || s.Mark.MaxEventTime.Before(oldest) {
					oldest = s.Mark.MaxEventTime
				}
			}
		}
		out := []Sample{
			{Gauge: "window_state_open", Labels: []string{stage}, Value: float64(open)},
			{Gauge: "eventtime_streams", Labels: []string{stage, "all"}, Value: float64(len(ms))},
			{Gauge: "eventtime_streams", Labels: []string{stage, "with_open_windows"}, Value: float64(withOpen)},
		}
		if withOpen > 0 {
			out = append(out, Sample{Gauge: "eventtime_lag_seconds", Labels: []string{stage}, Value: now().Sub(oldest).Seconds()})
		}
		return out, nil
	}, log)
}
