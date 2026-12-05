package telemetry

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// samples gathers the registry into "name{k=v,...}" → value (labels in
// name order), histograms as their _count.
func samples(t *testing.T, m *Metrics) map[string]float64 {
	t.Helper()
	mfs, err := m.Registry().Gather()
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]float64{}
	for _, mf := range mfs {
		for _, mt := range mf.GetMetric() {
			var ls []string
			for _, l := range mt.GetLabel() {
				ls = append(ls, l.GetName()+"="+l.GetValue())
			}
			slices.Sort(ls)
			key := mf.GetName()
			if len(ls) > 0 {
				key += "{" + strings.Join(ls, ",") + "}"
			}
			switch {
			case mt.Counter != nil:
				out[key] = mt.Counter.GetValue()
			case mt.Gauge != nil:
				out[key] = mt.Gauge.GetValue()
			case mt.Histogram != nil:
				out[key+"_count"] = float64(mt.Histogram.GetSampleCount())
			}
		}
	}
	return out
}

func TestCountersReadTheAtomics(t *testing.T) {
	m := NewMetrics("svc", "v1")
	var a, b, c atomic.Int64
	m.Counters("things_total", "Things.", "outcome", map[string]*atomic.Int64{"ok": &a, "bad": &b})
	m.Counters("plain_total", "Plain.", "", map[string]*atomic.Int64{"": &c})
	a.Add(3)
	b.Add(1)
	c.Add(7)
	s := samples(t, m)
	if s["streamforge_things_total{outcome=ok}"] != 3 || s["streamforge_things_total{outcome=bad}"] != 1 || s["streamforge_plain_total"] != 7 ||
		s["streamforge_build_info{service=svc,version=v1}"] != 1 {
		t.Fatalf("%v", s)
	}
	a.Add(2) // read at scrape time, never copied
	if samples(t, m)["streamforge_things_total{outcome=ok}"] != 5 {
		t.Fatal("counter not live")
	}
	if _, ok := s["go_goroutines"]; !ok {
		t.Fatal("no Go runtime metrics")
	}
	// Two registries in one process do not collide.
	NewMetrics("svc", "v1").Counters("things_total", "Things.", "outcome", map[string]*atomic.Int64{"ok": &a})
}

func TestLagProbeNeverInventsAValue(t *testing.T) {
	m := NewMetrics("svc", "v1")
	lags := map[int32]broker.PartitionLag{0: {Lag: 3}, 1: {Lag: 4}}
	fail := false
	p := m.LagProbe("g", "t", func(context.Context, string, string) (map[int32]broker.PartitionLag, error) {
		if fail {
			return nil, errors.New("broker down")
		}
		return lags, nil
	}, time.Hour, time.Second, nil)
	// Never observed: no lag sample, no age, up 0.
	s := samples(t, m)
	if _, ok := s["streamforge_consumer_lag_records{group=g,topic=t}"]; ok || s["streamforge_probe_up{probe=lag_g}"] != 0 {
		t.Fatalf("unobserved probe reported %v", s)
	}
	if _, ok := s["streamforge_probe_age_seconds{probe=lag_g}"]; ok {
		t.Fatal("age without an observation")
	}
	p.Once(context.Background())
	s = samples(t, m)
	if s["streamforge_consumer_lag_records{group=g,topic=t}"] != 7 || s["streamforge_consumer_lag_known{group=g,topic=t}"] != 1 ||
		s["streamforge_consumer_lag_partitions{group=g,topic=t}"] != 2 || s["streamforge_probe_up{probe=lag_g}"] != 1 {
		t.Fatalf("%v", s)
	}
	// One partition unknown: the sum is not reported, "known" says why.
	lags[1] = broker.PartitionLag{Lag: -1}
	p.Once(context.Background())
	s = samples(t, m)
	if _, ok := s["streamforge_consumer_lag_records{group=g,topic=t}"]; ok || s["streamforge_consumer_lag_known{group=g,topic=t}"] != 0 {
		t.Fatalf("unknown lag reported as a value: %v", s)
	}
	// A failed observation keeps the last values, flags up=0, counts, and
	// the age keeps growing.
	lags[1] = broker.PartitionLag{Lag: 0}
	p.Once(context.Background())
	base := time.Now()
	p.now = func() time.Time { return base.Add(time.Minute) }
	fail = true
	p.Once(context.Background())
	s = samples(t, m)
	if s["streamforge_probe_up{probe=lag_g}"] != 0 || s["streamforge_probe_failures_total{probe=lag_g}"] != 1 ||
		s["streamforge_consumer_lag_records{group=g,topic=t}"] != 3 || s["streamforge_probe_age_seconds{probe=lag_g}"] < 59 {
		t.Fatalf("failure: %v", s)
	}
}

type outboxStub struct{ st state.OutboxStats }

func (o outboxStub) OutboxStats(context.Context) (state.OutboxStats, error) { return o.st, nil }

func TestOutboxAndWatermarkProbes(t *testing.T) {
	m2 := NewMetrics("svc", "v1")
	now := time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }
	ob := m2.OutboxProbe(outboxStub{state.OutboxStats{Pending: 5, Parked: 1, OldestPending: now.Add(-90 * time.Second)}}, clock, time.Hour, time.Second, nil)
	ob.Once(context.Background())
	wp := m2.WatermarkProbe("agg", func(context.Context, string) ([]state.StreamMark, error) {
		return []state.StreamMark{
			{OpenWindows: 3, Mark: mark(now.Add(-10 * time.Second))},
			{OpenWindows: 2, Mark: mark(now.Add(-40 * time.Second))},
			{OpenWindows: 0, Mark: mark(now.Add(-time.Hour))}, // idle: no open windows, not the slowest
		}, nil
	}, clock, time.Hour, time.Second, nil)
	wp.Once(context.Background())
	s := samples(t, m2)
	if s["streamforge_outbox_pending_rows"] != 5 || s["streamforge_outbox_parked_rows"] != 1 || s["streamforge_outbox_oldest_pending_seconds"] != 90 ||
		s["streamforge_window_state_open{stage=agg}"] != 5 || s["streamforge_eventtime_streams{stage=agg,state=all}"] != 3 ||
		s["streamforge_eventtime_streams{stage=agg,state=with_open_windows}"] != 2 || s["streamforge_eventtime_lag_seconds{stage=agg}"] != 40 {
		t.Fatalf("%v", s)
	}
}

func TestHTTPLabelsAreRoutePatterns(t *testing.T) {
	m := NewMetrics("svc", "v1")
	mux := http.NewServeMux()
	mux.HandleFunc("GET /v1/things/{id}", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.ReadAll(r.Body)
		w.WriteHeader(http.StatusTeapot)
		_, _ = w.Write([]byte("hello"))
	})
	h := m.NewHTTP().Wrap("api", mux)
	for _, path := range []string{"/v1/things/tenant-a-secret", "/v1/things/b", "/nope/x"} {
		h.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodGet, path, strings.NewReader("body")))
	}
	s := samples(t, m)
	if s["streamforge_http_requests_total{code=418,route=GET /v1/things/{id},server=api}"] != 2 ||
		s["streamforge_http_requests_total{code=404,route=unmatched,server=api}"] != 1 ||
		s["streamforge_http_request_duration_seconds{route=GET /v1/things/{id},server=api}_count"] != 2 {
		t.Fatalf("%v", s)
	}
	for k := range s {
		if strings.Contains(k, "tenant-a-secret") || strings.Contains(k, "/nope") {
			t.Fatalf("raw path in a label: %s", k)
		}
	}
}

type stubProducer struct{ errs []error }

func (p *stubProducer) Produce(_ context.Context, recs ...*broker.Record) []broker.ProduceResult {
	out := make([]broker.ProduceResult, len(recs))
	for i := range recs {
		out[i].Err = p.errs[i]
	}
	return out
}
func (p *stubProducer) Close()                {}
func (p *stubProducer) Buffered() int64       { return 2 }
func (p *stubProducer) BufferCapacity() int64 { return 10 }

func TestProducerOutcomes(t *testing.T) {
	m := NewMetrics("svc", "v1")
	wrap := m.NewProducerMetrics()
	p := wrap(&stubProducer{errs: []error{nil, broker.ErrAmbiguous, errors.New("too large")}})
	if br, ok := p.(broker.BufferReporter); !ok || br.BufferCapacity() != 10 {
		t.Fatal("buffer reporting lost by the wrapper")
	}
	p.Produce(context.Background(), &broker.Record{Topic: "a"}, &broker.Record{Topic: "a"}, &broker.Record{Topic: "b"})
	s := samples(t, m)
	if s["streamforge_broker_produce_records_total{outcome=ok,topic=a}"] != 1 || s["streamforge_broker_produce_records_total{outcome=ambiguous,topic=a}"] != 1 ||
		s["streamforge_broker_produce_records_total{outcome=error,topic=b}"] != 1 || s["streamforge_broker_produce_duration_seconds{outcome=error}_count"] != 1 {
		t.Fatalf("%v", s)
	}
	if _, ok := wrap(&plainProducer{}).(broker.BufferReporter); ok {
		t.Fatal("wrapper invents buffer reporting")
	}
}

type plainProducer struct{}

func (plainProducer) Produce(context.Context, ...*broker.Record) []broker.ProduceResult { return nil }
func (plainProducer) Close()                                                            {}

func mark(t time.Time) window.Mark { return window.Mark{MaxEventTime: t} }

func TestDiskProbeReportsFreeAgainstReserve(t *testing.T) {
	m := NewMetrics("svc", "v1")
	free, fail := uint64(70), false
	p := m.DiskProbe(func() (uint64, uint64, error) {
		if fail {
			return 0, 0, errors.New("statfs failed")
		}
		return free, 100, nil
	}, 30, time.Hour, time.Second, nil)
	p.Once(context.Background())
	s := samples(t, m)
	if s["streamforge_disk_free_bytes"] != 70 || s["streamforge_disk_total_bytes"] != 100 || s["streamforge_disk_reserve_bytes"] != 30 ||
		s["streamforge_probe_up{probe=disk}"] != 1 {
		t.Fatalf("%v", s)
	}
	fail = true
	p.Once(context.Background())
	s = samples(t, m)
	if s["streamforge_probe_up{probe=disk}"] != 0 || s["streamforge_disk_free_bytes"] != 70 {
		t.Fatalf("a failed observation must keep the last value and report probe_up 0: %v", s)
	}
}
