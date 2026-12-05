package loadgen

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

// fakeTarget answers after delay; it rejects invalid kinds like the gateway
// would (payload checks), records concurrency and every event ID it saw.
type fakeTarget struct {
	delay     time.Duration
	result    func(sub *event.Submission) Result
	cur, peak atomic.Int64
	mu        sync.Mutex
	seen      map[string]int
	tenants   map[string]bool
}

func (f *fakeTarget) Submit(ctx context.Context, tenant string, subs []*event.Submission) []Result {
	n := f.cur.Add(1)
	for {
		p := f.peak.Load()
		if n <= p || f.peak.CompareAndSwap(p, n) {
			break
		}
	}
	defer f.cur.Add(-1)
	f.mu.Lock()
	if f.seen == nil {
		f.seen, f.tenants = map[string]int{}, map[string]bool{}
	}
	f.tenants[tenant] = true
	for _, s := range subs {
		f.seen[s.EventID]++
	}
	f.mu.Unlock()
	out := make([]Result, len(subs))
	select {
	case <-time.After(f.delay):
	case <-ctx.Done():
		for i := range out {
			out[i] = Result{Outcome: string(ingress.OutcomeUnknown), Code: "client_error"}
		}
		return out
	}
	for i, s := range subs {
		out[i] = Result{Outcome: string(ingress.OutcomeAccepted)}
		if f.result != nil {
			out[i] = f.result(s)
		}
	}
	return out
}

func baseConfig() Config {
	return Config{Mode: ModeOpen, Shape: ShapeSteady, Rate: 2000, Duration: time.Second, Batch: 10, InFlight: 64,
		RequestTimeout: 5 * time.Second, LateSlack: 20 * time.Millisecond}
}

func spec() workload.Spec {
	s := workload.DefaultSpec()
	s.IDPrefix = "t."
	return s
}

func checkInvariants(t *testing.T, c Counts) {
	t.Helper()
	if c.Scheduled != c.Attempted+c.Shed {
		t.Fatalf("scheduled %d != attempted %d + shed %d", c.Scheduled, c.Attempted, c.Shed)
	}
	var classes, kinds int64
	for _, n := range c.Classes {
		classes += n
	}
	for _, n := range c.Kinds {
		kinds += n
	}
	if classes != c.Attempted || kinds != c.Scheduled {
		t.Fatalf("classes %d, kinds %d for %+v", classes, kinds, c)
	}
}

func TestOpenLoopSendsTheScheduleAndWritesOneOutcomePerEvent(t *testing.T) {
	ft := &fakeTarget{delay: time.Millisecond}
	var out bytes.Buffer
	d, err := New(baseConfig(), spec(), ft, &out)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := d.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, rep.Total)
	// 2000 events/s for 1s in batches of 10: 200 batches.
	if rep.Total.Scheduled != 2000 || rep.Total.Shed != 0 || rep.Total.Classes[ClassAccepted] != 2000 {
		t.Fatalf("%+v", rep.Total)
	}
	if len(ft.tenants) != 2 { // default spec: two tenants, one request per tenant group
		t.Fatalf("tenants %v", ft.tenants)
	}
	lines := 0
	ids := map[string]bool{}
	sc := bufio.NewScanner(&out)
	for sc.Scan() {
		var a struct {
			EventID string `json:"event_id"`
			Outcome string `json:"outcome"`
		}
		if err := json.Unmarshal(sc.Bytes(), &a); err != nil || a.Outcome != "accepted" {
			t.Fatalf("%s: %v", sc.Text(), err)
		}
		ids[a.EventID] = true
		lines++
	}
	if lines != 2000 || len(ids) != len(ft.seen) {
		t.Fatalf("%d outcome lines, %d IDs, %d seen", lines, len(ids), len(ft.seen))
	}
	if rep.Latency.Count != uint64(rep.Total.Requests) || rep.Latency.P50MS < rep.Service.P50MS {
		t.Fatalf("latency %+v service %+v", rep.Latency, rep.Service)
	}
	var tl int64
	for _, s := range rep.Timeline {
		tl += s.Scheduled
	}
	if tl != rep.Total.Scheduled {
		t.Fatalf("timeline %d", tl)
	}
}

// A slow server never makes the generator queue or slow down: requests that
// are due while every slot is busy are shed and counted, the in-flight bound
// holds, and the run ends on time.
func TestOpenLoopShedsInsteadOfQueueing(t *testing.T) {
	ft := &fakeTarget{delay: 300 * time.Millisecond}
	cfg := baseConfig()
	cfg.InFlight = 4
	d, _ := New(cfg, spec(), ft, nil)
	began := time.Now()
	rep, err := d.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	if took := time.Since(began); took > cfg.Duration+cfg.RequestTimeout/5 {
		t.Fatalf("run took %v", took)
	}
	checkInvariants(t, rep.Total)
	if ft.peak.Load() > int64(cfg.InFlight) {
		t.Fatalf("peak concurrency %d", ft.peak.Load())
	}
	if rep.Total.Scheduled != 2000 || rep.Total.Shed < 1500 || rep.Total.Attempted == 0 {
		t.Fatalf("%+v", rep.Total)
	}
	if rep.OfferedRate < 1900 || rep.AttemptedRate > 400 {
		t.Fatalf("offered %.0f attempted %.0f", rep.OfferedRate, rep.AttemptedRate)
	}
}

func TestClosedLoopIsBoundedByWorkers(t *testing.T) {
	ft := &fakeTarget{delay: 5 * time.Millisecond}
	cfg := baseConfig()
	cfg.Mode, cfg.InFlight, cfg.Duration = ModeClosed, 3, 300*time.Millisecond
	d, _ := New(cfg, spec(), ft, nil)
	rep, err := d.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, rep.Total)
	if rep.Total.Shed != 0 || rep.Total.Attempted == 0 || ft.peak.Load() > 3 {
		t.Fatalf("%+v peak %d", rep.Total, ft.peak.Load())
	}
	if rep.StartLag.P99MS > 1 { // closed loop: a request is scheduled when it is sent
		t.Fatalf("start lag %+v", rep.StartLag)
	}
}

func TestWarmupIsExcludedFromTheMeasuredWindow(t *testing.T) {
	ft := &fakeTarget{delay: time.Millisecond}
	cfg := baseConfig()
	cfg.Warmup = 500 * time.Millisecond
	d, _ := New(cfg, spec(), ft, nil)
	rep, _ := d.Run(context.Background())
	checkInvariants(t, rep.Measured)
	if rep.Total.Scheduled != 2000 || rep.Measured.Scheduled != 1000 || rep.MeasuredSeconds != 0.5 || rep.OfferedRate != 2000 {
		t.Fatalf("total %d measured %d (%.2fs, %.0f/s)", rep.Total.Scheduled, rep.Measured.Scheduled, rep.MeasuredSeconds, rep.OfferedRate)
	}
	if rep.Latency.Count != uint64(rep.Measured.Requests) {
		t.Fatalf("latency count %d, measured requests %d", rep.Latency.Count, rep.Measured.Requests)
	}
}

func TestOutcomesAreClassified(t *testing.T) {
	r := func(o ingress.Outcome, code string) Result { return Result{Outcome: string(o), Code: code} }
	for res, want := range map[Result]string{
		r(ingress.OutcomeAccepted, ""):                            ClassAccepted,
		r(ingress.OutcomeRejected, "invalid_field"):               ClassRejected,
		r(ingress.OutcomeRejected, ingress.CodeUnauthenticated):   ClassRejected,
		r(ingress.OutcomeRejected, ingress.CodeRateLimited):       ClassThrottled,
		r(ingress.OutcomeRejected, ingress.CodeOverloaded):        ClassThrottled,
		r(ingress.OutcomeRejected, ingress.CodeBrokerUnavailable): ClassUnavailable,
		r(ingress.OutcomeRejected, ingress.CodeShuttingDown):      ClassUnavailable,
		r(ingress.OutcomeRejected, ingress.CodeOutcomeUnknown):    ClassUnknown,
		r(ingress.OutcomeUnknown, "client_error"):                 ClassUnknown,
	} {
		if got := Classify(res); got != want {
			t.Errorf("%+v: %s, want %s", res, got, want)
		}
	}
	ft := &fakeTarget{delay: time.Millisecond, result: func(s *event.Submission) Result {
		if s.EventType == "inventory.level" {
			return r(ingress.OutcomeRejected, ingress.CodeRateLimited)
		}
		return r(ingress.OutcomeAccepted, "")
	}}
	d, _ := New(baseConfig(), spec(), ft, nil)
	rep, _ := d.Run(context.Background())
	checkInvariants(t, rep.Total)
	if rep.Total.Classes[ClassThrottled] == 0 || rep.Total.Classes[ClassAccepted] == 0 {
		t.Fatalf("%v", rep.Total.Classes)
	}
}

// schedule lists the batch offsets the open loop would use, as runOpen does.
func scheduleOffsets(c *Config, n int) []time.Duration {
	var out []time.Duration
	for t := time.Duration(0); t < c.Duration; t = c.advance(t, n) {
		out = append(out, t)
	}
	return out
}

func TestScheduleIntegratesTheRate(t *testing.T) {
	const batch = 10
	cases := []struct {
		name     string
		cfg      Config
		integral float64 // events the rate function gives over the run
	}{
		{"steady", Config{Shape: ShapeSteady, Rate: 500, Duration: 10 * time.Second}, 5000},
		// The bug fixed here: sampling the rate once at t=0 sent one batch, then waited "forever".
		{"ramp from zero", Config{Shape: ShapeRamp, Rate: 0, PeakRate: 1000, Duration: 10 * time.Second}, 5000},
		{"ramp from one", Config{Shape: ShapeRamp, Rate: 1, PeakRate: 1000, Duration: 10 * time.Second}, 5005},
		{"burst on zero", Config{Shape: ShapeBurst, Rate: 0, PeakRate: 1000, BurstEvery: time.Second, BurstFor: 200 * time.Millisecond, Duration: 10 * time.Second}, 2000},
		{"burst on base", Config{Shape: ShapeBurst, Rate: 10, PeakRate: 1000, BurstEvery: time.Second, BurstFor: 200 * time.Millisecond, Duration: 10 * time.Second}, 2080},
	}
	for _, tc := range cases {
		got := float64(len(scheduleOffsets(&tc.cfg, batch)) * batch)
		// The first batch goes at t=0, so the count may exceed the integral by one batch.
		if got < tc.integral-batch || got > tc.integral+batch {
			t.Errorf("%s: scheduled %v events, rate integral %v", tc.name, got, tc.integral)
		}
	}
}

func TestBurstStartsOnTime(t *testing.T) {
	// Base 10/s with batch 10 used to step one second at a time from t=0, so
	// each burst began up to a base interval late.
	c := Config{Shape: ShapeBurst, Rate: 10, PeakRate: 1000, BurstEvery: time.Second, BurstFor: 200 * time.Millisecond, Duration: 5 * time.Second}
	offs := scheduleOffsets(&c, 10)
	for k := 1; k < 5; k++ {
		burst := time.Duration(k) * time.Second
		inBurst := 0
		first := time.Duration(-1)
		for _, o := range offs {
			if o >= burst && o < burst+c.BurstFor {
				if first < 0 {
					first = o
				}
				inBurst++
			}
		}
		// 1000/s for 200 ms is 200 events, 20 batches; the first within one peak interval (10 ms).
		if first < 0 || first > burst+10*time.Millisecond || inBurst < 19 || inBurst > 21 {
			t.Errorf("burst %d: first batch at %v, %d batches in the burst", k, first, inBurst)
		}
	}
}

func TestShapesAndBounds(t *testing.T) {
	c := Config{Shape: ShapeBurst, Rate: 10, PeakRate: 100, BurstEvery: time.Second, BurstFor: 200 * time.Millisecond, Duration: 10 * time.Second}
	if c.RateAt(100*time.Millisecond) != 100 || c.RateAt(500*time.Millisecond) != 10 || c.RateAt(2100*time.Millisecond) != 100 {
		t.Fatal("burst")
	}
	c = Config{Shape: ShapeRamp, Rate: 0, PeakRate: 100, Duration: 10 * time.Second}
	if c.RateAt(0) != 0 || c.RateAt(5*time.Second) != 50 || c.RateAt(20*time.Second) != 100 {
		t.Fatal("ramp")
	}
	bad := []func(*Config){
		func(c *Config) { c.Mode = "x" },
		func(c *Config) { c.Rate = 0 },
		func(c *Config) { c.Batch = MaxBatch + 1 },
		func(c *Config) { c.InFlight = 0 },
		func(c *Config) { c.Warmup = c.Duration },
		func(c *Config) { c.Rate, c.Duration = 1e6, time.Minute },
		func(c *Config) {
			c.Shape, c.PeakRate, c.BurstEvery, c.BurstFor = ShapeBurst, 10, time.Second, time.Second
		},
	}
	for i, f := range bad {
		c := baseConfig()
		f(&c)
		if c.Validate() == nil {
			t.Errorf("case %d accepted", i)
		}
	}
	// MaxEvents caps a run.
	cfg := baseConfig()
	cfg.MaxEvents = 95
	d, _ := New(cfg, spec(), &fakeTarget{}, nil)
	rep, _ := d.Run(context.Background())
	checkInvariants(t, rep.Total)
	if rep.Total.Scheduled != 95 {
		t.Fatalf("%d scheduled", rep.Total.Scheduled)
	}
}

func TestCancelStopsSchedulingAndCountsInFlightAsUnknown(t *testing.T) {
	ft := &fakeTarget{delay: time.Hour}
	cfg := baseConfig()
	cfg.Duration = 10 * time.Second
	d, _ := New(cfg, spec(), ft, nil)
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	began := time.Now()
	rep, _ := d.Run(ctx)
	if time.Since(began) > 2*time.Second || !rep.Canceled {
		t.Fatalf("took %v canceled %v", time.Since(began), rep.Canceled)
	}
	checkInvariants(t, rep.Total)
	if rep.Total.Classes[ClassUnknown] != rep.Total.Attempted || rep.Total.Attempted == 0 {
		t.Fatalf("%+v", rep.Total)
	}
}

// A stalled generator does not hide latency (coordinated omission): requests
// that should have started during the stall are measured from their scheduled
// time, counted as late starts, and the schedule is caught up, not skipped.
func TestSchedulerStallShowsUpAsLatency(t *testing.T) {
	ft := &fakeTarget{delay: time.Millisecond}
	cfg := baseConfig()
	cfg.InFlight = 512 // the catch-up after the stall is ~120 requests at once
	d, _ := New(cfg, spec(), ft, nil)
	var once sync.Once
	d.stall = func() {
		if time.Since(d.start) > 300*time.Millisecond {
			once.Do(func() { time.Sleep(300 * time.Millisecond) })
		}
	}
	rep, _ := d.Run(context.Background())
	checkInvariants(t, rep.Total)
	if rep.Total.Scheduled != 2000 { // caught up, not skipped
		t.Fatalf("%+v", rep.Total)
	}
	if rep.Latency.MaxMS < 250 || rep.Service.P99MS > 100 || rep.Total.LateStarts < 20 {
		t.Fatalf("latency max %.1fms, service p99 %.1fms, late %d", rep.Latency.MaxMS, rep.Service.P99MS, rep.Total.LateStarts)
	}
}

func TestRecordEventsWritesEveryAttemptedEvent(t *testing.T) {
	ft := &fakeTarget{delay: time.Millisecond}
	var out, events bytes.Buffer
	s := spec()
	s.DuplicateRate, s.LateRate, s.LateBy = 0.05, 0.05, time.Hour
	d, err := New(baseConfig(), s, ft, &out)
	if err != nil {
		t.Fatal(err)
	}
	if err := d.RecordEvents(&events); err != nil {
		t.Fatal(err)
	}
	rep, err := d.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	kinds := map[string]int64{}
	sc := bufio.NewScanner(&events)
	n := int64(0)
	for sc.Scan() {
		var l EventLine
		if err := json.Unmarshal(sc.Bytes(), &l); err != nil || l.Event == nil || l.Tenant == "" || l.Outcome != "accepted" {
			t.Fatalf("%s: %v", sc.Text(), err)
		}
		kinds[l.Kind]++
		n++
	}
	if n != rep.Total.Attempted || kinds["late"] != rep.Total.Kinds["late"] || kinds["duplicate"] != rep.Total.Kinds["duplicate"] || kinds["late"] == 0 {
		t.Fatalf("%d event lines, attempted %d, kinds %v vs %v", n, rep.Total.Attempted, kinds, rep.Total.Kinds)
	}
	d2, _ := New(baseConfig(), s, ft, nil)
	if d2.RecordEvents(&events) == nil {
		t.Fatal("recording events without an outcome file must fail")
	}
}
