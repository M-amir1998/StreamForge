// Package loadgen drives synthetic workloads against the ingestion API and
// measures what happened to every scheduled event.
//
// Open loop: requests are scheduled at absolute times from the arrival rate
// (steady, ramp or burst) whether or not earlier requests have returned. At
// most InFlight requests run at once; a request that is due while all slots
// are busy is shed (counted, never queued), so the generator never builds an
// unbounded backlog and never silently slows down. Latency is measured from
// the scheduled time, so a stalled server or generator shows up as latency
// instead of being omitted (coordinated omission); service time from the
// actual send is reported separately, as is the start lag between them.
//
// Closed loop: InFlight workers each send their next request as soon as the
// previous one returns; the offered rate is whatever the system sustains.
//
// Invariants (tested): scheduled = attempted + shed, and every attempted
// event has exactly one outcome class.
package loadgen

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"sync"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

// Result is the outcome of one event in one request.
type Result struct {
	Outcome string // ingress outcome: accepted, rejected, unknown
	Code    string
}

// Target submits one request whose events all belong to tenant.
type Target interface {
	Submit(ctx context.Context, tenant string, subs []*event.Submission) []Result
}

// Outcome classes of attempted events.
const (
	ClassAccepted    = "accepted"
	ClassRejected    = "rejected"    // permanent refusal: invalid input, authentication, size
	ClassThrottled   = "throttled"   // rate limited or overloaded (429)
	ClassUnavailable = "unavailable" // broker unavailable or shutting down (503)
	ClassUnknown     = "unknown"     // outcome not known: timeout, network error, unknown publish result
)

// Classes lists the classes in report order.
var Classes = []string{ClassAccepted, ClassRejected, ClassThrottled, ClassUnavailable, ClassUnknown}

// Classify maps one result to its class.
func Classify(r Result) string {
	switch r.Outcome {
	case string(ingress.OutcomeAccepted):
		return ClassAccepted
	case string(ingress.OutcomeRejected):
		switch r.Code {
		case ingress.CodeRateLimited, ingress.CodeOverloaded:
			return ClassThrottled
		case ingress.CodeBrokerUnavailable, ingress.CodeShuttingDown:
			return ClassUnavailable
		case ingress.CodeOutcomeUnknown:
			return ClassUnknown
		}
		return ClassRejected
	}
	return ClassUnknown
}

func classIndex(c string) int {
	for i, x := range Classes {
		if x == c {
			return i
		}
	}
	return len(Classes) - 1
}

// Modes and shapes.
const (
	ModeOpen    = "open"
	ModeClosed  = "closed"
	ShapeSteady = "steady"
	ShapeRamp   = "ramp"
	ShapeBurst  = "burst"
)

// Config configures a run. Durations include the warm-up.
type Config struct {
	Mode  string `json:"mode"`
	Shape string `json:"shape"`
	// Rate is the open-loop arrival rate in events/s: the steady rate, the
	// start of a ramp, or the base rate between bursts.
	Rate float64 `json:"rate"`
	// PeakRate is the end of a ramp or the rate during a burst.
	PeakRate   float64       `json:"peak_rate,omitempty"`
	BurstEvery time.Duration `json:"burst_every,omitempty"`
	BurstFor   time.Duration `json:"burst_for,omitempty"`
	Duration   time.Duration `json:"duration"`
	// Warmup: requests scheduled before it are sent and counted in the
	// totals, but left out of the measured window (rates, latency).
	Warmup time.Duration `json:"warmup"`
	Batch  int           `json:"batch"`
	// InFlight bounds concurrent requests (open) or is the number of
	// workers (closed).
	InFlight       int           `json:"in_flight"`
	RequestTimeout time.Duration `json:"request_timeout"`
	// LateSlack: a request that starts later than this after its scheduled
	// time counts as a late start (generator or scheduler saturation).
	LateSlack time.Duration `json:"late_slack"`
	// MaxEvents bounds the scheduled events of a run.
	MaxEvents int64 `json:"max_events"`
}

// Bounds.
const (
	MaxRunEvents   = 1_000_000 // the accounting tool's bound on a fixture
	MaxRunDuration = time.Hour
	MaxInFlight    = 1024
	MaxBatch       = 500 // the gateway's default max_batch_events
)

// Validate checks the configuration.
func (c *Config) Validate() error {
	var errs []error
	if c.Mode != ModeOpen && c.Mode != ModeClosed {
		errs = append(errs, fmt.Errorf("mode must be %s or %s", ModeOpen, ModeClosed))
	}
	if c.Mode == ModeOpen {
		switch c.Shape {
		case ShapeSteady:
			if c.Rate <= 0 {
				errs = append(errs, errors.New("rate must be > 0"))
			}
		case ShapeRamp:
			if c.Rate < 0 || c.PeakRate <= 0 {
				errs = append(errs, errors.New("ramp needs rate >= 0 and peak rate > 0"))
			}
		case ShapeBurst:
			if c.Rate < 0 || c.PeakRate <= c.Rate || c.BurstEvery <= 0 || c.BurstFor <= 0 || c.BurstFor >= c.BurstEvery {
				errs = append(errs, errors.New("burst needs peak rate > rate and 0 < burst_for < burst_every"))
			}
		default:
			errs = append(errs, fmt.Errorf("shape must be %s, %s or %s", ShapeSteady, ShapeRamp, ShapeBurst))
		}
		if math.Max(c.Rate, c.PeakRate)*c.Duration.Seconds() > MaxRunEvents*1.0001 && c.MaxEvents == 0 {
			errs = append(errs, fmt.Errorf("the run would schedule more than %d events", MaxRunEvents))
		}
	}
	if c.Duration <= 0 || c.Duration > MaxRunDuration || c.Warmup < 0 || c.Warmup >= c.Duration {
		errs = append(errs, fmt.Errorf("duration must be in (0,%v] and warm-up in [0,duration)", MaxRunDuration))
	}
	if c.Batch < 1 || c.Batch > MaxBatch {
		errs = append(errs, fmt.Errorf("batch must be in [1,%d]", MaxBatch))
	}
	if c.InFlight < 1 || c.InFlight > MaxInFlight {
		errs = append(errs, fmt.Errorf("in-flight must be in [1,%d]", MaxInFlight))
	}
	if c.RequestTimeout <= 0 || c.LateSlack <= 0 {
		errs = append(errs, errors.New("request timeout and late slack must be > 0"))
	}
	if c.MaxEvents < 0 || c.MaxEvents > MaxRunEvents {
		errs = append(errs, fmt.Errorf("max events must be in [0,%d]", MaxRunEvents))
	}
	return errors.Join(errs...)
}

// RateAt is the open-loop arrival rate at offset t into the run.
func (c *Config) RateAt(t time.Duration) float64 {
	switch c.Shape {
	case ShapeRamp:
		return c.Rate + (c.PeakRate-c.Rate)*min(t.Seconds()/c.Duration.Seconds(), 1)
	case ShapeBurst:
		if t%c.BurstEvery < c.BurstFor {
			return c.PeakRate
		}
	}
	return c.Rate
}

// rampStep is the integration step for a ramp; the midpoint rule is exact for
// a linear rate, so the step only bounds where the ramp ends mid-step.
const rampStep = time.Millisecond

// advance returns the offset at which n more events have arrived after
// offset t, integrating RateAt (not sampling it once): a ramp from zero or a
// burst that starts between two base-rate batches is followed as it happens.
// It returns c.Duration when the n events do not arrive before the end.
func (c *Config) advance(t time.Duration, n int) time.Duration {
	need := float64(n)
	for t < c.Duration {
		var segEnd time.Duration
		var rate float64
		switch c.Shape {
		case ShapeRamp:
			segEnd = t + rampStep
			rate = c.RateAt(t + rampStep/2)
		case ShapeBurst:
			start := t - t%c.BurstEvery
			if t%c.BurstEvery < c.BurstFor {
				segEnd = start + c.BurstFor
			} else {
				segEnd = start + c.BurstEvery
			}
			rate = c.RateAt(t)
		default:
			return t + time.Duration(need/c.Rate*float64(time.Second))
		}
		segEnd = min(segEnd, c.Duration)
		if got := rate * (segEnd - t).Seconds(); rate > 0 && got >= need {
			return t + time.Duration(need/rate*float64(time.Second))
		} else if rate > 0 {
			need -= got
		}
		t = segEnd
	}
	return c.Duration
}

// counters are event counts unless named otherwise.
type counters struct {
	scheduled, attempted, shed atomic.Int64
	requests, lateStarts       atomic.Int64 // requests
	classes                    [5]atomic.Int64
	kinds                      [workload.NumKinds]atomic.Int64 // generated items by kind (attempted or shed)
	bytes                      atomic.Int64                    // JSON size of attempted events
}

// Counts is the serializable form of counters.
type Counts struct {
	Scheduled  int64            `json:"scheduled_events"`
	Attempted  int64            `json:"attempted_events"`
	Shed       int64            `json:"shed_events"`
	Requests   int64            `json:"requests"`
	LateStarts int64            `json:"late_start_requests"`
	Classes    map[string]int64 `json:"classes"`
	Kinds      map[string]int64 `json:"generated_kinds"`
	MeanBytes  float64          `json:"mean_event_bytes"`
}

func (c *counters) snapshot() Counts {
	out := Counts{Scheduled: c.scheduled.Load(), Attempted: c.attempted.Load(), Shed: c.shed.Load(),
		Requests: c.requests.Load(), LateStarts: c.lateStarts.Load(), Classes: map[string]int64{}, Kinds: map[string]int64{}}
	for i, name := range Classes {
		out.Classes[name] = c.classes[i].Load()
	}
	for k := range c.kinds {
		out.Kinds[workload.Kind(k).String()] = c.kinds[k].Load()
	}
	if out.Attempted > 0 {
		out.MeanBytes = float64(c.bytes.Load()) / float64(out.Attempted)
	}
	return out
}

// Second is one second of the run, by scheduled time (open) or send time
// (closed), counted in events.
type Second struct {
	Second      int   `json:"second"`
	Scheduled   int64 `json:"scheduled"`
	Attempted   int64 `json:"attempted"`
	Shed        int64 `json:"shed"`
	Accepted    int64 `json:"accepted"`
	Rejected    int64 `json:"rejected"`
	Throttled   int64 `json:"throttled"`
	Unavailable int64 `json:"unavailable"`
	Unknown     int64 `json:"unknown"`
}

type slot struct {
	scheduled, attempted, shed atomic.Int64
	classes                    [5]atomic.Int64
}

// Report is the result of a run.
type Report struct {
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished"`
	// Total covers the whole run; Measured only requests scheduled after the warm-up.
	Total    Counts `json:"total"`
	Measured Counts `json:"measured"`
	// MeasuredSeconds is the length of the measured window of the schedule.
	MeasuredSeconds float64 `json:"measured_seconds"`
	// Rates over the measured window, events/s.
	OfferedRate   float64 `json:"offered_rate"`
	AttemptedRate float64 `json:"attempted_rate"`
	AcceptedRate  float64 `json:"accepted_rate"`
	// Latency per request from its scheduled time to the response (includes
	// any start lag); Service from the send; StartLag between the two.
	Latency  Summary `json:"latency"`
	Service  Summary `json:"service_time"`
	StartLag Summary `json:"start_lag"`
	Timeline []Second
	Canceled bool `json:"canceled,omitempty"`
}

// Driver runs one configuration.
type Driver struct {
	cfg    Config
	target Target
	gen    *workload.Generator
	genMu  sync.Mutex
	out    *outcomeWriter

	start, warmEnd   time.Time
	total, measured  counters
	latency, service Histogram
	startLag         Histogram
	timeline         []slot

	stall func() // test hook: runs in the open-loop scheduler before each dispatch round
}

// New returns a driver. outcomes, if not nil, receives one JSON line per
// attempted event ({event_id, outcome, code}, the accounting input format).
func New(cfg Config, spec workload.Spec, target Target, outcomes io.Writer) (*Driver, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if cfg.MaxEvents == 0 {
		cfg.MaxEvents = MaxRunEvents
	}
	gen, err := workload.New(spec)
	if err != nil {
		return nil, err
	}
	d := &Driver{cfg: cfg, target: target, gen: gen,
		timeline: make([]slot, int(math.Ceil(cfg.Duration.Seconds()))+1)}
	if outcomes != nil {
		d.out = &outcomeWriter{w: bufio.NewWriterSize(outcomes, 64<<10)}
	}
	return d, nil
}

type outcomeWriter struct {
	mu     sync.Mutex
	w      *bufio.Writer
	events *bufio.Writer // optional: every attempted event as sent (RecordEvents)
	err    error
}

// EventLine is one line of the events file (RecordEvents): an attempted
// event as sent, its tenant, its workload kind and its outcome.
type EventLine struct {
	Tenant  string            `json:"tenant"`
	Kind    string            `json:"kind"`
	Outcome string            `json:"outcome"`
	Event   *event.Submission `json:"event"`
}

func (o *outcomeWriter) write(items []workload.Item, res []Result) {
	o.mu.Lock()
	defer o.mu.Unlock()
	for i, it := range items {
		if o.err != nil {
			return
		}
		b, _ := json.Marshal(struct {
			EventID string `json:"event_id"`
			Outcome string `json:"outcome"`
			Code    string `json:"code,omitempty"`
		}{it.Sub.EventID, res[i].Outcome, res[i].Code})
		_, o.err = o.w.Write(append(b, '\n'))
		if o.events != nil && o.err == nil {
			b, _ = json.Marshal(EventLine{Tenant: it.Tenant, Kind: it.Kind.String(), Outcome: res[i].Outcome, Event: it.Sub})
			_, o.err = o.events.Write(append(b, '\n'))
		}
	}
}

// RecordEvents also writes every attempted event to w (one EventLine per
// line), for an independent oracle. It needs an outcome writer (New with a
// non-nil outcomes) and must be called before Run.
func (d *Driver) RecordEvents(w io.Writer) error {
	if d.out == nil {
		return errors.New("loadgen: recording events needs the outcome file")
	}
	d.out.events = bufio.NewWriterSize(w, 64<<10)
	return nil
}

// Run executes the workload. Cancelling ctx stops scheduling; in-flight
// requests are cancelled and their events count as unknown.
func (d *Driver) Run(ctx context.Context) (*Report, error) {
	d.start = time.Now()
	d.warmEnd = d.start.Add(d.cfg.Warmup)
	if d.cfg.Mode == ModeOpen {
		d.runOpen(ctx)
	} else {
		d.runClosed(ctx)
	}
	rep := &Report{Started: d.start.UTC(), Finished: time.Now().UTC(), Total: d.total.snapshot(), Measured: d.measured.snapshot(),
		MeasuredSeconds: (d.cfg.Duration - d.cfg.Warmup).Seconds(), Canceled: ctx.Err() != nil,
		Latency: d.latency.Summarize(true), Service: d.service.Summarize(true), StartLag: d.startLag.Summarize(true)}
	if s := rep.MeasuredSeconds; s > 0 {
		rep.OfferedRate = float64(rep.Measured.Scheduled) / s
		rep.AttemptedRate = float64(rep.Measured.Attempted) / s
		rep.AcceptedRate = float64(rep.Measured.Classes[ClassAccepted]) / s
	}
	for i := range d.timeline {
		s := &d.timeline[i]
		rep.Timeline = append(rep.Timeline, Second{Second: i, Scheduled: s.scheduled.Load(), Attempted: s.attempted.Load(), Shed: s.shed.Load(),
			Accepted: s.classes[0].Load(), Rejected: s.classes[1].Load(), Throttled: s.classes[2].Load(),
			Unavailable: s.classes[3].Load(), Unknown: s.classes[4].Load()})
	}
	if d.out != nil {
		d.out.mu.Lock()
		err := errors.Join(d.out.err, d.out.w.Flush())
		if d.out.events != nil {
			err = errors.Join(err, d.out.events.Flush())
		}
		d.out.mu.Unlock()
		if err != nil {
			return rep, fmt.Errorf("loadgen: writing outcomes: %w", err)
		}
	}
	return rep, nil
}

// batch generates up to n items with nominal event time at and groups them
// by tenant (a request carries one tenant's events).
func (d *Driver) batch(n int, at time.Time) [][]workload.Item {
	d.genMu.Lock()
	defer d.genMu.Unlock()
	var order []string
	groups := map[string][]workload.Item{}
	for range n {
		it := d.gen.NextAt(at)
		if _, ok := groups[it.Tenant]; !ok {
			order = append(order, it.Tenant)
		}
		groups[it.Tenant] = append(groups[it.Tenant], it)
	}
	out := make([][]workload.Item, 0, len(order))
	for _, t := range order {
		out = append(out, groups[t])
	}
	return out
}

func (d *Driver) slotOf(t time.Time) *slot {
	i := int(t.Sub(d.start) / time.Second)
	return &d.timeline[min(max(i, 0), len(d.timeline)-1)]
}

// schedule counts items as scheduled at sched.
func (d *Driver) schedule(items []workload.Item, sched time.Time) {
	n := int64(len(items))
	d.total.scheduled.Add(n)
	if !sched.Before(d.warmEnd) {
		d.measured.scheduled.Add(n)
	}
	d.slotOf(sched).scheduled.Add(n)
}

func (d *Driver) shed(items []workload.Item, sched time.Time) {
	n := int64(len(items))
	for _, c := range d.counters(sched) {
		c.shed.Add(n)
		for _, it := range items {
			c.kinds[it.Kind].Add(1)
		}
	}
	d.slotOf(sched).shed.Add(n)
}

func (d *Driver) counters(sched time.Time) []*counters {
	if sched.Before(d.warmEnd) {
		return []*counters{&d.total}
	}
	return []*counters{&d.total, &d.measured}
}

// send makes one request and records it.
func (d *Driver) send(ctx context.Context, items []workload.Item, sched time.Time) {
	subs := make([]*event.Submission, len(items))
	var bytes int64
	for i, it := range items {
		subs[i] = it.Sub
		b, _ := json.Marshal(it.Sub)
		bytes += int64(len(b))
	}
	began := time.Now()
	rctx, cancel := context.WithTimeout(ctx, d.cfg.RequestTimeout)
	res := d.target.Submit(rctx, items[0].Tenant, subs)
	cancel()
	done := time.Now()
	if len(res) != len(subs) { // a broken target: nothing is known about these events
		res = make([]Result, len(subs))
		for i := range res {
			res[i] = Result{Outcome: string(ingress.OutcomeUnknown), Code: "client_error"}
		}
	}
	measured := !sched.Before(d.warmEnd)
	late := began.Sub(sched) > d.cfg.LateSlack
	sl := d.slotOf(sched)
	for _, c := range d.counters(sched) {
		c.requests.Add(1)
		c.attempted.Add(int64(len(subs)))
		c.bytes.Add(bytes)
		if late {
			c.lateStarts.Add(1)
		}
		for i, it := range items {
			c.kinds[it.Kind].Add(1)
			c.classes[classIndex(Classify(res[i]))].Add(1)
		}
	}
	sl.attempted.Add(int64(len(subs)))
	for i := range items {
		sl.classes[classIndex(Classify(res[i]))].Add(1)
	}
	if measured {
		d.latency.Record(done.Sub(sched))
		d.service.Record(done.Sub(began))
		d.startLag.Record(began.Sub(sched))
	}
	if d.out != nil {
		d.out.write(items, res)
	}
}

func (d *Driver) remaining() int64 { return d.cfg.MaxEvents - d.total.scheduled.Load() }

func (d *Driver) runOpen(ctx context.Context) {
	end := d.start.Add(d.cfg.Duration)
	sem := make(chan struct{}, d.cfg.InFlight)
	var wg sync.WaitGroup
	due := d.start
	timer := time.NewTimer(0)
	defer timer.Stop()
	<-timer.C
	for due.Before(end) && ctx.Err() == nil && d.remaining() > 0 {
		if d.stall != nil {
			d.stall()
		}
		now := time.Now()
		for !due.After(now) && due.Before(end) && d.remaining() > 0 {
			n := int(min(int64(d.cfg.Batch), d.remaining()))
			for _, items := range d.batch(n, due) {
				d.schedule(items, due)
				select {
				case sem <- struct{}{}:
					wg.Add(1)
					go func(items []workload.Item, sched time.Time) {
						defer func() { <-sem; wg.Done() }()
						d.send(ctx, items, sched)
					}(items, due)
				default:
					d.shed(items, due)
				}
			}
			due = d.start.Add(d.cfg.advance(due.Sub(d.start), n))
		}
		if wait := time.Until(due); wait > 0 && due.Before(end) {
			timer.Reset(wait)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.C:
			}
		}
	}
	wg.Wait()
}

func (d *Driver) runClosed(ctx context.Context) {
	end := d.start.Add(d.cfg.Duration)
	var wg sync.WaitGroup
	var budget atomic.Int64
	budget.Store(d.cfg.MaxEvents)
	for range d.cfg.InFlight {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for ctx.Err() == nil {
				now := time.Now()
				if !now.Before(end) {
					return
				}
				n := int64(d.cfg.Batch)
				if left := budget.Add(-n); left < 0 {
					n += left
					if n <= 0 {
						return
					}
				}
				for _, items := range d.batch(int(n), now) {
					at := time.Now() // closed loop: a request is scheduled when it is sent
					d.schedule(items, at)
					d.send(ctx, items, at)
				}
			}
		}()
	}
	wg.Wait()
}
