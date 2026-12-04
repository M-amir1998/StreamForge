package e2e

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/ratelimit"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

// slowProducer models a slow downstream: every publish call takes delay.
type slowProducer struct {
	inner broker.Producer
	delay time.Duration
}

func (s *slowProducer) Produce(ctx context.Context, recs ...*broker.Record) []broker.ProduceResult {
	t := time.NewTimer(s.delay)
	select {
	case <-t.C:
	case <-ctx.Done():
		t.Stop()
	}
	return s.inner.Produce(ctx, recs...)
}
func (s *slowProducer) Close() {}

// Deterministic overload: producers are faster than workers and the sink is
// slow. Expected behavior, all asserted:
//   - admission throttles (rate-limited / overloaded requests are rejected
//     with Retry-After, counted separately from accepted events);
//   - the backlog accumulates in the broker (lag grows), not in process
//     memory: per-partition pending work stays within the watermark bound;
//   - after the load stops, the lag drains to zero;
//   - every accepted event is accounted for downstream; no rejected event is.
func TestOverloadIsBoundedAndRecovers(t *testing.T) {
	const partitions = 4
	b := newBroker(t, partitions)
	lim, err := ratelimit.New(ratelimit.Config{TenantRate: 20000, TenantBurst: 2000})
	if err != nil {
		t.Fatal(err)
	}
	svc, err := ingress.New(ingress.Config{RawTopic: topics.Raw, MaxBatchEvents: 50, MaxInFlight: 4, PublishTimeout: 2 * time.Second,
		TimePolicy: event.TimePolicy{MaxFutureSkew: time.Hour, MaxPastAge: time.Hour}}, schema.Builtin(), b.Producer(), lim)
	if err != nil {
		t.Fatal(err)
	}
	cfg := consumer.Config{Lanes: 1, MaxBatch: 5, MaxPoll: 50, HighWatermark: 200, LowWatermark: 100}
	m := startMember(t, b, memberOpts{producer: &slowProducer{inner: b.Producer(), delay: 2 * time.Millisecond}, cfg: cfg})

	// Sampler: per-partition pending (process memory) and broker lag.
	var maxPending, maxLag atomic.Int64
	sampleCtx, stopSampling := context.WithCancel(context.Background())
	var sampler sync.WaitGroup
	sampler.Add(1)
	go func() {
		defer sampler.Done()
		tk := time.NewTicker(5 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-sampleCtx.Done():
				return
			case <-tk.C:
			}
			for _, st := range m.rt.Status() {
				if int64(st.Pending) > maxPending.Load() {
					maxPending.Store(int64(st.Pending))
				}
			}
			lag, _ := b.Lag(context.Background(), group, topics.Raw)
			var sum int64
			for _, pl := range lag {
				sum += pl.Lag
			}
			if sum > maxLag.Load() {
				maxLag.Store(sum)
			}
		}
	}()

	// Load: 8 clients submit as fast as they can for a fixed duration.
	p := auth.Principal{Subject: "load", TenantID: "tenant-a", Scopes: []auth.Scope{auth.ScopeIngest}}
	spec := workload.DefaultSpec()
	spec.Tenants, spec.Sources, spec.Start, spec.Step = []string{"tenant-a"}, 16, time.Now().UTC().Add(-time.Minute), time.Millisecond
	var genMu sync.Mutex
	gen, err := workload.New(spec)
	if err != nil {
		t.Fatal(err)
	}
	var accepted sync.Map
	var nAccepted, nRejectedReq, nRejectedEvents atomic.Int64
	loadCtx, stopLoad := context.WithTimeout(context.Background(), 700*time.Millisecond)
	defer stopLoad()
	var clients sync.WaitGroup
	for range 8 {
		clients.Add(1)
		go func() {
			defer clients.Done()
			for loadCtx.Err() == nil {
				subs := make([]*event.Submission, 50)
				genMu.Lock()
				for i := range subs {
					subs[i] = gen.Next().Sub
				}
				genMu.Unlock()
				res, err := svc.Submit(context.Background(), p, subs, "")
				var re *ingress.RequestError
				switch {
				case errors.As(err, &re):
					if re.Code != ingress.CodeRateLimited && re.Code != ingress.CodeOverloaded || re.RetryAfter <= 0 {
						t.Errorf("unexpected rejection %+v", re)
						return
					}
					nRejectedReq.Add(1)
					nRejectedEvents.Add(int64(len(subs)))
				case err != nil:
					t.Errorf("submit: %v", err)
					return
				default:
					for _, r := range res {
						if r.Outcome != ingress.OutcomeAccepted {
							t.Errorf("event not accepted: %+v", r)
							return
						}
						accepted.Store(r.EventID, true)
						nAccepted.Add(1)
					}
				}
			}
		}()
	}
	clients.Wait()
	loadEnd := time.Now()
	t.Logf("load done: accepted=%d", nAccepted.Load())
	done := allCommitted(b, partitions)
	deadline := time.Now().Add(60 * time.Second)
	for !done() {
		if time.Now().After(deadline) {
			for pn := range int32(partitions) {
				tp := broker.TopicPartition{Topic: topics.Raw, Partition: pn}
				t.Logf("p%d committed %d end %d", pn, b.Committed(group, tp), len(b.Records(topics.Raw, pn)))
			}
			t.Logf("status %+v stats handled=%d dispatched=%d polled=%d errors=%d", m.rt.Status(), m.rt.Stats.Handled.Load(), m.rt.Stats.Dispatched.Load(), m.rt.Stats.Polled.Load(), m.rt.Stats.HandlerErrors.Load())
			t.Fatal("backlog not drained")
		}
		time.Sleep(10 * time.Millisecond)
	}
	drain := time.Since(loadEnd)
	stopSampling()
	sampler.Wait()
	m.stop(t, true)

	bound := int64(cfg.HighWatermark + cfg.MaxPoll)
	t.Logf("accepted=%d rejected_requests=%d (events %d) rate_limited=%d overloaded=%d max_pending/partition=%d (bound %d) max_lag=%d drain=%s pauses=%d",
		nAccepted.Load(), nRejectedReq.Load(), nRejectedEvents.Load(), svc.Stats.RateLimited.Load(), svc.Stats.Overloaded.Load(),
		maxPending.Load(), bound, maxLag.Load(), drain.Round(time.Millisecond), m.rt.Stats.Pauses.Load())
	if nRejectedReq.Load() == 0 {
		t.Fatal("admission never throttled although producers outran workers")
	}
	if maxPending.Load() > bound {
		t.Fatalf("process memory unbounded: pending %d > %d", maxPending.Load(), bound)
	}
	if maxLag.Load() <= partitions*bound {
		t.Fatalf("backlog did not build up in the broker (max lag %d); the test did not overload", maxLag.Load())
	}
	if m.rt.Stats.Pauses.Load() == 0 {
		t.Fatal("no partition was paused")
	}
	// Reconciliation: accepted == processed, exactly.
	got := normalizedIDs(t, b)
	var missing int
	accepted.Range(func(k, _ any) bool {
		if got[k.(string)] == 0 {
			missing++
		}
		return true
	})
	if missing > 0 || int64(len(got)) != nAccepted.Load() {
		t.Fatalf("reconciliation: accepted %d, normalized unique %d, missing %d", nAccepted.Load(), len(got), missing)
	}
}
