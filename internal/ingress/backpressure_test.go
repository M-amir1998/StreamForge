package ingress

import (
	"context"
	"encoding/json"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// bufferedProducer reports a configurable client-side buffer level.
type bufferedProducer struct {
	broker.Producer
	buffered, capacity atomic.Int64
}

func (p *bufferedProducer) Buffered() int64       { return p.buffered.Load() }
func (p *bufferedProducer) BufferCapacity() int64 { return p.capacity.Load() }

// When the producer buffer is near capacity the gateway rejects explicitly
// (overloaded + Retry-After) before touching the rate limiter or the broker,
// and accepts again once the buffer drains.
func TestProducerBufferBackpressure(t *testing.T) {
	b := memory.New(memory.Config{})
	_ = b.CreateTopic(topics.Raw, 1)
	bp := &bufferedProducer{Producer: b.Producer()}
	bp.capacity.Store(1000)
	bp.buffered.Store(899)
	svc, err := New(Config{RawTopic: topics.Raw}, schema.Builtin(), bp, nil)
	if err != nil {
		t.Fatal(err)
	}
	p := auth.Principal{TenantID: "tenant-a", Scopes: []auth.Scope{auth.ScopeIngest}}
	mk := func(ids ...string) []*event.Submission {
		var out []*event.Submission
		for _, id := range ids {
			var s event.Submission
			_ = json.Unmarshal([]byte(evJSON(id)), &s)
			s.EventTime = time.Now().Add(-time.Minute)
			out = append(out, &s)
		}
		return out
	}
	if res, err := svc.Submit(context.Background(), p, mk("fits"), ""); err != nil || res[0].Outcome != OutcomeAccepted {
		t.Fatalf("below threshold: %v %+v", err, res)
	}
	_, err = svc.Submit(context.Background(), p, mk("x1", "x2"), "") // 899+2 > 900
	var re *RequestError
	if !errors.As(err, &re) || re.Code != CodeOverloaded || re.RetryAfter <= 0 {
		t.Fatalf("expected backpressure rejection, got %v", err)
	}
	if svc.Stats.Backpressured.Load() != 1 || len(b.AllRecords(topics.Raw)) != 1 {
		t.Fatalf("backpressured=%d raw=%d", svc.Stats.Backpressured.Load(), len(b.AllRecords(topics.Raw)))
	}
	bp.buffered.Store(0)
	if res, err := svc.Submit(context.Background(), p, mk("x1", "x2"), ""); err != nil || res[1].Outcome != OutcomeAccepted {
		t.Fatalf("after drain: %v %+v", err, res)
	}
}
