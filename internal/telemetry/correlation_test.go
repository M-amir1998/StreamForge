package telemetry

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"go.opentelemetry.io/otel/sdk/trace/tracetest"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/retry"
)

type syncBuffer struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuffer) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *syncBuffer) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

type failOnce struct{ calls atomic.Int32 }

func (f *failOnce) Handle(_ context.Context, _ broker.TopicPartition, recs []*broker.Record) (int, error) {
	if f.calls.Add(1) == 1 {
		return 0, errors.New("store unavailable")
	}
	return len(recs), nil
}

// A handler failure is logged with the trace and span of the failed attempt,
// and that span links to the producing span carried in the record header.
func TestHandlerFailureLogCarriesTheAttemptSpan(t *testing.T) {
	rec := tracetest.NewSpanRecorder()
	tr := NewTestTracing(rec, 1)
	b := memory.New(memory.Config{})
	if err := b.CreateTopic("in", 1); err != nil {
		t.Fatal(err)
	}
	pctx, produce := tr.Tracer().Start(context.Background(), "ingest submit")
	p := NewMetrics("ingest", "v").NewProducerMetrics()(b.Producer())
	if res := p.Produce(pctx, &broker.Record{Topic: "in", Key: []byte("k"), Value: []byte("v")}); res[0].Err != nil {
		t.Fatal(res[0].Err)
	}
	produce.End()

	var logs syncBuffer
	h := &failOnce{}
	rt := consumer.New(consumer.Config{MaxPoll: 10, PollWait: 10 * time.Millisecond, CommitInterval: 10 * time.Millisecond,
		Retry: retry.Policy{Initial: time.Millisecond, Max: 2 * time.Millisecond}, Around: ConsumerAround(tr.Tracer(), "processor"),
		Logger: lifecycle.NewLoggerTo(&logs, "processor", "v", "info", 20)}, h,
		func(l broker.GroupListener) (broker.GroupConsumer, error) {
			return b.NewConsumer("g", []string{"in"}, l, memory.ResetEarliest)
		})
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- rt.Run(ctx) }()
	deadline := time.Now().Add(10 * time.Second)
	for b.Committed("g", broker.TopicPartition{Topic: "in"}) != 1 {
		if time.Now().After(deadline) {
			t.Fatal("not committed")
		}
		time.Sleep(5 * time.Millisecond)
	}
	cancel()
	if err := <-done; err != nil {
		t.Fatal(err)
	}

	var failed map[string]any
	for l := range strings.SplitSeq(strings.TrimSpace(logs.String()), "\n") {
		var m map[string]any
		if json.Unmarshal([]byte(l), &m) == nil && m["msg"] == "handler failed; retrying" {
			failed = m
		}
	}
	if failed == nil {
		t.Fatalf("no failure log in %s", logs.String())
	}
	var attempts int
	for _, s := range rec.Ended() {
		if s.Name() != "processor process" {
			continue
		}
		attempts++
		if len(s.Links()) != 1 || s.Links()[0].SpanContext.SpanID() != produce.SpanContext().SpanID() {
			t.Fatalf("links %v", s.Links())
		}
		if s.Status().Description == "store unavailable" &&
			(failed["trace_id"] != s.SpanContext().TraceID().String() || failed["span_id"] != s.SpanContext().SpanID().String()) {
			t.Fatalf("log %v is not correlated with the failed attempt %v", failed, s.SpanContext())
		}
	}
	if attempts != 2 || h.calls.Load() != 2 {
		t.Fatalf("%d attempt spans, %d calls", attempts, h.calls.Load())
	}
}
