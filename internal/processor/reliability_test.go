package processor

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// A normalized effect the broker refuses permanently becomes a dead letter;
// a dead letter that is itself too large is republished without the original.
func TestOutputRejectedBecomesDeadLetter(t *testing.T) {
	b, p := setup(t)
	b.SetFaults(memory.Faults{ProduceError: func(r *broker.Record) error {
		switch r.Topic {
		case topics.Normalized:
			return broker.ErrRecordTooLarge
		case topics.DLQ:
			if d, err := dlq.Decode(r.Value); err == nil && len(d.Original) > 0 {
				return broker.ErrRecordTooLarge
			}
		}
		return nil
	}})
	recs := []*broker.Record{rawRecord(t, "big-1", 0, true), rawRecord(t, "big-2", 1, true)}
	res, err := p.HandleBatch(context.Background(), recs)
	if err != nil || res.Handled != 2 {
		t.Fatalf("handled %d err %v", res.Handled, err)
	}
	if n := len(b.AllRecords(topics.Normalized)); n != 0 {
		t.Fatalf("normalized %d", n)
	}
	ds := b.AllRecords(topics.DLQ)
	if len(ds) != 2 {
		t.Fatalf("dlq %d", len(ds))
	}
	for _, r := range ds {
		d, err := dlq.Decode(r.Value)
		if err != nil {
			t.Fatal(err)
		}
		if d.ReasonCode != ReasonOutputRejected || !d.OriginalTruncated || len(d.Original) != 0 || d.TenantID != "tenant-a" {
			t.Fatalf("dead letter %+v", d)
		}
	}
	if p.Stats.OutputRejected.Load() != 2 || p.Stats.Terminal.Load() != 2 || p.Stats.Accepted.Load() != 0 {
		t.Fatalf("stats rejected=%d terminal=%d accepted=%d", p.Stats.OutputRejected.Load(), p.Stats.Terminal.Load(), p.Stats.Accepted.Load())
	}
}

// When the DLQ is unavailable the failed record is not reported handled
// (fail closed): its offset cannot be committed, and records before it can.
func TestDLQUnavailableFailsClosed(t *testing.T) {
	b, p := setup(t)
	var down atomic.Bool
	down.Store(true)
	b.SetFaults(memory.Faults{ProduceError: func(r *broker.Record) error {
		if r.Topic == topics.DLQ && down.Load() {
			return broker.ErrUnavailable
		}
		return nil
	}})
	recs := []*broker.Record{rawRecord(t, "ok-1", 0, true), rawRecord(t, "bad-1", 1, false), rawRecord(t, "ok-2", 2, true)}
	res, err := p.HandleBatch(context.Background(), recs)
	if !errors.Is(err, ErrPublish) || res.Handled != 1 {
		t.Fatalf("handled %d err %v", res.Handled, err)
	}
	down.Store(false)
	res, err = p.HandleBatch(context.Background(), recs[res.Handled:])
	if err != nil || res.Handled != 2 {
		t.Fatalf("after recovery handled %d err %v", res.Handled, err)
	}
	if len(b.AllRecords(topics.DLQ)) != 1 {
		t.Fatal("dead letter missing after recovery")
	}
}

func TestDeadLetterCarriesAttempts(t *testing.T) {
	b, p := setup(t)
	first := time.Date(2026, 1, 15, 9, 59, 0, 0, time.UTC)
	ctx := consumer.WithAttempt(context.Background(), 4, first)
	if _, err := p.HandleBatch(ctx, []*broker.Record{rawRecord(t, "bad", 0, false)}); err != nil {
		t.Fatal(err)
	}
	d, err := dlq.Decode(b.AllRecords(topics.DLQ)[0].Value)
	if err != nil {
		t.Fatal(err)
	}
	if d.Attempts != 4 || !d.FirstFailureAt.Equal(first) || !d.LastFailureAt.Equal(t0) {
		t.Fatalf("attempts %d first %s last %s", d.Attempts, d.FirstFailureAt, d.LastFailureAt)
	}
}
