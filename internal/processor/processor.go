// Package processor binds the pure pipeline to broker side effects.
//
// For each input record the processor publishes exactly one durable effect
// (normalized output, DLQ record, or quarantine record) or none (FILTERED) and
// reports how many records, from the start of the batch, are safe to commit.
// A record is safe to commit only after its effect was acknowledged by the
// broker. Effects may be published more than once (e.g. after a crash before
// commit); outputs carry deterministic IDs so downstream stages deduplicate.
package processor

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Stage name used in DLQ records.
const Stage = "processor"

// Stats are cumulative counters (exported to metrics in the observability milestone).
type Stats struct {
	Received, Accepted, Filtered, Rejected, Terminal, Quarantined, PublishFailures atomic.Int64
	// OutputRejected counts effects the broker permanently refused (e.g. too
	// large) that were dead-lettered instead.
	OutputRejected atomic.Int64
}

// Processor handles batches of raw records.
type Processor struct {
	pipe     *pipeline.Pipeline
	producer broker.Producer
	now      func() time.Time
	Stats    Stats
}

// New returns a processor. now may be nil (time.Now).
func New(p *pipeline.Pipeline, prod broker.Producer, now func() time.Time) *Processor {
	if now == nil {
		now = time.Now
	}
	return &Processor{pipe: p, producer: prod, now: now}
}

// ErrPublish marks a failed (possibly ambiguous) publication of an effect.
var ErrPublish = errors.New("processor: effect not acknowledged")

// Result describes a batch outcome.
type Result struct {
	// Handled is the length of the prefix of the batch whose effects are
	// acknowledged; records[Handled:] must be retried and must not be committed.
	Handled  int
	Outcomes []pipeline.Outcome
}

// HandleBatch processes records (which must all come from one partition, in
// offset order) and publishes their effects in one produce call.
//
// Failure policy:
//   - an effect the broker refuses permanently for that record (too large)
//     is replaced by a dead letter with reason output_rejected; a dead letter
//     that is itself too large is republished without the embedded original;
//   - any other publish failure (broker unavailable, timeout, ambiguous ack)
//     stops at that record: the prefix before it is reported handled and the
//     caller retries the rest. The processor never skips a record whose effect
//     was not acknowledged (fail closed).
func (p *Processor) HandleBatch(ctx context.Context, recs []*broker.Record) (Result, error) {
	res := Result{Outcomes: make([]pipeline.Outcome, len(recs))}
	out := make([]*broker.Record, 0, len(recs))
	effectOf := make([]int, len(recs)) // index into out, or -1 when no effect
	for i, r := range recs {
		p.Stats.Received.Add(1)
		o := p.pipe.Process(r.Value, pipeline.Lineage{SourceTopic: r.Topic, SourcePartition: r.Partition, SourceOffset: r.Offset, ReplayID: replayID(r)})
		res.Outcomes[i] = o
		effectOf[i] = -1
		rec, err := p.effect(ctx, r, o)
		if err != nil {
			return res, fmt.Errorf("processor: build effect for %s[%d]@%d: %w", r.Topic, r.Partition, r.Offset, err)
		}
		if rec != nil {
			effectOf[i] = len(out)
			out = append(out, rec)
		}
	}
	var results []broker.ProduceResult
	if len(out) > 0 {
		results = p.producer.Produce(ctx, out...)
	}
	for i := range recs {
		if j := effectOf[i]; j >= 0 && results[j].Err != nil {
			err := results[j].Err
			if errors.Is(err, broker.ErrRecordTooLarge) && !broker.IsAmbiguous(err) {
				o, ferr := p.deadLetterRejected(ctx, recs[i], res.Outcomes[i], out[j], err)
				if ferr == nil {
					res.Outcomes[i] = o
					p.count(o)
					res.Handled = i + 1
					continue
				}
				err = ferr
			}
			p.Stats.PublishFailures.Add(1)
			return res, fmt.Errorf("%w: %s[%d]@%d: %w", ErrPublish, recs[i].Topic, recs[i].Partition, recs[i].Offset, err)
		}
		p.count(res.Outcomes[i])
		res.Handled = i + 1
	}
	return res, nil
}

// deadLetterRejected publishes a dead letter for a record whose effect the
// broker refused permanently.
func (p *Processor) deadLetterRejected(ctx context.Context, in *broker.Record, o pipeline.Outcome, effect *broker.Record, cause error) (pipeline.Outcome, error) {
	if effect.Topic == topics.DLQ || effect.Topic == topics.Quarantine {
		// The dead letter itself was too large: drop the embedded original.
		d, err := dlq.Decode(effect.Value)
		if err != nil {
			return o, err
		}
		d.Original, d.OriginalBase64, d.OriginalTruncated = nil, nil, true
		v, err := d.Encode()
		if err != nil {
			return o, err
		}
		return o, p.publishOne(ctx, &broker.Record{Topic: effect.Topic, Key: effect.Key, Value: v})
	}
	p.Stats.OutputRejected.Add(1)
	dl := pipeline.Outcome{Disposition: pipeline.TerminalError, Reason: ReasonOutputRejected,
		Detail: fmt.Sprintf("%s rejected the effect: %v", effect.Topic, cause), Envelope: o.Envelope}
	rec, err := p.effect(ctx, in, dl)
	if err != nil {
		return o, err
	}
	if err := p.publishOne(ctx, rec); err != nil {
		if errors.Is(err, broker.ErrRecordTooLarge) && !broker.IsAmbiguous(err) {
			return p.deadLetterRejected(ctx, in, dl, rec, err)
		}
		return o, err
	}
	return dl, nil
}

func (p *Processor) publishOne(ctx context.Context, r *broker.Record) error {
	return p.producer.Produce(ctx, r)[0].Err
}

// ReasonOutputRejected marks dead letters whose normalized output the broker refused.
const ReasonOutputRejected = "output_rejected"

func (p *Processor) count(o pipeline.Outcome) {
	switch o.Disposition {
	case pipeline.Accepted:
		p.Stats.Accepted.Add(1)
	case pipeline.Filtered:
		p.Stats.Filtered.Add(1)
	case pipeline.Rejected:
		p.Stats.Rejected.Add(1)
	case pipeline.TerminalError:
		if o.Envelope == nil {
			p.Stats.Quarantined.Add(1)
		} else {
			p.Stats.Terminal.Add(1)
		}
	}
}

// replayID extracts the replay attempt ID header set by the replay tool.
func replayID(r *broker.Record) string {
	if v, ok := r.HeaderValue("sf-replay-id"); ok && len(v) <= 64 {
		return string(v)
	}
	return ""
}

// effect builds the broker record to publish for an outcome (nil for FILTERED).
func (p *Processor) effect(ctx context.Context, in *broker.Record, o pipeline.Outcome) (*broker.Record, error) {
	switch o.Disposition {
	case pipeline.Accepted:
		v, err := o.Output.Encode()
		if err != nil {
			return nil, err
		}
		var hdrs []broker.Header
		if o.Output.TraceParent != "" {
			hdrs = append(hdrs, broker.Header{Key: "traceparent", Value: []byte(o.Output.TraceParent)})
		}
		return &broker.Record{Topic: o.Topic, Key: o.Output.PartitionKey(), Value: v, Headers: hdrs}, nil
	case pipeline.Filtered:
		return nil, nil
	case pipeline.Rejected, pipeline.TerminalError:
		now := p.now().UTC()
		attempt, first := consumer.Attempt(ctx)
		if first.IsZero() {
			first = now
		}
		d := &dlq.Record{
			Kind: dlq.KindDeadLetter, SourceTopic: in.Topic, SourcePartition: in.Partition, SourceOffset: in.Offset,
			Stage: Stage, ProcessingVersion: p.pipe.TransformVersion(), ReasonCode: o.Reason, ErrorDetail: o.Detail,
			Attempts: attempt, FirstFailureAt: first.UTC(), LastFailureAt: now, ReplayID: replayID(in),
		}
		topic := topics.DLQ
		if o.Envelope == nil {
			d.Kind, topic = dlq.KindQuarantine, topics.Quarantine
		} else {
			d.TenantID, d.EventID, d.EventType, d.SchemaVersion = o.Envelope.TenantID, o.Envelope.EventID, o.Envelope.EventType, o.Envelope.SchemaVersion
		}
		d.SetOriginal(in.Value)
		v, err := d.Encode()
		if err != nil {
			return nil, err
		}
		return &broker.Record{Topic: topic, Key: d.Key(), Value: v}, nil
	default:
		return nil, fmt.Errorf("unexpected disposition %s", o.Disposition)
	}
}

// Handle adapts the processor to the consumer runtime's Handler interface.
// It is safe for concurrent use by several lanes (the pipeline is immutable,
// stats are atomic and the producer is concurrency-safe).
func (p *Processor) Handle(ctx context.Context, _ broker.TopicPartition, recs []*broker.Record) (int, error) {
	res, err := p.HandleBatch(ctx, recs)
	return res.Handled, err
}
