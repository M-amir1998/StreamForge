// Package sink feeds the analytics projection from sf.aggregate.v1.
//
// A batch of one partition is decoded and inserted in one projection
// transaction; the consumer runtime commits the batch's offsets only after
// Handle returned, i.e. after the insert committed. A crash before the
// offset commit replays the batch, possibly cut differently; the insert is
// idempotent by output_id, so the projection ends the same. Records the
// projection can never accept are set aside:
//
//   - invalid_aggregate: not a valid aggregate record (decode or validation).
//     No tenant can be trusted, so it goes to the restricted quarantine topic;
//   - aggregate_divergent: a revision already stored has other content
//     (dead-lettered under the record's tenant).
//
// Infrastructure errors (projection or DLQ unavailable) fail the batch, and
// the runtime retries it with backoff (fail closed: nothing is skipped).
package sink

import (
	"context"
	"errors"
	"fmt"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Stage names the sink in dead letters.
const Stage = "analytics_sink"

// Reason codes.
const (
	ReasonInvalid   = "invalid_aggregate"
	ReasonDivergent = "aggregate_divergent"
)

// Version is the sink's processing version in dead letters.
const Version = "sink.v1"

// Stats are cumulative counters.
type Stats struct {
	Records, Inserted, Duplicates, Invalid, Divergent, StoreErrors, DLQFailures atomic.Int64
}

// Sink is a consumer.Handler.
type Sink struct {
	p        analytics.Projection
	producer broker.Producer
	now      func() time.Time
	Stats    Stats
}

// New returns a sink writing to p and dead-lettering through producer.
func New(p analytics.Projection, producer broker.Producer, now func() time.Time) *Sink {
	if now == nil {
		now = time.Now
	}
	return &Sink{p: p, producer: producer, now: now}
}

// Handle implements consumer.Handler.
func (s *Sink) Handle(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
	var rows []analytics.Row
	var src []*broker.Record
	var letters []*broker.Record
	for _, r := range recs {
		a, err := aggregate.Decode(r.Value)
		if err != nil {
			l, lerr := s.letter(ctx, r, ReasonInvalid, err.Error(), nil)
			if lerr != nil {
				return 0, lerr
			}
			letters = append(letters, l)
			s.Stats.Invalid.Add(1)
			continue
		}
		rows = append(rows, analytics.Row{Record: a, Topic: r.Topic, Partition: r.Partition, Offset: r.Offset})
		src = append(src, r)
	}
	var res analytics.InsertResult
	if len(rows) > 0 {
		var err error
		res, err = s.p.Insert(ctx, rows)
		switch {
		case errors.Is(err, analytics.ErrDivergent):
			// Isolate: insert one by one, dead-letter the divergent ones.
			res = analytics.InsertResult{}
			for i, row := range rows {
				one, err := s.p.Insert(ctx, []analytics.Row{row})
				switch {
				case errors.Is(err, analytics.ErrDivergent):
					l, lerr := s.letter(ctx, src[i], ReasonDivergent, err.Error(), row.Record)
					if lerr != nil {
						return 0, lerr
					}
					letters = append(letters, l)
					s.Stats.Divergent.Add(1)
				case err != nil:
					s.Stats.StoreErrors.Add(1)
					return 0, fmt.Errorf("sink: insert: %w", err)
				default:
					res.Inserted += one.Inserted
					res.Duplicates += one.Duplicates
				}
			}
		case err != nil:
			s.Stats.StoreErrors.Add(1)
			return 0, fmt.Errorf("sink: insert: %w", err)
		}
	}
	// Dead letters after the insert: a failure retries the whole batch, and
	// the repeated insert is a no-op.
	if len(letters) > 0 {
		for _, pr := range s.producer.Produce(ctx, letters...) {
			if pr.Err != nil {
				s.Stats.DLQFailures.Add(1)
				return 0, fmt.Errorf("sink: dead letter: %w", pr.Err)
			}
		}
	}
	s.Stats.Records.Add(int64(len(recs)))
	s.Stats.Inserted.Add(int64(res.Inserted))
	s.Stats.Duplicates.Add(int64(res.Duplicates))
	return len(recs), nil
}

func (s *Sink) letter(ctx context.Context, in *broker.Record, reason, detail string, a *aggregate.Record) (*broker.Record, error) {
	now := s.now().UTC()
	attempt, first := consumer.Attempt(ctx)
	if first.IsZero() {
		first = now
	}
	d := &dlq.Record{Kind: dlq.KindDeadLetter, SourceTopic: in.Topic, SourcePartition: in.Partition, SourceOffset: in.Offset,
		Stage: Stage, ProcessingVersion: Version, ReasonCode: reason, ErrorDetail: dlq.Truncate(detail, 1024),
		Attempts: attempt, FirstFailureAt: first, LastFailureAt: now}
	if a != nil {
		d.TenantID, d.EventID = a.TenantID, a.OutputID
	}
	d.SetOriginal(in.Value)
	topic := topics.DLQ
	if d.TenantID == "" { // undecodable: no trustworthy tenant, restricted quarantine
		d.Kind, topic = dlq.KindQuarantine, topics.Quarantine
	}
	v, err := d.Encode()
	if err != nil {
		return nil, err
	}
	return &broker.Record{Topic: topic, Key: d.Key(), Value: v}, nil
}

var _ consumer.Handler = (*Sink)(nil)
