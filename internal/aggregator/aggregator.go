// Package aggregator consumes normalized events and maintains durable window
// accumulators in the state store (inbox + windows + progress in one
// transaction per batch; see package state).
//
// Delivery: the consumer offset of a record is committed only after the
// transaction containing its contribution committed (or after its dead
// letter was acknowledged). A crash in between replays the batch, and the
// inbox turns the replay into duplicates, so each identity contributes to
// window state exactly once (effectively-once state, at-least-once input).
//
// Ownership: each partition session acquires a fencing epoch from the store
// (Sessions hook). A member that lost the partition but is still running
// cannot change state: its transactions fail with state.ErrFenced, which
// ends its session (consumer.ErrFenced).
//
// Record-level failures never block a partition:
//   - an undecodable or invalid normalized record → dead letter
//     (invalid_normalized / invalid_contribution);
//   - an identity already applied with a different semantic hash → not
//     applied, dead letter identity_conflict (after the state commit);
//   - a record the database rejects (constraint/value error) → the batch is
//     retried record by record and only the offending record is dead-lettered
//     (state_rejected).
//
// Infrastructure failures (database or DLQ unavailable, timeouts, ambiguous
// commits) fail closed: nothing is committed and the batch is retried.
package aggregator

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
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Stage is the DLQ stage name.
const Stage = "aggregator"

// Reason codes.
const (
	ReasonInvalidNormalized   = "invalid_normalized"
	ReasonInvalidContribution = "invalid_contribution"
	ReasonIdentityConflict    = "identity_conflict"
	ReasonStateRejected       = "state_rejected"
)

// Config configures the aggregator.
type Config struct {
	// StateStage namespaces inbox, windows and progress; it carries the
	// aggregation version (changing the window definition = new stage).
	StateStage string
	// WindowSize is the tumbling window size (whole seconds, 1s..7d).
	WindowSize time.Duration
	// Owner identifies this member in the ownership table (diagnostics).
	Owner string
}

// Validate checks the configuration.
func (c Config) Validate() error {
	if c.StateStage == "" || len(c.StateStage) > 128 {
		return errors.New("aggregator: state_stage must be 1..128 bytes")
	}
	if c.WindowSize < time.Second || c.WindowSize > 7*24*time.Hour || c.WindowSize%time.Second != 0 {
		return errors.New("aggregator: window_size must be whole seconds in [1s,7d]")
	}
	if c.Owner == "" {
		return errors.New("aggregator: owner is required")
	}
	return nil
}

// Stats are cumulative counters.
type Stats struct {
	Received, Applied, Duplicates, Conflicts, Invalid, StateRejected, Fenced, StoreErrors, DLQFailures atomic.Int64
	Sessions                                                                                           atomic.Int64
}

// Aggregator is a consumer.Handler and consumer.Sessions.
type Aggregator struct {
	cfg      Config
	store    state.Store
	producer broker.Producer
	now      func() time.Time
	Stats    Stats
}

// New returns an aggregator.
func New(cfg Config, store state.Store, producer broker.Producer, now func() time.Time) (*Aggregator, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	if now == nil {
		now = time.Now
	}
	return &Aggregator{cfg: cfg, store: store, producer: producer, now: now}, nil
}

// StartSession implements consumer.Sessions: it acquires a new fencing epoch.
func (a *Aggregator) StartSession(ctx context.Context, tp broker.TopicPartition) (any, error) {
	ep, err := a.store.Acquire(ctx, a.cfg.StateStage, tp, a.cfg.Owner)
	if err != nil {
		return nil, err
	}
	a.Stats.Sessions.Add(1)
	return ep, nil
}

// EndSession implements consumer.Sessions.
func (a *Aggregator) EndSession(broker.TopicPartition, any) {}

// Handle implements consumer.Handler. It handles the whole batch or nothing
// (returning 0 and an error); a retry is idempotent.
func (a *Aggregator) Handle(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
	if len(recs) == 0 {
		return 0, nil
	}
	epoch, ok := consumer.SessionValue(ctx).(int64)
	if !ok {
		return 0, errors.New("aggregator: no partition session (fencing epoch)")
	}
	a.Stats.Received.Add(int64(len(recs)))
	var cs []state.Contribution
	var letters []*broker.Record
	for _, r := range recs {
		c, reason, err := contribution(r)
		if err != nil {
			a.Stats.Invalid.Add(1)
			l, lerr := a.letter(ctx, r, reason, err.Error(), c)
			if lerr != nil {
				return 0, lerr
			}
			letters = append(letters, l)
			continue
		}
		cs = append(cs, c)
	}
	next := recs[len(recs)-1].Offset + 1
	res, err := a.apply(ctx, tp, epoch, cs, next)
	if errors.Is(err, state.ErrData) {
		// Isolate: apply record by record; dead-letter only those the store rejects.
		res, letters, err = a.isolate(ctx, tp, epoch, recs, cs, letters, next)
	}
	if err != nil {
		return 0, err
	}
	a.Stats.Applied.Add(int64(res.Applied))
	a.Stats.Duplicates.Add(int64(res.Duplicates))
	byOffset := map[int64]*broker.Record{}
	for _, r := range recs {
		byOffset[r.Offset] = r
	}
	for _, cf := range res.Conflicts {
		a.Stats.Conflicts.Add(1)
		detail := fmt.Sprintf("identity %s/%s already applied with semantic hash %s; this record has %s", cf.TenantID, cf.EventID, cf.ExistingHash, cf.NewHash)
		l, lerr := a.letter(ctx, byOffset[cf.Offset], ReasonIdentityConflict, detail, state.Contribution{TenantID: cf.TenantID, EventID: cf.EventID})
		if lerr != nil {
			return 0, lerr
		}
		letters = append(letters, l)
	}
	if len(letters) > 0 {
		for i, pr := range a.producer.Produce(ctx, letters...) {
			err := pr.Err
			if errors.Is(err, broker.ErrRecordTooLarge) && !broker.IsAmbiguous(err) {
				// The broker refuses this dead letter permanently: publish it
				// without the embedded original rather than block the partition.
				err = a.publishWithoutOriginal(ctx, letters[i])
			}
			if err != nil {
				// The state commit is durable; the retry re-reports the same
				// conflicts (the inbox is unchanged) and republishes.
				a.Stats.DLQFailures.Add(1)
				return 0, fmt.Errorf("aggregator: dead letter not acknowledged: %w", err)
			}
		}
	}
	return len(recs), nil
}

func (a *Aggregator) publishWithoutOriginal(ctx context.Context, l *broker.Record) error {
	d, err := dlq.Decode(l.Value)
	if err != nil {
		return err
	}
	d.Original, d.OriginalBase64, d.OriginalTruncated = nil, nil, true
	v, err := d.Encode()
	if err != nil {
		return err
	}
	return a.producer.Produce(ctx, &broker.Record{Topic: l.Topic, Key: l.Key, Value: v})[0].Err
}

func (a *Aggregator) apply(ctx context.Context, tp broker.TopicPartition, epoch int64, cs []state.Contribution, next int64) (state.ApplyResult, error) {
	res, err := a.store.Apply(ctx, state.Batch{Stage: a.cfg.StateStage, Partition: tp, Epoch: epoch, WindowSize: a.cfg.WindowSize, Contributions: cs, NextOffset: next})
	switch {
	case errors.Is(err, state.ErrFenced):
		a.Stats.Fenced.Add(1)
		return res, fmt.Errorf("aggregator: %s epoch %d: %w", tp, epoch, consumer.ErrFenced)
	case err != nil && !errors.Is(err, state.ErrData):
		a.Stats.StoreErrors.Add(1)
	}
	return res, err
}

func (a *Aggregator) isolate(ctx context.Context, tp broker.TopicPartition, epoch int64, recs []*broker.Record, cs []state.Contribution, letters []*broker.Record, next int64) (state.ApplyResult, []*broker.Record, error) {
	var total state.ApplyResult
	byOffset := map[int64]*broker.Record{}
	for _, r := range recs {
		byOffset[r.Offset] = r
	}
	for _, c := range cs {
		res, err := a.apply(ctx, tp, epoch, []state.Contribution{c}, c.Offset+1)
		if errors.Is(err, state.ErrData) {
			a.Stats.StateRejected.Add(1)
			l, lerr := a.letter(ctx, byOffset[c.Offset], ReasonStateRejected, err.Error(), c)
			if lerr != nil {
				return total, letters, lerr
			}
			letters = append(letters, l)
			continue
		}
		if err != nil {
			return total, letters, err
		}
		total.Applied += res.Applied
		total.Duplicates += res.Duplicates
		total.Conflicts = append(total.Conflicts, res.Conflicts...)
	}
	// Record progress for the whole batch (including dead-lettered records).
	if _, err := a.apply(ctx, tp, epoch, nil, next); err != nil {
		return total, letters, err
	}
	return total, letters, nil
}

// contribution converts a normalized record. On error it returns the reason
// code and whatever identity it could decode.
func contribution(r *broker.Record) (state.Contribution, string, error) {
	n, err := pipeline.DecodeNormalized(r.Value)
	if err != nil {
		return state.Contribution{}, ReasonInvalidNormalized, err
	}
	c := state.Contribution{TenantID: n.TenantID, EventID: n.EventID, SemanticHash: n.SemanticHash, NormalizedID: n.NormalizedID,
		EventType: n.EventType, Entity: n.Entity, AggregationKey: n.AggregationKey, EventTime: n.EventTime, IngestedAt: n.ReceivedAt, Offset: r.Offset}
	for _, m := range n.Metrics {
		v, err := state.ToMicro(m.Value)
		if err != nil {
			return c, ReasonInvalidContribution, fmt.Errorf("metric %s: %w", m.Name, err)
		}
		c.Metrics = append(c.Metrics, state.Metric{Name: m.Name, Micro: v})
	}
	if err := c.Validate(); err != nil {
		return c, ReasonInvalidContribution, err
	}
	return c, "", nil
}

func (a *Aggregator) letter(ctx context.Context, in *broker.Record, reason, detail string, c state.Contribution) (*broker.Record, error) {
	now := a.now().UTC()
	attempt, first := consumer.Attempt(ctx)
	if first.IsZero() {
		first = now
	}
	d := &dlq.Record{Kind: dlq.KindDeadLetter, TenantID: c.TenantID, EventID: c.EventID, EventType: c.EventType,
		SourceTopic: in.Topic, SourcePartition: in.Partition, SourceOffset: in.Offset, Stage: Stage,
		ProcessingVersion: a.cfg.StateStage, ReasonCode: reason, ErrorDetail: dlq.Truncate(detail, 1024),
		Attempts: attempt, FirstFailureAt: first.UTC(), LastFailureAt: now}
	d.SetOriginal(in.Value)
	v, err := d.Encode()
	if err != nil {
		return nil, err
	}
	return &broker.Record{Topic: topics.DLQ, Key: d.Key(), Value: v}, nil
}

var (
	_ consumer.Handler  = (*Aggregator)(nil)
	_ consumer.Sessions = (*Aggregator)(nil)
)
