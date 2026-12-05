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
// Event time (package window): each (partition, tenant) stream has a
// watermark = max applied event time − out_of_order. An event updates every
// window containing it that is not final yet (final = watermark ≥ end +
// allowed_lateness); an event all of whose windows are final is late: it is
// not applied and is dead-lettered (late_event). Results do not depend on
// batch boundaries: the store judges events one by one in offset order.
//
// Record-level failures never block a partition:
//   - an undecodable or invalid normalized record → dead letter
//     (invalid_normalized / invalid_contribution);
//   - an identity already applied with a different semantic hash → not
//     applied, dead letter identity_conflict (after the state commit);
//   - a record the database rejects (constraint/value error) → the batch is
//     retried record by record and only the offending record is dead-lettered
//     (state_rejected);
//   - a late event → dead letter late_event (after the state commit);
//   - an event time further in the future than max_future_skew → dead letter
//     future_event_time (it would otherwise advance the watermark and make
//     every on-time event late).
//
// Every changed window is written to the transactional outbox in the same
// transaction (package outbox publishes it).
//
// Infrastructure failures (database or DLQ unavailable, timeouts, ambiguous
// commits) fail closed: nothing is committed and the batch is retried. So do
// the explicit capacity/partitioning failures: an open-window limit
// (state.ErrStateLimit), a full outbox backlog (state.ErrOutboxFull) and a
// window owned by another partition (state.ErrOwnership) stall the
// partition with an error instead of silently dropping or mis-assigning
// data.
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
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Stage is the DLQ stage name.
const Stage = "aggregator"

// Reason codes.
const (
	ReasonInvalidNormalized   = "invalid_normalized"
	ReasonInvalidContribution = "invalid_contribution"
	ReasonIdentityConflict    = "identity_conflict"
	ReasonStateRejected       = "state_rejected"
	ReasonLateEvent           = "late_event"
	ReasonFutureEventTime     = "future_event_time"
)

// Config configures the aggregator.
type Config struct {
	// StateStage namespaces inbox, windows and progress; it carries the
	// aggregation version (changing the window definition = new stage).
	StateStage string
	// Topic is the input topic (part of the registered stage definition).
	Topic string
	// Window is the stage's window definition (immutable per stage).
	Window window.Spec
	// MaxOpenWindows bounds non-final windows per (partition, tenant).
	MaxOpenWindows int64
	// MaxFutureSkew rejects events whose time is later than now + skew.
	MaxFutureSkew time.Duration
	// MaxPendingOutbox bounds unpublished outbox rows per partition.
	MaxPendingOutbox int64
	// Owner identifies this member in the ownership table (diagnostics).
	Owner string
	// CommitLatency, if set, is called once per contribution of a committed
	// batch that was applied or found already applied (not conflicting, not
	// late), with commit wall clock minus the gateway's received_at. The two
	// clocks are on different hosts: a negative value is clock skew.
	CommitLatency func(time.Duration)
}

// Validate checks the configuration.
func (c Config) Validate() error {
	if c.StateStage == "" || len(c.StateStage) > 128 {
		return errors.New("aggregator: state_stage must be 1..128 bytes")
	}
	if c.Topic == "" {
		return errors.New("aggregator: topic is required")
	}
	if err := c.Window.Validate(); err != nil {
		return fmt.Errorf("aggregator: %w", err)
	}
	if c.MaxOpenWindows <= 0 {
		return errors.New("aggregator: max_open_windows must be positive")
	}
	if c.MaxFutureSkew <= 0 || c.MaxFutureSkew > 24*time.Hour {
		return errors.New("aggregator: max_future_skew must be in (0,24h]")
	}
	if c.MaxPendingOutbox <= 0 {
		return errors.New("aggregator: max_pending_outbox must be positive")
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
	// Event time: late events (dead-lettered), window updates skipped because
	// the window was final (partially late events count here too), windows
	// finalized, future-time rejections, limit and ownership failures.
	Late, LateWindowDrops, Finalized, FutureEvents, LimitErrors, OwnershipErrors atomic.Int64
	// Outbox: rows written; batches refused because the backlog was full.
	Emitted, OutboxFull atomic.Int64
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

// Register registers the stage definition. It fails with
// state.ErrStageMismatch when the stage exists with a different definition
// (changing the window requires a new stage name).
func (a *Aggregator) Register(ctx context.Context) error {
	return a.store.Register(ctx, state.StageDef{Name: a.cfg.StateStage, Topic: a.cfg.Topic, Window: a.cfg.Window})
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
	horizon := a.now().Add(a.cfg.MaxFutureSkew)
	for _, r := range recs {
		c, reason, err := contribution(r)
		if err == nil && c.EventTime.After(horizon) {
			reason, err = ReasonFutureEventTime, fmt.Errorf("event_time %s is after now + max_future_skew (%s)", c.EventTime.UTC().Format(time.RFC3339Nano), horizon.UTC().Format(time.RFC3339Nano))
			a.Stats.FutureEvents.Add(1)
		} else if err != nil {
			a.Stats.Invalid.Add(1)
		}
		if err != nil {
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
	if a.cfg.CommitLatency != nil {
		a.observeLatency(cs, res)
	}
	a.Stats.LateWindowDrops.Add(int64(res.LateWindowDrops))
	a.Stats.Finalized.Add(int64(res.Finalized))
	a.Stats.Emitted.Add(int64(res.Emitted))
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
	for _, lt := range res.Late {
		a.Stats.Late.Add(1)
		detail := fmt.Sprintf("event_time %s: every window containing it is final (watermark %s, end_of_input %t)",
			lt.Contribution.EventTime.UTC().Format(time.RFC3339Nano), lt.Watermark.UTC().Format(time.RFC3339Nano), lt.EndOfInput)
		l, lerr := a.letter(ctx, byOffset[lt.Contribution.Offset], ReasonLateEvent, detail, lt.Contribution)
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
				// conflicts and late events (neither changed the inbox) and
				// republishes.
				a.Stats.DLQFailures.Add(1)
				return 0, fmt.Errorf("aggregator: dead letter not acknowledged: %w", err)
			}
		}
	}
	return len(recs), nil
}

// observeLatency reports ingest-to-commit latency for the contributions
// that have a durable result in the state.
func (a *Aggregator) observeLatency(cs []state.Contribution, res state.ApplyResult) {
	failed := map[int64]bool{}
	for _, cf := range res.Conflicts {
		failed[cf.Offset] = true
	}
	for _, lt := range res.Late {
		failed[lt.Contribution.Offset] = true
	}
	now := a.now()
	for _, c := range cs {
		if !failed[c.Offset] {
			a.cfg.CommitLatency(now.Sub(c.IngestedAt))
		}
	}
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
	res, err := a.store.Apply(ctx, state.Batch{Stage: a.cfg.StateStage, Partition: tp, Epoch: epoch, Window: a.cfg.Window,
		MaxOpenWindows: a.cfg.MaxOpenWindows, MaxPendingOutbox: a.cfg.MaxPendingOutbox, Contributions: cs, NextOffset: next})
	switch {
	case errors.Is(err, state.ErrFenced):
		a.Stats.Fenced.Add(1)
		return res, fmt.Errorf("aggregator: %s epoch %d: %w", tp, epoch, consumer.ErrFenced)
	case errors.Is(err, state.ErrStateLimit):
		a.Stats.LimitErrors.Add(1)
		return res, fmt.Errorf("aggregator: %s: more than %d open windows for a tenant (raise max_open_windows or lower allowed_lateness): %w", tp, a.cfg.MaxOpenWindows, err)
	case errors.Is(err, state.ErrOutboxFull):
		a.Stats.OutboxFull.Add(1)
		return res, fmt.Errorf("aggregator: %s: outbox backlog above %d rows (the relay is behind or down): %w", tp, a.cfg.MaxPendingOutbox, err)
	case errors.Is(err, state.ErrOwnership):
		a.Stats.OwnershipErrors.Add(1)
		return res, fmt.Errorf("aggregator: %s: aggregation key seen on two partitions (was the topic repartitioned?): %w", tp, err)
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
		total.Late = append(total.Late, res.Late...)
		total.LateWindowDrops += res.LateWindowDrops
		total.Finalized += res.Finalized
		total.Emitted += res.Emitted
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
	d.ReplayID, d.ReplayLineage = dlq.ReplayOf(in)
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

var (
	_ consumer.Handler  = (*Aggregator)(nil)
	_ consumer.Sessions = (*Aggregator)(nil)
)
