// Package outbox relays the transactional outbox to the aggregate topic.
//
// One cycle: claim a bounded batch of rows with a lease (a short database
// statement; no transaction is held while publishing), publish them as
// aggregate records, mark the acknowledged ones published, release the
// ones that failed so they are retried. Rows the broker refuses permanently
// are parked and reported, never deleted.
//
// Delivery is at-least-once: a relay that dies after publishing but before
// marking leaves leased rows that another relay claims once the lease
// expires and publishes again. The duplicate is byte-identical (content-
// derived revisions), and consumers keep the highest revision per window
// (package aggregate). Leases keep concurrent relays on disjoint rows, so
// duplicates come only from failures, bounded by one batch per failure.
//
// Order: rows of one window are claimed in ID (revision) order, but two
// relays, or a retry after a failure, can publish revisions of the same
// window out of order. Consumers must not depend on topic order; the
// highest revision wins.
package outbox

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/state"
)

// Config configures a relay.
type Config struct {
	Owner string // lease owner (unique per relay instance)
	Topic string // aggregate topic
	Batch int    // rows per claim
	// Lease must exceed the time one publish can take (the producer's
	// timeout), or a slow publish is claimed and published by another relay.
	Lease time.Duration
	// Interval is the pause after a cycle that found less than a full batch.
	Interval time.Duration
	// PruneAfter is how long published rows are kept; PruneEvery how often
	// the relay prunes (0 disables pruning).
	PruneAfter, PruneEvery time.Duration
	PruneBatch             int
	// Retry backs off after failed cycles (store or broker unavailable).
	Retry retry.Policy
	// Around, if set, wraps the publication of each non-empty claim: it
	// returns the context to publish with (a tracing span) and end is called
	// with the number of rows published and the error.
	Around func(ctx context.Context, rows int) (_ context.Context, end func(published int, err error))
}

// Validate checks the configuration.
func (c Config) Validate() error {
	switch {
	case c.Owner == "" || c.Topic == "":
		return errors.New("outbox: owner and topic are required")
	case c.Batch < 1 || c.Batch > 10_000:
		return errors.New("outbox: batch must be in [1,10000]")
	case c.Lease <= 0 || c.Interval <= 0:
		return errors.New("outbox: lease and interval must be positive")
	case c.PruneEvery < 0 || c.PruneAfter < 0 || (c.PruneEvery > 0 && c.PruneBatch < 1):
		return errors.New("outbox: invalid pruning settings")
	}
	return nil
}

// Stats are cumulative counters.
type Stats struct {
	Cycles, Claimed, Published, ProduceErrors, Parked, MarkErrors, StoreErrors, Pruned atomic.Int64
}

// Relay publishes outbox rows.
type Relay struct {
	cfg      Config
	store    state.Outbox
	producer broker.Producer
	Stats    Stats
}

// New returns a relay.
func New(cfg Config, store state.Outbox, producer broker.Producer) (*Relay, error) {
	if err := cfg.Validate(); err != nil {
		return nil, err
	}
	return &Relay{cfg: cfg, store: store, producer: producer}, nil
}

// finishTimeout bounds marking and releasing after the context is cancelled.
const finishTimeout = 5 * time.Second

// Once runs one cycle and returns the number of rows published. An error
// means the cycle did not complete (nothing is lost: unmarked rows are
// published again by a later cycle).
func (r *Relay) Once(ctx context.Context) (int, error) {
	r.Stats.Cycles.Add(1)
	rows, err := r.store.Claim(ctx, r.cfg.Owner, r.cfg.Batch, r.cfg.Lease)
	if err != nil {
		r.Stats.StoreErrors.Add(1)
		return 0, fmt.Errorf("outbox: claim: %w", err)
	}
	if len(rows) == 0 {
		return 0, nil
	}
	r.Stats.Claimed.Add(int64(len(rows)))
	if r.cfg.Around != nil {
		actx, end := r.cfg.Around(ctx, len(rows))
		n, err := r.publish(actx, rows)
		end(n, err)
		return n, err
	}
	return r.publish(ctx, rows)
}

// publish produces claimed rows and marks the acknowledged ones.
func (r *Relay) publish(ctx context.Context, rows []state.OutboxRow) (int, error) {
	recs := make([]*broker.Record, 0, len(rows))
	sent := make([]state.OutboxRow, 0, len(rows))
	for _, row := range rows {
		ag := aggregate.FromWindow(row.Window)
		v, err := ag.Encode()
		if err != nil { // cannot happen for rows the store wrote; never block the queue on it
			if perr := r.park(ctx, row.ID, "invalid record: "+err.Error()); perr != nil {
				return 0, perr
			}
			continue
		}
		recs = append(recs, &broker.Record{Topic: r.cfg.Topic, Key: ag.Key(), Value: v})
		sent = append(sent, row)
	}
	var acked, failed []int64
	var firstErr error
	for i, res := range r.producer.Produce(ctx, recs...) {
		switch {
		case res.Err == nil:
			acked = append(acked, sent[i].ID)
		case errors.Is(res.Err, broker.ErrRecordTooLarge) && !broker.IsAmbiguous(res.Err):
			if err := r.park(ctx, sent[i].ID, res.Err.Error()); err != nil {
				return 0, err
			}
		default:
			r.Stats.ProduceErrors.Add(1)
			failed = append(failed, sent[i].ID)
			if firstErr == nil {
				firstErr = res.Err
			}
		}
	}
	// Mark only what the broker acknowledged. If marking fails, the rows
	// stay leased and are published again after the lease (duplicates).
	// Marking and releasing outlive a cancelled ctx (a graceful stop right
	// after the acknowledgement), bounded by finishTimeout, so a restart
	// does not republish the batch.
	fctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), finishTimeout)
	defer cancel()
	if err := r.store.MarkPublished(fctx, acked); err != nil {
		r.Stats.MarkErrors.Add(1)
		return 0, fmt.Errorf("outbox: mark published: %w", err)
	}
	r.Stats.Published.Add(int64(len(acked)))
	if len(failed) > 0 {
		// Best effort: if the release fails too, the lease expires instead.
		_ = r.store.Release(fctx, r.cfg.Owner, failed)
		return len(acked), fmt.Errorf("outbox: %d of %d records not published: %w", len(failed), len(recs), firstErr)
	}
	return len(acked), nil
}

func (r *Relay) park(ctx context.Context, id int64, reason string) error {
	if err := r.store.Park(ctx, id, reason); err != nil {
		r.Stats.StoreErrors.Add(1)
		return fmt.Errorf("outbox: park row %d: %w", id, err)
	}
	r.Stats.Parked.Add(1)
	return nil
}

// Run relays until ctx is cancelled. Failed cycles back off; a full batch
// is followed by the next cycle at once.
func (r *Relay) Run(ctx context.Context) error {
	var lastPrune time.Time
	failures := 0
	for ctx.Err() == nil {
		n, err := r.Once(ctx)
		wait := r.cfg.Interval
		switch {
		case err != nil && ctx.Err() == nil:
			failures++
			wait = r.cfg.Retry.Backoff(failures, rand.Float64)
		case n >= r.cfg.Batch:
			failures, wait = 0, 0
		default:
			failures = 0
		}
		if r.cfg.PruneEvery > 0 && time.Since(lastPrune) >= r.cfg.PruneEvery {
			lastPrune = time.Now()
			if p, err := r.store.Prune(ctx, r.cfg.PruneAfter, r.cfg.PruneBatch); err == nil {
				r.Stats.Pruned.Add(p)
			} else if ctx.Err() == nil {
				r.Stats.StoreErrors.Add(1)
			}
		}
		if wait > 0 {
			if err := retry.RealSleep(ctx, wait); err != nil {
				break
			}
		}
	}
	return nil
}
