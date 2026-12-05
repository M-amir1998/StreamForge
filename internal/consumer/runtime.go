// Package consumer is StreamForge's partition-aware consumer runtime.
//
// Guarantees:
//   - Ownership: work is dispatched only for partitions the member owns. Each
//     assignment starts a new partition session with its own workers and
//     offset tracker; revocation ends it.
//   - Safe commits: an offset is committed only after every record before it
//     in the session was durably handled (contiguous prefix), even though
//     lanes complete out of order. Commits are serialized and monotonic.
//   - Ordering: within a partition, records with the same key are handled in
//     offset order (lanes are chosen by key hash). With Lanes=1 the whole
//     partition is handled in order.
//   - Bounded memory: when a partition's pending records reach the high
//     watermark its fetching is paused (never blocking the poll loop and never
//     dropping records); it resumes at the low watermark. The bound per
//     partition is HighWatermark + MaxPoll records.
//   - Rebalance: OnRevoked stops dispatch, lets in-flight handler attempts
//     finish within DrainTimeout, then commits the completed prefix while the
//     partition is still owned. Work after that point is redone by the next
//     owner (at-least-once; downstream effects are idempotent).
//   - Shutdown: the same drain-and-commit runs for all partitions before the
//     member leaves the group.
package consumer

import (
	"context"
	"errors"
	"fmt"
	"hash/fnv"
	"log/slog"
	"math/rand/v2"
	"sort"
	"sync"
	"sync/atomic"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/retry"
)

// Handler processes records of one partition. recs are in offset order and
// all belong to tp (and to one lane). It returns how many records, from the
// start, were durably handled; the rest are retried with backoff.
type Handler interface {
	Handle(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error)
}

// Sessions is an optional Handler extension for handlers that keep
// per-partition-session state, such as a fencing epoch acquired from an
// external store.
//
// StartSession runs when a partition is assigned, before any record of the
// session is dispatched; its value is attached to every handler context of
// the session (see SessionValue). It is retried up to
// Config.SessionStartAttempts times; if it still fails, the runtime fails
// closed: Run stops consuming and returns the error, so no record is handled
// without a session.
//
// EndSession runs once per started session after it ended (drained and
// committed, or abandoned on loss).
//
// A handler error wrapping ErrFenced ends the session's processing for good:
// it is not retried, later records are not handled (counted as Fenced), the
// partition stays paused and only the prefix completed before the fence is
// committed. The group's next rebalance assigns the partition elsewhere.
type Sessions interface {
	StartSession(ctx context.Context, tp broker.TopicPartition) (any, error)
	EndSession(tp broker.TopicPartition, v any)
}

// ErrFenced reports that another owner superseded this session (handlers wrap it).
var ErrFenced = errors.New("consumer: partition session fenced by a newer owner")

type sessionKey struct{}

// SessionValue returns the value StartSession produced for the session of ctx.
func SessionValue(ctx context.Context) any { return ctx.Value(sessionKey{}) }

// WithSessionValue attaches a session value (for handler tests and custom drivers).
func WithSessionValue(ctx context.Context, v any) context.Context {
	return context.WithValue(ctx, sessionKey{}, v)
}

// HandlerFunc adapts a function to Handler.
type HandlerFunc func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error)

// Handle implements Handler.
func (f HandlerFunc) Handle(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (int, error) {
	return f(ctx, tp, recs)
}

// Config bounds the runtime.
type Config struct {
	MaxPoll        int           // records per Poll (default 500)
	PollWait       time.Duration // max time inside one Poll (default 250ms)
	Lanes          int           // concurrent lanes per partition (default 1)
	MaxBatch       int           // records per Handle call (default 100)
	HighWatermark  int           // pending records per partition that pause fetching (default 2000)
	LowWatermark   int           // resume at or below (default HighWatermark/2)
	CommitInterval time.Duration // periodic commit interval (default 1s)
	DrainTimeout   time.Duration // bound for in-flight work on revoke/shutdown (default 10s)
	CommitTimeout  time.Duration // bound for one commit (default 10s)
	// SessionStartAttempts bounds Sessions.StartSession attempts per
	// assignment (default 3); each attempt is bounded by CommitTimeout.
	SessionStartAttempts int
	// Retry shapes the backoff between handler attempts. Attempts are not
	// limited: a partition keeps retrying (and stays paused once full) until
	// the handler succeeds or the partition is revoked. Poison records must be
	// turned into DLQ effects by the handler, not by giving up here.
	Retry  retry.Policy
	Logger *slog.Logger
	// Observer, if set, receives handler and commit timings (telemetry).
	Observer Observer
	// Around, if set, is called before each handler attempt. The handler
	// and the attempt's failure log get the context it returns (a tracing
	// span), and end is called with the attempt's result.
	Around func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (_ context.Context, end func(handled int, err error))
}

// Observer receives the timing of every handler attempt and commit. Calls
// are synchronous on the runtime's goroutines: implementations must be cheap
// and must not block.
type Observer interface {
	// Handled reports one handler attempt: the batch size, the records it
	// completed, its duration and its error (nil on success).
	Handled(batch, handled int, d time.Duration, err error)
	// Committed reports one commit call over partitions.
	Committed(partitions int, d time.Duration, err error)
}

func (c Config) withDefaults() Config {
	if c.MaxPoll <= 0 {
		c.MaxPoll = 500
	}
	if c.PollWait <= 0 {
		c.PollWait = 250 * time.Millisecond
	}
	if c.Lanes <= 0 {
		c.Lanes = 1
	}
	if c.MaxBatch <= 0 {
		c.MaxBatch = 100
	}
	if c.HighWatermark <= 0 {
		c.HighWatermark = 2000
	}
	if c.LowWatermark <= 0 || c.LowWatermark >= c.HighWatermark {
		c.LowWatermark = c.HighWatermark / 2
	}
	if c.CommitInterval <= 0 {
		c.CommitInterval = time.Second
	}
	if c.DrainTimeout <= 0 {
		c.DrainTimeout = 10 * time.Second
	}
	if c.CommitTimeout <= 0 {
		c.CommitTimeout = 10 * time.Second
	}
	if c.SessionStartAttempts <= 0 {
		c.SessionStartAttempts = 3
	}
	if c.Logger == nil {
		c.Logger = slog.New(slog.DiscardHandler)
	}
	return c
}

// Validate checks the configuration against the group's rebalance timeout
// (pass 0 when unknown): draining plus the final commit must fit inside it,
// or the member is evicted while still draining.
func (c Config) Validate(rebalanceTimeout time.Duration) error {
	c = c.withDefaults()
	if c.Lanes > 64 || c.MaxBatch > 10000 || c.MaxPoll > 100000 {
		return errors.New("consumer: lanes/max_batch/max_poll out of range")
	}
	if rebalanceTimeout > 0 && c.DrainTimeout+c.CommitTimeout >= rebalanceTimeout {
		return fmt.Errorf("consumer: drain_timeout+commit_timeout (%s) must be below the rebalance timeout (%s)",
			c.DrainTimeout+c.CommitTimeout, rebalanceTimeout)
	}
	return nil
}

// Stats are cumulative counters.
type Stats struct {
	Polled, Dispatched, Duplicates, NotOwned, Handled, HandlerErrors, Retries      atomic.Int64
	Commits, CommitErrors, Pauses, Resumes, Assigned, Revoked, Lost, DrainTimeouts atomic.Int64
	SessionStartErrors, FencedSessions, Fenced                                     atomic.Int64
}

// Factory joins the group with the runtime as listener.
type Factory func(l broker.GroupListener) (broker.GroupConsumer, error)

// Runtime runs one consumer-group member.
type Runtime struct {
	cfg     Config
	h       Handler
	factory Factory
	log     *slog.Logger

	consumer atomic.Pointer[consumerBox]
	hctx     context.Context // parent of partition contexts; outlives Run's ctx until drained

	mu      sync.Mutex
	parts   map[broker.TopicPartition]*part
	session uint64

	commitMu sync.Mutex // serializes commit computation + call + bookkeeping

	sessions Sessions // h, if it implements Sessions
	fatalMu  sync.Mutex
	fatal    error

	Stats Stats
}

type consumerBox struct{ c broker.GroupConsumer }

// New returns a runtime. Call Run to join the group.
func New(cfg Config, h Handler, f Factory) *Runtime {
	cfg = cfg.withDefaults()
	rt := &Runtime{cfg: cfg, h: h, factory: f, log: cfg.Logger, parts: map[broker.TopicPartition]*part{}}
	rt.sessions, _ = h.(Sessions)
	return rt
}

func (rt *Runtime) setFatal(err error) {
	rt.fatalMu.Lock()
	defer rt.fatalMu.Unlock()
	if rt.fatal == nil {
		rt.fatal = err
	}
}

func (rt *Runtime) fatalErr() error {
	rt.fatalMu.Lock()
	defer rt.fatalMu.Unlock()
	return rt.fatal
}

// part is one partition session.
type part struct {
	tp      broker.TopicPartition
	session uint64
	ctx     context.Context
	cancel  context.CancelFunc
	stopC   chan struct{}
	done    chan struct{}

	mu       sync.Mutex
	cond     *sync.Cond
	lanes    [][]*broker.Record
	trk      *tracker
	stopping bool
	fenced   bool // guarded by mu
	sessVal  any
	ended    sync.Once

	lastCommitted atomic.Int64 // written under Runtime.commitMu
	paused        atomic.Bool  // written by the poll loop only
	fresh         bool         // poll loop only: not yet resumed
	stopOnce      sync.Once

	// failure state of the lane that is currently retrying (guarded by mu)
	failingSince time.Time
	attempts     int
	lastErr      string
}

// attemptInfo is attached to handler contexts.
type attemptInfo struct {
	n            int
	firstFailure time.Time
}

type attemptKey struct{}

// Attempt returns the 1-based attempt number of the current handler call and
// the time of the first failed attempt (zero on the first attempt). Handlers
// use it for DLQ attempt counts and logs.
func Attempt(ctx context.Context) (int, time.Time) {
	if a, ok := ctx.Value(attemptKey{}).(attemptInfo); ok {
		return a.n, a.firstFailure
	}
	return 1, time.Time{}
}

// WithAttempt returns a context carrying attempt information, as the runtime
// passes it to handlers (for handler tests and custom drivers).
func WithAttempt(ctx context.Context, n int, firstFailure time.Time) context.Context {
	return context.WithValue(ctx, attemptKey{}, attemptInfo{n: n, firstFailure: firstFailure})
}

// PartitionStatus is a point-in-time view of one partition session.
type PartitionStatus struct {
	Topic         string        `json:"topic"`
	Partition     int32         `json:"partition"`
	Session       uint64        `json:"session"`
	Pending       int           `json:"pending"`
	OldestPending string        `json:"oldest_pending_age,omitempty"`
	OldestAge     time.Duration `json:"-"` // OldestPending as a duration (0 if none)
	Paused        bool          `json:"paused"`
	Committed     int64         `json:"committed"`
	Committable   int64         `json:"committable"`
	Fenced        bool          `json:"fenced,omitempty"`
	FailingSince  *time.Time    `json:"failing_since,omitempty"`
	Attempts      int           `json:"attempts,omitempty"`
	LastError     string        `json:"last_error,omitempty"`
}

// Status reports every live partition session (queue depth, oldest queued
// age, pause state, commit progress and failure state).
func (rt *Runtime) Status() []PartitionStatus {
	now := time.Now()
	out := []PartitionStatus{}
	for _, p := range rt.liveParts() {
		p.mu.Lock()
		st := PartitionStatus{Topic: p.tp.Topic, Partition: p.tp.Partition, Session: p.session, Pending: p.trk.pending(),
			Paused: p.paused.Load(), Committed: p.lastCommitted.Load(), Committable: p.trk.committable(),
			Attempts: p.attempts, LastError: p.lastErr, Fenced: p.fenced}
		if t, ok := p.trk.oldest(); ok {
			st.OldestAge = now.Sub(t)
			st.OldestPending = st.OldestAge.Round(time.Millisecond).String()
		}
		if !p.failingSince.IsZero() {
			fs := p.failingSince
			st.FailingSince = &fs
		}
		p.mu.Unlock()
		out = append(out, st)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Partition < out[j].Partition
	})
	return out
}

// Assignment returns the partitions with a live session (for tests and status).
func (rt *Runtime) Assignment() []broker.TopicPartition {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]broker.TopicPartition, 0, len(rt.parts))
	for tp := range rt.parts {
		out = append(out, tp)
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Topic != out[j].Topic {
			return out[i].Topic < out[j].Topic
		}
		return out[i].Partition < out[j].Partition
	})
	return out
}

// Run joins the group and processes records until ctx is done or the consumer
// fails. On return all partitions were drained, committed and released.
func (rt *Runtime) Run(ctx context.Context) error {
	hctx, hcancel := context.WithCancel(context.WithoutCancel(ctx))
	defer hcancel()
	rt.hctx = hctx
	c, err := rt.factory(rt)
	if err != nil {
		return err
	}
	rt.consumer.Store(&consumerBox{c})
	var runErr error
	lastCommit := time.Now()
	for ctx.Err() == nil {
		rt.flowControl(c)
		pctx, cancel := context.WithTimeout(ctx, rt.cfg.PollWait)
		f, err := c.Poll(pctx, rt.cfg.MaxPoll)
		cancel()
		if err != nil && ctx.Err() == nil && !errors.Is(err, context.DeadlineExceeded) {
			if errors.Is(err, broker.ErrClosed) {
				runErr = err
				break
			}
			rt.log.Warn("poll error", "err", err)
		}
		if err := rt.fatalErr(); err != nil {
			// Fail closed: records of this poll are not dispatched; nothing
			// beyond already handled work is committed.
			runErr = err
			break
		}
		rt.dispatch(f.Records)
		if time.Since(lastCommit) >= rt.cfg.CommitInterval {
			rt.commit(ctx, rt.liveParts(), false)
			lastCommit = time.Now()
		}
	}
	// Shutdown: drain and commit everything while still a member, then leave.
	sctx, scancel := context.WithTimeout(context.WithoutCancel(ctx), rt.cfg.DrainTimeout+rt.cfg.CommitTimeout+5*time.Second)
	defer scancel()
	rt.release(sctx, rt.detachAll(), true)
	if err := c.Close(sctx); err != nil && runErr == nil {
		runErr = err
	}
	return runErr
}

// flowControl pauses full partitions and resumes drained or new ones.
func (rt *Runtime) flowControl(c broker.GroupConsumer) {
	var pause, resume []broker.TopicPartition
	for _, p := range rt.liveParts() {
		n := p.pendingCount()
		switch {
		case p.isFenced():
			if !p.paused.Load() {
				p.fresh = false
				p.paused.Store(true)
				pause = append(pause, p.tp)
			}
		case p.fresh:
			// A partition revoked while paused may come back paused (the
			// Kafka client keeps its paused set); every session starts resumed.
			p.fresh = false
			p.paused.Store(false)
			resume = append(resume, p.tp)
		case !p.paused.Load() && n >= rt.cfg.HighWatermark:
			p.paused.Store(true)
			pause = append(pause, p.tp)
		case p.paused.Load() && n <= rt.cfg.LowWatermark:
			p.paused.Store(false)
			resume = append(resume, p.tp)
		}
	}
	if len(pause) > 0 {
		c.Pause(pause...)
		rt.Stats.Pauses.Add(int64(len(pause)))
	}
	if len(resume) > 0 {
		c.Resume(resume...)
		rt.Stats.Resumes.Add(int64(len(resume)))
	}
}

func (rt *Runtime) liveParts() []*part {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]*part, 0, len(rt.parts))
	for _, p := range rt.parts {
		out = append(out, p)
	}
	return out
}

// dispatch hands polled records to their partition sessions. Records of an
// owned partition are never dropped (there is no seek: a dropped record would
// be skipped for good once a later offset is committed).
func (rt *Runtime) dispatch(recs []*broker.Record) {
	if len(recs) == 0 {
		return
	}
	rt.Stats.Polled.Add(int64(len(recs)))
	for i := 0; i < len(recs); {
		tp := broker.TopicPartition{Topic: recs[i].Topic, Partition: recs[i].Partition}
		j := i
		for j < len(recs) && recs[j].Topic == tp.Topic && recs[j].Partition == tp.Partition {
			j++
		}
		rt.mu.Lock()
		p := rt.parts[tp]
		rt.mu.Unlock()
		if p == nil || !p.enqueue(recs[i:j], rt) {
			// Not owned: impossible with either broker's callback guarantees;
			// counted so a violation is visible rather than silent.
			rt.Stats.NotOwned.Add(int64(j - i))
			rt.log.Error("records for a partition without a live session", "partition", tp.String(), "records", j-i)
		}
		i = j
	}
}

func laneOf(key []byte, lanes int) int {
	if lanes == 1 {
		return 0
	}
	h := fnv.New32a()
	_, _ = h.Write(key)
	return int(h.Sum32() % uint32(lanes)) //nolint:gosec // lanes <= 64
}

func (p *part) enqueue(recs []*broker.Record, rt *Runtime) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.stopping {
		return false
	}
	if p.fenced {
		// Another owner superseded this session: nothing more is handled or
		// committed here; the new owner processes these records.
		rt.Stats.Fenced.Add(int64(len(recs)))
		return true
	}
	now := time.Now()
	for _, r := range recs {
		if !p.trk.add(r.Offset, now) {
			rt.Stats.Duplicates.Add(1)
			continue
		}
		l := laneOf(r.Key, len(p.lanes))
		p.lanes[l] = append(p.lanes[l], r)
		rt.Stats.Dispatched.Add(1)
	}
	p.cond.Broadcast()
	return true
}

func (p *part) isFenced() bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.fenced
}

func (p *part) pendingCount() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.trk.pending()
}

func (p *part) committable() int64 {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.trk.committable()
}

// stop ends dispatch and wakes idle or backing-off lanes. Idempotent.
func (p *part) stop() {
	p.stopOnce.Do(func() {
		p.mu.Lock()
		p.stopping = true
		p.cond.Broadcast()
		p.mu.Unlock()
		close(p.stopC)
	})
}

func (p *part) isStopping() bool {
	select {
	case <-p.stopC:
		return true
	default:
		return false
	}
}

// lane handles one lane of a partition session.
func (rt *Runtime) lane(p *part, i int) {
	for {
		p.mu.Lock()
		for len(p.lanes[i]) == 0 && !p.stopping && !p.fenced {
			p.cond.Wait()
		}
		if p.stopping || p.fenced {
			p.mu.Unlock()
			return
		}
		n := min(len(p.lanes[i]), rt.cfg.MaxBatch)
		batch := p.lanes[i][:n:n]
		p.lanes[i] = p.lanes[i][n:]
		p.mu.Unlock()

		var first time.Time
		for attempt := 1; len(batch) > 0; attempt++ {
			actx := context.WithValue(p.ctx, attemptKey{}, attemptInfo{n: attempt, firstFailure: first})
			hctx, end := actx, func(int, error) {}
			if rt.cfg.Around != nil {
				hctx, end = rt.cfg.Around(actx, p.tp, batch)
			}
			hstart := time.Now()
			handled, err := rt.h.Handle(hctx, p.tp, batch)
			handled = max(0, min(handled, len(batch)))
			end(handled, err)
			if rt.cfg.Observer != nil {
				rt.cfg.Observer.Handled(len(batch), handled, time.Since(hstart), err)
			}
			if handled > 0 {
				p.mu.Lock()
				for _, r := range batch[:handled] {
					p.trk.complete(r.Offset)
				}
				p.mu.Unlock()
				rt.Stats.Handled.Add(int64(handled))
				batch = batch[handled:]
			}
			if len(batch) == 0 {
				if !first.IsZero() {
					p.mu.Lock()
					p.failingSince, p.attempts, p.lastErr = time.Time{}, 0, ""
					p.mu.Unlock()
				}
				break
			}
			if err == nil {
				err = errors.New("handler returned a short count without an error")
			}
			if errors.Is(err, ErrFenced) {
				p.mu.Lock()
				newly := !p.fenced
				p.fenced = true
				p.lastErr = truncate(err.Error(), 300)
				p.lanes = make([][]*broker.Record, len(p.lanes)) // queued records are not handled
				p.cond.Broadcast()
				p.mu.Unlock()
				if newly {
					rt.Stats.FencedSessions.Add(1)
					rt.log.Warn("partition session fenced by a newer owner; stopping it", "partition", p.tp.String(), "session", p.session)
				}
				return
			}
			if first.IsZero() {
				first = time.Now()
			}
			p.mu.Lock()
			p.failingSince, p.attempts, p.lastErr = first, attempt, truncate(err.Error(), 300)
			p.mu.Unlock()
			rt.Stats.HandlerErrors.Add(1)
			// Draining means finishing the current attempt, not retrying.
			if p.isStopping() || p.ctx.Err() != nil {
				return
			}
			d := rt.cfg.Retry.Backoff(attempt, rand.Float64) //nolint:gosec // jitter only
			rt.log.WarnContext(hctx, "handler failed; retrying", "partition", p.tp.String(), "offset", batch[0].Offset, "attempt", attempt, "backoff", d, "err", err)
			t := time.NewTimer(d)
			select {
			case <-t.C:
			case <-p.stopC:
				t.Stop()
				return
			case <-p.ctx.Done():
				t.Stop()
				return
			}
			rt.Stats.Retries.Add(1)
		}
	}
}

// OnAssigned starts a session per newly owned partition.
func (rt *Runtime) OnAssigned(ctx context.Context, a broker.Assignment) {
	for _, tp := range a.TopicPartitions() {
		if rt.fatalErr() != nil {
			return
		}
		var sv any
		if rt.sessions != nil {
			v, err := rt.startSession(ctx, tp)
			if err != nil {
				rt.setFatal(fmt.Errorf("consumer: start session for %s: %w", tp, err))
				rt.log.Error("cannot start partition session; stopping (fail closed)", "partition", tp.String(), "err", err)
				return
			}
			sv = v
		}
		rt.mu.Lock()
		if old := rt.parts[tp]; old != nil {
			// Defensive: a second assignment without revoke ends the old session.
			delete(rt.parts, tp)
			rt.mu.Unlock()
			rt.release(context.Background(), []*part{old}, false)
			rt.mu.Lock()
		}
		rt.session++
		p := &part{tp: tp, session: rt.session, stopC: make(chan struct{}), done: make(chan struct{}),
			lanes: make([][]*broker.Record, rt.cfg.Lanes), trk: newTracker(), fresh: true, sessVal: sv}
		p.lastCommitted.Store(-1)
		p.cond = sync.NewCond(&p.mu)
		parent := rt.hctx
		if parent == nil {
			parent = context.Background()
		}
		p.ctx, p.cancel = context.WithCancel(parent)
		if rt.sessions != nil {
			p.ctx = context.WithValue(p.ctx, sessionKey{}, sv)
		}
		rt.parts[tp] = p
		rt.mu.Unlock()
		var wg sync.WaitGroup
		for i := range rt.cfg.Lanes {
			wg.Add(1)
			go func() { defer wg.Done(); rt.lane(p, i) }()
		}
		go func() { wg.Wait(); close(p.done) }()
		rt.Stats.Assigned.Add(1)
		rt.log.Info("partition assigned", "partition", tp.String(), "session", p.session)
	}
}

func (rt *Runtime) startSession(ctx context.Context, tp broker.TopicPartition) (any, error) {
	parent := context.WithoutCancel(ctx)
	var err error
	for attempt := 1; attempt <= rt.cfg.SessionStartAttempts; attempt++ {
		sctx, cancel := context.WithTimeout(parent, rt.cfg.CommitTimeout)
		var v any
		v, err = rt.sessions.StartSession(sctx, tp)
		cancel()
		if err == nil {
			return v, nil
		}
		rt.Stats.SessionStartErrors.Add(1)
		if attempt < rt.cfg.SessionStartAttempts {
			d := rt.cfg.Retry.Backoff(attempt, rand.Float64) //nolint:gosec // jitter only
			rt.log.Warn("start session failed; retrying", "partition", tp.String(), "attempt", attempt, "backoff", d, "err", err)
			time.Sleep(d)
		}
	}
	return nil, err
}

func (rt *Runtime) endSession(p *part) {
	if rt.sessions == nil {
		return
	}
	p.ended.Do(func() { rt.sessions.EndSession(p.tp, p.sessVal) })
}

// OnRevoked drains and commits the revoked partitions while still owned.
func (rt *Runtime) OnRevoked(ctx context.Context, a broker.Assignment) {
	ps := rt.detach(a)
	rt.Stats.Revoked.Add(int64(len(ps)))
	// The callback context may be a short poll deadline (memory broker); the
	// drain and commit carry their own bounds.
	rt.release(context.WithoutCancel(ctx), ps, true)
}

// OnLost abandons partitions without committing: ownership is already gone.
func (rt *Runtime) OnLost(_ context.Context, a broker.Assignment) {
	ps := rt.detach(a)
	rt.Stats.Lost.Add(int64(len(ps)))
	for _, p := range ps {
		p.stop()
		p.cancel()
		rt.endSession(p)
		rt.log.Warn("partition lost; uncommitted work will be redone by the next owner", "partition", p.tp.String())
	}
}

// detach removes sessions from the live set; each session is detached at most
// once, which makes revoke, lost, shutdown and Close-triggered revokes idempotent.
func (rt *Runtime) detach(a broker.Assignment) []*part {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	var out []*part
	for _, tp := range a.TopicPartitions() {
		if p := rt.parts[tp]; p != nil {
			delete(rt.parts, tp)
			out = append(out, p)
		}
	}
	return out
}

func (rt *Runtime) detachAll() []*part {
	rt.mu.Lock()
	defer rt.mu.Unlock()
	out := make([]*part, 0, len(rt.parts))
	for tp, p := range rt.parts {
		delete(rt.parts, tp)
		out = append(out, p)
	}
	return out
}

// release stops sessions, waits up to DrainTimeout for in-flight attempts,
// cancels stragglers, and optionally commits the completed prefixes.
func (rt *Runtime) release(ctx context.Context, ps []*part, commit bool) {
	if len(ps) == 0 {
		return
	}
	for _, p := range ps {
		p.stop()
	}
	timer := time.NewTimer(rt.cfg.DrainTimeout)
	defer timer.Stop()
	for _, p := range ps {
		select {
		case <-p.done:
		case <-timer.C:
			// Fire once for all: cancel every remaining session.
			rt.Stats.DrainTimeouts.Add(1)
			for _, q := range ps {
				q.cancel()
			}
			rt.log.Warn("drain timeout; cancelling in-flight handlers", "timeout", rt.cfg.DrainTimeout)
		case <-ctx.Done():
			for _, q := range ps {
				q.cancel()
			}
		}
	}
	if commit {
		rt.commit(ctx, ps, true)
	}
	for _, p := range ps {
		p.cancel()
		rt.endSession(p)
	}
}

// commit stores each session's contiguous prefix if it advanced. Holding
// commitMu across compute, call and bookkeeping keeps commits monotonic.
func (rt *Runtime) commit(ctx context.Context, ps []*part, final bool) {
	box := rt.consumer.Load()
	if box == nil || len(ps) == 0 {
		return
	}
	rt.commitMu.Lock()
	defer rt.commitMu.Unlock()
	offsets := map[broker.TopicPartition]int64{}
	for _, p := range ps {
		if !final && p.isStopping() {
			continue // its revoke path commits it
		}
		if next := p.committable(); next > p.lastCommitted.Load() {
			offsets[p.tp] = next
		}
	}
	if len(offsets) == 0 {
		return
	}
	cctx, cancel := context.WithTimeout(ctx, rt.cfg.CommitTimeout)
	defer cancel()
	cstart := time.Now()
	err := box.c.Commit(cctx, offsets)
	if rt.cfg.Observer != nil {
		rt.cfg.Observer.Committed(len(offsets), time.Since(cstart), err)
	}
	if err != nil {
		rt.Stats.CommitErrors.Add(1)
		lvl := slog.LevelWarn
		if !final && (errors.Is(err, broker.ErrStaleGeneration) || errors.Is(err, broker.ErrNotOwner)) {
			lvl = slog.LevelDebug // a rebalance is in progress; retried next tick or on revoke
		}
		rt.log.Log(ctx, lvl, "commit failed", "final", final, "partitions", len(offsets), "err", err)
		return
	}
	rt.Stats.Commits.Add(1)
	for _, p := range ps {
		if off, ok := offsets[p.tp]; ok {
			p.lastCommitted.Store(off)
		}
	}
}

func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	return s[:n] + "…"
}

var _ broker.GroupListener = (*Runtime)(nil)
