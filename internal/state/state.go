// Package state is StreamForge's authoritative processing state: the
// deduplicating inbox, durable window accumulators, partition progress and
// partition-ownership fencing. PostgreSQL (internal/state/postgres) is the
// real implementation; Memory is a transactional in-process fake for unit
// tests (results obtained with it are labeled synthetic in-process).
//
// Correctness model (one Apply call = one transaction):
//  1. verify the caller's ownership epoch for (stage, partition) under a row
//     lock; a superseded epoch fails with ErrFenced and changes nothing;
//  2. walk the batch in offset order (see Plan). Each contribution is a
//     duplicate (identity already applied with the same semantic hash), a
//     conflict (same identity, different hash: never applied), late (every
//     window it belongs to is final for its tenant's watermark: not applied,
//     not recorded) or applied to its non-final windows, advancing the
//     tenant's watermark;
//  3. insert applied identities into the inbox, fold them into the window
//     accumulators, advance watermarks, mark windows final whose end plus
//     allowed lateness the watermark has passed, advance partition progress;
//  4. commit. Only then may the consumer commit the input offsets.
//
// Every decision is a function of the partition's input sequence in offset
// order, so results do not depend on how the input was split into batches,
// and replaying an already applied batch changes nothing.
package state

import (
	"context"
	"errors"
	"fmt"
	"math"
	"math/big"
	"sort"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Errors.
var (
	// ErrFenced: the caller's ownership epoch was superseded by a newer owner.
	ErrFenced = errors.New("state: ownership epoch superseded")
	// ErrData: the batch contains a record the store refuses (constraint or
	// value error). It is record-specific, not an infrastructure failure.
	ErrData = errors.New("state: record rejected by the store")
	// ErrNotFound: no such row.
	ErrNotFound = errors.New("state: not found")
	// ErrOwnership: a window already belongs to another partition (the
	// input is not partitioned by aggregation key, e.g. the topic was
	// repartitioned). Processing stops rather than merge state.
	ErrOwnership = errors.New("state: window owned by another partition")
	// ErrStateLimit: the batch would exceed the open-window limit of a
	// (partition, tenant). Nothing is applied; the partition stalls until the
	// limit is raised or windows finalize.
	ErrStateLimit = errors.New("state: open-window limit exceeded")
	// ErrStageMismatch: the stage was registered with a different definition.
	ErrStageMismatch = errors.New("state: stage registered with a different definition")
	// ErrNotRegistered: Apply for a stage that was never registered.
	ErrNotRegistered = errors.New("state: stage not registered")
	// ErrOutboxFull: the batch would leave more unpublished outbox rows on
	// its partition than Batch.MaxPendingOutbox (the relay is behind or
	// down). Nothing is written; the batch is retried once the relay drains.
	ErrOutboxFull = errors.New("state: outbox backlog limit exceeded")
)

// MicroScale is the fixed-point scale of metric values (6 decimal places,
// matching NUMERIC(38,6) and the normalizer's rounding).
const MicroScale = 1_000_000

// MaxAbsValue bounds a single metric value so that sums of up to 2^40
// contributions stay far inside NUMERIC(38,6).
const MaxAbsValue = 1e12

// Metric is a metric value in micro-units.
type Metric struct {
	Name  string
	Micro int64
}

// ToMicro converts a float metric to micro-units exactly for values that
// were rounded to 1e-6 by the normalizer.
func ToMicro(v float64) (int64, error) {
	if math.IsNaN(v) || math.IsInf(v, 0) || math.Abs(v) >= MaxAbsValue {
		return 0, fmt.Errorf("%w: metric value %v out of range", ErrData, v)
	}
	return int64(math.Round(v * MicroScale)), nil
}

// FormatMicro renders micro-units as a decimal with exactly 6 places.
func FormatMicro(m *big.Int) string {
	neg := m.Sign() < 0
	a := new(big.Int).Abs(m)
	q, r := new(big.Int).QuoRem(a, big.NewInt(MicroScale), new(big.Int))
	s := fmt.Sprintf("%s.%06d", q.String(), r.Int64())
	if neg {
		return "-" + s
	}
	return s
}

// ParseDecimal parses a decimal string (as PostgreSQL renders NUMERIC) into
// micro-units. More than 6 fractional digits is an error.
func ParseDecimal(s string) (*big.Int, error) {
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimPrefix(s, "-")
	ip, fp, _ := strings.Cut(s, ".")
	if len(fp) > 6 || ip == "" || !digits(ip) || !digits(fp) {
		return nil, fmt.Errorf("state: decimal %q", s)
	}
	fp += strings.Repeat("0", 6-len(fp))
	v, ok := new(big.Int).SetString(ip+fp, 10)
	if !ok {
		return nil, fmt.Errorf("state: decimal %q", s)
	}
	if neg {
		v.Neg(v)
	}
	return v, nil
}

func digits(s string) bool {
	for i := 0; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// Contribution is one normalized event's input to aggregation.
type Contribution struct {
	TenantID       string
	EventID        string
	SemanticHash   string
	NormalizedID   string
	EventType      string
	Entity         string
	AggregationKey string
	EventTime      time.Time // producer clock: assigns the window
	IngestedAt     time.Time // gateway clock: when the event was accepted
	Metrics        []Metric
	Offset         int64 // source offset in the consumed partition
}

const maxText = 512

func checkText(field, v string) error {
	if v == "" || len(v) > maxText || strings.IndexByte(v, 0) >= 0 {
		return fmt.Errorf("%w: %s must be 1..%d bytes without NUL", ErrData, field, maxText)
	}
	return nil
}

// Validate checks a contribution before it reaches the store, so that
// record-level problems are detected without a database round trip.
func (c *Contribution) Validate() error {
	if err := event.CheckTenantID(c.TenantID); err != nil {
		return fmt.Errorf("%w: %w", ErrData, err)
	}
	if err := event.CheckIdentifier("event_id", c.EventID, event.MaxEventIDLen); err != nil {
		return fmt.Errorf("%w: %w", ErrData, err)
	}
	if len(c.SemanticHash) != 64 {
		return fmt.Errorf("%w: semantic hash must be 64 hex characters", ErrData)
	}
	for _, f := range []struct{ n, v string }{{"normalized_id", c.NormalizedID}, {"event_type", c.EventType}, {"entity", c.Entity}, {"aggregation_key", c.AggregationKey}} {
		if err := checkText(f.n, f.v); err != nil {
			return err
		}
	}
	if c.EventTime.IsZero() || c.EventTime.Year() < 1970 || c.EventTime.Year() > 9999 {
		return fmt.Errorf("%w: event time %s out of range", ErrData, c.EventTime)
	}
	if c.IngestedAt.IsZero() || c.IngestedAt.Year() < 1970 || c.IngestedAt.Year() > 9999 {
		return fmt.Errorf("%w: ingestion time %s out of range", ErrData, c.IngestedAt)
	}
	if len(c.Metrics) == 0 || len(c.Metrics) > 16 {
		return fmt.Errorf("%w: 1..16 metrics required", ErrData)
	}
	for _, m := range c.Metrics {
		if err := checkText("metric", m.Name); err != nil {
			return err
		}
		if m.Micro <= -MaxAbsValue*MicroScale || m.Micro >= MaxAbsValue*MicroScale {
			return fmt.Errorf("%w: metric %s out of range", ErrData, m.Name)
		}
	}
	if c.Offset < 0 {
		return fmt.Errorf("%w: negative offset", ErrData)
	}
	return nil
}

// WindowStart returns the start of the tumbling window of size containing t:
// windows are half-open [start, start+size), aligned to the Unix epoch in UTC.
// Floor division keeps pre-epoch times correct.
func WindowStart(t time.Time, size time.Duration) time.Time {
	us, s := t.UnixMicro(), size.Microseconds()
	q := us / s
	if us%s != 0 && us < 0 {
		q--
	}
	return time.UnixMicro(q * s).UTC()
}

// StageDef is the immutable definition of a processing stage. Changing the
// window definition changes results, so it requires a new stage name.
type StageDef struct {
	Name   string
	Topic  string // the input topic whose partitions own the windows
	Window window.Spec
}

// Validate checks the definition.
func (d StageDef) Validate() error {
	if d.Name == "" || len(d.Name) > 128 || d.Topic == "" {
		return errors.New("state: stage name (1..128 bytes) and topic are required")
	}
	return d.Window.Validate()
}

// Batch is the unit of one Apply transaction. Contributions are in offset
// order (they are sorted by Offset defensively).
type Batch struct {
	Stage     string
	Partition broker.TopicPartition
	Epoch     int64
	Window    window.Spec // must equal the registered definition
	// MaxOpenWindows bounds non-final windows per (partition, tenant).
	MaxOpenWindows int64
	// MaxPendingOutbox bounds unpublished outbox rows per partition.
	MaxPendingOutbox int64
	Contributions    []Contribution
	// NextOffset is the offset after the last input of the batch (progress).
	NextOffset int64
}

// Conflict is an identity seen again with a different semantic hash.
type Conflict struct {
	TenantID, EventID, ExistingHash, NewHash string
	Offset                                   int64
}

// Late is a contribution that was not applied because every window it
// belongs to was already final.
type Late struct {
	Contribution Contribution
	Watermark    time.Time // the tenant's watermark when it was judged (zero with EndOfInput)
	EndOfInput   bool
}

// ApplyResult summarizes an Apply.
type ApplyResult struct {
	Applied         int // contributions that changed window state
	Duplicates      int // identity already applied with the same hash
	Conflicts       []Conflict
	Late            []Late
	LateWindowDrops int // (event, window) pairs skipped because the window was final
	Finalized       int // windows that became final in this transaction
	Emitted         int // outbox rows written (one per changed window)
}

// WindowKey identifies one accumulator.
type WindowKey struct {
	TenantID       string
	Stage          string
	AggregationKey string
	Metric         string
	Size           time.Duration
	Start          time.Time
}

// Window is an accumulator. Values are in micro-units.
type Window struct {
	Key       WindowKey
	End       time.Time
	Partition int32 // owning input partition; -1 for rows written before ownership was recorded
	EventType string
	Entity    string
	Count     int64
	Sum       *big.Int
	Min       *big.Int
	Max       *big.Int
	// Revision is derived from content, so it does not depend on batch
	// boundaries: Count while provisional, Count+1 once final.
	Revision    int64
	Status      window.Status
	FinalizedBy string // "watermark" or "end_of_input" when final
}

// Finalization causes.
const (
	FinalizedByWatermark  = "watermark"
	FinalizedByEndOfInput = "end_of_input"
)

// StreamMark is the watermark state of one (partition, tenant) stream.
type StreamMark struct {
	Partition   int32
	TenantID    string
	Mark        window.Mark
	OpenWindows int64
}

// InboxEntry is the metadata of one applied identity: no payload, no
// metric values.
type InboxEntry struct {
	EventID         string
	EventTime       time.Time // producer clock
	IngestedAt      time.Time // gateway clock
	ProcessedAt     time.Time // when the stage applied it
	SourceTopic     string
	SourcePartition int32
	SourceOffset    int64
}

// Progress is a partition's durable processing position.
type Progress struct {
	NextOffset    int64
	MaxEventTime  time.Time
	OutboxPending int64 // unpublished outbox rows of the partition
}

// OutboxRow is one window revision in the transactional outbox. Window
// holds the snapshot written by the transaction that changed it (Status is
// window.Final when final; provisional snapshots leave it empty).
type OutboxRow struct {
	ID        int64 // store sequence: claims return rows in ID order
	Window    Window
	CreatedAt time.Time
	Attempts  int // claims so far, including this one
}

// OutboxStats describes the backlog.
type OutboxStats struct {
	Pending       int64     // unpublished rows, including parked ones
	Parked        int64     // rows the broker refused permanently
	OldestPending time.Time // creation time of the oldest unpublished row (zero if none)
}

// Outbox is the relay's view of the transactional outbox. Claims are
// leases: a row claimed by one owner is not returned to another until the
// lease expires, so concurrent relays do disjoint work, and a relay that
// dies leaves its rows to be claimed again (and possibly republished).
type Outbox interface {
	// Claim leases up to limit unpublished, unparked rows whose lease is
	// absent or expired, in ID order.
	Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]OutboxRow, error)
	// MarkPublished records the broker's acknowledgement. Idempotent; rows
	// already published are ignored.
	MarkPublished(ctx context.Context, ids []int64) error
	// Release ends owner's lease on rows it could not publish, so they can
	// be claimed again at once.
	Release(ctx context.Context, owner string, ids []int64) error
	// Park takes a row the broker refused permanently out of the claim
	// queue; it stays unpublished (and counted) until an operator acts.
	Park(ctx context.Context, id int64, reason string) error
	// Prune deletes up to limit rows published before olderThan ago.
	// Unpublished rows are never deleted.
	Prune(ctx context.Context, olderThan time.Duration, limit int) (int64, error)
	// OutboxStats reports the backlog.
	OutboxStats(ctx context.Context) (OutboxStats, error)
}

// Store is the authoritative state store.
type Store interface {
	// Register records a stage definition, or verifies that it equals the
	// recorded one (ErrStageMismatch otherwise). Idempotent.
	Register(ctx context.Context, d StageDef) error
	// Acquire makes owner the owner of (stage, partition) and returns a new,
	// strictly larger epoch. Every Apply carrying an older epoch fails.
	Acquire(ctx context.Context, stage string, tp broker.TopicPartition, owner string) (int64, error)
	// Apply runs one batch transaction (see the package documentation).
	Apply(ctx context.Context, b Batch) (ApplyResult, error)
	// EndOfInput declares the stage's input complete: every open window
	// becomes final (FinalizedByEndOfInput) and every later contribution is
	// late. It returns the number of windows it finalized. Irreversible.
	EndOfInput(ctx context.Context, stage string) (int64, error)
	// Windows lists a tenant's accumulators of a stage, ordered by key.
	Windows(ctx context.Context, stage, tenantID string, limit int) ([]Window, error)
	// Watermarks lists the watermark state of every stream of a stage.
	Watermarks(ctx context.Context, stage string) ([]StreamMark, error)
	// Progress returns a partition's progress (ErrNotFound if none).
	Progress(ctx context.Context, stage string, tp broker.TopicPartition) (Progress, error)
	// InboxCount returns the number of applied identities of a stage (tests, reconciliation).
	InboxCount(ctx context.Context, stage string) (int64, error)
	Close()
}

// FormatMicroInt renders an int64 micro-unit value like FormatMicro.
func FormatMicroInt(m int64) string { return FormatMicro(big.NewInt(m)) }

// Delta is the combined contribution of one batch to one accumulator
// (store implementations use it; it is not part of the public API).
type Delta struct {
	Key       WindowKey
	End       time.Time
	EventType string
	Entity    string
	Count     int64
	Sum       *big.Int
	Min, Max  int64
}

func lessKey(a, b WindowKey) bool {
	switch {
	case a.TenantID != b.TenantID:
		return a.TenantID < b.TenantID
	case a.AggregationKey != b.AggregationKey:
		return a.AggregationKey < b.AggregationKey
	case a.Metric != b.Metric:
		return a.Metric < b.Metric
	case a.Size != b.Size:
		return a.Size < b.Size
	default:
		return a.Start.Before(b.Start)
	}
}

// Validate checks the batch header and (if contributions) every
// contribution. Stores call it before opening a transaction.
func (b *Batch) Validate(contributions bool) error {
	if b.Stage == "" || len(b.Stage) > 128 || b.Epoch <= 0 || b.NextOffset < 0 {
		return fmt.Errorf("state: invalid batch header (stage %q, epoch %d)", b.Stage, b.Epoch)
	}
	if err := b.Window.Validate(); err != nil {
		return fmt.Errorf("state: %w", err)
	}
	if b.MaxOpenWindows <= 0 {
		return errors.New("state: max open windows must be positive")
	}
	if b.MaxPendingOutbox <= 0 {
		return errors.New("state: max pending outbox must be positive")
	}
	if contributions {
		for i := range b.Contributions {
			if err := b.Contributions[i].Validate(); err != nil {
				return fmt.Errorf("contribution %d (offset %d): %w", i, b.Contributions[i].Offset, err)
			}
		}
	}
	return nil
}

// Identity is a contribution's deduplication key within a stage.
type Identity struct{ TenantID, EventID string }

// Identities returns the distinct identities of the batch.
func (b *Batch) Identities() []Identity {
	seen := map[Identity]bool{}
	var out []Identity
	for _, c := range b.Contributions {
		id := Identity{c.TenantID, c.EventID}
		if !seen[id] {
			seen[id] = true
			out = append(out, id)
		}
	}
	return out
}

// Tenants returns the distinct tenants of the batch, sorted.
func (b *Batch) Tenants() []string {
	seen := map[string]bool{}
	var out []string
	for _, c := range b.Contributions {
		if !seen[c.TenantID] {
			seen[c.TenantID] = true
			out = append(out, c.TenantID)
		}
	}
	sort.Strings(out)
	return out
}

// Plan is the outcome of walking a batch in offset order.
type Plan struct {
	Result  ApplyResult // Applied/Duplicates/Conflicts/Late/LateWindowDrops
	Applied []Contribution
	Deltas  []*Delta               // per accumulator, sorted by key
	Marks   map[string]window.Mark // tenant -> mark after the batch (tenants with applied events)
	MaxTime time.Time              // latest applied event time
}

// MakePlan resolves every contribution of b in offset order. existing maps
// identities already in the inbox to their semantic hash; marks holds the
// current mark of each tenant of the partition; ended reports end of input.
// It is pure: stores apply the returned plan in one transaction.
func MakePlan(b *Batch, existing map[Identity]string, marks map[string]window.Mark, ended bool) Plan {
	cs := append([]Contribution(nil), b.Contributions...)
	sort.SliceStable(cs, func(i, j int) bool { return cs[i].Offset < cs[j].Offset })
	p := Plan{Marks: map[string]window.Mark{}}
	applied := map[Identity]string{}
	idx := map[WindowKey]*Delta{}
	for _, c := range cs {
		id := Identity{c.TenantID, c.EventID}
		h, ok := existing[id]
		if !ok {
			h, ok = applied[id]
		}
		if ok {
			if h == c.SemanticHash {
				p.Result.Duplicates++
			} else {
				p.Result.Conflicts = append(p.Result.Conflicts, Conflict{TenantID: c.TenantID, EventID: c.EventID, ExistingHash: h, NewHash: c.SemanticHash, Offset: c.Offset})
			}
			continue
		}
		m, touched := p.Marks[c.TenantID]
		if !touched {
			m = marks[c.TenantID]
		}
		m.EndOfInput = ended
		d := b.Window.Decide(c.EventTime, m)
		p.Result.LateWindowDrops += d.Dropped
		if d.Late() {
			wm, _ := b.Window.Watermark(m)
			p.Result.Late = append(p.Result.Late, Late{Contribution: c, Watermark: wm, EndOfInput: ended})
			continue
		}
		applied[id] = c.SemanticHash
		p.Applied = append(p.Applied, c)
		p.Marks[c.TenantID] = m.Advance(c.EventTime)
		if c.EventTime.After(p.MaxTime) {
			p.MaxTime = c.EventTime
		}
		for _, start := range d.Apply {
			for _, mt := range c.Metrics {
				k := WindowKey{TenantID: c.TenantID, Stage: b.Stage, AggregationKey: c.AggregationKey, Metric: mt.Name, Size: b.Window.Size, Start: start}
				dl := idx[k]
				if dl == nil {
					dl = &Delta{Key: k, End: b.Window.End(start), EventType: c.EventType, Entity: c.Entity, Sum: new(big.Int), Min: mt.Micro, Max: mt.Micro}
					idx[k] = dl
					p.Deltas = append(p.Deltas, dl)
				}
				dl.Count++
				dl.Sum.Add(dl.Sum, big.NewInt(mt.Micro))
				dl.Min, dl.Max = min(dl.Min, mt.Micro), max(dl.Max, mt.Micro)
			}
		}
	}
	sort.Slice(p.Deltas, func(i, j int) bool { return lessKey(p.Deltas[i].Key, p.Deltas[j].Key) })
	p.Result.Applied = len(p.Applied)
	return p
}
