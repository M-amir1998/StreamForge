// Package state is StreamForge's authoritative processing state: the
// deduplicating inbox, durable window accumulators, partition progress and
// partition-ownership fencing. PostgreSQL (internal/state/postgres) is the
// real implementation; Memory is a transactional in-process fake for unit
// tests (results obtained with it are labeled synthetic in-process).
//
// Correctness model (one Apply call = one transaction):
//  1. verify the caller's ownership epoch for (stage, partition) under a row
//     lock; a superseded epoch fails with ErrFenced and changes nothing;
//  2. insert each contribution's identity (tenant, stage, event_id) with its
//     semantic hash into the inbox; identities already present are
//     duplicates (same hash) or conflicts (different hash) and contribute
//     nothing;
//  3. add only newly inserted contributions to their window accumulators;
//  4. advance partition progress monotonically;
//  5. commit. Only then may the consumer commit the input offsets.
//
// Replaying an already applied batch (crash before the offset commit, an
// ambiguous commit, a rebalance) therefore changes nothing.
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

// Batch is the unit of one Apply transaction.
type Batch struct {
	Stage         string
	Partition     broker.TopicPartition
	Epoch         int64
	WindowSize    time.Duration
	Contributions []Contribution
	// NextOffset is the offset after the last input of the batch (progress).
	NextOffset int64
}

// Conflict is an identity seen again with a different semantic hash.
type Conflict struct {
	TenantID, EventID, ExistingHash, NewHash string
	Offset                                   int64
}

// ApplyResult summarizes an Apply.
type ApplyResult struct {
	Applied    int // contributions that changed window state
	Duplicates int // identity already applied with the same hash (or repeated in the batch)
	Conflicts  []Conflict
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
	EventType string
	Entity    string
	Count     int64
	Sum       *big.Int
	Min       *big.Int
	Max       *big.Int
	Revision  int64
}

// Progress is a partition's durable processing position.
type Progress struct {
	NextOffset   int64
	MaxEventTime time.Time
}

// Store is the authoritative state store.
type Store interface {
	// Acquire makes owner the owner of (stage, partition) and returns a new,
	// strictly larger epoch. Every Apply carrying an older epoch fails.
	Acquire(ctx context.Context, stage string, tp broker.TopicPartition, owner string) (int64, error)
	// Apply runs one batch transaction (see the package documentation).
	Apply(ctx context.Context, b Batch) (ApplyResult, error)
	// Windows lists a tenant's accumulators of a stage, ordered by key.
	Windows(ctx context.Context, stage, tenantID string, limit int) ([]Window, error)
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
	EventType string
	Entity    string
	Count     int64
	Sum       *big.Int
	Min, Max  int64
}

// WindowDeltas groups newly applied contributions by accumulator, ordered by
// key so concurrent transactions lock rows in the same order.
func WindowDeltas(stage string, size time.Duration, cs []Contribution) []*Delta {
	idx := map[WindowKey]*Delta{}
	var out []*Delta
	for _, c := range cs {
		start := WindowStart(c.EventTime, size)
		for _, m := range c.Metrics {
			k := WindowKey{TenantID: c.TenantID, Stage: stage, AggregationKey: c.AggregationKey, Metric: m.Name, Size: size, Start: start}
			d := idx[k]
			if d == nil {
				d = &Delta{Key: k, EventType: c.EventType, Entity: c.Entity, Sum: new(big.Int), Min: m.Micro, Max: m.Micro}
				idx[k] = d
				out = append(out, d)
			}
			d.Count++
			d.Sum.Add(d.Sum, big.NewInt(m.Micro))
			d.Min, d.Max = min(d.Min, m.Micro), max(d.Max, m.Micro)
		}
	}
	sort.Slice(out, func(i, j int) bool { return lessKey(out[i].Key, out[j].Key) })
	return out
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

// Prepared is a validated batch with in-batch repetitions resolved.
type Prepared struct {
	Unique     []Contribution // first occurrence per identity, ordered by (tenant, event_id)
	Duplicates int
	Conflicts  []Conflict
}

// Prepare validates the batch header and (if validate) every contribution,
// and resolves identities repeated inside the batch. Stores call it before
// opening a transaction.
func Prepare(b *Batch, validate bool) (Prepared, error) {
	var p Prepared
	if b.Stage == "" || len(b.Stage) > 128 || b.Epoch <= 0 || b.NextOffset < 0 {
		return p, fmt.Errorf("state: invalid batch header (stage %q, epoch %d)", b.Stage, b.Epoch)
	}
	if b.WindowSize < time.Second || b.WindowSize > 7*24*time.Hour || b.WindowSize%time.Second != 0 {
		return p, fmt.Errorf("state: window size %s must be whole seconds in [1s,7d]", b.WindowSize)
	}
	seen := map[[2]string]string{}
	for i := range b.Contributions {
		c := b.Contributions[i]
		if validate {
			if err := c.Validate(); err != nil {
				return p, fmt.Errorf("contribution %d (offset %d): %w", i, c.Offset, err)
			}
		}
		id := [2]string{c.TenantID, c.EventID}
		if h, ok := seen[id]; ok {
			if h == c.SemanticHash {
				p.Duplicates++
			} else {
				p.Conflicts = append(p.Conflicts, Conflict{TenantID: c.TenantID, EventID: c.EventID, ExistingHash: h, NewHash: c.SemanticHash, Offset: c.Offset})
			}
			continue
		}
		seen[id] = c.SemanticHash
		p.Unique = append(p.Unique, c)
	}
	sort.SliceStable(p.Unique, func(i, j int) bool {
		if p.Unique[i].TenantID != p.Unique[j].TenantID {
			return p.Unique[i].TenantID < p.Unique[j].TenantID
		}
		return p.Unique[i].EventID < p.Unique[j].EventID
	})
	return p, nil
}

// MaxEventTime returns the latest event time of cs (zero if empty).
func MaxEventTime(cs []Contribution) time.Time {
	var t time.Time
	for _, c := range cs {
		if c.EventTime.After(t) {
			t = c.EventTime
		}
	}
	return t
}
