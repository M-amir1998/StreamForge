// Package aggregate defines the versioned window aggregate records that the
// outbox relay publishes to sf.aggregate.v1, and the reduction consumers
// apply to them.
//
// A record is a snapshot of one window at one revision. Revisions come from
// content (count while provisional, count+1 once final), so a given
// (window, revision) always has the same snapshot and the same bytes:
// duplicates after an uncertain publish, a relay crash or a state restore
// are byte-identical. Consumers keep the highest revision per window and
// never sum revisions.
package aggregate

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"sync"
	"time"

	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Version is the record format version.
const Version = 1

// Statuses.
const (
	StatusProvisional = "provisional" // the window may still change
	StatusFinal       = "final"       // the window never changes again
)

// Record is one window revision.
type Record struct {
	Version         int       `json:"aggregate_version"`
	OutputID        string    `json:"output_id"`
	Stage           string    `json:"stage"`
	TenantID        string    `json:"tenant_id"`
	AggregationKey  string    `json:"aggregation_key"`
	EventType       string    `json:"event_type"`
	Entity          string    `json:"entity"`
	Metric          string    `json:"metric"`
	WindowStart     time.Time `json:"window_start"`
	WindowEnd       time.Time `json:"window_end"`
	WindowSizeMS    int64     `json:"window_size_ms"`
	Revision        int64     `json:"revision"`
	Status          string    `json:"status"`
	FinalizedBy     string    `json:"finalized_by,omitempty"`
	Count           int64     `json:"count"`
	Sum             string    `json:"sum"` // fixed point, 6 decimals; mean = sum / count
	Min             string    `json:"min"`
	Max             string    `json:"max"`
	SourcePartition int32     `json:"source_partition"` // -1 if unknown (windows written before milestone 9)
}

// OutputID is the deterministic identity of one window revision.
func OutputID(stage, tenant, key, metric string, sizeMS int64, start time.Time, revision int64) string {
	h := sha256.New()
	for _, f := range []string{stage, tenant, key, metric, strconv.FormatInt(sizeMS, 10), strconv.FormatInt(start.UnixMicro(), 10), strconv.FormatInt(revision, 10)} {
		h.Write([]byte(f))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:32]
}

// FromWindow builds the record of a window snapshot.
func FromWindow(w state.Window) *Record {
	r := &Record{Version: Version, Stage: w.Key.Stage, TenantID: w.Key.TenantID, AggregationKey: w.Key.AggregationKey,
		EventType: w.EventType, Entity: w.Entity, Metric: w.Key.Metric, WindowStart: w.Key.Start.UTC(), WindowEnd: w.End.UTC(),
		WindowSizeMS: w.Key.Size.Milliseconds(), Revision: w.Revision, Status: StatusProvisional, FinalizedBy: w.FinalizedBy,
		Count: w.Count, Sum: state.FormatMicro(w.Sum), Min: state.FormatMicro(w.Min), Max: state.FormatMicro(w.Max), SourcePartition: w.Partition}
	if w.FinalizedBy != "" || w.Status == window.Final {
		r.Status = StatusFinal
	}
	r.OutputID = OutputID(r.Stage, r.TenantID, r.AggregationKey, r.Metric, r.WindowSizeMS, r.WindowStart, r.Revision)
	return r
}

// WindowID identifies the window (all revisions).
func (r *Record) WindowID() string {
	return OutputID(r.Stage, r.TenantID, r.AggregationKey, r.Metric, r.WindowSizeMS, r.WindowStart, 0)
}

// Key is the broker key: tenant|aggregation_key, like the normalized topic,
// so all revisions of a window land on one partition.
func (r *Record) Key() []byte { return []byte(r.TenantID + "|" + r.AggregationKey) }

// Validate checks a record.
func (r *Record) Validate() error {
	switch {
	case r.Version != Version:
		return fmt.Errorf("aggregate: unsupported version %d", r.Version)
	case r.Stage == "" || r.TenantID == "" || r.AggregationKey == "" || r.Metric == "":
		return errors.New("aggregate: stage, tenant_id, aggregation_key and metric are required")
	case r.WindowSizeMS <= 0 || !r.WindowEnd.After(r.WindowStart):
		return errors.New("aggregate: invalid window")
	case r.Count <= 0 || r.Revision < r.Count:
		return errors.New("aggregate: count must be positive and revision at least count")
	case r.Status != StatusProvisional && r.Status != StatusFinal:
		return fmt.Errorf("aggregate: invalid status %q", r.Status)
	case (r.Status == StatusFinal) != (r.Revision == r.Count+1):
		return errors.New("aggregate: revision must be count while provisional and count+1 once final")
	case r.OutputID != OutputID(r.Stage, r.TenantID, r.AggregationKey, r.Metric, r.WindowSizeMS, r.WindowStart, r.Revision):
		return errors.New("aggregate: output_id does not match the record")
	}
	for _, d := range []string{r.Sum, r.Min, r.Max} {
		if _, err := state.ParseDecimal(d); err != nil {
			return fmt.Errorf("aggregate: %w", err)
		}
	}
	return nil
}

// Encode returns the record's JSON bytes (deterministic for a given record).
func (r *Record) Encode() ([]byte, error) {
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return json.Marshal(r)
}

// Decode parses and validates a record; unknown fields are rejected.
func Decode(b []byte) (*Record, error) {
	dec := json.NewDecoder(bytes.NewReader(b))
	dec.DisallowUnknownFields()
	var r Record
	if err := dec.Decode(&r); err != nil {
		return nil, fmt.Errorf("aggregate: %w", err)
	}
	if dec.More() {
		return nil, errors.New("aggregate: trailing data")
	}
	r.WindowStart, r.WindowEnd = r.WindowStart.UTC(), r.WindowEnd.UTC()
	if err := r.Validate(); err != nil {
		return nil, err
	}
	return &r, nil
}

// ErrDivergent: two records of the same window revision differ. Content-
// derived revisions make that impossible for a correct producer.
var ErrDivergent = errors.New("aggregate: same window revision with different content")

// View keeps the latest revision of every window: the consumer-side
// reduction (highest revision wins; equal revisions must be identical).
type View struct {
	mu sync.Mutex
	m  map[string]*Record
	// Duplicates counts records whose revision was already seen.
	Duplicates int
	// Stale counts records older than the revision already kept.
	Stale int
}

// NewView returns an empty view.
func NewView() *View { return &View{m: map[string]*Record{}} }

// Add folds a record into the view. It reports whether the record became
// the window's latest revision.
func (v *View) Add(r *Record) (bool, error) {
	v.mu.Lock()
	defer v.mu.Unlock()
	id := r.WindowID()
	cur, ok := v.m[id]
	switch {
	case !ok || r.Revision > cur.Revision:
		v.m[id] = r
		return true, nil
	case r.Revision == cur.Revision:
		v.Duplicates++
		if !same(r, cur) {
			return false, fmt.Errorf("%w: %s revision %d", ErrDivergent, id, r.Revision)
		}
		return false, nil
	default:
		v.Stale++
		return false, nil
	}
}

// same compares records by content (times by instant, not representation).
func same(a, b *Record) bool {
	x, y := *a, *b
	if !x.WindowStart.Equal(y.WindowStart) || !x.WindowEnd.Equal(y.WindowEnd) {
		return false
	}
	x.WindowStart, x.WindowEnd, y.WindowStart, y.WindowEnd = time.Time{}, time.Time{}, time.Time{}, time.Time{}
	return x == y
}

// Latest returns the kept record of a window, if any.
func (v *View) Latest(stage, tenant, key, metric string, size time.Duration, start time.Time) (*Record, bool) {
	v.mu.Lock()
	defer v.mu.Unlock()
	r, ok := v.m[OutputID(stage, tenant, key, metric, size.Milliseconds(), start, 0)]
	return r, ok
}

// Len returns the number of windows in the view.
func (v *View) Len() int {
	v.mu.Lock()
	defer v.mu.Unlock()
	return len(v.m)
}
