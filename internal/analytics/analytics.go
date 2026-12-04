// Package analytics is the analytical projection of window aggregates: an
// append-only store of window revisions fed from sf.aggregate.v1, and the
// queries that read it.
//
// The projection is append-only and keyed by output_id (one row per window
// revision). An insert of a revision already present is a no-op, so replays
// of the aggregate topic, retries of an insert with an ambiguous outcome,
// and batches cut at different boundaries all leave the same rows. Queries
// never sum revisions: they select the latest revision per window
// explicitly (highest revision; revisions of one window are unique, so
// there are no ties).
//
// The projection is not committed atomically with the state store or with
// Kafka offsets. It trails the authoritative state (sf_window_state) by the
// outbox relay and sink lag; Reconcile measures that difference.
package analytics

import (
	"context"
	"errors"
	"fmt"
	"sort"
	"sync"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
)

// ErrDivergent: a revision already stored has different content. A correct
// producer cannot cause it (revisions derive from content); nothing of the
// batch is stored.
var ErrDivergent = errors.New("analytics: stored revision has different content")

// Row is one aggregate record with its source coordinates.
type Row struct {
	Record    *aggregate.Record
	Topic     string
	Partition int32
	Offset    int64
}

// InsertResult counts what an insert did.
type InsertResult struct {
	Inserted   int // new revisions
	Duplicates int // revisions already stored (or repeated in the batch), identical
}

// Cursor is a keyset position: results continue strictly after this
// window (in the result order: key, metric, size, start; byte order).
type Cursor struct {
	AggregationKey string    `json:"k"`
	Metric         string    `json:"m"`
	SizeMS         int64     `json:"s"`
	Start          time.Time `json:"t"`
}

// CursorOf returns the cursor positioned at r.
func CursorOf(r *aggregate.Record) *Cursor {
	return &Cursor{AggregationKey: r.AggregationKey, Metric: r.Metric, SizeMS: r.WindowSizeMS, Start: r.WindowStart}
}

// Query selects the latest revision of windows of one tenant.
type Query struct {
	Stage, TenantID string
	Metric          string    // optional
	AggregationKey  string    // optional, exact
	From, To        time.Time // optional: window_start in [From, To)
	SizeMS          int64     // optional: windows of this size only
	FinalOnly       bool      // only windows whose latest revision is final
	After           *Cursor   // optional: keyset pagination
	Limit           int       // 0: no limit
}

// Validate checks a query.
func (q Query) Validate() error {
	if q.Stage == "" || q.TenantID == "" {
		return errors.New("analytics: stage and tenant are required")
	}
	if !q.From.IsZero() && !q.To.IsZero() && !q.To.After(q.From) {
		return errors.New("analytics: to must be after from")
	}
	if q.Limit < 0 || q.SizeMS < 0 {
		return errors.New("analytics: negative limit or size")
	}
	return nil
}

func (c *Cursor) before(r *aggregate.Record) bool {
	return lessRecord(&aggregate.Record{AggregationKey: c.AggregationKey, Metric: c.Metric, WindowSizeMS: c.SizeMS, WindowStart: c.Start}, r)
}

// Counts summarizes a stage in the projection.
type Counts struct {
	Revisions int64 // stored rows
	Windows   int64 // distinct windows
	Final     int64 // windows whose latest revision is final
}

// Projection is the analytical store.
type Projection interface {
	// Insert stores the rows' revisions, all or nothing. Revisions already
	// stored with identical content are skipped; different content fails
	// the whole insert with ErrDivergent.
	Insert(ctx context.Context, rows []Row) (InsertResult, error)
	// Latest returns the latest revision of each matching window, ordered
	// by aggregation key, metric, window size and window start.
	Latest(ctx context.Context, q Query) ([]*aggregate.Record, error)
	// Tenants returns the tenants with windows in stage, sorted.
	Tenants(ctx context.Context, stage string) ([]string, error)
	// Counts summarizes stage.
	Counts(ctx context.Context, stage string) (Counts, error)
	// Freshness returns when the tenant's newest stored revision was
	// inserted (zero if none): the projection's data cutoff for the tenant.
	Freshness(ctx context.Context, stage, tenant string) (time.Time, error)
	// PruneSuperseded deletes up to limit revisions inserted before
	// olderThan ago that a higher revision of the same window supersedes.
	// Latest queries are unaffected; the revision history is shortened.
	PruneSuperseded(ctx context.Context, olderThan time.Duration, limit int) (int64, error)
}

// Same reports whether two records of one revision have identical content.
func Same(a, b *aggregate.Record) bool {
	ab, err1 := a.Encode()
	bb, err2 := b.Encode()
	return err1 == nil && err2 == nil && string(ab) == string(bb)
}

// Memory is an in-process projection (tests and the native demo).
type Memory struct {
	mu       sync.Mutex
	rows     map[string]Row       // by output_id
	inserted map[string]time.Time // by output_id
	// Now is the clock for insert times (default time.Now).
	Now func() time.Time
}

// NewMemory returns an empty projection.
func NewMemory() *Memory {
	return &Memory{rows: map[string]Row{}, inserted: map[string]time.Time{}, Now: time.Now}
}

// Insert implements Projection.
func (m *Memory) Insert(_ context.Context, rows []Row) (InsertResult, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var res InsertResult
	batch := map[string]Row{}
	for _, r := range rows {
		if err := r.Record.Validate(); err != nil {
			return InsertResult{}, err
		}
		id := r.Record.OutputID
		cur, ok := m.rows[id]
		if !ok {
			cur, ok = batch[id]
		}
		if ok {
			if !Same(cur.Record, r.Record) {
				return InsertResult{}, fmt.Errorf("%w: %s", ErrDivergent, id)
			}
			res.Duplicates++
			continue
		}
		batch[id] = r
		res.Inserted++
	}
	now := m.Now().UTC()
	for id, r := range batch {
		cp := *r.Record
		r.Record = &cp
		m.rows[id] = r
		m.inserted[id] = now
	}
	return res, nil
}

func windowKey(r *aggregate.Record) string { return r.WindowID() }

func lessRecord(a, b *aggregate.Record) bool {
	switch {
	case a.AggregationKey != b.AggregationKey:
		return a.AggregationKey < b.AggregationKey
	case a.Metric != b.Metric:
		return a.Metric < b.Metric
	case a.WindowSizeMS != b.WindowSizeMS:
		return a.WindowSizeMS < b.WindowSizeMS
	default:
		return a.WindowStart.Before(b.WindowStart)
	}
}

// Latest implements Projection.
func (m *Memory) Latest(_ context.Context, q Query) ([]*aggregate.Record, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	latest := map[string]*aggregate.Record{}
	for _, row := range m.rows {
		r := row.Record
		if r.Stage != q.Stage || r.TenantID != q.TenantID || (q.Metric != "" && r.Metric != q.Metric) ||
			(q.AggregationKey != "" && r.AggregationKey != q.AggregationKey) || (q.SizeMS != 0 && r.WindowSizeMS != q.SizeMS) ||
			(q.After != nil && !q.After.before(r)) ||
			(!q.From.IsZero() && r.WindowStart.Before(q.From)) || (!q.To.IsZero() && !r.WindowStart.Before(q.To)) {
			continue
		}
		k := windowKey(r)
		if cur, ok := latest[k]; !ok || r.Revision > cur.Revision {
			latest[k] = r
		}
	}
	out := make([]*aggregate.Record, 0, len(latest))
	for _, r := range latest {
		if q.FinalOnly && r.Status != aggregate.StatusFinal {
			continue
		}
		cp := *r
		out = append(out, &cp)
	}
	sort.Slice(out, func(i, j int) bool { return lessRecord(out[i], out[j]) })
	if q.Limit > 0 && len(out) > q.Limit {
		out = out[:q.Limit]
	}
	return out, nil
}

// Tenants implements Projection.
func (m *Memory) Tenants(_ context.Context, stage string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for _, row := range m.rows {
		if t := row.Record.TenantID; row.Record.Stage == stage && !seen[t] {
			seen[t] = true
			out = append(out, t)
		}
	}
	sort.Strings(out)
	return out, nil
}

// Counts implements Projection.
func (m *Memory) Counts(_ context.Context, stage string) (Counts, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var c Counts
	latest := map[string]*aggregate.Record{}
	for _, row := range m.rows {
		r := row.Record
		if r.Stage != stage {
			continue
		}
		c.Revisions++
		if cur, ok := latest[windowKey(r)]; !ok || r.Revision > cur.Revision {
			latest[windowKey(r)] = r
		}
	}
	c.Windows = int64(len(latest))
	for _, r := range latest {
		if r.Status == aggregate.StatusFinal {
			c.Final++
		}
	}
	return c, nil
}

// Freshness implements Projection.
func (m *Memory) Freshness(_ context.Context, stage, tenant string) (time.Time, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var latest time.Time
	for id, row := range m.rows {
		if row.Record.Stage == stage && row.Record.TenantID == tenant && m.inserted[id].After(latest) {
			latest = m.inserted[id]
		}
	}
	return latest, nil
}

// PruneSuperseded implements Projection.
func (m *Memory) PruneSuperseded(_ context.Context, olderThan time.Duration, limit int) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	top := map[string]int64{}
	for _, row := range m.rows {
		if k := windowKey(row.Record); row.Record.Revision > top[k] {
			top[k] = row.Record.Revision
		}
	}
	cutoff := m.Now().Add(-olderThan)
	var ids []string
	for id, row := range m.rows {
		if row.Record.Revision < top[windowKey(row.Record)] && m.inserted[id].Before(cutoff) {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	if limit > 0 && len(ids) > limit {
		ids = ids[:limit]
	}
	for _, id := range ids {
		delete(m.rows, id)
		delete(m.inserted, id)
	}
	return int64(len(ids)), nil
}

var _ Projection = (*Memory)(nil)
