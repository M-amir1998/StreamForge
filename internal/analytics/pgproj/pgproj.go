// Package pgproj is the PostgreSQL implementation of the analytics
// projection (schema sf_analytics). It is the projection backend of the
// minimal deployment profile; it does not read the state store's tables.
package pgproj

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
)

// Schema holds the projection's tables and its migration bookkeeping.
const Schema = "sf_analytics"

//go:embed migrations/*.sql
var embedded embed.FS

// Migrations returns the projection's migration set.
func Migrations() postgres.Set {
	sub, err := fs.Sub(embedded, "migrations")
	if err != nil {
		panic(err) // embedded directory always exists
	}
	return postgres.Set{FS: sub, Schema: Schema, Table: "schema_migrations"}
}

// Migrate applies the projection's pending migrations.
func Migrate(ctx context.Context, pool *pgxpool.Pool) ([]int, error) {
	return postgres.MigrateSet(ctx, pool, Migrations())
}

// Store is the PostgreSQL projection.
type Store struct {
	pool      *pgxpool.Pool
	txTimeout time.Duration
}

// New wraps a pool (opened with postgres.Open, which refuses DSNs carrying
// a password). txTimeout bounds one insert transaction.
func New(pool *pgxpool.Pool, txTimeout time.Duration) *Store {
	if txTimeout <= 0 {
		txTimeout = 5 * time.Second
	}
	return &Store{pool: pool, txTimeout: txTimeout}
}

type columns struct {
	id, stage, tenant, key, etype, entity, metric, status, finBy, sum, mn, mx, topic []string
	size, rev, count, offset                                                         []int64
	start, end                                                                       []time.Time
	srcPart, kPart                                                                   []int32
}

func (c *columns) add(r analytics.Row) {
	a := r.Record
	c.id, c.stage, c.tenant, c.key = append(c.id, a.OutputID), append(c.stage, a.Stage), append(c.tenant, a.TenantID), append(c.key, a.AggregationKey)
	c.etype, c.entity, c.metric, c.status = append(c.etype, a.EventType), append(c.entity, a.Entity), append(c.metric, a.Metric), append(c.status, a.Status)
	c.finBy, c.sum, c.mn, c.mx, c.topic = append(c.finBy, a.FinalizedBy), append(c.sum, a.Sum), append(c.mn, a.Min), append(c.mx, a.Max), append(c.topic, r.Topic)
	c.size, c.rev, c.count, c.offset = append(c.size, a.WindowSizeMS), append(c.rev, a.Revision), append(c.count, a.Count), append(c.offset, r.Offset)
	c.start, c.end = append(c.start, a.WindowStart), append(c.end, a.WindowEnd)
	c.srcPart, c.kPart = append(c.srcPart, a.SourcePartition), append(c.kPart, r.Partition)
}

func (c *columns) args() []any {
	return []any{c.id, c.stage, c.tenant, c.key, c.etype, c.entity, c.metric, c.size, c.start, c.end, c.rev, c.status, c.finBy,
		c.count, c.sum, c.mn, c.mx, c.srcPart, c.topic, c.kPart, c.offset}
}

const input = `unnest($1::text[], $2::text[], $3::text[], $4::text[], $5::text[], $6::text[], $7::text[], $8::bigint[],
	$9::timestamptz[], $10::timestamptz[], $11::bigint[], $12::text[], $13::text[], $14::bigint[], $15::text[], $16::text[],
	$17::text[], $18::integer[], $19::text[], $20::integer[], $21::bigint[])
	AS i(output_id, stage, tenant_id, aggregation_key, event_type, entity, metric, window_size_ms, window_start, window_end,
	     revision, status, finalized_by, count, sum, min, max, source_partition, kafka_topic, kafka_partition, kafka_offset)`

// Insert implements analytics.Projection: one transaction inserts the new
// revisions (ON CONFLICT DO NOTHING on output_id), then verifies that every
// revision of the batch now stored has the batch's content. Any difference
// rolls the whole insert back with ErrDivergent.
func (s *Store) Insert(ctx context.Context, rows []analytics.Row) (analytics.InsertResult, error) {
	var res analytics.InsertResult
	uniq := make([]analytics.Row, 0, len(rows))
	seen := make(map[string]*aggregate.Record, len(rows))
	for _, r := range rows {
		if err := r.Record.Validate(); err != nil {
			return analytics.InsertResult{}, err
		}
		if prev, ok := seen[r.Record.OutputID]; ok {
			if !analytics.Same(prev, r.Record) {
				return analytics.InsertResult{}, fmt.Errorf("%w: %s (twice in one batch)", analytics.ErrDivergent, r.Record.OutputID)
			}
			res.Duplicates++
			continue
		}
		seen[r.Record.OutputID] = r.Record
		uniq = append(uniq, r)
	}
	if len(uniq) == 0 {
		return res, nil
	}
	var c columns
	for _, r := range uniq {
		c.add(r)
	}
	ctx, cancel := context.WithTimeout(ctx, s.txTimeout)
	defer cancel()
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT set_config('statement_timeout', $1, true)`, fmt.Sprintf("%dms", s.txTimeout.Milliseconds())); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO sf_analytics.aggregate_revisions (output_id, stage, tenant_id, aggregation_key, event_type, entity, metric,
				window_size_ms, window_start, window_end, revision, status, finalized_by, count, sum, min, max, source_partition,
				kafka_topic, kafka_partition, kafka_offset)
			SELECT output_id, stage, tenant_id, aggregation_key, event_type, entity, metric, window_size_ms, window_start, window_end,
				revision, status, NULLIF(finalized_by, ''), count, sum::numeric, min::numeric, max::numeric, source_partition,
				kafka_topic, kafka_partition, kafka_offset
			FROM `+input+`
			ORDER BY output_id
			ON CONFLICT (output_id) DO NOTHING`, c.args()...)
		if err != nil {
			return err
		}
		res.Inserted = int(tag.RowsAffected())
		res.Duplicates += len(uniq) - res.Inserted
		var bad []string
		r, err := tx.Query(ctx, `
			SELECT i.output_id FROM `+input+`
			JOIN sf_analytics.aggregate_revisions r USING (output_id)
			WHERE (r.stage, r.tenant_id, r.aggregation_key, r.event_type, r.entity, r.metric, r.window_size_ms, r.window_start,
			       r.window_end, r.revision, r.status, COALESCE(r.finalized_by, ''), r.count, r.sum, r.min, r.max, r.source_partition)
			IS DISTINCT FROM
			      (i.stage, i.tenant_id, i.aggregation_key, i.event_type, i.entity, i.metric, i.window_size_ms, i.window_start,
			       i.window_end, i.revision, i.status, i.finalized_by, i.count, i.sum::numeric, i.min::numeric, i.max::numeric, i.source_partition)
			LIMIT 10`, c.args()...)
		if err != nil {
			return err
		}
		if bad, err = pgx.CollectRows(r, pgx.RowTo[string]); err != nil {
			return err
		}
		if len(bad) > 0 {
			return fmt.Errorf("%w: %v", analytics.ErrDivergent, bad)
		}
		return nil
	})
	if err != nil {
		if errors.Is(err, analytics.ErrDivergent) {
			return analytics.InsertResult{}, err
		}
		return analytics.InsertResult{}, fmt.Errorf("analytics: insert: %w", err)
	}
	return res, nil
}

// Latest implements analytics.Projection with DISTINCT ON over the window,
// highest revision first (revisions of a window are unique: no ties).
func (s *Store) Latest(ctx context.Context, q analytics.Query) ([]*aggregate.Record, error) {
	if err := q.Validate(); err != nil {
		return nil, err
	}
	query, args := latestStatement(q)
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []*aggregate.Record
	for rows.Next() {
		r := &aggregate.Record{Version: aggregate.Version}
		var sum, mn, mx string
		if err := rows.Scan(&r.OutputID, &r.Stage, &r.TenantID, &r.AggregationKey, &r.EventType, &r.Entity, &r.Metric, &r.WindowSizeMS,
			&r.WindowStart, &r.WindowEnd, &r.Revision, &r.Status, &r.FinalizedBy, &r.Count, &sum, &mn, &mx, &r.SourcePartition); err != nil {
			return nil, err
		}
		r.WindowStart, r.WindowEnd = r.WindowStart.UTC(), r.WindowEnd.UTC()
		for _, f := range []struct {
			in  string
			out *string
		}{{sum, &r.Sum}, {mn, &r.Min}, {mx, &r.Max}} {
			v, err := state.ParseDecimal(f.in)
			if err != nil {
				return nil, err
			}
			*f.out = state.FormatMicro(v)
		}
		if err := r.Validate(); err != nil {
			return nil, fmt.Errorf("analytics: stored row %s: %w", r.OutputID, err)
		}
		out = append(out, r)
	}
	return out, rows.Err()
}

// Tenants implements analytics.Projection.
func (s *Store) Tenants(ctx context.Context, stage string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT tenant_id FROM sf_analytics.aggregate_revisions WHERE stage = $1 GROUP BY tenant_id ORDER BY tenant_id COLLATE "C"`, stage)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[string])
}

// Counts implements analytics.Projection.
func (s *Store) Counts(ctx context.Context, stage string) (analytics.Counts, error) {
	var c analytics.Counts
	err := s.pool.QueryRow(ctx, `
		SELECT (SELECT count(*) FROM sf_analytics.aggregate_revisions WHERE stage = $1),
		       count(*), count(*) FILTER (WHERE status = 'final')
		FROM (SELECT DISTINCT ON (tenant_id, aggregation_key, metric, window_size_ms, window_start) status
		      FROM sf_analytics.aggregate_revisions WHERE stage = $1
		      ORDER BY tenant_id, aggregation_key, metric, window_size_ms, window_start, revision DESC) l`, stage).
		Scan(&c.Revisions, &c.Windows, &c.Final)
	return c, err
}

// Freshness implements analytics.Projection.
func (s *Store) Freshness(ctx context.Context, stage, tenant string) (time.Time, error) {
	var t *time.Time
	err := s.pool.QueryRow(ctx, `SELECT max(inserted_at) FROM sf_analytics.aggregate_revisions WHERE stage = $1 AND tenant_id = $2`, stage, tenant).Scan(&t)
	if err != nil || t == nil {
		return time.Time{}, err
	}
	return t.UTC(), nil
}

// PruneSuperseded implements analytics.Projection: a revision is deleted
// only if a higher revision of the same window is stored, so the latest
// revision of every window stays.
func (s *Store) PruneSuperseded(ctx context.Context, olderThan time.Duration, limit int) (int64, error) {
	if limit <= 0 {
		limit = 10_000
	}
	tag, err := s.pool.Exec(ctx, `
		DELETE FROM sf_analytics.aggregate_revisions WHERE output_id IN (
			SELECT r.output_id FROM sf_analytics.aggregate_revisions r
			WHERE r.inserted_at < now() - $1 * interval '1 millisecond'
			  AND EXISTS (SELECT 1 FROM sf_analytics.aggregate_revisions h
			              WHERE h.stage = r.stage AND h.tenant_id = r.tenant_id AND h.aggregation_key = r.aggregation_key
			                AND h.metric = r.metric AND h.window_size_ms = r.window_size_ms AND h.window_start = r.window_start
			                AND h.revision > r.revision)
			ORDER BY r.output_id LIMIT $2)`, olderThan.Milliseconds(), limit)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

var _ analytics.Projection = (*Store)(nil)

// latestStatement builds the latest-revision read for q. The SQL text is
// assembled from constant fragments only (one per filter that q sets), and
// every value is a bound parameter. A filter that is not set is left out
// rather than guarded with "NOT $n OR ...": a guarded predicate cannot become
// an index condition in a generic plan, which a cached prepared statement may
// use, so every later page would re-read the tenant's revisions from the start.
// With the predicates present only when set, the keyset bounds the scan of
// aggregate_revisions_window in custom and generic plans alike.
func latestStatement(q analytics.Query) (string, []any) {
	args := []any{q.Stage, q.TenantID}
	arg := func(v any) string {
		args = append(args, v)
		return fmt.Sprintf("$%d", len(args))
	}
	var b strings.Builder
	b.WriteString(`
		SELECT output_id, stage, tenant_id, aggregation_key, event_type, entity, metric, window_size_ms, window_start, window_end,
		       revision, status, finalized_by, count, sum, min, max, source_partition
		FROM (
			SELECT DISTINCT ON (aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start)
			       output_id, stage, tenant_id, aggregation_key, event_type, entity, metric, window_size_ms, window_start, window_end,
			       revision, status, COALESCE(finalized_by, '') AS finalized_by, count, sum::text AS sum, min::text AS min, max::text AS max,
			       source_partition
			FROM sf_analytics.aggregate_revisions
			WHERE stage = $1 AND tenant_id = $2`)
	if q.Metric != "" {
		b.WriteString(` AND metric = ` + arg(q.Metric))
	}
	if q.AggregationKey != "" {
		b.WriteString(` AND aggregation_key = ` + arg(q.AggregationKey))
	}
	if !q.From.IsZero() {
		b.WriteString(` AND window_start >= ` + arg(q.From) + `::timestamptz`)
	}
	if !q.To.IsZero() {
		b.WriteString(` AND window_start < ` + arg(q.To) + `::timestamptz`)
	}
	if q.SizeMS != 0 {
		b.WriteString(` AND window_size_ms = ` + arg(q.SizeMS) + `::bigint`)
	}
	if c := q.After; c != nil {
		b.WriteString(` AND (aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start) > (` +
			arg(c.AggregationKey) + `::text COLLATE "C", ` + arg(c.Metric) + `::text COLLATE "C", ` +
			arg(c.SizeMS) + `::bigint, ` + arg(c.Start) + `::timestamptz)`)
	}
	b.WriteString(`
			ORDER BY aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start, revision DESC
		) l`)
	if q.FinalOnly {
		b.WriteString(`
		WHERE status = 'final'`)
	}
	b.WriteString(`
		ORDER BY aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start`)
	if q.Limit > 0 {
		b.WriteString(`
		LIMIT ` + arg(int64(q.Limit)))
	}
	return b.String(), args
}
