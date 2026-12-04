// Package postgres implements state.Store on PostgreSQL with pgx.
//
// Transactions run at READ COMMITTED. Correctness does not rely on snapshot
// isolation: the ownership row is locked FOR UPDATE for the whole
// transaction (serializing state changes per partition and fencing stale
// owners), the inbox primary key decides first-writer-wins for identities,
// and accumulator updates are atomic in-place upserts. Keys are written in a
// fixed order so concurrent transactions acquire row locks consistently.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
)

// Config configures the pool.
type Config struct {
	// DSN without a password (URL or key=value form).
	DSN string
	// Password is read by the caller from a mounted secret file.
	Password        string
	MaxConns        int32
	MaxConnLifetime time.Duration
	// TxTimeout bounds one Apply transaction (it must stay below the
	// consumer drain timeout). LockTimeout bounds waiting for a row lock.
	TxTimeout   time.Duration
	LockTimeout time.Duration
	// SkipValidation disables Go-side contribution validation (tests use it
	// to prove that database constraint failures roll back completely).
	SkipValidation bool
}

// DSNHasPassword reports whether dsn embeds a password.
func DSNHasPassword(dsn string) bool {
	if strings.HasPrefix(dsn, "postgres://") || strings.HasPrefix(dsn, "postgresql://") {
		u, err := url.Parse(dsn)
		if err != nil {
			return true // refuse what we cannot inspect
		}
		if _, set := u.User.Password(); set {
			return true
		}
		return u.Query().Has("password")
	}
	for _, f := range strings.Fields(dsn) {
		if strings.HasPrefix(strings.ToLower(f), "password=") {
			return true
		}
	}
	return false
}

// Store is the PostgreSQL state store.
type Store struct {
	pool *pgxpool.Pool
	cfg  Config
}

// Open connects a bounded pool. It does not run migrations.
func Open(ctx context.Context, cfg Config) (*Store, error) {
	if DSNHasPassword(cfg.DSN) {
		return nil, errors.New("postgres: the DSN must not contain a password; provide it via SF_POSTGRES_PASSWORD_FILE")
	}
	pc, err := pgxpool.ParseConfig(cfg.DSN)
	if err != nil {
		return nil, fmt.Errorf("postgres: dsn: %w", err)
	}
	if cfg.Password != "" {
		pc.ConnConfig.Password = cfg.Password
	}
	if cfg.MaxConns <= 0 {
		cfg.MaxConns = 8
	}
	if cfg.MaxConnLifetime <= 0 {
		cfg.MaxConnLifetime = 30 * time.Minute
	}
	if cfg.TxTimeout <= 0 {
		cfg.TxTimeout = 5 * time.Second
	}
	if cfg.LockTimeout <= 0 {
		cfg.LockTimeout = 2 * time.Second
	}
	pc.MaxConns, pc.MaxConnLifetime = cfg.MaxConns, cfg.MaxConnLifetime
	pc.ConnConfig.ConnectTimeout = 5 * time.Second
	pc.ConnConfig.RuntimeParams["application_name"] = "streamforge"
	pool, err := pgxpool.NewWithConfig(ctx, pc)
	if err != nil {
		return nil, fmt.Errorf("postgres: %w", err)
	}
	return &Store{pool: pool, cfg: cfg}, nil
}

// Pool exposes the pool (migrations, tests).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

// Ping checks connectivity (readiness).
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// Close implements state.Store.
func (s *Store) Close() { s.pool.Close() }

// Acquire implements state.Store.
func (s *Store) Acquire(ctx context.Context, stage string, tp broker.TopicPartition, owner string) (int64, error) {
	var epoch int64
	err := s.pool.QueryRow(ctx, `
		INSERT INTO sf_partition_owner (stage, topic, partition, epoch, owner) VALUES ($1, $2, $3, 1, $4)
		ON CONFLICT (stage, topic, partition) DO UPDATE
		SET epoch = sf_partition_owner.epoch + 1, owner = EXCLUDED.owner, acquired_at = now()
		RETURNING epoch`, stage, tp.Topic, tp.Partition, owner).Scan(&epoch)
	if err != nil {
		return 0, classify(err)
	}
	return epoch, nil
}

// Apply implements state.Store.
func (s *Store) Apply(ctx context.Context, b state.Batch) (state.ApplyResult, error) {
	p, err := state.Prepare(&b, !s.cfg.SkipValidation)
	if err != nil {
		return state.ApplyResult{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.cfg.TxTimeout)
	defer cancel()
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{IsoLevel: pgx.ReadCommitted})
	if err != nil {
		return state.ApplyResult{}, classify(err)
	}
	// Rollback after Commit is a no-op; use a fresh context so a cancelled
	// caller still releases the connection cleanly.
	defer func() {
		rctx, rcancel := context.WithTimeout(context.Background(), 2*time.Second)
		_ = tx.Rollback(rctx)
		rcancel()
	}()
	res, err := s.applyTx(ctx, tx, b, p)
	if err != nil {
		return state.ApplyResult{}, classify(err)
	}
	if err := tx.Commit(ctx); err != nil {
		// The outcome of a failed COMMIT is unknown; the caller retries and
		// the inbox makes the retry a no-op if it did commit.
		return state.ApplyResult{}, fmt.Errorf("postgres: commit outcome unknown: %w", err)
	}
	return res, nil
}

func (s *Store) applyTx(ctx context.Context, tx pgx.Tx, b state.Batch, p state.Prepared) (state.ApplyResult, error) {
	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)`,
		fmt.Sprintf("%dms", s.cfg.LockTimeout.Milliseconds()), fmt.Sprintf("%dms", s.cfg.TxTimeout.Milliseconds())); err != nil {
		return state.ApplyResult{}, err
	}
	var epoch int64
	err := tx.QueryRow(ctx, `SELECT epoch FROM sf_partition_owner WHERE stage = $1 AND topic = $2 AND partition = $3 FOR UPDATE`,
		b.Stage, b.Partition.Topic, b.Partition.Partition).Scan(&epoch)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && epoch != b.Epoch {
		return state.ApplyResult{}, state.ErrFenced
	}
	if err != nil {
		return state.ApplyResult{}, err
	}
	res := state.ApplyResult{Duplicates: p.Duplicates, Conflicts: append([]state.Conflict(nil), p.Conflicts...)}

	// 1. Inbox: first writer wins per identity.
	n := len(p.Unique)
	tenants, ids, hashes, nids := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
	times, ingested, offs := make([]time.Time, n), make([]time.Time, n), make([]int64, n)
	for i, c := range p.Unique {
		tenants[i], ids[i], hashes[i], nids[i], times[i], ingested[i], offs[i] = c.TenantID, c.EventID, c.SemanticHash, c.NormalizedID, c.EventTime.UTC(), c.IngestedAt.UTC(), c.Offset
	}
	inserted := map[[2]string]bool{}
	if n > 0 {
		rows, err := tx.Query(ctx, `
			INSERT INTO sf_inbox (tenant_id, stage, event_id, semantic_hash, normalized_id, event_time, ingested_at, source_topic, source_partition, source_offset)
			SELECT u.t, $2, u.e, u.h, u.n, u.et, u.it, $3, $4, u.o
			FROM unnest($1::text[], $5::text[], $6::text[], $7::text[], $8::timestamptz[], $9::timestamptz[], $10::bigint[]) AS u(t, e, h, n, et, it, o)
			ON CONFLICT DO NOTHING
			RETURNING tenant_id, event_id`,
			tenants, b.Stage, b.Partition.Topic, b.Partition.Partition, ids, hashes, nids, times, ingested, offs)
		if err != nil {
			return res, err
		}
		for rows.Next() {
			var t, e string
			if err := rows.Scan(&t, &e); err != nil {
				rows.Close()
				return res, err
			}
			inserted[[2]string{t, e}] = true
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return res, err
		}
	}

	// 2. Identities that were not inserted: duplicate or conflict.
	var fresh []state.Contribution
	var oldT, oldE []string
	byID := map[[2]string]state.Contribution{}
	for _, c := range p.Unique {
		k := [2]string{c.TenantID, c.EventID}
		if inserted[k] {
			fresh = append(fresh, c)
			continue
		}
		oldT, oldE = append(oldT, c.TenantID), append(oldE, c.EventID)
		byID[k] = c
	}
	if len(oldT) > 0 {
		rows, err := tx.Query(ctx, `
			SELECT i.tenant_id, i.event_id, i.semantic_hash FROM sf_inbox i
			JOIN unnest($1::text[], $2::text[]) AS u(t, e) ON i.tenant_id = u.t AND i.event_id = u.e
			WHERE i.stage = $3`, oldT, oldE, b.Stage)
		if err != nil {
			return res, err
		}
		for rows.Next() {
			var t, e, h string
			if err := rows.Scan(&t, &e, &h); err != nil {
				rows.Close()
				return res, err
			}
			c := byID[[2]string{t, e}]
			if h == c.SemanticHash {
				res.Duplicates++
			} else {
				res.Conflicts = append(res.Conflicts, state.Conflict{TenantID: t, EventID: e, ExistingHash: h, NewHash: c.SemanticHash, Offset: c.Offset})
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return res, err
		}
	}
	if len(res.Conflicts) > 0 {
		k := len(res.Conflicts)
		ct, ce, ceh, cch, co := make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]int64, k)
		for i, c := range res.Conflicts {
			ct[i], ce[i], ceh[i], cch[i], co[i] = c.TenantID, c.EventID, c.ExistingHash, c.NewHash, c.Offset
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO sf_inbox_conflict (tenant_id, stage, event_id, existing_hash, conflicting_hash, source_partition, source_offset)
			SELECT u.t, $2, u.e, u.eh, u.ch, $3, u.o FROM unnest($1::text[], $4::text[], $5::text[], $6::text[], $7::bigint[]) AS u(t, e, eh, ch, o)
			ON CONFLICT DO NOTHING`, ct, b.Stage, b.Partition.Partition, ce, ceh, cch, co); err != nil {
			return res, err
		}
	}

	// 3. Accumulators: only newly applied contributions, in key order.
	ds := state.WindowDeltas(b.Stage, b.WindowSize, fresh)
	if len(ds) > 0 {
		k := len(ds)
		wt, wk, wm, wet, wen, ws, wmin, wmax := make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k)
		wst, wc := make([]time.Time, k), make([]int64, k)
		for i, d := range ds {
			wt[i], wk[i], wm[i], wst[i] = d.Key.TenantID, d.Key.AggregationKey, d.Key.Metric, d.Key.Start
			wet[i], wen[i], wc[i] = d.EventType, d.Entity, d.Count
			ws[i], wmin[i], wmax[i] = state.FormatMicro(d.Sum), state.FormatMicroInt(d.Min), state.FormatMicroInt(d.Max)
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO sf_window_state (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start, event_type, entity, count, sum, min, max)
			SELECT u.t, $2, u.k, u.m, $3, u.ws, u.et, u.en, u.c, u.s::numeric, u.mn::numeric, u.mx::numeric
			FROM unnest($1::text[], $4::text[], $5::text[], $6::timestamptz[], $7::text[], $8::text[], $9::bigint[], $10::text[], $11::text[], $12::text[])
			     AS u(t, k, m, ws, et, en, c, s, mn, mx)
			ON CONFLICT (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start) DO UPDATE SET
				count = sf_window_state.count + EXCLUDED.count,
				sum = sf_window_state.sum + EXCLUDED.sum,
				min = LEAST(sf_window_state.min, EXCLUDED.min),
				max = GREATEST(sf_window_state.max, EXCLUDED.max),
				revision = sf_window_state.revision + 1,
				last_update = now()`,
			wt, b.Stage, b.WindowSize.Milliseconds(), wk, wm, wst, wet, wen, wc, ws, wmin, wmax); err != nil {
			return res, err
		}
	}

	// 4. Progress, monotonic.
	var maxET *time.Time
	if t := state.MaxEventTime(b.Contributions); !t.IsZero() {
		u := t.UTC()
		maxET = &u
	}
	if _, err := tx.Exec(ctx, `
		INSERT INTO sf_partition_progress (stage, topic, partition, next_offset, max_event_time) VALUES ($1, $2, $3, $4, $5)
		ON CONFLICT (stage, topic, partition) DO UPDATE SET
			next_offset = GREATEST(sf_partition_progress.next_offset, EXCLUDED.next_offset),
			max_event_time = GREATEST(sf_partition_progress.max_event_time, EXCLUDED.max_event_time),
			updated_at = now()`, b.Stage, b.Partition.Topic, b.Partition.Partition, b.NextOffset, maxET); err != nil {
		return res, err
	}
	res.Applied = len(fresh)
	return res, nil
}

// classify maps PostgreSQL errors: data and integrity violations are
// record-level (state.ErrData); everything else (connection, timeout,
// serialization, deadlock, lock timeout) is transient and retried by the
// caller.
func classify(err error) error {
	if err == nil || errors.Is(err, state.ErrFenced) {
		return err
	}
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		switch {
		case strings.HasPrefix(pe.Code, "22"), strings.HasPrefix(pe.Code, "23"):
			return fmt.Errorf("%w: %s (%s)", state.ErrData, pe.Message, pe.Code)
		}
	}
	return fmt.Errorf("postgres: %w", err)
}

// Windows implements state.Store.
func (s *Store) Windows(ctx context.Context, stage, tenantID string, limit int) ([]state.Window, error) {
	if limit <= 0 || limit > 100000 {
		limit = 100000
	}
	rows, err := s.pool.Query(ctx, `
		SELECT aggregation_key, metric, window_size_ms, window_start, event_type, entity, count, sum::text, min::text, max::text, revision
		FROM sf_window_state WHERE stage = $1 AND tenant_id = $2
		ORDER BY aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start
		LIMIT $3`, stage, tenantID, limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var out []state.Window
	for rows.Next() {
		var w state.Window
		var sizeMS int64
		var sum, mn, mx string
		if err := rows.Scan(&w.Key.AggregationKey, &w.Key.Metric, &sizeMS, &w.Key.Start, &w.EventType, &w.Entity, &w.Count, &sum, &mn, &mx, &w.Revision); err != nil {
			return nil, err
		}
		w.Key.TenantID, w.Key.Stage, w.Key.Size, w.Key.Start = tenantID, stage, time.Duration(sizeMS)*time.Millisecond, w.Key.Start.UTC()
		if w.Sum, err = state.ParseDecimal(sum); err != nil {
			return nil, err
		}
		if w.Min, err = state.ParseDecimal(mn); err != nil {
			return nil, err
		}
		if w.Max, err = state.ParseDecimal(mx); err != nil {
			return nil, err
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// Progress implements state.Store.
func (s *Store) Progress(ctx context.Context, stage string, tp broker.TopicPartition) (state.Progress, error) {
	var p state.Progress
	var t *time.Time
	err := s.pool.QueryRow(ctx, `SELECT next_offset, max_event_time FROM sf_partition_progress WHERE stage = $1 AND topic = $2 AND partition = $3`,
		stage, tp.Topic, tp.Partition).Scan(&p.NextOffset, &t)
	if errors.Is(err, pgx.ErrNoRows) {
		return p, state.ErrNotFound
	}
	if err != nil {
		return p, classify(err)
	}
	if t != nil {
		p.MaxEventTime = t.UTC()
	}
	return p, nil
}

// InboxCount implements state.Store.
func (s *Store) InboxCount(ctx context.Context, stage string) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM sf_inbox WHERE stage = $1`, stage).Scan(&n)
	return n, classify(err)
}

var _ state.Store = (*Store)(nil)
