// Package postgres implements state.Store on PostgreSQL with pgx.
//
// Transactions run at READ COMMITTED. Correctness does not rely on snapshot
// isolation: the ownership row is locked FOR UPDATE for the whole
// transaction (serializing all state changes of a partition, including its
// watermarks, and fencing stale owners), the inbox primary key decides
// first-writer-wins for identities, and accumulator updates are atomic
// in-place upserts. Keys are written in a fixed order so concurrent
// transactions acquire row locks consistently.
package postgres

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/window"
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
	// ReadOnly makes every transaction of the pool read-only
	// (default_transaction_read_only), and StatementTimeout, if positive,
	// bounds every statement on the server. The query service uses both.
	ReadOnly         bool
	StatementTimeout time.Duration
	// Tracer, if set, traces statements (telemetry.PgxTracer).
	Tracer pgx.QueryTracer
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
	// pgx caches prepared statements, and after five executions PostgreSQL may
	// keep a generic plan. One built while a table is still empty and
	// unanalyzed (a fresh deployment) can be a nested loop over the whole table
	// for every key of an unnest batch: measured at 381 ms for 200 keys against
	// 15,000 inbox rows, 0.5–2.6 s under load, until the first autoanalyze
	// replaces it. Custom plans see the arrays and the table's current size;
	// planning costs well under a millisecond per batch.
	pc.ConnConfig.RuntimeParams["plan_cache_mode"] = "force_custom_plan"
	if cfg.ReadOnly {
		pc.ConnConfig.RuntimeParams["default_transaction_read_only"] = "on"
	}
	if cfg.StatementTimeout > 0 {
		pc.ConnConfig.RuntimeParams["statement_timeout"] = strconv.FormatInt(cfg.StatementTimeout.Milliseconds(), 10)
	}
	if cfg.Tracer != nil {
		pc.ConnConfig.Tracer = cfg.Tracer
	}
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

func ms(d time.Duration) int64 { return d.Milliseconds() }

type stageRow struct {
	def   state.StageDef
	ended bool
}

func scanStage(row pgx.Row, name string) (stageRow, error) {
	var r stageRow
	var size, slide, ooo, late int64
	var ended *time.Time
	err := row.Scan(&r.def.Topic, &size, &slide, &ooo, &late, &ended)
	if errors.Is(err, pgx.ErrNoRows) {
		return r, state.ErrNotRegistered
	}
	if err != nil {
		return r, err
	}
	r.def.Name = name
	r.def.Window = window.Spec{Size: time.Duration(size) * time.Millisecond, Slide: time.Duration(slide) * time.Millisecond,
		OutOfOrder: time.Duration(ooo) * time.Millisecond, Lateness: time.Duration(late) * time.Millisecond}
	r.ended = ended != nil
	return r, nil
}

const stageCols = `topic, window_size_ms, slide_ms, out_of_order_ms, lateness_ms, end_of_input_at`

// Register implements state.Store.
func (s *Store) Register(ctx context.Context, d state.StageDef) error {
	if err := d.Validate(); err != nil {
		return err
	}
	w := d.Window
	if _, err := s.pool.Exec(ctx, `INSERT INTO sf_stage (stage, topic, window_size_ms, slide_ms, out_of_order_ms, lateness_ms)
		VALUES ($1, $2, $3, $4, $5, $6) ON CONFLICT (stage) DO NOTHING`, d.Name, d.Topic, ms(w.Size), ms(w.Slide), ms(w.OutOfOrder), ms(w.Lateness)); err != nil {
		return classify(err)
	}
	r, err := scanStage(s.pool.QueryRow(ctx, `SELECT `+stageCols+` FROM sf_stage WHERE stage = $1`, d.Name), d.Name)
	if err != nil {
		return classify(err)
	}
	if r.def != d {
		return fmt.Errorf("%w: %s is registered as %+v", state.ErrStageMismatch, d.Name, r.def)
	}
	return nil
}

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

// errConcurrentIdentity: another partition inserted one of the batch's
// identities between the lookup and the insert. Transient: the retry sees it.
var errConcurrentIdentity = errors.New("identity inserted concurrently by another partition; retry")

// Apply implements state.Store.
func (s *Store) Apply(ctx context.Context, b state.Batch) (state.ApplyResult, error) {
	if err := b.Validate(!s.cfg.SkipValidation); err != nil {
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
	res, err := s.applyTx(ctx, tx, b)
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

func (s *Store) applyTx(ctx context.Context, tx pgx.Tx, b state.Batch) (state.ApplyResult, error) {
	var none state.ApplyResult
	if _, err := tx.Exec(ctx, `SELECT set_config('lock_timeout', $1, true), set_config('statement_timeout', $2, true)`,
		fmt.Sprintf("%dms", s.cfg.LockTimeout.Milliseconds()), fmt.Sprintf("%dms", s.cfg.TxTimeout.Milliseconds())); err != nil {
		return none, err
	}
	var epoch int64
	err := tx.QueryRow(ctx, `SELECT epoch FROM sf_partition_owner WHERE stage = $1 AND topic = $2 AND partition = $3 FOR UPDATE`,
		b.Stage, b.Partition.Topic, b.Partition.Partition).Scan(&epoch)
	if errors.Is(err, pgx.ErrNoRows) || err == nil && epoch != b.Epoch {
		return none, state.ErrFenced
	}
	if err != nil {
		return none, err
	}
	// The stage row is read FOR SHARE (concurrent Applies share it): an
	// EndOfInput that sets end_of_input_at waits for this transaction, then
	// finalizes the windows it wrote; an Apply that starts after that update
	// waits for EndOfInput to commit and sees the flag. Ownership locks alone
	// would not cover a partition acquired for the first time mid-command.
	st, err := scanStage(tx.QueryRow(ctx, `SELECT `+stageCols+` FROM sf_stage WHERE stage = $1 FOR SHARE`, b.Stage), b.Stage)
	if err != nil {
		return none, err
	}
	if st.def.Window != b.Window || st.def.Topic != b.Partition.Topic {
		return none, state.ErrStageMismatch
	}
	part := b.Partition.Partition

	// Inputs of the plan: identities already applied, current marks.
	existing := map[state.Identity]string{}
	if ids := b.Identities(); len(ids) > 0 {
		ts, es := make([]string, len(ids)), make([]string, len(ids))
		for i, id := range ids {
			ts[i], es[i] = id.TenantID, id.EventID
		}
		rows, err := tx.Query(ctx, `
			SELECT i.tenant_id, i.event_id, i.semantic_hash FROM sf_inbox i
			JOIN unnest($1::text[], $2::text[]) AS u(t, e) ON i.tenant_id = u.t AND i.event_id = u.e
			WHERE i.stage = $3`, ts, es, b.Stage)
		if err != nil {
			return none, err
		}
		for rows.Next() {
			var id state.Identity
			var h string
			if err := rows.Scan(&id.TenantID, &id.EventID, &h); err != nil {
				rows.Close()
				return none, err
			}
			existing[id] = h
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return none, err
		}
	}
	marks := map[string]window.Mark{}
	open := map[string]int64{}
	if tenants := b.Tenants(); len(tenants) > 0 {
		rows, err := tx.Query(ctx, `SELECT tenant_id, max_event_time, open_windows FROM sf_watermark
			WHERE stage = $1 AND partition = $2 AND tenant_id = ANY($3::text[])`, b.Stage, part, tenants)
		if err != nil {
			return none, err
		}
		for rows.Next() {
			var t string
			var mx time.Time
			var n int64
			if err := rows.Scan(&t, &mx, &n); err != nil {
				rows.Close()
				return none, err
			}
			marks[t], open[t] = window.Mark{MaxEventTime: mx.UTC()}, n
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return none, err
		}
	}
	p := state.MakePlan(&b, existing, marks, st.ended)
	res := p.Result

	// 1. Inbox: applied identities only (late events are not recorded).
	if n := len(p.Applied); n > 0 {
		tenants, ids, hashes, nids := make([]string, n), make([]string, n), make([]string, n), make([]string, n)
		times, ingested, offs := make([]time.Time, n), make([]time.Time, n), make([]int64, n)
		for i, c := range sortedByIdentity(p.Applied) {
			tenants[i], ids[i], hashes[i], nids[i], times[i], ingested[i], offs[i] = c.TenantID, c.EventID, c.SemanticHash, c.NormalizedID, c.EventTime.UTC(), c.IngestedAt.UTC(), c.Offset
		}
		tag, err := tx.Exec(ctx, `
			INSERT INTO sf_inbox (tenant_id, stage, event_id, semantic_hash, normalized_id, event_time, ingested_at, source_topic, source_partition, source_offset)
			SELECT u.t, $2, u.e, u.h, u.n, u.et, u.it, $3, $4, u.o
			FROM unnest($1::text[], $5::text[], $6::text[], $7::text[], $8::timestamptz[], $9::timestamptz[], $10::bigint[]) AS u(t, e, h, n, et, it, o)
			ON CONFLICT DO NOTHING`,
			tenants, b.Stage, b.Partition.Topic, part, ids, hashes, nids, times, ingested, offs)
		if err != nil {
			return none, err
		}
		if tag.RowsAffected() != int64(n) {
			return none, errConcurrentIdentity
		}
	}
	// 2. Conflicts (idempotent).
	if len(res.Conflicts) > 0 {
		k := len(res.Conflicts)
		ct, ce, ceh, cch, co := make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]int64, k)
		for i, c := range res.Conflicts {
			ct[i], ce[i], ceh[i], cch[i], co[i] = c.TenantID, c.EventID, c.ExistingHash, c.NewHash, c.Offset
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO sf_inbox_conflict (tenant_id, stage, event_id, existing_hash, conflicting_hash, source_partition, source_offset)
			SELECT u.t, $2, u.e, u.eh, u.ch, $3, u.o FROM unnest($1::text[], $4::text[], $5::text[], $6::text[], $7::bigint[]) AS u(t, e, eh, ch, o)
			ON CONFLICT DO NOTHING`, ct, b.Stage, part, ce, ceh, cch, co); err != nil {
			return none, err
		}
	}
	// 3. Accumulators, in key order. A row owned by another partition (or
	// already final) is not updated, which the row count reveals.
	created := map[string]int64{}
	touched := map[state.WindowKey]bool{} // windows changed by this transaction (outbox)
	for _, d := range p.Deltas {
		touched[d.Key] = true
	}
	if k := len(p.Deltas); k > 0 {
		wt, wk, wm, wet, wen, ws, wmin, wmax := make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k), make([]string, k)
		wst, wend, wc := make([]time.Time, k), make([]time.Time, k), make([]int64, k)
		for i, d := range p.Deltas {
			wt[i], wk[i], wm[i], wst[i], wend[i] = d.Key.TenantID, d.Key.AggregationKey, d.Key.Metric, d.Key.Start, d.End
			wet[i], wen[i], wc[i] = d.EventType, d.Entity, d.Count
			ws[i], wmin[i], wmax[i] = state.FormatMicro(d.Sum), state.FormatMicroInt(d.Min), state.FormatMicroInt(d.Max)
		}
		rows, err := tx.Query(ctx, `
			INSERT INTO sf_window_state (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start, window_end, partition, event_type, entity, count, sum, min, max, revision)
			SELECT u.t, $2, u.k, u.m, $3, u.ws, u.we, $13, u.et, u.en, u.c, u.s::numeric, u.mn::numeric, u.mx::numeric, u.c
			FROM unnest($1::text[], $4::text[], $5::text[], $6::timestamptz[], $7::timestamptz[], $8::text[], $9::text[], $10::bigint[], $11::text[], $12::text[], $14::text[])
			     AS u(t, k, m, ws, we, et, en, c, s, mn, mx)
			ON CONFLICT (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start) DO UPDATE SET
				count = sf_window_state.count + EXCLUDED.count,
				sum = sf_window_state.sum + EXCLUDED.sum,
				min = LEAST(sf_window_state.min, EXCLUDED.min),
				max = GREATEST(sf_window_state.max, EXCLUDED.max),
				revision = sf_window_state.count + EXCLUDED.count,
				last_update = now()
			WHERE sf_window_state.partition IS NOT DISTINCT FROM EXCLUDED.partition AND sf_window_state.finalized_at IS NULL
			RETURNING tenant_id, (xmax = 0) AS inserted`,
			wt, b.Stage, ms(b.Window.Size), wk, wm, wst, wend, wet, wen, wc, ws, wmin, part, wmax)
		if err != nil {
			return none, err
		}
		n := 0
		for rows.Next() {
			var t string
			var ins bool
			if err := rows.Scan(&t, &ins); err != nil {
				rows.Close()
				return none, err
			}
			n++
			if ins {
				created[t]++
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return none, err
		}
		if n != k {
			return none, state.ErrOwnership
		}
	}
	// 4. Watermarks of the streams with applied events; finalize; limits.
	if len(p.Marks) > 0 {
		var mt []string
		var mx []time.Time
		var mc []int64
		for t, mk := range p.Marks {
			mt, mx, mc = append(mt, t), append(mx, mk.MaxEventTime.UTC()), append(mc, created[t])
		}
		if _, err := tx.Exec(ctx, `
			INSERT INTO sf_watermark (stage, partition, tenant_id, max_event_time, open_windows)
			SELECT $1, $2, u.t, u.mx, u.c FROM unnest($3::text[], $4::timestamptz[], $5::bigint[]) AS u(t, mx, c)
			ON CONFLICT (stage, partition, tenant_id) DO UPDATE SET
				max_event_time = GREATEST(sf_watermark.max_event_time, EXCLUDED.max_event_time),
				open_windows = sf_watermark.open_windows + EXCLUDED.open_windows,
				updated_at = now()`, b.Stage, part, mt, mx, mc); err != nil {
			return none, err
		}
		// A window is final once watermark >= end + lateness, i.e.
		// end <= max_event_time - out_of_order - lateness.
		cut := make([]time.Time, len(mt))
		for i, t := range mt {
			cut[i] = p.Marks[t].MaxEventTime.Add(-b.Window.OutOfOrder - b.Window.Lateness).UTC()
		}
		rows, err := tx.Query(ctx, `
			WITH fin AS (
				UPDATE sf_window_state w SET finalized_at = now(), finalized_by = 'watermark', revision = w.revision + 1
				FROM unnest($3::text[], $4::timestamptz[]) AS u(t, cut)
				WHERE w.stage = $1 AND w.partition = $2 AND w.tenant_id = u.t AND w.finalized_at IS NULL AND w.window_end <= u.cut
				RETURNING w.tenant_id, w.aggregation_key, w.metric, w.window_start
			), cnt AS (SELECT tenant_id, count(*) AS n FROM fin GROUP BY tenant_id),
			upd AS (
				UPDATE sf_watermark m SET open_windows = m.open_windows - cnt.n
				FROM cnt WHERE m.stage = $1 AND m.partition = $2 AND m.tenant_id = cnt.tenant_id
				RETURNING 1
			)
			SELECT tenant_id, aggregation_key, metric, window_start FROM fin`, b.Stage, part, mt, cut)
		if err != nil {
			return none, err
		}
		for rows.Next() {
			var k state.WindowKey
			if err := rows.Scan(&k.TenantID, &k.AggregationKey, &k.Metric, &k.Start); err != nil {
				rows.Close()
				return none, err
			}
			k.Stage, k.Size, k.Start = b.Stage, b.Window.Size, k.Start.UTC()
			touched[k] = true
			res.Finalized++
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return none, err
		}
		var over bool
		if err := tx.QueryRow(ctx, `SELECT EXISTS (SELECT 1 FROM sf_watermark WHERE stage = $1 AND partition = $2 AND tenant_id = ANY($3::text[]) AND open_windows > $4)`,
			b.Stage, part, mt, b.MaxOpenWindows).Scan(&over); err != nil {
			return none, err
		}
		if over {
			return none, state.ErrStateLimit
		}
	}
	// 5. Outbox: one snapshot per changed window, in key order.
	emitted, err := emitOutbox(ctx, tx, b.Stage, b.Window.Size, touched)
	if err != nil {
		return none, err
	}
	res.Emitted = int(emitted)
	// 6. Progress, monotonic, with the partition's outbox backlog.
	var maxET *time.Time
	if !p.MaxTime.IsZero() {
		u := p.MaxTime.UTC()
		maxET = &u
	}
	var pending int64
	if err := tx.QueryRow(ctx, `
		INSERT INTO sf_partition_progress (stage, topic, partition, next_offset, max_event_time, outbox_pending) VALUES ($1, $2, $3, $4, $5, $6)
		ON CONFLICT (stage, topic, partition) DO UPDATE SET
			next_offset = GREATEST(sf_partition_progress.next_offset, EXCLUDED.next_offset),
			max_event_time = GREATEST(sf_partition_progress.max_event_time, EXCLUDED.max_event_time),
			outbox_pending = sf_partition_progress.outbox_pending + EXCLUDED.outbox_pending,
			updated_at = now()
		RETURNING outbox_pending`, b.Stage, b.Partition.Topic, part, b.NextOffset, maxET, emitted).Scan(&pending); err != nil {
		return none, err
	}
	if pending > b.MaxPendingOutbox {
		return none, state.ErrOutboxFull
	}
	return res, nil
}

// emitOutbox writes the current snapshot of each changed window of one
// stage and window size into sf_outbox, in key order.
func emitOutbox(ctx context.Context, tx pgx.Tx, stage string, size time.Duration, touched map[state.WindowKey]bool) (int64, error) {
	if len(touched) == 0 {
		return 0, nil
	}
	keys := make([]state.WindowKey, 0, len(touched))
	for k := range touched {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return lessWindowKey(keys[i], keys[j]) })
	ts, ks, mets, ss, ord := make([]string, len(keys)), make([]string, len(keys)), make([]string, len(keys)), make([]time.Time, len(keys)), make([]int64, len(keys))
	for i, k := range keys {
		ts[i], ks[i], mets[i], ss[i], ord[i] = k.TenantID, k.AggregationKey, k.Metric, k.Start, int64(i)
	}
	tag, err := tx.Exec(ctx, `
		INSERT INTO sf_outbox (stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, window_end, partition,
		                       event_type, entity, revision, count, sum, min, max, finalized_by)
		SELECT w.stage, w.tenant_id, w.aggregation_key, w.metric, w.window_size_ms, w.window_start, w.window_end, w.partition,
		       w.event_type, w.entity, w.revision, w.count, w.sum, w.min, w.max, w.finalized_by
		FROM unnest($1::text[], $2::text[], $3::text[], $4::timestamptz[], $5::bigint[]) AS u(t, k, m, s, o)
		JOIN sf_window_state w ON w.tenant_id = u.t AND w.stage = $6 AND w.aggregation_key = u.k AND w.metric = u.m
		                      AND w.window_size_ms = $7 AND w.window_start = u.s
		ORDER BY u.o
		ON CONFLICT DO NOTHING`, ts, ks, mets, ss, ord, stage, ms(size))
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// lessWindowKey orders keys like state's planner (tenant, key, metric, start).
func lessWindowKey(a, b state.WindowKey) bool {
	switch {
	case a.TenantID != b.TenantID:
		return a.TenantID < b.TenantID
	case a.AggregationKey != b.AggregationKey:
		return a.AggregationKey < b.AggregationKey
	case a.Metric != b.Metric:
		return a.Metric < b.Metric
	}
	return a.Start.Before(b.Start)
}

func sortedByIdentity(cs []state.Contribution) []state.Contribution {
	out := append([]state.Contribution(nil), cs...)
	for i := 1; i < len(out); i++ { // insertion sort keeps this dependency-free and stable
		for j := i; j > 0 && (out[j].TenantID < out[j-1].TenantID || out[j].TenantID == out[j-1].TenantID && out[j].EventID < out[j-1].EventID); j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	return out
}

// EndOfInput implements state.Store.
func (s *Store) EndOfInput(ctx context.Context, stage string) (int64, error) {
	var n int64
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Serialize with in-flight batches: take every ownership lock, then
		// the stage row (Apply holds it FOR SHARE); the window update below is
		// a new statement, so it sees every batch committed before.
		if _, err := tx.Exec(ctx, `SELECT 1 FROM sf_partition_owner WHERE stage = $1 ORDER BY topic, partition FOR UPDATE`, stage); err != nil {
			return err
		}
		tag, err := tx.Exec(ctx, `UPDATE sf_stage SET end_of_input_at = COALESCE(end_of_input_at, now()) WHERE stage = $1`, stage)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 0 {
			return state.ErrNotRegistered
		}
		// Finalize, write one outbox snapshot per finalized window, and count
		// the new rows on their partitions' backlog.
		if err := tx.QueryRow(ctx, `
			WITH fin AS (
				UPDATE sf_window_state SET finalized_at = now(), finalized_by = 'end_of_input', revision = revision + 1
				WHERE stage = $1 AND finalized_at IS NULL
				RETURNING *
			), ob AS (
				INSERT INTO sf_outbox (stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, window_end, partition,
				                       event_type, entity, revision, count, sum, min, max, finalized_by)
				SELECT stage, tenant_id, aggregation_key, metric, window_size_ms, window_start, window_end, partition,
				       event_type, entity, revision, count, sum, min, max, finalized_by
				FROM fin ORDER BY tenant_id, aggregation_key, metric, window_size_ms, window_start
				ON CONFLICT DO NOTHING
				RETURNING partition
			), cnt AS (SELECT partition, count(*) AS c FROM ob WHERE partition IS NOT NULL GROUP BY partition),
			upd AS (
				UPDATE sf_partition_progress p SET outbox_pending = p.outbox_pending + cnt.c
				FROM cnt, sf_stage s WHERE s.stage = $1 AND p.stage = $1 AND p.topic = s.topic AND p.partition = cnt.partition
				RETURNING 1
			)
			SELECT count(*) FROM fin`, stage).Scan(&n); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `UPDATE sf_watermark SET open_windows = 0, updated_at = now() WHERE stage = $1`, stage)
		return err
	})
	return n, classify(err)
}

// classify maps PostgreSQL errors: data and integrity violations are
// record-level (state.ErrData); state errors pass through; everything else
// (connection, timeout, serialization, deadlock, lock timeout) is transient
// and retried by the caller.
func classify(err error) error {
	if err == nil {
		return nil
	}
	for _, e := range []error{state.ErrFenced, state.ErrOwnership, state.ErrStateLimit, state.ErrOutboxFull, state.ErrStageMismatch, state.ErrNotRegistered, state.ErrNotFound} {
		if errors.Is(err, e) {
			return err
		}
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
	return s.WindowsAfter(ctx, stage, tenantID, nil, limit)
}

// StageDef returns a registered stage's definition (state.ErrNotRegistered
// if none).
func (s *Store) StageDef(ctx context.Context, stage string) (state.StageDef, error) {
	st, err := scanStage(s.pool.QueryRow(ctx, `SELECT `+stageCols+` FROM sf_stage WHERE stage = $1`, stage), stage)
	if err != nil {
		return state.StageDef{}, classify(err)
	}
	return st.def, nil
}

// WindowsAfter returns a tenant's windows ordered by key, metric, size and
// start (byte order), starting strictly after the key after (keyset
// pagination; nil starts at the beginning).
func (s *Store) WindowsAfter(ctx context.Context, stage, tenantID string, after *state.WindowKey, limit int) ([]state.Window, error) {
	if limit <= 0 || limit > 100000 {
		limit = 100000
	}
	st, err := scanStage(s.pool.QueryRow(ctx, `SELECT `+stageCols+` FROM sf_stage WHERE stage = $1`, stage), stage)
	registered := err == nil
	if err != nil && !errors.Is(err, state.ErrNotRegistered) {
		return nil, classify(err)
	}
	marks := map[int32]window.Mark{}
	mrows, err := s.pool.Query(ctx, `SELECT partition, max_event_time FROM sf_watermark WHERE stage = $1 AND tenant_id = $2`, stage, tenantID)
	if err != nil {
		return nil, classify(err)
	}
	for mrows.Next() {
		var p int32
		var mx time.Time
		if err := mrows.Scan(&p, &mx); err != nil {
			mrows.Close()
			return nil, err
		}
		marks[p] = window.Mark{MaxEventTime: mx.UTC()}
	}
	mrows.Close()
	query, args := windowsAfterStatement(stage, tenantID, after, limit)
	rows, err := s.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var out []state.Window
	for rows.Next() {
		var w state.Window
		var sizeMS int64
		var sum, mn, mx string
		if err := rows.Scan(&w.Key.AggregationKey, &w.Key.Metric, &sizeMS, &w.Key.Start, &w.End, &w.Partition, &w.EventType, &w.Entity, &w.Count,
			&sum, &mn, &mx, &w.Revision, &w.FinalizedBy); err != nil {
			return nil, err
		}
		w.Key.TenantID, w.Key.Stage, w.Key.Size, w.Key.Start, w.End = tenantID, stage, time.Duration(sizeMS)*time.Millisecond, w.Key.Start.UTC(), w.End.UTC()
		if w.Sum, err = state.ParseDecimal(sum); err != nil {
			return nil, err
		}
		if w.Min, err = state.ParseDecimal(mn); err != nil {
			return nil, err
		}
		if w.Max, err = state.ParseDecimal(mx); err != nil {
			return nil, err
		}
		switch {
		case w.FinalizedBy != "":
			w.Status = window.Final
		case registered:
			mk := marks[w.Partition]
			mk.EndOfInput = st.ended
			w.Status = st.def.Window.StatusOf(w.Key.Start, mk)
		default:
			w.Status = window.Open
		}
		out = append(out, w)
	}
	return out, rows.Err()
}

// windowsAfterStatement builds WindowsAfter's page query. The keyset is
// present only on a later page instead of being guarded with "NOT $n OR ...":
// a guarded comparison cannot become an index condition in a generic plan
// (which a cached prepared statement may use), so every page would read the
// tenant's windows from the first one. Migration 0005 gives the key columns
// the "C" collation, so the primary key is in this byte order.
func windowsAfterStatement(stage, tenantID string, after *state.WindowKey, limit int) (string, []any) {
	const head = `
		SELECT aggregation_key, metric, window_size_ms, window_start, window_end, COALESCE(partition, -1), event_type, entity, count,
		       sum::text, min::text, max::text, revision, COALESCE(finalized_by, '')
		FROM sf_window_state WHERE stage = $1 AND tenant_id = $2`
	const tail = `
		ORDER BY aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start
		LIMIT $3`
	if after == nil {
		return head + tail, []any{stage, tenantID, limit}
	}
	return head + `
		  AND (aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start)
		      > ($4::text COLLATE "C", $5::text COLLATE "C", $6::bigint, $7::timestamptz)` + tail,
		[]any{stage, tenantID, limit, after.AggregationKey, after.Metric, after.Size.Milliseconds(), after.Start}
}

// Watermarks implements state.Store.
func (s *Store) Watermarks(ctx context.Context, stage string) ([]state.StreamMark, error) {
	var ended bool
	if err := s.pool.QueryRow(ctx, `SELECT end_of_input_at IS NOT NULL FROM sf_stage WHERE stage = $1`, stage).Scan(&ended); err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, classify(err)
	}
	rows, err := s.pool.Query(ctx, `SELECT partition, tenant_id, max_event_time, open_windows FROM sf_watermark WHERE stage = $1 ORDER BY partition, tenant_id COLLATE "C"`, stage)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var out []state.StreamMark
	for rows.Next() {
		var m state.StreamMark
		var mx time.Time
		if err := rows.Scan(&m.Partition, &m.TenantID, &mx, &m.OpenWindows); err != nil {
			return nil, err
		}
		m.Mark = window.Mark{MaxEventTime: mx.UTC(), EndOfInput: ended}
		out = append(out, m)
	}
	return out, rows.Err()
}

// Progress implements state.Store.
func (s *Store) Progress(ctx context.Context, stage string, tp broker.TopicPartition) (state.Progress, error) {
	var p state.Progress
	var t *time.Time
	err := s.pool.QueryRow(ctx, `SELECT next_offset, max_event_time, outbox_pending FROM sf_partition_progress WHERE stage = $1 AND topic = $2 AND partition = $3`,
		stage, tp.Topic, tp.Partition).Scan(&p.NextOffset, &t, &p.OutboxPending)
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

// Tenants returns the tenants that have windows in stage, sorted.
func (s *Store) Tenants(ctx context.Context, stage string) ([]string, error) {
	rows, err := s.pool.Query(ctx, `SELECT tenant_id FROM sf_window_state WHERE stage = $1 GROUP BY tenant_id ORDER BY tenant_id COLLATE "C"`, stage)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, pgx.RowTo[string])
	return out, classify(err)
}

// Events returns a tenant's applied identities of a stage in event ID
// order (byte order: the column is COLLATE "C"), strictly after the ID
// after ("" starts at the beginning). It reads the primary key range.
func (s *Store) Events(ctx context.Context, stage, tenantID, after string, limit int) ([]state.InboxEntry, error) {
	if limit <= 0 || limit > 100000 {
		limit = 100000
	}
	rows, err := s.pool.Query(ctx, `
		SELECT event_id, event_time, ingested_at, processed_at, source_topic, source_partition, source_offset
		FROM sf_inbox WHERE tenant_id = $1 AND stage = $2 AND event_id > $3
		ORDER BY event_id LIMIT $4`, tenantID, stage, after, limit)
	if err != nil {
		return nil, classify(err)
	}
	out, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (state.InboxEntry, error) {
		var e state.InboxEntry
		err := r.Scan(&e.EventID, &e.EventTime, &e.IngestedAt, &e.ProcessedAt, &e.SourceTopic, &e.SourcePartition, &e.SourceOffset)
		e.EventTime, e.IngestedAt, e.ProcessedAt = e.EventTime.UTC(), e.IngestedAt.UTC(), e.ProcessedAt.UTC()
		return e, err
	})
	return out, classify(err)
}

// Lookup reports which of ids a tenant's stage applied, and which were
// also seen with conflicting content (sorted, byte order). IDs are sent in
// chunks of 10000 as array parameters.
func (s *Store) Lookup(ctx context.Context, stage, tenantID string, ids []string) (applied, conflicted []string, err error) {
	for i := 0; i < len(ids); i += 10_000 {
		chunk := ids[i:min(i+10_000, len(ids))]
		for _, q := range []struct {
			sql string
			dst *[]string
		}{
			{`SELECT event_id FROM sf_inbox WHERE tenant_id = $1 AND stage = $2 AND event_id = ANY($3)`, &applied},
			{`SELECT DISTINCT event_id FROM sf_inbox_conflict WHERE tenant_id = $1 AND stage = $2 AND event_id = ANY($3)`, &conflicted},
		} {
			rows, err := s.pool.Query(ctx, q.sql, tenantID, stage, chunk)
			if err != nil {
				return nil, nil, classify(err)
			}
			got, err := pgx.CollectRows(rows, pgx.RowTo[string])
			if err != nil {
				return nil, nil, classify(err)
			}
			*q.dst = append(*q.dst, got...)
		}
	}
	slices.Sort(applied)
	slices.Sort(conflicted)
	return slices.Compact(applied), slices.Compact(conflicted), nil
}

// InboxCount implements state.Store.
func (s *Store) InboxCount(ctx context.Context, stage string) (int64, error) {
	var n int64
	err := s.pool.QueryRow(ctx, `SELECT count(*) FROM sf_inbox WHERE stage = $1`, stage).Scan(&n)
	return n, classify(err)
}

// Claim implements state.Outbox. One short statement: rows are locked with
// SKIP LOCKED (concurrent relays take disjoint rows) and leased; no
// transaction is held while the caller publishes.
func (s *Store) Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]state.OutboxRow, error) {
	rows, err := s.pool.Query(ctx, `
		UPDATE sf_outbox o SET lease_owner = $1, lease_until = now() + $2 * interval '1 millisecond', attempts = o.attempts + 1
		FROM (SELECT id FROM sf_outbox
		      WHERE published_at IS NULL AND parked_at IS NULL AND (lease_until IS NULL OR lease_until < now())
		      ORDER BY id LIMIT $3 FOR UPDATE SKIP LOCKED) c
		WHERE o.id = c.id
		RETURNING o.id, o.stage, o.tenant_id, o.aggregation_key, o.metric, o.window_size_ms, o.window_start, o.window_end,
		          COALESCE(o.partition, -1), o.event_type, o.entity, o.revision, o.count, o.sum::text, o.min::text, o.max::text,
		          COALESCE(o.finalized_by, ''), o.created_at, o.attempts`, owner, lease.Milliseconds(), limit)
	if err != nil {
		return nil, classify(err)
	}
	defer rows.Close()
	var out []state.OutboxRow
	for rows.Next() {
		var r state.OutboxRow
		w := &r.Window
		var sizeMS int64
		var sum, mn, mx string
		if err := rows.Scan(&r.ID, &w.Key.Stage, &w.Key.TenantID, &w.Key.AggregationKey, &w.Key.Metric, &sizeMS, &w.Key.Start, &w.End,
			&w.Partition, &w.EventType, &w.Entity, &w.Revision, &w.Count, &sum, &mn, &mx, &w.FinalizedBy, &r.CreatedAt, &r.Attempts); err != nil {
			return nil, err
		}
		w.Key.Size, w.Key.Start, w.End, r.CreatedAt = time.Duration(sizeMS)*time.Millisecond, w.Key.Start.UTC(), w.End.UTC(), r.CreatedAt.UTC()
		if w.Sum, err = state.ParseDecimal(sum); err != nil {
			return nil, err
		}
		if w.Min, err = state.ParseDecimal(mn); err != nil {
			return nil, err
		}
		if w.Max, err = state.ParseDecimal(mx); err != nil {
			return nil, err
		}
		if w.FinalizedBy != "" {
			w.Status = window.Final
		}
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return nil, classify(err)
	}
	// UPDATE ... RETURNING does not promise an order.
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}

// MarkPublished implements state.Outbox. Partition backlog counters are
// locked in a fixed order before they are decremented.
func (s *Store) MarkPublished(ctx context.Context, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx, `
			UPDATE sf_outbox o SET published_at = now(), lease_owner = NULL, lease_until = NULL
			WHERE o.id = ANY($1) AND o.published_at IS NULL
			RETURNING o.stage, (SELECT s.topic FROM sf_stage s WHERE s.stage = o.stage), o.partition`, ids)
		if err != nil {
			return err
		}
		type pk struct {
			stage, topic string
			part         int32
		}
		cnt := map[pk]int64{}
		for rows.Next() {
			var k pk
			var topic *string
			var p *int32
			if err := rows.Scan(&k.stage, &topic, &p); err != nil {
				rows.Close()
				return err
			}
			// Rows without a partition (backfilled from a milestone-8
			// stage, possibly never registered) are not counted anywhere.
			if p != nil && topic != nil {
				k.topic, k.part = *topic, *p
				cnt[k]++
			}
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			return err
		}
		keys := make([]pk, 0, len(cnt))
		for k := range cnt {
			keys = append(keys, k)
		}
		sort.Slice(keys, func(i, j int) bool {
			if keys[i].stage != keys[j].stage {
				return keys[i].stage < keys[j].stage
			}
			if keys[i].topic != keys[j].topic {
				return keys[i].topic < keys[j].topic
			}
			return keys[i].part < keys[j].part
		})
		for _, k := range keys {
			if _, err := tx.Exec(ctx, `UPDATE sf_partition_progress SET outbox_pending = outbox_pending - $4
				WHERE stage = $1 AND topic = $2 AND partition = $3`, k.stage, k.topic, k.part, cnt[k]); err != nil {
				return err
			}
		}
		return nil
	})
	return classify(err)
}

// Release implements state.Outbox.
func (s *Store) Release(ctx context.Context, owner string, ids []int64) error {
	if len(ids) == 0 {
		return nil
	}
	_, err := s.pool.Exec(ctx, `UPDATE sf_outbox SET lease_owner = NULL, lease_until = NULL
		WHERE id = ANY($1) AND lease_owner = $2 AND published_at IS NULL`, ids, owner)
	return classify(err)
}

// Park implements state.Outbox.
func (s *Store) Park(ctx context.Context, id int64, reason string) error {
	if len(reason) > 1024 {
		reason = reason[:1024]
	}
	_, err := s.pool.Exec(ctx, `UPDATE sf_outbox SET parked_at = now(), last_error = $2, lease_owner = NULL, lease_until = NULL
		WHERE id = $1 AND published_at IS NULL`, id, strings.ToValidUTF8(reason, "?"))
	return classify(err)
}

// Prune implements state.Outbox.
func (s *Store) Prune(ctx context.Context, olderThan time.Duration, limit int) (int64, error) {
	tag, err := s.pool.Exec(ctx, `DELETE FROM sf_outbox WHERE id IN (
		SELECT id FROM sf_outbox WHERE published_at IS NOT NULL AND published_at < now() - $1 * interval '1 millisecond'
		ORDER BY published_at LIMIT $2)`, olderThan.Milliseconds(), limit)
	if err != nil {
		return 0, classify(err)
	}
	return tag.RowsAffected(), nil
}

// OutboxStats implements state.Outbox.
func (s *Store) OutboxStats(ctx context.Context) (state.OutboxStats, error) {
	var st state.OutboxStats
	var oldest *time.Time
	err := s.pool.QueryRow(ctx, `SELECT count(*), count(*) FILTER (WHERE parked_at IS NOT NULL), min(created_at)
		FROM sf_outbox WHERE published_at IS NULL`).Scan(&st.Pending, &st.Parked, &oldest)
	if oldest != nil {
		st.OldestPending = oldest.UTC()
	}
	return st, classify(err)
}

var (
	_ state.Store  = (*Store)(nil)
	_ state.Outbox = (*Store)(nil)
)
