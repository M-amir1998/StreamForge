//go:build integration

package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/fstest"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// These tests need PostgreSQL: scripts/test/integration.sh starts one and
// sets SF_POSTGRES_DSN and SF_POSTGRES_PASSWORD_FILE. Every test works in its
// own freshly created database, which it drops afterwards. (The tests are in
// package postgres_test so they can share package pgtest with other packages.)

var (
	baseConfig   = pgtest.Base
	withDatabase = pgtest.WithDatabase
	adminExec    = pgtest.Exec
	freshDB      = pgtest.FreshDB
	openStore    = pgtest.Open
)

// rawStore opens a store on a fresh, unmigrated database.
func rawStore(t *testing.T, name string) *postgres.Store {
	s, err := postgres.Open(context.Background(), freshDB(t, name))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func TestPostgresContract(t *testing.T) {
	s := openStore(t, freshDB(t, "contract"))
	statetest.Run(t, func(*testing.T) state.Store { return s })
}

func TestMigrateEmptyRepeatedAndConcurrent(t *testing.T) {
	cfg := freshDB(t, "migrate")
	ctx := context.Background()
	s, err := postgres.Open(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	// Four migrators race on an empty database: exactly one applies 0001.
	var wg sync.WaitGroup
	var total atomic.Int64
	errs := make(chan error, 4)
	for range 4 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			got, err := postgres.Migrate(ctx, s.Pool(), postgres.Migrations())
			if err != nil {
				errs <- err
			}
			total.Add(int64(len(got)))
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatalf("concurrent migrate: %v", err)
	}
	ms, _ := postgres.LoadMigrations(postgres.Migrations())
	if total.Load() != int64(len(ms)) {
		t.Fatalf("applied %d migrations in total, want %d", total.Load(), len(ms))
	}
	if again, err := postgres.Migrate(ctx, s.Pool(), postgres.Migrations()); err != nil || len(again) != 0 {
		t.Fatalf("repeat: %v %v", again, err)
	}
	var n int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM information_schema.tables WHERE table_name LIKE 'sf\_%'`).Scan(&n); err != nil || n != 9 {
		t.Fatalf("tables: %d %v", n, err)
	}
}

func TestMigrateDetectsEditedMigration(t *testing.T) {
	s := openStore(t, freshDB(t, "tamper"))
	b, _ := fs.ReadFile(postgres.Migrations(), "0001_state.sql")
	tampered := fstest.MapFS{"0001_state.sql": {Data: append(b, []byte("\n-- edited\n")...)}}
	if _, err := postgres.Migrate(context.Background(), s.Pool(), tampered); !errors.Is(err, postgres.ErrChecksum) {
		t.Fatalf("want postgres.ErrChecksum, got %v", err)
	}
}

func TestFailingMigrationRollsBack(t *testing.T) {
	s := rawStore(t, "failmig")
	ctx := context.Background()
	b, _ := fs.ReadFile(postgres.Migrations(), "0001_state.sql")
	bad := fstest.MapFS{
		"0001_state.sql":  {Data: b},
		"0002_broken.sql": {Data: []byte("CREATE TABLE sf_half_done (a int);\nSELECT 1/0;\n")},
	}
	if _, err := postgres.Migrate(ctx, s.Pool(), bad); err == nil {
		t.Fatal("broken migration succeeded")
	}
	var exists bool
	_ = s.Pool().QueryRow(ctx, `SELECT to_regclass('sf_half_done') IS NOT NULL`).Scan(&exists)
	var recorded int
	_ = s.Pool().QueryRow(ctx, `SELECT count(*) FROM sf_schema_migrations WHERE version = 2`).Scan(&recorded)
	if exists || recorded != 0 {
		t.Fatalf("partial migration left behind: table %v, recorded %d", exists, recorded)
	}
	fixed := fstest.MapFS{"0001_state.sql": {Data: b}, "0002_broken.sql": {Data: []byte("CREATE TABLE sf_half_done (a int);\n")}}
	if got, err := postgres.Migrate(ctx, s.Pool(), fixed); err != nil || len(got) != 1 || got[0] != 2 {
		t.Fatalf("fixed migration: %v %v", got, err)
	}
}

var (
	tp0     = broker.TopicPartition{Topic: statetest.Topic, Partition: 0}
	lenient = statetest.Lenient(time.Minute)
)

// A record the database rejects after earlier statements of the same
// transaction succeeded: nothing of the batch may remain.
func TestDatabaseErrorRollsBackWholeTransaction(t *testing.T) {
	cfg := freshDB(t, "rollback")
	cfg.SkipValidation = true
	s := openStore(t, cfg)
	ctx := context.Background()
	statetest.Register(t, s, "agg", lenient)
	ep, err := s.Acquire(ctx, "agg", tp0, "a")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	good := statetest.C("t1", "good", "k", at, 0)
	// NUL is valid in a Go string but not in PostgreSQL text. The aggregation
	// key is not stored in the inbox, so the inbox insert succeeds and the
	// window upsert fails.
	bad := statetest.C("t1", "bad", "k\x00", at, 1)
	_, err = s.Apply(ctx, state.Batch{Stage: "agg", Partition: tp0, Epoch: ep, Window: lenient, MaxOpenWindows: 100_000, MaxPendingOutbox: 1_000_000,
		Contributions: []state.Contribution{good, bad}, NextOffset: 2})
	if !errors.Is(err, state.ErrData) || !strings.Contains(err.Error(), "22021") {
		t.Fatalf("want ErrData with SQLSTATE 22021 (invalid byte sequence), got %v", err)
	}
	if n, _ := s.InboxCount(ctx, "agg"); n != 0 {
		t.Fatalf("inbox rows survived rollback: %d", n)
	}
	if _, err := s.Progress(ctx, "agg", tp0); !errors.Is(err, state.ErrNotFound) {
		t.Fatalf("progress survived rollback: %v", err)
	}
	if ws, _ := s.Windows(ctx, "agg", "t1", 0); len(ws) != 0 {
		t.Fatalf("windows survived rollback: %d", len(ws))
	}
	// The connection pool is healthy afterwards.
	if r, err := s.Apply(ctx, state.Batch{Stage: "agg", Partition: tp0, Epoch: ep, Window: lenient, MaxOpenWindows: 100_000, MaxPendingOutbox: 1_000_000,
		Contributions: []state.Contribution{good}, NextOffset: 1}); err != nil || r.Applied != 1 {
		t.Fatalf("after rollback: %+v %v", r, err)
	}
}

// An old owner keeps writing while a new owner acquires the partition. Once
// Acquire has returned, no transaction of the old owner may commit.
func TestFencingUnderConcurrentOwners(t *testing.T) {
	s := openStore(t, freshDB(t, "fence"))
	ctx := context.Background()
	statetest.Register(t, s, "agg", lenient)
	epA, err := s.Acquire(ctx, "agg", tp0, "a")
	if err != nil {
		t.Fatal(err)
	}
	type attempt struct {
		start time.Time
		err   error
	}
	var mu sync.Mutex
	var attempts []attempt
	stop := make(chan struct{})
	done := make(chan struct{})
	go func() {
		defer close(done)
		for i := 0; ; i++ {
			select {
			case <-stop:
				return
			default:
			}
			c := statetest.C("t1", fmt.Sprintf("a%d", i), "k", time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC), int64(i))
			start := time.Now()
			_, err := s.Apply(ctx, state.Batch{Stage: "agg", Partition: tp0, Epoch: epA, Window: lenient, MaxOpenWindows: 100_000, MaxPendingOutbox: 1_000_000,
				Contributions: []state.Contribution{c}, NextOffset: int64(i + 1)})
			mu.Lock()
			attempts = append(attempts, attempt{start, err})
			mu.Unlock()
		}
	}()
	time.Sleep(200 * time.Millisecond)
	epB, err := s.Acquire(ctx, "agg", tp0, "b")
	acquired := time.Now()
	if err != nil || epB <= epA {
		t.Fatalf("acquire: %d %v", epB, err)
	}
	time.Sleep(200 * time.Millisecond)
	close(stop)
	<-done
	var ok, fenced, okAfter int
	for _, a := range attempts {
		switch {
		case a.err == nil:
			ok++
			if a.start.After(acquired) {
				okAfter++
			}
		case errors.Is(a.err, state.ErrFenced):
			fenced++
		default:
			t.Fatalf("unexpected error: %v", a.err)
		}
	}
	if ok == 0 || fenced == 0 || okAfter != 0 {
		t.Fatalf("ok %d fenced %d ok-after-acquire %d", ok, fenced, okAfter)
	}
	var et, it time.Time
	if err := s.Pool().QueryRow(ctx, `SELECT event_time, ingested_at FROM sf_inbox WHERE stage = 'agg' LIMIT 1`).Scan(&et, &it); err != nil || !it.Equal(et.Add(time.Second)) {
		t.Fatalf("event and ingestion time not stored separately: %v %v %v", et, it, err)
	}
	if n, _ := s.InboxCount(ctx, "agg"); n != int64(ok) {
		t.Fatalf("inbox %d != successful applies %d", n, ok)
	}
	t.Logf("old owner: %d committed before the takeover, %d fenced after", ok, fenced)
}

// TestExplainPlans seeds synthetic data and records the plans of the hot
// statements. It asserts index use and writes the plans when SF_RESULTS_DIR
// is set.
func TestExplainPlans(t *testing.T) {
	s := openStore(t, freshDB(t, "explain"))
	ctx := context.Background()
	statetest.Register(t, s, "agg", lenient)
	ep, _ := s.Acquire(ctx, "agg", tp0, "a")
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	const total, per = 20_000, 1_000
	for b := 0; b < total/per; b++ {
		var cs []state.Contribution
		for i := range per {
			n := b*per + i
			cs = append(cs, statetest.C(fmt.Sprintf("tenant-%d", n%8), fmt.Sprintf("e%06d", n), fmt.Sprintf("dev-%d", n%50),
				at.Add(time.Duration(n)*time.Second), int64(n)))
		}
		if _, err := s.Apply(ctx, state.Batch{Stage: "agg", Partition: tp0, Epoch: ep, Window: lenient, MaxOpenWindows: 100_000, MaxPendingOutbox: 1_000_000, Contributions: cs, NextOffset: int64((b + 1) * per)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.Pool().Exec(ctx, "ANALYZE"); err != nil {
		t.Fatal(err)
	}
	plans := map[string]string{
		"inbox_lookup": `EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF)
			SELECT i.tenant_id, i.event_id, i.semantic_hash FROM sf_inbox i
			JOIN unnest(ARRAY['tenant-1','tenant-2']::text[], ARRAY['e000001','e000002']::text[]) AS u(t, e) ON i.tenant_id = u.t AND i.event_id = u.e
			WHERE i.stage = 'agg'`,
		"windows_query": `EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF)
			SELECT aggregation_key, metric, window_start FROM sf_window_state WHERE stage = 'agg' AND tenant_id = 'tenant-3'
			ORDER BY aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start LIMIT 100`,
		// The finalization step of Apply: non-final windows of one stream up to a cut.
		"finalize_scan": `EXPLAIN (ANALYZE, BUFFERS, COSTS OFF, TIMING OFF, SUMMARY OFF)
			SELECT tenant_id FROM sf_window_state w WHERE w.stage = 'agg' AND w.partition = 0 AND w.tenant_id = 'tenant-3'
			AND w.finalized_at IS NULL AND w.window_end <= '2026-03-01T00:10:00Z'`,
	}
	var out strings.Builder
	fmt.Fprintf(&out, "# EXPLAIN on synthetic data: %d inbox rows, 8 tenants, 50 keys, 1-minute tumbling windows\n", total)
	for _, name := range []string{"inbox_lookup", "windows_query", "finalize_scan"} {
		rows, err := s.Pool().Query(ctx, plans[name])
		if err != nil {
			t.Fatal(err)
		}
		var lines []string
		for rows.Next() {
			var l string
			_ = rows.Scan(&l)
			lines = append(lines, l)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatalf("%s: %v", name, err)
		}
		plan := strings.Join(lines, "\n")
		fmt.Fprintf(&out, "\n## %s\n\n%s\n", name, plan)
		if len(lines) == 0 || strings.Contains(plan, "Seq Scan on sf_") {
			t.Fatalf("%s: missing plan or sequential scan:\n%s", name, plan)
		}
	}
	t.Log(out.String())
	if dir := os.Getenv("SF_RESULTS_DIR"); dir != "" {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "explain-state.txt"), []byte(out.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// TestNoGenericPlanFromAnEmptyTable guards the compose-smoke finding: pgx
// caches prepared statements, and after five executions PostgreSQL may switch
// to a generic plan. Built while the inbox is empty and unanalyzed, that plan
// was a nested loop comparing every inbox row with every key, and it stayed
// until the first autoanalyze. The store's connections must plan every
// execution.
func TestNoGenericPlanFromAnEmptyTable(t *testing.T) {
	s := openStore(t, freshDB(t, "plancache"))
	ctx := context.Background()
	conn, err := s.Pool().Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	var mode string
	if err := conn.QueryRow(ctx, "SHOW plan_cache_mode").Scan(&mode); err != nil {
		t.Fatal(err)
	}
	if mode != "force_custom_plan" {
		t.Fatalf("plan_cache_mode = %q, want force_custom_plan", mode)
	}
	const lookup = `SELECT i.tenant_id, i.event_id, i.semantic_hash FROM sf_inbox i
		JOIN unnest($1::text[], $2::text[]) AS u(t, e) ON i.tenant_id = u.t AND i.event_id = u.e
		WHERE i.stage = $3`
	for range 8 {
		rows, err := conn.Query(ctx, lookup, []string{"tenant-a", "tenant-a"}, []string{"e1", "e2"}, "agg")
		if err != nil {
			t.Fatal(err)
		}
		rows.Close()
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
	}
	var generic, custom int64
	if err := conn.QueryRow(ctx, `SELECT coalesce(sum(generic_plans), 0), coalesce(sum(custom_plans), 0)
		FROM pg_prepared_statements WHERE statement LIKE '%unnest($1::text[], $2::text[]) AS u(t, e)%'
		AND statement NOT LIKE '%pg_prepared_statements%'`).Scan(&generic, &custom); err != nil {
		t.Fatal(err)
	}
	if custom < 8 || generic != 0 {
		t.Fatalf("after 8 executions: %d custom, %d generic plans; want only custom plans", custom, generic)
	}
}

// TestDurability runs in two phases around a database restart
// (scripts/test/integration.sh durability): "write" commits known state in a
// dedicated database, "read" verifies it after the restart and drops the
// database.
func TestDurability(t *testing.T) {
	phase := os.Getenv("SF_PG_DURABILITY")
	if phase == "" {
		t.Skip("SF_PG_DURABILITY not set; run scripts/test/integration.sh durability")
	}
	base := baseConfig(t)
	const db = "sf_it_durability"
	cfg := base
	cfg.DSN = withDatabase(base.DSN, db)
	ctx := context.Background()
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	o := statetest.NewOracle(time.Minute)
	var cs []state.Contribution
	for i := range 500 {
		c := statetest.C("t1", fmt.Sprintf("d%04d", i), fmt.Sprintf("k%d", i%5), at.Add(time.Duration(i)*time.Second), int64(i),
			state.Metric{Name: "v", Micro: int64(i*333_333 - 50_000_000)})
		cs = append(cs, c)
		o.Add(c)
	}
	switch phase {
	case "write":
		adminExec(t, base, "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)")
		adminExec(t, base, "CREATE DATABASE "+db)
		s := openStore(t, cfg)
		statetest.Register(t, s, "agg", lenient)
		ep, err := s.Acquire(ctx, "agg", tp0, "a")
		if err != nil {
			t.Fatal(err)
		}
		if _, err := s.Apply(ctx, state.Batch{Stage: "agg", Partition: tp0, Epoch: ep, Window: lenient, MaxOpenWindows: 100_000, MaxPendingOutbox: 1_000_000, Contributions: cs, NextOffset: 500}); err != nil {
			t.Fatal(err)
		}
	case "read":
		t.Cleanup(func() { adminExec(t, base, "DROP DATABASE IF EXISTS "+db+" WITH (FORCE)") })
		s := openStore(t, cfg)
		o.Check(t, s, "agg", "t1")
		p, err := s.Progress(ctx, "agg", tp0)
		if err != nil || p.NextOffset != 500 {
			t.Fatalf("progress after restart: %+v %v", p, err)
		}
		n, _ := s.InboxCount(ctx, "agg")
		ws, _ := s.Windows(ctx, "agg", "t1", 0)
		t.Logf("durability read phase: %d inbox rows, %d windows, next offset %d match the oracle", n, len(ws), p.NextOffset)
	default:
		t.Fatalf("unknown phase %q", phase)
	}
}

// TestUpgradeFrom0001 applies only migration 0001, writes rows the way the
// milestone-8 store did, then upgrades to the full set: the rows keep their
// values, window_end is backfilled and the unknown partition stays NULL.
// Legacy windows are read-only for event-time processing (a new stage name
// is the upgrade path); an explicit end of input finalizes them.
func TestUpgradeFrom0001(t *testing.T) {
	s := rawStore(t, "upgrade")
	ctx := context.Background()
	b, _ := fs.ReadFile(postgres.Migrations(), "0001_state.sql")
	if got, err := postgres.Migrate(ctx, s.Pool(), fstest.MapFS{"0001_state.sql": {Data: b}}); err != nil || len(got) != 1 {
		t.Fatalf("0001 only: %v %v", got, err)
	}
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	for _, q := range []string{
		`INSERT INTO sf_partition_owner (stage, topic, partition, epoch, owner) VALUES ('agg.v1', 'sf.events.normalized', 0, 3, 'm8')`,
		`INSERT INTO sf_partition_progress (stage, topic, partition, next_offset, max_event_time) VALUES ('agg.v1', 'sf.events.normalized', 0, 2, '2026-03-01T00:00:30Z')`,
		`INSERT INTO sf_inbox (tenant_id, stage, event_id, semantic_hash, normalized_id, event_time, ingested_at, source_topic, source_partition, source_offset)
		 VALUES ('t1', 'agg.v1', 'e1', repeat('a', 64), 'n-e1', '2026-03-01T00:00:10Z', '2026-03-01T00:00:11Z', 'sf.events.normalized', 0, 0),
		        ('t1', 'agg.v1', 'e2', repeat('b', 64), 'n-e2', '2026-03-01T00:00:30Z', '2026-03-01T00:00:31Z', 'sf.events.normalized', 0, 1)`,
		`INSERT INTO sf_window_state (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start, event_type, entity, count, sum, min, max)
		 VALUES ('t1', 'agg.v1', 'k', 'value', 60000, '2026-03-01T00:00:00Z', 'reading', 'device', 2, 3.5, 1.25, 2.25)`,
	} {
		if _, err := s.Pool().Exec(ctx, q); err != nil {
			t.Fatalf("seed: %v", err)
		}
	}
	got, err := postgres.Migrate(ctx, s.Pool(), postgres.Migrations())
	if err != nil || len(got) == 0 || got[0] != 2 {
		t.Fatalf("upgrade: %v %v", got, err)
	}
	var end time.Time
	var part *int32
	if err := s.Pool().QueryRow(ctx, `SELECT window_end, partition FROM sf_window_state WHERE stage = 'agg.v1'`).Scan(&end, &part); err != nil ||
		!end.Equal(at.Add(time.Minute)) || part != nil {
		t.Fatalf("backfill: end %v partition %v %v", end, part, err)
	}
	ws, err := s.Windows(ctx, "agg.v1", "t1", 0)
	if err != nil || len(ws) != 1 || ws[0].Partition != -1 || ws[0].Count != 2 || state.FormatMicro(ws[0].Sum) != "3.500000" || ws[0].Status != window.Open {
		t.Fatalf("legacy window after upgrade: %+v %v", ws, err)
	}
	if n, _ := s.InboxCount(ctx, "agg.v1"); n != 2 {
		t.Fatalf("inbox %d", n)
	}
	// 0003: the revision follows the content rule (count while provisional)
	// and the existing window got one outbox snapshot.
	if ws[0].Revision != 2 {
		t.Fatalf("revision after upgrade %d", ws[0].Revision)
	}
	rows, err := s.Claim(ctx, "upgrade", 10, time.Minute)
	if err != nil || len(rows) != 1 || rows[0].Window.Revision != 2 || rows[0].Window.Partition != -1 || state.FormatMicro(rows[0].Window.Sum) != "3.500000" {
		t.Fatalf("backfilled outbox: %+v %v", rows, err)
	}
	if err := s.MarkPublished(ctx, []int64{rows[0].ID}); err != nil {
		t.Fatal(err)
	}
	// The backfilled row is marked even though its stage was never
	// registered (milestone-8 stage), so it is not republished forever.
	if st, err := s.OutboxStats(ctx); err != nil || st.Pending != 0 {
		t.Fatalf("backfilled row not marked published: %+v %v", st, err)
	}
	if p, err := s.Progress(ctx, "agg.v1", tp0); err != nil || p.NextOffset != 2 {
		t.Fatalf("progress %+v %v", p, err)
	}
	// Continuing the legacy stage under event time: the old window has no
	// recorded owner, so writing to it is refused instead of guessing.
	statetest.Register(t, s, "agg.v1", lenient)
	ep, err := s.Acquire(ctx, "agg.v1", tp0, "m9")
	if err != nil || ep != 4 {
		t.Fatalf("acquire after upgrade: %d %v", ep, err)
	}
	if _, err := s.Apply(ctx, state.Batch{Stage: "agg.v1", Partition: tp0, Epoch: ep, Window: lenient, MaxOpenWindows: 10, MaxPendingOutbox: 1_000_000,
		Contributions: []state.Contribution{statetest.C("t1", "e3", "k", at.Add(40*time.Second), 2, state.Metric{Name: "value", Micro: 1})}, NextOffset: 3}); !errors.Is(err, state.ErrOwnership) {
		t.Fatalf("write to legacy window: %v", err)
	}
	if n, err := s.EndOfInput(ctx, "agg.v1"); err != nil || n != 1 {
		t.Fatalf("end of input: %d %v", n, err)
	}
	if ws, _ = s.Windows(ctx, "agg.v1", "t1", 0); ws[0].Status != window.Final || ws[0].FinalizedBy != state.FinalizedByEndOfInput || ws[0].Revision != 3 {
		t.Fatalf("legacy window after end of input: %+v", ws[0])
	}
	if rows, _ = s.Claim(ctx, "upgrade", 10, time.Minute); len(rows) != 1 || rows[0].Window.Revision != 3 || rows[0].Window.Status != window.Final {
		t.Fatalf("final snapshot of the legacy window: %+v", rows)
	}
}

// TestWatermarksSurviveRestart: a new store (new pool, as after a process
// restart) and a new owner continue with the persisted watermark: an event
// that was on time before the restart's watermark advance is late after it,
// and windows finalized before the restart stay final.
func TestWatermarksSurviveRestart(t *testing.T) {
	cfg := freshDB(t, "restart")
	ctx := context.Background()
	spec := window.Tumbling(time.Minute, 5*time.Second, 10*time.Second)
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	b := func(ep int64, next int64, cs ...state.Contribution) state.Batch {
		return state.Batch{Stage: "agg", Partition: tp0, Epoch: ep, Window: spec, MaxOpenWindows: 10, MaxPendingOutbox: 1_000_000, Contributions: cs, NextOffset: next}
	}
	s1 := openStore(t, cfg)
	statetest.Register(t, s1, "agg", spec)
	ep1, err := s1.Acquire(ctx, "agg", tp0, "first")
	if err != nil {
		t.Fatal(err)
	}
	// wm = 90s - 5s = 85s ≥ end 60s + lateness 10s: [0,1m) becomes final.
	r, err := s1.Apply(ctx, b(ep1, 2, statetest.C("t1", "a", "k", at.Add(10*time.Second), 0), statetest.C("t1", "b", "k", at.Add(90*time.Second), 1)))
	if err != nil || r.Finalized != 1 {
		t.Fatalf("before restart: %+v %v", r, err)
	}
	s1.Close()

	s2 := openStore(t, cfg) // the process restarted
	statetest.Register(t, s2, "agg", spec)
	ep2, err := s2.Acquire(ctx, "agg", tp0, "second")
	if err != nil {
		t.Fatal(err)
	}
	r, err = s2.Apply(ctx, b(ep2, 4, statetest.C("t1", "c", "k", at.Add(20*time.Second), 2), statetest.C("t1", "d", "k", at.Add(70*time.Second), 3)))
	if err != nil || r.Applied != 1 || len(r.Late) != 1 || r.Late[0].Contribution.EventID != "c" || !r.Late[0].Watermark.Equal(at.Add(85*time.Second)) {
		t.Fatalf("after restart: %+v %v", r, err)
	}
	ws, _ := s2.Windows(ctx, "agg", "t1", 0)
	if len(ws) != 2 || ws[0].Count != 1 || ws[0].Status != window.Final || ws[1].Count != 2 || ws[1].Status != window.Open {
		t.Fatalf("windows after restart: %+v", ws)
	}
}

// A page of a tenant's windows (the query API's state backend) reads the
// primary key in byte order (migration 0005), and on a later page the keyset
// bounds that scan, in custom and generic plans alike.
func TestWindowsAfterUsesThePrimaryKey(t *testing.T) {
	ctx := context.Background()
	s := openStore(t, freshDB(t, "windowplan"))
	// 81 tenants of 1,200 windows each: one tenant is about 1% of the table.
	if _, err := s.Pool().Exec(ctx, `
		INSERT INTO sf_window_state (tenant_id, stage, aggregation_key, metric, window_size_ms, window_start, window_end,
		                             partition, event_type, entity, count, sum, min, max, revision)
		SELECT 't' || tn, 'plan', 'k' || k, m, 60000, ts, ts + interval '1 minute', 0, 'reading', 'device', 1, 1, 1, 1, 1
		FROM generate_series(0, 80) tn, generate_series(0, 29) k, unnest(ARRAY['cpu_pct', 'mem_pct']) m,
		     generate_series(timestamptz '2026-03-01 00:00:00Z', timestamptz '2026-03-01 00:19:00Z', interval '1 minute') ts`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `ANALYZE sf_window_state`); err != nil {
		t.Fatal(err)
	}
	first, err := s.WindowsAfter(ctx, "plan", "t7", nil, 100)
	if err != nil || len(first) != 100 {
		t.Fatalf("first page: %d %v", len(first), err)
	}
	after := first[99].Key
	ordered := func(plan string) bool {
		return strings.Contains(plan, "Index Scan using sf_window_state_pkey") && !strings.Contains(plan, "Sort")
	}
	for _, c := range []struct {
		name  string
		after *state.WindowKey
		mode  string
	}{
		{"first page", nil, "force_custom_plan"},
		{"first page, generic plan", nil, "force_generic_plan"},
		{"later page", &after, "force_custom_plan"},
		{"later page, generic plan", &after, "force_generic_plan"},
	} {
		query, args := postgres.WindowsAfterStatement("plan", "t7", c.after, 101)
		plan := pgtest.ExplainPrepared(t, s.Pool(), query, args, c.mode)
		t.Logf("%s:\n%s", c.name, plan)
		if !ordered(plan) || (c.after != nil && !pgtest.KeysetInIndexCond(plan)) {
			t.Fatalf("%s does not read the primary key in order, bounded by the keyset:\n%s", c.name, plan)
		}
	}
	// The pages, end to end, are the tenant's windows in byte order.
	var all []state.Window
	var cur *state.WindowKey
	for {
		page, err := s.WindowsAfter(ctx, "plan", "t7", cur, 250)
		if err != nil {
			t.Fatal(err)
		}
		if len(page) == 0 {
			break
		}
		all = append(all, page...)
		k := page[len(page)-1].Key
		cur = &k
	}
	if len(all) != 1200 {
		t.Fatalf("paged %d windows, want 1200", len(all))
	}
	for i := 1; i < len(all); i++ {
		a, b := all[i-1].Key, all[i].Key
		if !(a.AggregationKey < b.AggregationKey || a.AggregationKey == b.AggregationKey && (a.Metric < b.Metric ||
			a.Metric == b.Metric && a.Start.Before(b.Start))) {
			t.Fatalf("windows %d and %d out of order: %+v %+v", i-1, i, a, b)
		}
	}
}
