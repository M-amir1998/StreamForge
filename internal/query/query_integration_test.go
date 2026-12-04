//go:build integration

package query

import (
	"context"
	"encoding/json"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

var shared struct {
	sync.Mutex
	cfg postgres.Config
}

// pgOpen opens the state store and projection on one database per test
// binary (cases use distinct stages, so they never see each other's rows).
func pgOpen(t *testing.T) (Store, analytics.Projection) {
	t.Helper()
	shared.Lock()
	cfg := shared.cfg
	shared.Unlock()
	if cfg.DSN == "" {
		t.Fatal("pgOpen outside TestPostgresSuite")
	}
	s := pgtest.Open(t, cfg)
	if _, err := pgproj.Migrate(context.Background(), s.Pool()); err != nil {
		t.Fatal(err)
	}
	return s, pgproj.New(s.Pool(), 5*time.Second)
}

func TestPostgresSuite(t *testing.T) {
	// Created here, so it lives (and is dropped) with the whole suite.
	shared.Lock()
	shared.cfg = pgtest.FreshDB(t, "query")
	shared.Unlock()
	runSuite(t, pgOpen)
}

// The service runs on read-only pools with a server-side statement
// timeout: reads work, and a write through the same pool is refused.
func TestReadOnlyPools(t *testing.T) {
	ctx := context.Background()
	db := pgtest.FreshDB(t, "queryro")
	rw := pgtest.Open(t, db)
	if _, err := pgproj.Migrate(ctx, rw.Pool()); err != nil {
		t.Fatal(err)
	}
	stage := statetest.Stage(t)
	o := fixture(t, rw, pgproj.New(rw.Pool(), 5*time.Second), stage, window.Tumbling(time.Minute, 0, 0))
	ro := db
	ro.ReadOnly, ro.StatementTimeout = true, 2*time.Second
	st, err := postgres.Open(ctx, ro)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(st.Close)
	s, err := New(testConfig(stage), pgproj.New(st.Pool(), 5*time.Second), st, tokens(t), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	ws, _ := allWindows(t, h, tokQueryT1, vals("limit", "100"))
	n := 0
	for k := range o {
		if strings.HasPrefix(k, "t1|") {
			n++
		}
	}
	if len(ws) != n {
		t.Fatalf("%d windows, oracle %d", len(ws), n)
	}
	for _, path := range []string{"/v1/analytics/events", "/v1/analytics/pipeline-status"} {
		if r := get(t, h, tokAdmin, path, nil); r.status != 200 {
			t.Fatalf("%s: %d %s", path, r.status, r.body)
		}
	}
	if _, err := st.Pool().Exec(ctx, `DELETE FROM sf_analytics.aggregate_revisions`); err == nil || !strings.Contains(err.Error(), "read-only") {
		t.Fatalf("write through the query pool: %v", err)
	}
	var timeout string
	if err := st.Pool().QueryRow(ctx, `SHOW statement_timeout`).Scan(&timeout); err != nil || timeout != "2s" {
		t.Fatalf("statement_timeout %q %v", timeout, err)
	}
	// Injection inputs reach PostgreSQL as values.
	for _, k := range []string{"x' OR '1'='1", "x'); DELETE FROM sf_inbox; --", `\'`, "$1"} {
		r := get(t, h, tokQueryT1, "/v1/analytics/windows", vals("key", k))
		var p page[json.RawMessage]
		if err := json.Unmarshal(r.body, &p); r.status != 200 || err != nil || len(p.Data) != 0 {
			t.Fatalf("key %q: %d %s", k, r.status, r.body)
		}
	}
}

// The events page reads the inbox primary key in order (byte order after
// migration 0004): no sort of the tenant's identities.
func TestEventsUseThePrimaryKey(t *testing.T) {
	ctx := context.Background()
	db := pgtest.FreshDB(t, "queryplan")
	rw := pgtest.Open(t, db)
	if _, err := pgproj.Migrate(ctx, rw.Pool()); err != nil {
		t.Fatal(err)
	}
	stage := statetest.Stage(t)
	fixture(t, rw, pgproj.New(rw.Pool(), 5*time.Second), stage, window.Tumbling(time.Minute, 0, 0))
	if _, err := rw.Pool().Exec(ctx, `ANALYZE sf_inbox`); err != nil {
		t.Fatal(err)
	}
	tx, err := rw.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `EXPLAIN (COSTS OFF)
		SELECT event_id FROM sf_inbox WHERE tenant_id = 't1' AND stage = $1 AND event_id > 'e-t1-03'
		ORDER BY event_id LIMIT 100`, stage)
	if err != nil {
		t.Fatal(err)
	}
	plan := ""
	for rows.Next() {
		var line string
		if err := rows.Scan(&line); err != nil {
			t.Fatal(err)
		}
		plan += line + "\n"
	}
	t.Logf("plan:\n%s", plan)
	if !strings.Contains(plan, "sf_inbox_pkey") || strings.Contains(plan, "Sort") {
		t.Fatalf("events page does not read the primary key in order:\n%s", plan)
	}
}
