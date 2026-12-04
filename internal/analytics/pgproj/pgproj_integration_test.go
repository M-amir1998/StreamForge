//go:build integration

package pgproj_test

import (
	"context"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/analytics/projtest"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
)

func open(t *testing.T) analytics.Projection {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()
	s, err := postgres.Open(ctx, pgtest.FreshDB(t, "proj"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if _, err := pgproj.Migrate(ctx, s.Pool()); err != nil {
		t.Fatal(err)
	}
	return pgproj.New(s.Pool(), 5*time.Second)
}

func TestPostgresProjectionContract(t *testing.T) { projtest.Run(t, open) }

// The projection's migrations are independent of the state store's: both
// sets apply to one database, each with its own bookkeeping, and re-running
// either applies nothing.
func TestMigrationSetsAreIndependent(t *testing.T) {
	ctx := context.Background()
	db := pgtest.FreshDB(t, "projmig")
	s := pgtest.Open(t, db) // state migrations
	for range 2 {
		applied, err := pgproj.Migrate(ctx, s.Pool())
		if err != nil {
			t.Fatal(err)
		}
		again, err := postgres.Migrate(ctx, s.Pool(), postgres.Migrations())
		if err != nil || len(again) != 0 {
			t.Fatalf("state migrations re-applied %v: %v", again, err)
		}
		_ = applied
	}
	var n int
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM sf_analytics.schema_migrations`).Scan(&n); err != nil || n != 1 {
		t.Fatalf("projection bookkeeping %d %v", n, err)
	}
}

// The window index supplies the latest-revision query's order (no sort of
// the tenant's revisions).
func TestLatestUsesTheWindowIndex(t *testing.T) {
	ctx := context.Background()
	db := pgtest.FreshDB(t, "projplan")
	s, err := postgres.Open(ctx, db)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	if _, err := pgproj.Migrate(ctx, s.Pool()); err != nil {
		t.Fatal(err)
	}
	_, recs := projtest.History(t, "proj", 2000, 8)
	p := pgproj.New(s.Pool(), 30*time.Second)
	if _, err := p.Insert(ctx, projtest.Rows(recs)); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `ANALYZE sf_analytics.aggregate_revisions`); err != nil {
		t.Fatal(err)
	}
	// Two tenants hold half the table each, so a sequential scan is a fair
	// choice here; with it disabled the plan shows whether the index
	// supplies the DISTINCT ON order by itself (no Sort node). With many
	// tenants the planner picks the index on its own.
	tx, err := s.Pool().Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = tx.Rollback(ctx) }()
	if _, err := tx.Exec(ctx, `SET LOCAL enable_seqscan = off`); err != nil {
		t.Fatal(err)
	}
	rows, err := tx.Query(ctx, `EXPLAIN (COSTS OFF)
		SELECT DISTINCT ON (aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start) output_id
		FROM sf_analytics.aggregate_revisions WHERE stage = 'proj' AND tenant_id = 't1'
		ORDER BY aggregation_key COLLATE "C", metric COLLATE "C", window_size_ms, window_start, revision DESC`)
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
	t.Logf("%d revisions; plan:\n%s", len(recs), plan)
	if !strings.Contains(plan, "aggregate_revisions_window") || strings.Contains(plan, "Sort") {
		t.Fatalf("latest-revision query does not read the window index in order:\n%s", plan)
	}
}
