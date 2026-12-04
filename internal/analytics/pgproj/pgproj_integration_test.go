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
	if err := s.Pool().QueryRow(ctx, `SELECT count(*) FROM sf_analytics.schema_migrations`).Scan(&n); err != nil || n != 2 {
		t.Fatalf("projection bookkeeping %d %v", n, err)
	}
}

// The latest-revision statement reads the window index in order (no sort of
// the tenant's revisions), and on a later page the keyset bounds that scan
// (an index condition, not a filter over rows read from the tenant's first
// window), in custom and generic plans alike.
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
	// Two tenants alone hold the whole table, so scanning it and sorting is
	// a fair choice. Copies of t1's revisions under 80 more tenants give it
	// about 1% of the table, as with many tenants.
	rows, err := s.Pool().Query(ctx, `SELECT column_name FROM information_schema.columns
		WHERE table_schema = 'sf_analytics' AND table_name = 'aggregate_revisions' ORDER BY ordinal_position`)
	if err != nil {
		t.Fatal(err)
	}
	var cols, exprs []string
	for rows.Next() {
		var c string
		if err := rows.Scan(&c); err != nil {
			t.Fatal(err)
		}
		cols = append(cols, c)
		switch c {
		case "output_id":
			exprs = append(exprs, "md5(output_id || g::text)")
		case "tenant_id":
			exprs = append(exprs, "'bulk' || g::text")
		default:
			exprs = append(exprs, c)
		}
	}
	if err := rows.Err(); err != nil || len(cols) == 0 {
		t.Fatalf("columns %v %v", cols, err)
	}
	if _, err := s.Pool().Exec(ctx, `INSERT INTO sf_analytics.aggregate_revisions (`+strings.Join(cols, ", ")+`)
		SELECT `+strings.Join(exprs, ", ")+` FROM sf_analytics.aggregate_revisions, generate_series(1, 80) g WHERE tenant_id = 't1'`); err != nil {
		t.Fatal(err)
	}
	if _, err := s.Pool().Exec(ctx, `ANALYZE sf_analytics.aggregate_revisions`); err != nil {
		t.Fatal(err)
	}
	// plan explains the statement Latest runs for q, prepared as its cached
	// prepared statement would be.
	plan := func(q analytics.Query, mode string, settings ...string) string {
		query, args := pgproj.LatestStatement(q)
		return pgtest.ExplainPrepared(t, s.Pool(), query, args, mode, settings...)
	}
	ordered := func(plan string) bool {
		return strings.Contains(plan, "Index Scan using aggregate_revisions_window") && !strings.Contains(plan, "Sort")
	}
	first, err := p.Latest(ctx, analytics.Query{Stage: "proj", TenantID: "t1", Limit: 100})
	if err != nil || len(first) != 100 {
		t.Fatalf("first page: %d %v", len(first), err)
	}
	page1 := analytics.Query{Stage: "proj", TenantID: "t1", Limit: 101}
	page2 := page1
	page2.After = analytics.CursorOf(first[99])
	for _, c := range []struct {
		name string
		q    analytics.Query
		mode string
	}{
		{"first page", page1, "force_custom_plan"},
		{"first page, generic plan", page1, "force_generic_plan"},
		{"later page", page2, "force_custom_plan"},
		{"later page, generic plan", page2, "force_generic_plan"},
	} {
		got := plan(c.q, c.mode)
		t.Logf("%s:\n%s", c.name, got)
		if !ordered(got) || (c.q.After != nil && !pgtest.KeysetInIndexCond(got)) {
			t.Fatalf("%s does not read the window index in order, bounded by the keyset:\n%s", c.name, got)
		}
	}
	// Unbounded reads (timeseries, summary) take the whole tenant; scanning
	// another way and sorting is then a cost choice. With the alternatives
	// disabled the plan shows the index still supplies the order by itself
	// (its column order and collations match the statement).
	full := plan(analytics.Query{Stage: "proj", TenantID: "t1"}, "force_custom_plan", `SET LOCAL enable_seqscan = off`, `SET LOCAL enable_bitmapscan = off`)
	if !ordered(full) {
		t.Fatalf("the window index does not supply the latest-revision order:\n%s", full)
	}
}
