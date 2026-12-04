//go:build integration

package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// analytics reconcile against real PostgreSQL: lag is reported (an error
// only with -strict), a caught-up projection is consistent, a projected
// window the state never had fails.
func TestAnalyticsCommand(t *testing.T) {
	db := pgtest.FreshDB(t, "cli_analytics")
	s := pgtest.Open(t, db)
	ctx := context.Background()
	if _, err := pgproj.Migrate(ctx, s.Pool()); err != nil {
		t.Fatal(err)
	}
	proj := pgproj.New(s.Pool(), 5*time.Second)
	spec := window.Tumbling(time.Minute, 10*time.Second, time.Minute)
	statetest.Register(t, s, "agg.v2", spec)
	tp := broker.TopicPartition{Topic: statetest.Topic, Partition: 0}
	ep, err := s.Acquire(ctx, "agg.v2", tp, "cli")
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
	if _, err := s.Apply(ctx, state.Batch{Stage: "agg.v2", Partition: tp, Epoch: ep, Window: spec, MaxOpenWindows: 10, MaxPendingOutbox: 1_000_000, NextOffset: 2,
		Contributions: []state.Contribution{statetest.C("t1", "e1", "k", at, 0), statetest.C("t1", "e2", "k2", at, 1)}}); err != nil {
		t.Fatal(err)
	}
	// The state and projection databases are configured separately; here
	// both are the test database (passwords from the *_PASSWORD_FILE
	// variables).
	t.Setenv("SF_POSTGRES_DSN", db.DSN)
	t.Setenv("SF_ANALYTICS_POSTGRES_DSN", db.DSN)
	t.Setenv("SF_ANALYTICS_POSTGRES_PASSWORD_FILE", os.Getenv("SF_POSTGRES_PASSWORD_FILE"))
	cli := func(args ...string) (string, int) {
		var out, errb bytes.Buffer
		code := run(ctx, append([]string{"analytics"}, args...), &out, &errb)
		return out.String() + errb.String(), code
	}
	if out, code := cli("reconcile"); code != 0 || !strings.Contains(out, "2 missing") || !strings.Contains(out, "projection lags by 2 windows") {
		t.Fatalf("lagging: %d %s", code, out)
	}
	if out, code := cli("reconcile", "-strict"); code != 1 {
		t.Fatalf("lagging with -strict: %d %s", code, out)
	}
	ws, _ := s.Windows(ctx, "agg.v2", "t1", 0)
	var rows []analytics.Row
	for i, w := range ws {
		rows = append(rows, analytics.Row{Record: aggregate.FromWindow(w), Topic: "sf.aggregate.v1", Offset: int64(i)})
	}
	if _, err := proj.Insert(ctx, rows); err != nil {
		t.Fatal(err)
	}
	if out, code := cli("reconcile", "-strict"); code != 0 || !strings.Contains(out, "2 matching") || !strings.Contains(out, "projection equals the state") {
		t.Fatalf("consistent: %d %s", code, out)
	}
	if out, code := cli("counts"); code != 0 || !strings.Contains(out, "stage agg.v2: 2 windows (0 final), 2 revisions stored") {
		t.Fatalf("counts: %d %s", code, out)
	}
	if out, code := cli("latest", "-tenant", "t1", "-key", "k2"); code != 0 || strings.Count(out, "\n") != 1 || !strings.Contains(out, `"aggregation_key":"k2"`) {
		t.Fatalf("latest: %d %s", code, out)
	}
	ghost := *rows[0].Record
	ghost.AggregationKey = "ghost"
	ghost.OutputID = aggregate.OutputID(ghost.Stage, ghost.TenantID, ghost.AggregationKey, ghost.Metric, ghost.WindowSizeMS, ghost.WindowStart, ghost.Revision)
	if _, err := proj.Insert(ctx, []analytics.Row{{Record: &ghost, Topic: "sf.aggregate.v1"}}); err != nil {
		t.Fatal(err)
	}
	if out, code := cli("reconcile"); code != 1 || !strings.Contains(out, "1 extra") || !strings.Contains(out, "extra t1/ghost") {
		t.Fatalf("diverged: %d %s", code, out)
	}
}
