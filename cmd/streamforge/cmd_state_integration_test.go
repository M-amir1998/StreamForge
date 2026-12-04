//go:build integration

package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/postgres/pgtest"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// The state command against real PostgreSQL: watermarks lists the streams,
// end-of-input without -yes changes nothing, with -yes finalizes.
func TestStateCommand(t *testing.T) {
	db := pgtest.FreshDB(t, "cli")
	s := pgtest.Open(t, db)
	ctx := context.Background()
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
	t.Setenv("SF_POSTGRES_DSN", db.DSN) // the password comes from SF_POSTGRES_PASSWORD_FILE
	cli := func(args ...string) string {
		var out, errb bytes.Buffer
		if code := run(ctx, append([]string{"state"}, args...), &out, &errb); code != 0 {
			t.Fatalf("%v: exit %d: %s", args, code, errb.String())
		}
		return out.String()
	}
	if out := cli("outbox"); !strings.Contains(out, "outbox: 2 unpublished rows (0 parked), oldest unpublished ") {
		t.Fatalf("outbox: %s", out)
	}
	if out := cli("watermarks"); !strings.Contains(out, "1 streams, 2 open windows") || !strings.Contains(out, "tenant t1 max_event_time 2026-03-01T00:00:00Z open_windows 2") {
		t.Fatalf("watermarks: %s", out)
	}
	if out := cli("end-of-input"); !strings.Contains(out, "2 open windows across 1 streams would become final") {
		t.Fatalf("dry run: %s", out)
	}
	if ws, _ := s.Windows(ctx, "agg.v2", "t1", 0); ws[0].Status != window.Open {
		t.Fatal("dry run finalized windows")
	}
	if out := cli("end-of-input", "-yes"); !strings.Contains(out, "2 windows finalized") {
		t.Fatalf("end-of-input: %s", out)
	}
	ws, _ := s.Windows(ctx, "agg.v2", "t1", 0)
	for _, w := range ws {
		if w.Status != window.Final || w.FinalizedBy != state.FinalizedByEndOfInput {
			t.Fatalf("after end of input: %+v", w)
		}
	}
	if out := cli("outbox"); !strings.Contains(out, "outbox: 4 unpublished rows") { // plus the two final snapshots
		t.Fatalf("outbox after end of input: %s", out)
	}
	if out := cli("watermarks"); !strings.Contains(out, "0 open windows") || !strings.Contains(out, "end_of_input true") {
		t.Fatalf("watermarks after: %s", out)
	}
}
