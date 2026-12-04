package app

import (
	"context"
	"log/slog"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/projtest"
	"github.com/M-amir1998/StreamForge/internal/config"
)

// The prune loop drains a backlog larger than one batch, keeps the latest
// revision of every window (the projection still reconciles with the state)
// and leaves revisions younger than the horizon alone.
func TestPruneLoopKeepsLatestRevisions(t *testing.T) {
	ctx := context.Background()
	src, recs := projtest.History(t, "prune", 300, 3)
	var clock atomic.Int64
	clock.Store(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC).UnixNano())
	p := analytics.NewMemory()
	p.Now = func() time.Time { return time.Unix(0, clock.Load()) }
	if _, err := p.Insert(ctx, projtest.Rows(recs)); err != nil {
		t.Fatal(err)
	}
	before, _ := p.Counts(ctx, "prune")
	if before.Revisions <= before.Windows {
		t.Fatalf("fixture has no superseded revisions: %+v", before)
	}
	cfg := config.ProjectionPrune{Enabled: true, After: config.Duration{Duration: time.Hour}, Every: config.Duration{Duration: 5 * time.Millisecond}, Batch: 7}
	var pruned, failures atomic.Int64
	run := func(limit time.Duration, until func() bool) {
		lctx, cancel := context.WithCancel(ctx)
		done := make(chan struct{})
		go func() { PruneLoop(lctx, p, cfg, &pruned, &failures, slog.New(slog.DiscardHandler)); close(done) }()
		deadline := time.Now().Add(limit)
		for !until() && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond) // polling the loop's counter
		}
		cancel()
		<-done
	}
	// Younger than the horizon: nothing goes.
	run(100*time.Millisecond, func() bool { return false }) // 20 rounds
	if pruned.Load() != 0 {
		t.Fatalf("pruned %d young revisions", pruned.Load())
	}
	clock.Add(int64(2 * time.Hour))
	want := before.Revisions - before.Windows
	run(10*time.Second, func() bool { return pruned.Load() >= want })
	after, _ := p.Counts(ctx, "prune")
	if pruned.Load() != want || after.Revisions != after.Windows || after.Windows != before.Windows || after.Final != before.Final || failures.Load() != 0 {
		t.Fatalf("pruned %d (want %d): before %+v after %+v", pruned.Load(), want, before, after)
	}
	rep, err := analytics.Reconcile(ctx, src, p, "prune")
	if err != nil || !rep.Consistent() {
		t.Fatalf("after pruning: %+v %v", rep, err)
	}
}
