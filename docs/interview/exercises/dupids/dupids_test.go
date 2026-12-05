//go:build exercise

package dupids

import (
	"context"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

const stage = "agg.exercise"

var (
	tp   = broker.TopicPartition{Topic: "sf.normalized.v1", Partition: 0}
	spec = window.Tumbling(time.Minute, 10*time.Second, time.Minute)
	t0   = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)
)

// c builds a contribution of value 1.0 (or v micro-units) in the 12:00 window.
func c(tenant, id string, off int64, v ...int64) state.Contribution {
	var ms []state.Metric
	if len(v) > 0 {
		ms = []state.Metric{{Name: "value", Micro: v[0]}}
	}
	return statetest.C(tenant, id, "reading|device", t0.Add(time.Duration(off)*time.Second), off, ms...)
}

func TestDuplicateIDs(t *testing.T) {
	ctx := context.Background()
	s := state.NewMemory()
	if err := s.Register(ctx, state.StageDef{Name: stage, Topic: tp.Topic, Window: spec}); err != nil {
		t.Fatal(err)
	}
	epoch, err := s.Acquire(ctx, stage, tp, "member-1")
	if err != nil {
		t.Fatal(err)
	}
	apply := func(step string, cs ...state.Contribution) state.ApplyResult {
		t.Helper()
		res, err := s.Apply(ctx, state.Batch{Stage: stage, Partition: tp, Epoch: epoch, Window: spec,
			MaxOpenWindows: 100, MaxPendingOutbox: 1000, Contributions: cs, NextOffset: cs[len(cs)-1].Offset + 1})
		if err != nil {
			t.Fatalf("%s: %v", step, err)
		}
		t.Logf("%-44s applied=%d duplicates=%d conflicts=%d", step, res.Applied, res.Duplicates, len(res.Conflicts))
		return res
	}
	check := func(step string, res state.ApplyResult, applied, dups, conflicts int) {
		t.Helper()
		if res.Applied != applied || res.Duplicates != dups || len(res.Conflicts) != conflicts {
			t.Errorf("%s: got applied=%d duplicates=%d conflicts=%d; want %d/%d/%d",
				step, res.Applied, res.Duplicates, len(res.Conflicts), applied, dups, conflicts)
		}
	}

	// 1. First delivery of e1..e3 (offsets 0..2).
	check("1 first delivery", apply("1 first delivery", c("tenant-a", "e1", 0), c("tenant-a", "e2", 1), c("tenant-a", "e3", 2)), 3, 0, 0)

	// 2. Crash after the state commit, before the offset commit: the next owner
	//    replays offsets 0..2, cut into different batches, plus a new e4.
	check("2a replay, batch [e1 e2]", apply("2a replay, batch [e1 e2]", c("tenant-a", "e1", 0), c("tenant-a", "e2", 1)), 0, 2, 0)
	check("2b replay, batch [e3 e4]", apply("2b replay, batch [e3 e4]", c("tenant-a", "e3", 2), c("tenant-a", "e4", 3)), 1, 1, 0)

	// 3. The producer got outcome "unknown" for e2 and resent it with the same
	//    event_id and content: a new record at offset 4.
	check("3 client resend of e2", apply("3 client resend of e2", c("tenant-a", "e2", 4)), 0, 1, 0)

	// 4. A buggy producer reuses e1 for different content (value 2.0).
	res := apply("4 e1 reused with other content", c("tenant-a", "e1", 5, 2_000_000))
	check("4 e1 reused with other content", res, 0, 0, 1)
	if len(res.Conflicts) == 1 {
		t.Logf("  conflict: %s/%s existing hash %.8s… new hash %.8s…", res.Conflicts[0].TenantID, res.Conflicts[0].EventID,
			res.Conflicts[0].ExistingHash, res.Conflicts[0].NewHash)
	}

	// 5. Another tenant uses the same event_id.
	check("5 tenant-b sends e1", apply("5 tenant-b sends e1", c("tenant-b", "e1", 6)), 1, 0, 0)

	// The state after all of it.
	n, _ := s.InboxCount(ctx, stage)
	if n != 5 {
		t.Errorf("inbox has %d identities; want 5", n)
	}
	for tenant, want := range map[string]int64{"tenant-a": 4, "tenant-b": 1} {
		ws, _ := s.Windows(ctx, stage, tenant, 10)
		if len(ws) != 1 || ws[0].Count != want {
			t.Errorf("%s: windows %+v; want one window with count %d", tenant, ws, want)
			continue
		}
		t.Logf("%s window %s count=%d sum=%s revision=%d", tenant, ws[0].Key.Start.Format("15:04"), ws[0].Count,
			state.FormatMicro(ws[0].Sum), ws[0].Revision)
	}
	if p, _ := s.Progress(ctx, stage, tp); p.NextOffset != 7 {
		t.Errorf("progress %d; want 7", p.NextOffset)
	}
}
