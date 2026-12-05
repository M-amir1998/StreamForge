//go:build exercise

package laterevision

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

const stage = "agg.exercise"

var (
	tp = broker.TopicPartition{Topic: "sf.normalized.v1", Partition: 0}
	// The shipped defaults are 1m windows, out_of_order 10s, allowed_lateness 1m.
	spec = window.Tumbling(time.Minute, 10*time.Second, time.Minute)
	day  = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)
)

func at(hms string) time.Time {
	d, err := time.Parse("15:04:05", hms)
	if err != nil {
		panic(err)
	}
	return day.Add(time.Duration(d.Hour())*time.Hour + time.Duration(d.Minute())*time.Minute + time.Duration(d.Second())*time.Second)
}

type want struct {
	revision int64
	status   window.Status
	late     int
}

func TestLateRevision(t *testing.T) {
	ctx := context.Background()
	s := state.NewMemory()
	if err := s.Register(ctx, state.StageDef{Name: stage, Topic: tp.Topic, Window: spec}); err != nil {
		t.Fatal(err)
	}
	epoch, _ := s.Acquire(ctx, stage, tp, "member-1")
	w1200 := at("12:00:00")

	steps := []struct {
		name  string
		event time.Time
		want  want // the 12:00 window after the step
	}{
		{"e1 at 12:00:05", at("12:00:05"), want{1, window.Open, 0}},
		{"e2 at 12:01:20", at("12:01:20"), want{1, window.Closed, 0}},
		{"e3 at 12:00:30 (behind the watermark)", at("12:00:30"), want{2, window.Closed, 0}},
		{"e4 at 12:02:15", at("12:02:15"), want{3, window.Final, 0}},
		{"e5 at 12:00:45", at("12:00:45"), want{3, window.Final, 1}},
	}
	for i, st := range steps {
		off := int64(i)
		res, err := s.Apply(ctx, state.Batch{Stage: stage, Partition: tp, Epoch: epoch, Window: spec, MaxOpenWindows: 100,
			MaxPendingOutbox: 1000, Contributions: []state.Contribution{statetest.C("tenant-a", fmt.Sprintf("e%d", i+1), "reading|device", st.event, off)},
			NextOffset: off + 1})
		if err != nil {
			t.Fatalf("%s: %v", st.name, err)
		}
		marks, _ := s.Watermarks(ctx, stage)
		wm, _ := spec.Watermark(marks[0].Mark)
		ws, _ := s.Windows(ctx, stage, "tenant-a", 10)
		var w state.Window
		for _, x := range ws {
			if x.Key.Start.Equal(w1200) {
				w = x
			}
		}
		// The outbox rows this transaction wrote: one snapshot per changed window.
		rows, _ := s.Claim(ctx, "relay", 100, time.Minute)
		var ids []int64
		var outbox string
		for _, r := range rows {
			ids = append(ids, r.ID)
			outbox += " " + r.Window.Key.Start.Format("15:04") + "@rev" + strconv.FormatInt(r.Window.Revision, 10)
		}
		_ = s.MarkPublished(ctx, ids)
		t.Logf("%-40s watermark=%s 12:00 window: count=%d revision=%d status=%-6s late=%d outbox:%s",
			st.name, wm.Format("15:04:05"), w.Count, w.Revision, w.Status, len(res.Late), outbox)
		if w.Revision != st.want.revision || w.Status != st.want.status || len(res.Late) != st.want.late {
			t.Errorf("%s: got revision=%d status=%s late=%d; want %+v", st.name, w.Revision, w.Status, len(res.Late), st.want)
		}
	}
}
