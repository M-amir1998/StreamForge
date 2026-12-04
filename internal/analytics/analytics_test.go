package analytics_test

import (
	"context"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/projtest"
	"github.com/M-amir1998/StreamForge/internal/state"
)

func TestMemoryProjectionContract(t *testing.T) {
	projtest.Run(t, func(t *testing.T) analytics.Projection { return analytics.NewMemory() })
}

// Reconcile classifies every kind of difference.
func TestReconcileClassifies(t *testing.T) {
	ctx := context.Background()
	src, recs := projtest.History(t, "proj", 300, 3)
	latest := map[string]*aggregate.Record{}
	var order []string
	for _, r := range recs {
		if _, ok := latest[r.WindowID()]; !ok {
			order = append(order, r.WindowID())
		}
		if cur, ok := latest[r.WindowID()]; !ok || r.Revision > cur.Revision {
			latest[r.WindowID()] = r
		}
	}
	if len(order) < 10 {
		t.Fatalf("history too small: %d windows", len(order))
	}
	// Project everything, then build a second projection with one window
	// of each kind of difference.
	full := analytics.NewMemory()
	if _, err := full.Insert(ctx, projtest.Rows(recs)); err != nil {
		t.Fatal(err)
	}
	if rep, _ := analytics.Reconcile(ctx, src, full, "proj"); !rep.Consistent() || rep.Matching != len(order) {
		t.Fatalf("full projection: %+v", rep)
	}
	p := analytics.NewMemory()
	var rows []*aggregate.Record
	for i, id := range order {
		r := *latest[id]
		switch i {
		case 0: // missing
			continue
		case 1: // behind: an earlier revision only
			for _, x := range recs {
				if x.WindowID() == id && x.Revision < r.Revision {
					rows = append(rows, x)
					break
				}
			}
			continue
		case 2: // ahead
			r.Count++
			r.Revision = r.Count + 1
			r.Status = aggregate.StatusFinal
			if r.FinalizedBy == "" {
				r.FinalizedBy = state.FinalizedByWatermark
			}
			r.OutputID = aggregate.OutputID(r.Stage, r.TenantID, r.AggregationKey, r.Metric, r.WindowSizeMS, r.WindowStart, r.Revision)
		case 3: // same revision, different content
			r.Max = "12345.000000"
		}
		rows = append(rows, &r)
	}
	extra := *latest[order[4]]
	extra.AggregationKey = "not-in-state"
	extra.OutputID = aggregate.OutputID(extra.Stage, extra.TenantID, extra.AggregationKey, extra.Metric, extra.WindowSizeMS, extra.WindowStart, extra.Revision)
	rows = append(rows, &extra)
	if _, err := p.Insert(ctx, projtest.Rows(rows)); err != nil {
		t.Fatal(err)
	}
	rep, err := analytics.Reconcile(ctx, src, p, "proj")
	if err != nil {
		t.Fatal(err)
	}
	if rep.Missing != 1 || rep.Behind != 1 || rep.Ahead != 1 || rep.Mismatched != 1 || rep.Extra != 1 ||
		rep.Matching != len(order)-4 || rep.Lagging() != 2 || rep.Diverged() != 3 || rep.Consistent() || len(rep.Examples) != 5 {
		t.Fatalf("report %+v", rep)
	}
}

func TestQueryValidate(t *testing.T) {
	for _, q := range []analytics.Query{{}, {Stage: "s"}, {Stage: "s", TenantID: "t", Limit: -1},
		{Stage: "s", TenantID: "t", From: time.Unix(10, 0), To: time.Unix(10, 0)}} {
		if q.Validate() == nil {
			t.Fatalf("%+v accepted", q)
		}
	}
}
