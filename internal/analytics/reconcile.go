package analytics

import (
	"context"
	"fmt"
	"sort"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/state"
)

// WindowSource is the authoritative window state (state.Memory and the
// PostgreSQL store implement it).
type WindowSource interface {
	Tenants(ctx context.Context, stage string) ([]string, error)
	Windows(ctx context.Context, stage, tenantID string, limit int) ([]state.Window, error)
}

// Report compares the projection with the authoritative state of a stage.
//
// Missing and Behind are lag: the relay or sink has not delivered the
// latest revision yet. Ahead, Mismatched and Extra cannot be explained by
// lag: the projection holds something the state never had (a restored or
// rolled-back state store, a bug, or data from another source).
type Report struct {
	Stage            string   `json:"stage"`
	Tenants          int      `json:"tenants"`
	StateWindows     int      `json:"state_windows"`
	ProjectedWindows int      `json:"projected_windows"`
	Matching         int      `json:"matching"`
	Missing          int      `json:"missing"`    // in state, not projected
	Behind           int      `json:"behind"`     // projected at a lower revision
	Ahead            int      `json:"ahead"`      // projected at a higher revision than the state
	Mismatched       int      `json:"mismatched"` // same revision, different content
	Extra            int      `json:"extra"`      // projected, not in state
	Examples         []string `json:"examples,omitempty"`
}

// Lagging reports windows the projection has not caught up with.
func (r Report) Lagging() int { return r.Missing + r.Behind }

// Diverged reports differences that lag cannot explain.
func (r Report) Diverged() int { return r.Ahead + r.Mismatched + r.Extra }

// Consistent reports whether the projection equals the state exactly.
func (r Report) Consistent() bool { return r.Lagging() == 0 && r.Diverged() == 0 }

const maxExamples = 10

func (r *Report) example(format string, args ...any) {
	if len(r.Examples) < maxExamples {
		r.Examples = append(r.Examples, fmt.Sprintf(format, args...))
	}
}

// Reconcile compares every window of stage, tenant by tenant (only the given
// tenants, if any). It reads each tenant's windows whole from both sides, so
// memory is bounded by the largest tenant's window count.
//
// The projection is read before the state, per tenant. The projection only
// ever trails the state and revisions only grow, so a pipeline that keeps
// running during reconciliation shows up as lag (missing, behind), never as
// divergence (ahead, extra).
func Reconcile(ctx context.Context, src WindowSource, p Projection, stage string, only ...string) (Report, error) {
	rep := Report{Stage: stage}
	candidates := only
	if len(only) == 0 {
		pt, err := p.Tenants(ctx, stage)
		if err != nil {
			return rep, err
		}
		st, err := src.Tenants(ctx, stage)
		if err != nil {
			return rep, err
		}
		candidates = append(st, pt...)
	}
	seen := map[string]bool{}
	var tenants []string
	for _, t := range candidates {
		if !seen[t] {
			seen[t] = true
			tenants = append(tenants, t)
		}
	}
	sort.Strings(tenants)
	rep.Tenants = len(tenants)
	for _, tenant := range tenants {
		proj, err := p.Latest(ctx, Query{Stage: stage, TenantID: tenant})
		if err != nil {
			return rep, err
		}
		ws, err := src.Windows(ctx, stage, tenant, 0)
		if err != nil {
			return rep, err
		}
		byWindow := make(map[string]*aggregate.Record, len(proj))
		for _, r := range proj {
			byWindow[r.WindowID()] = r
		}
		rep.StateWindows += len(ws)
		rep.ProjectedWindows += len(proj)
		for _, w := range ws {
			want := aggregate.FromWindow(w)
			got, ok := byWindow[want.WindowID()]
			delete(byWindow, want.WindowID())
			switch {
			case !ok:
				rep.Missing++
				rep.example("missing %s/%s %s %s@%s revision %d", tenant, want.AggregationKey, want.Metric, want.WindowStart.Format("2006-01-02T15:04:05Z07:00"), sizeLabel(want), want.Revision)
			case got.Revision < want.Revision:
				rep.Behind++
				rep.example("behind %s/%s %s %s: projected revision %d, state %d", tenant, want.AggregationKey, want.Metric, want.WindowStart.Format("2006-01-02T15:04:05Z07:00"), got.Revision, want.Revision)
			case got.Revision > want.Revision:
				rep.Ahead++
				rep.example("ahead %s/%s %s %s: projected revision %d, state %d", tenant, want.AggregationKey, want.Metric, want.WindowStart.Format("2006-01-02T15:04:05Z07:00"), got.Revision, want.Revision)
			case !Same(got, want):
				rep.Mismatched++
				rep.example("mismatch %s/%s %s %s revision %d", tenant, want.AggregationKey, want.Metric, want.WindowStart.Format("2006-01-02T15:04:05Z07:00"), want.Revision)
			default:
				rep.Matching++
			}
		}
		rep.Extra += len(byWindow)
		for _, r := range byWindow {
			rep.example("extra %s/%s %s %s revision %d", tenant, r.AggregationKey, r.Metric, r.WindowStart.Format("2006-01-02T15:04:05Z07:00"), r.Revision)
		}
	}
	return rep, nil
}

func sizeLabel(r *aggregate.Record) string { return fmt.Sprintf("%dms", r.WindowSizeMS) }
