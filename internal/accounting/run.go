package accounting

import (
	"context"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/replay"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Sources are where Run observes the pipeline.
type Sources struct {
	Lookup  func(ctx context.Context, stage, tenant string, ids []string) (applied, conflicted []string, err error)
	Windows func(ctx context.Context, stage, tenant string, limit int) ([]state.Window, error)
	ReadDLQ broker.ReadTopic
	// Lag returns the total lag of the processing consumer groups (-1 if
	// unknown).
	Lag func(ctx context.Context) (int64, error)
	Now func() time.Time
}

// Run waits up to settle for the lag to reach zero (polling every poll),
// takes the cutoff, observes the state and the tenant's dead letters, and
// builds the report. The lookups start at the cutoff; an event processed
// while they run is reported as processed.
func Run(ctx context.Context, src Sources, tenant, stage string, attempts []Attempt, settle, poll time.Duration) (*Report, error) {
	if src.Now == nil {
		src.Now = time.Now
	}
	start := src.Now()
	var lag int64
	settled := false
	for {
		var err error
		if lag, err = src.Lag(ctx); err != nil {
			lag = -1
		}
		if lag == 0 {
			settled = true
			break
		}
		if src.Now().Sub(start) >= settle {
			break
		}
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-time.After(poll):
		}
	}
	cutoff := src.Now()
	ids := make([]string, 0, len(attempts))
	seen := map[string]bool{}
	for _, a := range attempts {
		if !seen[a.EventID] {
			seen[a.EventID] = true
			ids = append(ids, a.EventID)
		}
	}
	obs := Observation{Lag: lag, DeadLetters: map[string]DeadLetter{}}
	var err error
	if obs.Applied, obs.Conflicting, err = src.Lookup(ctx, stage, tenant, ids); err != nil {
		return nil, err
	}
	scan, err := replay.Read(ctx, src.ReadDLQ, topics.DLQ, replay.Filter{TenantID: tenant, MaxRecords: replay.MaxRecordsLimit, MaxBytes: replay.MaxBytesLimit})
	if err != nil {
		return nil, err
	}
	for _, e := range scan.Entries {
		if seen[e.Record.EventID] {
			obs.DeadLetters[e.Record.EventID] = DeadLetter{Stage: e.Record.Stage, Reason: e.Record.ReasonCode}
		}
	}
	ws, err := src.Windows(ctx, stage, tenant, 0)
	if err != nil {
		return nil, err
	}
	for _, w := range ws {
		obs.Windows++
		if w.Status == window.Final {
			obs.FinalWindows++
		}
	}
	r, err := Build(tenant, stage, attempts, obs, cutoff, settled, cutoff.Sub(start))
	if r != nil {
		r.DLQScanLimited = scan.Limited
	}
	return r, err
}
