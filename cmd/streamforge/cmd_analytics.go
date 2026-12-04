package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
)

// errReconcile marks a reconciliation that found differences (exit 1).
var errReconcile = errors.New("reconciliation found differences")

// runAnalytics implements `streamforge analytics reconcile | latest | counts`.
// The projection database comes from the sink configuration
// (SF_ANALYTICS_POSTGRES_*), the state database (reconcile only) from the
// aggregator configuration (SF_POSTGRES_*); passwords only from the
// corresponding *_PASSWORD_FILE variables.
func runAnalytics(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || (args[0] != "reconcile" && args[0] != "latest" && args[0] != "counts") {
		return fmt.Errorf("%w: expected reconcile | latest | counts", errUsage)
	}
	sub := args[0]
	fs := newFlags("analytics "+sub, stderr)
	path := fs.String("config", "", "sink JSON config file: the projection database (env SF_* overrides it)")
	statePath := fs.String("state-config", "", "reconcile: aggregator JSON config file: the state database")
	stage := fs.String("stage", "", "state stage (default: the aggregator config's state_stage)")
	strict := fs.Bool("strict", false, "reconcile: also fail when the projection lags (use after the pipeline drained)")
	asJSON := fs.Bool("json", false, "reconcile, counts: print JSON")
	tenant := fs.String("tenant", "", "latest: tenant (required); reconcile: only this tenant")
	metric := fs.String("metric", "", "latest: metric filter")
	key := fs.String("key", "", "latest: aggregation key filter")
	final := fs.Bool("final", false, "latest: only windows whose latest revision is final")
	limit := fs.Int("limit", 100, "latest: maximum windows")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	acfg := config.DefaultAggregator()
	if err := config.Load(*statePath, &acfg, nil); err != nil {
		return err
	}
	if *stage == "" {
		*stage = acfg.StateStage
	}
	scfg := config.DefaultSink()
	if err := config.Load(*path, &scfg, nil); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 5*time.Minute)
	defer cancel()
	projDB, err := postgres.Open(ctx, postgres.Config{DSN: scfg.Postgres.DSN, Password: scfg.Postgres.Password, MaxConns: 2})
	if err != nil {
		return err
	}
	defer projDB.Close()
	proj := pgproj.New(projDB.Pool(), scfg.Postgres.TxTimeout.Duration)
	switch sub {
	case "counts":
		c, err := proj.Counts(ctx, *stage)
		if err != nil {
			return err
		}
		if *asJSON {
			return json.NewEncoder(stdout).Encode(c)
		}
		fmt.Fprintf(stdout, "stage %s: %d windows (%d final), %d revisions stored\n", *stage, c.Windows, c.Final, c.Revisions)
		return nil
	case "latest":
		if *tenant == "" {
			return fmt.Errorf("%w: -tenant is required", errUsage)
		}
		recs, err := proj.Latest(ctx, analytics.Query{Stage: *stage, TenantID: *tenant, Metric: *metric, AggregationKey: *key, FinalOnly: *final, Limit: *limit})
		if err != nil {
			return err
		}
		enc := json.NewEncoder(stdout)
		for _, r := range recs {
			if err := enc.Encode(r); err != nil {
				return err
			}
		}
		return nil
	}
	stateDB, err := postgres.Open(ctx, postgres.Config{DSN: acfg.Postgres.DSN, Password: acfg.Postgres.Password, MaxConns: 2})
	if err != nil {
		return err
	}
	defer stateDB.Close()
	var only []string
	if *tenant != "" {
		only = []string{*tenant}
	}
	rep, err := analytics.Reconcile(ctx, stateDB, proj, *stage, only...)
	if err != nil {
		return err
	}
	if *asJSON {
		if err := json.NewEncoder(stdout).Encode(rep); err != nil {
			return err
		}
	} else {
		fmt.Fprintf(stdout, "stage %s: %d tenants, %d windows in state, %d projected: %d matching, %d missing, %d behind, %d ahead, %d mismatched, %d extra\n",
			rep.Stage, rep.Tenants, rep.StateWindows, rep.ProjectedWindows, rep.Matching, rep.Missing, rep.Behind, rep.Ahead, rep.Mismatched, rep.Extra)
		for _, e := range rep.Examples {
			fmt.Fprintln(stdout, "  "+e)
		}
	}
	switch {
	case rep.Diverged() > 0:
		return fmt.Errorf("%w: %d windows differ in ways lag cannot explain", errReconcile, rep.Diverged())
	case *strict && rep.Lagging() > 0:
		return fmt.Errorf("%w: projection lags by %d windows", errReconcile, rep.Lagging())
	case rep.Lagging() > 0:
		fmt.Fprintf(stdout, "projection lags by %d windows (relay/sink not caught up); not an error without -strict\n", rep.Lagging())
	default:
		fmt.Fprintln(stdout, "projection equals the state")
	}
	return nil
}
