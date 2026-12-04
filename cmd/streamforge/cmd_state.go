package main

import (
	"context"
	"fmt"
	"io"
	"time"

	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
)

// runState implements `streamforge state watermarks | end-of-input | outbox`. It
// reads the PostgreSQL settings from the aggregator configuration (the
// password only from SF_POSTGRES_PASSWORD_FILE).
func runState(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || (args[0] != "watermarks" && args[0] != "end-of-input" && args[0] != "outbox") {
		return fmt.Errorf("%w: expected watermarks | end-of-input | outbox", errUsage)
	}
	sub := args[0]
	fs := newFlags("state "+sub, stderr)
	path := fs.String("config", "", "aggregator JSON config file (env SF_* overrides it)")
	stage := fs.String("stage", "", "state stage (default: the config's state_stage)")
	yes := fs.Bool("yes", false, "end-of-input: finalize every window of the stage (irreversible)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	cfg := config.DefaultAggregator()
	if err := config.Load(*path, &cfg, nil); err != nil {
		return err
	}
	if *stage == "" {
		*stage = cfg.StateStage
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	store, err := postgres.Open(ctx, postgres.Config{DSN: cfg.Postgres.DSN, Password: cfg.Postgres.Password, MaxConns: 2,
		TxTimeout: cfg.Postgres.TxTimeout.Duration, LockTimeout: cfg.Postgres.LockTimeout.Duration})
	if err != nil {
		return err
	}
	defer store.Close()
	if sub == "outbox" {
		st, err := store.OutboxStats(ctx)
		if err != nil {
			return err
		}
		age := "none"
		if !st.OldestPending.IsZero() {
			age = time.Since(st.OldestPending).Round(time.Millisecond).String()
		}
		fmt.Fprintf(stdout, "outbox: %d unpublished rows (%d parked), oldest unpublished %s\n", st.Pending, st.Parked, age)
		return nil
	}
	ms, err := store.Watermarks(ctx, *stage)
	if err != nil {
		return err
	}
	var open int64
	for _, m := range ms {
		open += m.OpenWindows
	}
	if sub == "watermarks" {
		fmt.Fprintf(stdout, "stage %s: %d streams, %d open windows\n", *stage, len(ms), open)
		for _, m := range ms {
			fmt.Fprintf(stdout, "  partition %d tenant %s max_event_time %s open_windows %d end_of_input %t\n",
				m.Partition, m.TenantID, m.Mark.MaxEventTime.Format(time.RFC3339Nano), m.OpenWindows, m.Mark.EndOfInput)
		}
		return nil
	}
	if !*yes {
		fmt.Fprintf(stdout, "stage %s: %d open windows across %d streams would become final, and every later event of the stage would be late.\nRe-run with -yes to declare end of input.\n", *stage, open, len(ms))
		return nil
	}
	n, err := store.EndOfInput(ctx, *stage)
	if err != nil {
		return err
	}
	fmt.Fprintf(stdout, "stage %s: end of input declared, %d windows finalized\n", *stage, n)
	return nil
}
