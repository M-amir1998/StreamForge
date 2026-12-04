package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/M-amir1998/StreamForge/internal/accounting"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// errAccounting marks a report that cannot claim zero loss (exit 1).
var errAccounting = errors.New("accounting found unaccounted events")

// runAccounting implements `streamforge accounting`: the reconciliation
// report of a fixture of event IDs (the client's outcome file).
func runAccounting(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("accounting", stderr)
	f := newDLQFlags(fs) // broker config, admin token, timeout
	outcomes := fs.String("outcomes", "", "client outcome file: JSON lines {event_id, outcome} (streamforge send -outcomes)")
	statePath := fs.String("state-config", "", "aggregator JSON config file: state database, stage and consumer group")
	settle := fs.Duration("settle", 60*time.Second, "wait up to this long for the consumer lag to reach zero before the cutoff")
	strict := fs.Bool("strict", false, "exit 1 also when IDs are still pending at the cutoff")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if *outcomes == "" {
		return fmt.Errorf("%w: -outcomes is required", errUsage)
	}
	p, err := f.principal()
	if err != nil {
		return err
	}
	if *f.ten != "" && *f.ten != p.TenantID {
		return fmt.Errorf("%w: the admin token is bound to tenant %q", auth.ErrForbidden, p.TenantID)
	}
	fh, err := os.Open(*outcomes)
	if err != nil {
		return err
	}
	attempts, err := accounting.ReadAttempts(fh)
	fh.Close()
	if err != nil {
		return err
	}
	pcfg := config.DefaultProcessor()
	if err := config.Load(*f.config, &pcfg, nil); err != nil {
		return err
	}
	acfg := config.DefaultAggregator()
	if err := config.Load(*statePath, &acfg, nil); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *f.timeout+*settle)
	defer cancel()
	tr, err := f.transport(ctx)
	if err != nil {
		return err
	}
	defer tr.Close()
	db, err := postgres.Open(ctx, postgres.Config{DSN: acfg.Postgres.DSN, Password: acfg.Postgres.Password, MaxConns: 2, ReadOnly: true})
	if err != nil {
		return err
	}
	defer db.Close()
	lag := func(ctx context.Context) (int64, error) {
		var total int64
		for group, topic := range map[string]string{pcfg.Consumer.Group: topics.Raw, acfg.Consumer.Group: topics.Normalized} {
			ls, err := tr.Admin.Lag(ctx, group, topic)
			if err != nil {
				return -1, err
			}
			for _, l := range ls {
				if l.Lag < 0 {
					return -1, nil
				}
				total += l.Lag
			}
		}
		return total, nil
	}
	rep, err := accounting.Run(ctx, accounting.Sources{Lookup: db.Lookup, Windows: db.Windows, ReadDLQ: tr.ReadTopic, Lag: lag},
		p.TenantID, acfg.StateStage, attempts, *settle, time.Second)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(stdout)
	enc.SetIndent("", "  ")
	if err := enc.Encode(rep); err != nil {
		return err
	}
	fmt.Fprintln(stderr, rep.Statement)
	switch {
	case rep.Classes[accounting.ClassUnaccounted] > 0 || rep.Classes[accounting.ClassRejectedButFound] > 0:
		return errAccounting
	case *strict && !rep.ZeroLoss:
		return fmt.Errorf("%w: %d IDs pending at the cutoff", errAccounting, rep.Classes[accounting.ClassPending])
	}
	return nil
}
