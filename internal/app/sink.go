package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/failpoint"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/sink"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/telemetry"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// RunSink consumes sf.aggregate.v1 into the analytics projection. A
// record's offset is committed only after the insert containing it
// committed (or its dead letter was acknowledged).
//
// Shutdown order: readiness false → stop polling → drain in-flight inserts
// (bounded) → commit completed prefixes → leave the group → producer and
// database pool close → admin listener closes last.
func RunSink(ctx context.Context, cfg config.Sink, log *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	fp, err := failpoint.Parse(cfg.Consumer.Failpoint, log)
	if err != nil {
		return err
	}
	health := lifecycle.NewHealth()
	m, err := newTelemetry("sink", cfg.Common, health, log)
	if err != nil {
		return err
	}
	defer m.shutdown(log)
	rcfg := RuntimeConfig(cfg.Consumer, log)
	if cfg.Broker.Kind == "kafka" {
		if err := rcfg.Validate(cfg.Broker.RebalanceTimeout.Duration); err != nil {
			return err
		}
	}
	db, err := postgres.Open(ctx, postgres.Config{DSN: cfg.Postgres.DSN, Password: cfg.Postgres.Password, MaxConns: cfg.Postgres.MaxConns,
		TxTimeout: cfg.Postgres.TxTimeout.Duration, LockTimeout: cfg.Postgres.LockTimeout.Duration, Tracer: m.pgxTracer()})
	if err != nil {
		return err
	}
	defer db.Close()
	if cfg.Postgres.Migrate {
		applied, err := pgproj.Migrate(ctx, db.Pool())
		if err != nil {
			return err
		}
		log.Info("projection migrations", "applied", applied)
	}
	m.Pools(map[string]*pgxpool.Pool{"projection": db.Pool()})
	proj := pgproj.New(db.Pool(), cfg.Postgres.TxTimeout.Duration)
	tr, err := OpenTransport(ctx, cfg.Broker, log)
	if err != nil {
		return err
	}
	defer tr.Close()
	m.wrapProducer(tr)
	if err := tr.EnsureTopics(ctx, topics.Local(cfg.Broker.Partitions)); err != nil {
		return err
	}
	health.AddCheck("broker", tr.Ping)
	health.AddCheck("postgres", db.Ping)
	// The sink's insert transaction is its handler: consumer_handle_duration_seconds
	// is the flush latency and consumer_batch_records the batch size.
	rcfg.Observer = m.ConsumerObserver(cfg.Consumer.Group)
	if t := m.Tracer(); t != nil {
		rcfg.Around = telemetry.ConsumerAround(t, "sink")
	}
	if fp != nil {
		log.Warn("failpoint armed: this process will exit on purpose", "failpoint", fp.String())
		rcfg.Around = fp.Wrap(rcfg.Around)
	}
	sk := sink.New(proj, tr.Producer, nil)
	rt := consumer.New(rcfg, sk, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return tr.NewConsumer(cfg.Consumer.Group, []string{topics.Aggregate}, l)
	})
	m.RegisterConsumer(cfg.Consumer.Group, rt)
	var pruned, pruneErrors atomic.Int64
	ss := &sk.Stats
	m.Counters("sink_records_received_total", "Aggregate records received.", "", map[string]*atomic.Int64{"": &ss.Records})
	m.Counters("sink_revisions_total", "Aggregate records by outcome: inserted, duplicate (already projected), invalid, divergent (same output ID, other content).",
		"outcome", map[string]*atomic.Int64{"inserted": &ss.Inserted, "duplicate": &ss.Duplicates, "invalid": &ss.Invalid, "divergent": &ss.Divergent})
	m.Counters("sink_errors_total", "Sink batch failures by kind: store, dlq.", "kind", map[string]*atomic.Int64{"store": &ss.StoreErrors, "dlq": &ss.DLQFailures})
	m.Counters("projection_pruned_revisions_total", "Superseded projection revisions deleted.", "", map[string]*atomic.Int64{"": &pruned})
	m.Counters("projection_prune_errors_total", "Failed prune rounds.", "", map[string]*atomic.Int64{"": &pruneErrors})
	lag := lagProbe(m, tr, cfg.Common, cfg.Consumer.Group, topics.Aggregate, log)
	mux := lifecycle.AdminMux(health, m.Handler(), cfg.EnablePprof)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"group": cfg.Consumer.Group, "topic": topics.Aggregate, "partitions": rt.Status(),
			"stats": map[string]int64{
				"handled": rt.Stats.Handled.Load(), "handler_errors": rt.Stats.HandlerErrors.Load(), "commits": rt.Stats.Commits.Load(),
				"commit_errors": rt.Stats.CommitErrors.Load(), "pauses": rt.Stats.Pauses.Load(),
				"records": sk.Stats.Records.Load(), "inserted": sk.Stats.Inserted.Load(), "duplicates": sk.Stats.Duplicates.Load(),
				"invalid": sk.Stats.Invalid.Load(), "divergent": sk.Stats.Divergent.Load(), "store_errors": sk.Stats.StoreErrors.Load(),
				"dlq_failures": sk.Stats.DLQFailures.Load(), "pruned": pruned.Load(), "prune_errors": pruneErrors.Load(),
			},
		})
	})
	admin := ingress.NewServer(cfg.AdminAddr, mux)
	g, gctx := errgroup.WithContext(ctx)
	g.Go(func() error {
		log.Info("listening", "listener", "admin", "addr", cfg.AdminAddr)
		if err := admin.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			return fmt.Errorf("admin listener: %w", err)
		}
		return nil
	})
	if cfg.Prune.Enabled {
		g.Go(func() error {
			PruneLoop(gctx, proj, cfg.Prune, &pruned, &pruneErrors, log)
			return nil
		})
	}
	m.runProbes(gctx, lag)
	g.Go(func() error {
		health.SetReady(true)
		log.Info("sink ready", "group", cfg.Consumer.Group, "topic", topics.Aggregate, "lanes", rcfg.Lanes, "max_batch", rcfg.MaxBatch)
		err := rt.Run(gctx)
		health.SetReady(false)
		log.Info("sink stopped", "records", sk.Stats.Records.Load(), "inserted", sk.Stats.Inserted.Load(),
			"duplicates", sk.Stats.Duplicates.Load(), "invalid", sk.Stats.Invalid.Load(), "divergent", sk.Stats.Divergent.Load(),
			"commits", rt.Stats.Commits.Load(), "drain_timeouts", rt.Stats.DrainTimeouts.Load())
		tr.Producer.Close()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout.Duration)
		defer cancel()
		_ = admin.Shutdown(sctx)
		log.Info("shutdown complete")
		return err
	})
	return g.Wait()
}

// PruneLoop deletes superseded projection revisions every cfg.Every until
// ctx ends. A round repeats at once while it deletes a full batch, so a
// backlog drains without waiting a period per batch. Failures are counted
// and logged; they never stop the sink (pruning is housekeeping).
func PruneLoop(ctx context.Context, p analytics.Projection, cfg config.ProjectionPrune, pruned, failures *atomic.Int64, log *slog.Logger) {
	t := time.NewTicker(cfg.Every.Duration)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		for ctx.Err() == nil {
			n, err := p.PruneSuperseded(ctx, cfg.After.Duration, cfg.Batch)
			if err != nil {
				if ctx.Err() == nil {
					failures.Add(1)
					log.Warn("projection prune failed", "err", err)
				}
				break
			}
			pruned.Add(n)
			if n > 0 {
				log.Info("projection pruned", "revisions", n)
			}
			if n < int64(cfg.Batch) {
				break
			}
		}
	}
}
