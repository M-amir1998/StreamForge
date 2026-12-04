package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"

	"golang.org/x/sync/errgroup"

	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// RunAggregator consumes sf.normalized.v1 and maintains durable window state
// in PostgreSQL. A record's offset is committed only after the transaction
// containing its contribution committed (or its dead letter was acknowledged).
//
// Shutdown order: readiness false → stop polling → drain in-flight
// transactions (bounded) → commit completed prefixes → leave the group →
// producer and database pool close → admin listener closes last.
func RunAggregator(ctx context.Context, cfg config.Aggregator, log *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	rcfg := RuntimeConfig(cfg.Consumer, log)
	if cfg.Broker.Kind == "kafka" {
		if err := rcfg.Validate(cfg.Broker.RebalanceTimeout.Duration); err != nil {
			return err
		}
	}
	store, err := postgres.Open(ctx, postgres.Config{DSN: cfg.Postgres.DSN, Password: cfg.Postgres.Password, MaxConns: cfg.Postgres.MaxConns,
		TxTimeout: cfg.Postgres.TxTimeout.Duration, LockTimeout: cfg.Postgres.LockTimeout.Duration})
	if err != nil {
		return err
	}
	defer store.Close()
	if cfg.Postgres.Migrate {
		applied, err := postgres.Migrate(ctx, store.Pool(), postgres.Migrations())
		if err != nil {
			return err
		}
		log.Info("migrations", "applied", applied)
	}
	tr, err := OpenTransport(ctx, cfg.Broker, log)
	if err != nil {
		return err
	}
	defer tr.Close()
	if err := tr.EnsureTopics(ctx, topics.Local(cfg.Broker.Partitions)); err != nil {
		return err
	}
	host, _ := os.Hostname()
	agg, err := aggregator.New(aggregator.Config{StateStage: cfg.StateStage, Topic: topics.Normalized, Window: cfg.Window(),
		MaxOpenWindows: cfg.MaxOpenWindows, MaxFutureSkew: cfg.MaxFutureSkew.Duration,
		Owner: fmt.Sprintf("%s/%d", host, os.Getpid())}, store, tr.Producer, nil)
	if err != nil {
		return err
	}
	// Fails when the stage exists with another window definition: changing
	// the definition requires a new state_stage.
	if err := agg.Register(ctx); err != nil {
		return fmt.Errorf("aggregator: register stage %s: %w", cfg.StateStage, err)
	}
	rt := consumer.New(rcfg, agg, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return tr.NewConsumer(cfg.Consumer.Group, []string{topics.Normalized}, l)
	})

	health := lifecycle.NewHealth()
	health.AddCheck("broker", tr.Ping)
	health.AddCheck("postgres", store.Ping)
	mux := lifecycle.AdminMux(health, MetricsHandler(), cfg.EnablePprof)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"group": cfg.Consumer.Group, "state_stage": cfg.StateStage, "partitions": rt.Status(),
			"window": map[string]string{"size": cfg.WindowSize.String(), "slide": cfg.WindowSlide.String(), "out_of_order": cfg.OutOfOrder.String(),
				"allowed_lateness": cfg.AllowedLateness.String()},
			"stats": map[string]int64{
				"handled": rt.Stats.Handled.Load(), "handler_errors": rt.Stats.HandlerErrors.Load(), "commits": rt.Stats.Commits.Load(),
				"commit_errors": rt.Stats.CommitErrors.Load(), "pauses": rt.Stats.Pauses.Load(), "fenced_sessions": rt.Stats.FencedSessions.Load(),
				"applied": agg.Stats.Applied.Load(), "duplicates": agg.Stats.Duplicates.Load(), "conflicts": agg.Stats.Conflicts.Load(),
				"invalid": agg.Stats.Invalid.Load(), "state_rejected": agg.Stats.StateRejected.Load(), "store_errors": agg.Stats.StoreErrors.Load(),
				"dlq_failures": agg.Stats.DLQFailures.Load(), "sessions": agg.Stats.Sessions.Load(),
				"late": agg.Stats.Late.Load(), "late_window_drops": agg.Stats.LateWindowDrops.Load(), "finalized": agg.Stats.Finalized.Load(),
				"future_events": agg.Stats.FutureEvents.Load(), "limit_errors": agg.Stats.LimitErrors.Load(),
				"ownership_errors": agg.Stats.OwnershipErrors.Load(),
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
	g.Go(func() error {
		health.SetReady(true)
		log.Info("aggregator ready", "group", cfg.Consumer.Group, "state_stage", cfg.StateStage, "window_size", cfg.WindowSize.String(),
			"window_slide", cfg.WindowSlide.String(), "out_of_order", cfg.OutOfOrder.String(), "allowed_lateness", cfg.AllowedLateness.String())
		err := rt.Run(gctx)
		health.SetReady(false)
		log.Info("aggregator stopped", "applied", agg.Stats.Applied.Load(), "duplicates", agg.Stats.Duplicates.Load(),
			"conflicts", agg.Stats.Conflicts.Load(), "invalid", agg.Stats.Invalid.Load(), "late", agg.Stats.Late.Load(), "commits", rt.Stats.Commits.Load(),
			"fenced_sessions", rt.Stats.FencedSessions.Load(), "drain_timeouts", rt.Stats.DrainTimeouts.Load())
		tr.Producer.Close()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout.Duration)
		defer cancel()
		_ = admin.Shutdown(sctx)
		log.Info("shutdown complete")
		return err
	})
	return g.Wait()
}
