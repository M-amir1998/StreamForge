package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"

	"golang.org/x/sync/errgroup"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// RuntimeConfig maps service configuration to the consumer runtime.
func RuntimeConfig(c config.Consumer, log *slog.Logger) consumer.Config {
	return consumer.Config{
		MaxPoll: c.MaxPoll, Lanes: c.Lanes, MaxBatch: c.MaxBatch,
		HighWatermark: c.HighWatermark, LowWatermark: c.LowWatermark,
		CommitInterval: c.CommitInterval.Duration, DrainTimeout: c.DrainTimeout.Duration, Logger: log,
	}
}

// RunProcessor consumes sf.raw.v1, normalizes events and publishes each
// record's effect (normalized, DLQ or quarantine) before its offset commits.
//
// Shutdown order: readiness false → stop polling → drain in-flight handler
// attempts (bounded) → commit completed prefixes → leave the group →
// producer close → admin listener closes last.
func RunProcessor(ctx context.Context, cfg config.Processor, log *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	rcfg := RuntimeConfig(cfg.Consumer, log)
	if cfg.Broker.Kind == "kafka" {
		if err := rcfg.Validate(cfg.Broker.RebalanceTimeout.Duration); err != nil {
			return err
		}
	}
	pipe, err := pipeline.New(cfg.Pipeline, schema.Builtin(), event.TimePolicy{MaxFutureSkew: cfg.MaxFutureSkew.Duration, MaxPastAge: cfg.MaxPastAge.Duration})
	if err != nil {
		return err
	}
	tr, err := OpenTransport(ctx, cfg.Broker, log)
	if err != nil {
		return err
	}
	defer tr.Close()
	if err := tr.EnsureTopics(ctx, topics.Local(cfg.Broker.Partitions)); err != nil {
		return err
	}
	proc := processor.New(pipe, tr.Producer, nil)
	rt := consumer.New(rcfg, proc, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return tr.NewConsumer(cfg.Consumer.Group, []string{topics.Raw}, l)
	})

	health := lifecycle.NewHealth()
	health.AddCheck("broker", tr.Ping)
	mux := lifecycle.AdminMux(health, MetricsHandler(), cfg.EnablePprof)
	// Per-partition queue depth, oldest pending age, pause and failure state.
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{
			"group": cfg.Consumer.Group, "partitions": rt.Status(),
			"stats": map[string]int64{
				"handled": rt.Stats.Handled.Load(), "handler_errors": rt.Stats.HandlerErrors.Load(), "commits": rt.Stats.Commits.Load(),
				"commit_errors": rt.Stats.CommitErrors.Load(), "pauses": rt.Stats.Pauses.Load(), "not_owned": rt.Stats.NotOwned.Load(),
				"accepted": proc.Stats.Accepted.Load(), "filtered": proc.Stats.Filtered.Load(), "rejected": proc.Stats.Rejected.Load(),
				"terminal": proc.Stats.Terminal.Load(), "quarantined": proc.Stats.Quarantined.Load(), "output_rejected": proc.Stats.OutputRejected.Load(),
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
		log.Info("processor ready", "group", cfg.Consumer.Group, "transform_version", pipe.TransformVersion(), "lanes", rcfg.Lanes)
		err := rt.Run(gctx)
		health.SetReady(false)
		log.Info("processor stopped",
			"received", proc.Stats.Received.Load(), "accepted", proc.Stats.Accepted.Load(), "filtered", proc.Stats.Filtered.Load(),
			"rejected", proc.Stats.Rejected.Load(), "terminal", proc.Stats.Terminal.Load(), "quarantined", proc.Stats.Quarantined.Load(),
			"commits", rt.Stats.Commits.Load(), "pauses", rt.Stats.Pauses.Load(), "drain_timeouts", rt.Stats.DrainTimeouts.Load())
		tr.Producer.Close()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout.Duration)
		defer cancel()
		_ = admin.Shutdown(sctx)
		log.Info("shutdown complete")
		return err
	})
	return g.Wait()
}
