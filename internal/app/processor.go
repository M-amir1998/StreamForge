package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"sync/atomic"

	"golang.org/x/sync/errgroup"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/failpoint"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/telemetry"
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
// Shutdown order: stop polling → drain in-flight handler attempts (bounded)
// → commit completed prefixes → leave the group → readiness false →
// producer close → admin listener closes last. No requests are routed to a
// consumer, so readiness turning false only after the drain affects none.
func RunProcessor(ctx context.Context, cfg config.Processor, log *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	fp, err := failpoint.Parse(cfg.Consumer.Failpoint, log)
	if err != nil {
		return err
	}
	health := lifecycle.NewHealth()
	m, err := newTelemetry("processor", cfg.Common, health, log)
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
	pipe, err := pipeline.New(cfg.Pipeline, schema.Builtin(), event.TimePolicy{MaxFutureSkew: cfg.MaxFutureSkew.Duration, MaxPastAge: cfg.MaxPastAge.Duration})
	if err != nil {
		return err
	}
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
	rcfg.Observer = m.ConsumerObserver(cfg.Consumer.Group)
	if t := m.Tracer(); t != nil {
		rcfg.Around = telemetry.ConsumerAround(t, "processor")
	}
	if fp != nil {
		log.Warn("failpoint armed: this process will exit on purpose", "failpoint", fp.String())
		rcfg.Around = fp.Wrap(rcfg.Around)
	}
	proc := processor.New(pipe, tr.Producer, nil)
	rt := consumer.New(rcfg, proc, func(l broker.GroupListener) (broker.GroupConsumer, error) {
		return tr.NewConsumer(cfg.Consumer.Group, []string{topics.Raw}, l)
	})
	m.RegisterConsumer(cfg.Consumer.Group, rt)
	ps := &proc.Stats
	m.Counters("processor_records_received_total", "Raw records received.", "", map[string]*atomic.Int64{"": &ps.Received})
	m.Counters("processor_records_total", "Raw records by outcome: accepted (normalized), filtered, rejected, dead_lettered (terminal error with a decodable envelope), quarantined (no trustworthy envelope).",
		"outcome", map[string]*atomic.Int64{"accepted": &ps.Accepted, "filtered": &ps.Filtered, "rejected": &ps.Rejected, "dead_lettered": &ps.Terminal, "quarantined": &ps.Quarantined})
	m.Counters("processor_output_rejected_total", "Effects the broker refused permanently (dead-lettered instead).", "", map[string]*atomic.Int64{"": &ps.OutputRejected})
	m.Counters("processor_publish_failures_total", "Effect publications not acknowledged (the batch is retried).", "", map[string]*atomic.Int64{"": &ps.PublishFailures})
	lag := lagProbe(m, tr, cfg.Common, cfg.Consumer.Group, topics.Raw, log)
	mux := lifecycle.AdminMux(health, m.Handler(), cfg.EnablePprof)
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
	m.runProbes(gctx, lag)
	g.Go(func() error {
		health.SetReady(true)
		log.Info("processor ready", "group", cfg.Consumer.Group, "transform_version", pipe.TransformVersion(), "lanes", rcfg.Lanes, "max_batch", rcfg.MaxBatch)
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
