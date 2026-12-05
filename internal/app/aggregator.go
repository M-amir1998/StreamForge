package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/consumer"
	"github.com/M-amir1998/StreamForge/internal/failpoint"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/outbox"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
	"github.com/M-amir1998/StreamForge/internal/telemetry"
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
	fp, err := failpoint.Parse(cfg.Consumer.Failpoint, log)
	if err != nil {
		return err
	}
	health := lifecycle.NewHealth()
	m, err := newTelemetry("aggregator", cfg.Common, health, log)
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
	store, err := postgres.Open(ctx, postgres.Config{DSN: cfg.Postgres.DSN, Password: cfg.Postgres.Password, MaxConns: cfg.Postgres.MaxConns,
		TxTimeout: cfg.Postgres.TxTimeout.Duration, LockTimeout: cfg.Postgres.LockTimeout.Duration, Tracer: m.pgxTracer()})
	if err != nil {
		return err
	}
	defer store.Close()
	m.Pools(map[string]*pgxpool.Pool{"state": store.Pool()})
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
	m.wrapProducer(tr)
	if err := tr.EnsureTopics(ctx, topics.Local(cfg.Broker.Partitions)); err != nil {
		return err
	}
	health.AddCheck("broker", tr.Ping)
	health.AddCheck("postgres", store.Ping)
	rcfg.Observer = m.ConsumerObserver(cfg.Consumer.Group)
	if t := m.Tracer(); t != nil {
		rcfg.Around = telemetry.ConsumerAround(t, "aggregator")
	}
	if fp != nil {
		log.Warn("failpoint armed: this process will exit on purpose", "failpoint", fp.String())
		rcfg.Around = fp.Wrap(rcfg.Around)
	}
	host, _ := os.Hostname()
	agg, err := aggregator.New(aggregator.Config{StateStage: cfg.StateStage, Topic: topics.Normalized, Window: cfg.Window(),
		MaxOpenWindows: cfg.MaxOpenWindows, MaxFutureSkew: cfg.MaxFutureSkew.Duration, MaxPendingOutbox: cfg.MaxPendingOutbox,
		Owner: fmt.Sprintf("%s/%d", host, os.Getpid()), CommitLatency: commitLatency(m)}, store, tr.Producer, nil)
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

	var relay *outbox.Relay
	if cfg.Relay.Enabled {
		ocfg := outbox.Config{Owner: fmt.Sprintf("%s/%d/relay", host, os.Getpid()), Topic: topics.Aggregate, Batch: cfg.Relay.Batch,
			Lease: cfg.Relay.Lease.Duration, Interval: cfg.Relay.Interval.Duration, PruneAfter: cfg.Relay.PruneAfter.Duration,
			PruneEvery: cfg.Relay.PruneEvery.Duration, PruneBatch: 10_000, Retry: retry.Policy{Initial: 100 * time.Millisecond, Max: 5 * time.Second}}
		if t := m.Tracer(); t != nil {
			ocfg.Around = telemetry.RelayAround(t)
		}
		relay, err = outbox.New(ocfg, store, tr.Producer)
		if err != nil {
			return err
		}
	}

	m.RegisterConsumer(cfg.Consumer.Group, rt)
	registerAggregator(m, &agg.Stats, relay)
	probes := []*telemetry.Probe{
		lagProbe(m, tr, cfg.Common, cfg.Consumer.Group, topics.Normalized, log),
		m.OutboxProbe(store, time.Now, cfg.ProbeInterval.Duration, probeTimeout, log),
		m.WatermarkProbe(cfg.StateStage, store.Watermarks, time.Now, cfg.ProbeInterval.Duration, probeTimeout, log),
	}
	mux := lifecycle.AdminMux(health, m.Handler(), cfg.EnablePprof)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, r *http.Request) {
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
				"ownership_errors": agg.Stats.OwnershipErrors.Load(), "outbox_emitted": agg.Stats.Emitted.Load(),
				"outbox_full": agg.Stats.OutboxFull.Load(),
			},
			"outbox": outboxStatus(r.Context(), store, relay),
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
	// The relay stops before the producer it shares with the consumer side
	// is closed.
	rctx, stopRelay := context.WithCancel(gctx)
	relayDone := make(chan struct{})
	if relay != nil {
		g.Go(func() error {
			defer close(relayDone)
			log.Info("outbox relay started", "batch", cfg.Relay.Batch, "lease", cfg.Relay.Lease.String())
			err := relay.Run(rctx)
			log.Info("outbox relay stopped", "published", relay.Stats.Published.Load(), "parked", relay.Stats.Parked.Load())
			return err
		})
	} else {
		close(relayDone)
	}
	m.runProbes(gctx, probes...)
	g.Go(func() error {
		health.SetReady(true)
		log.Info("aggregator ready", "group", cfg.Consumer.Group, "state_stage", cfg.StateStage, "window_size", cfg.WindowSize.String(),
			"window_slide", cfg.WindowSlide.String(), "out_of_order", cfg.OutOfOrder.String(), "allowed_lateness", cfg.AllowedLateness.String(),
			"lanes", rcfg.Lanes, "max_batch", rcfg.MaxBatch)
		err := rt.Run(gctx)
		health.SetReady(false)
		log.Info("aggregator stopped", "applied", agg.Stats.Applied.Load(), "duplicates", agg.Stats.Duplicates.Load(),
			"conflicts", agg.Stats.Conflicts.Load(), "invalid", agg.Stats.Invalid.Load(), "late", agg.Stats.Late.Load(), "commits", rt.Stats.Commits.Load(),
			"fenced_sessions", rt.Stats.FencedSessions.Load(), "drain_timeouts", rt.Stats.DrainTimeouts.Load())
		stopRelay()
		<-relayDone
		tr.Producer.Close()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout.Duration)
		defer cancel()
		_ = admin.Shutdown(sctx)
		log.Info("shutdown complete")
		return err
	})
	return g.Wait()
}

// outboxStatus reports the outbox backlog and the relay's counters.
func outboxStatus(ctx context.Context, store *postgres.Store, relay *outbox.Relay) map[string]any {
	out := map[string]any{"relay_enabled": relay != nil}
	ctx, cancel := context.WithTimeout(ctx, 2*time.Second)
	defer cancel()
	if st, err := store.OutboxStats(ctx); err != nil {
		out["error"] = "outbox stats unavailable"
	} else {
		out["pending"], out["parked"] = st.Pending, st.Parked
		if !st.OldestPending.IsZero() {
			out["oldest_pending_age_seconds"] = time.Since(st.OldestPending).Seconds()
		}
	}
	if relay != nil {
		out["published"], out["claimed"], out["produce_errors"] = relay.Stats.Published.Load(), relay.Stats.Claimed.Load(), relay.Stats.ProduceErrors.Load()
		out["parked_by_relay"], out["mark_errors"], out["pruned"] = relay.Stats.Parked.Load(), relay.Stats.MarkErrors.Load(), relay.Stats.Pruned.Load()
	}
	return out
}

// registerAggregator exposes the aggregator's and the relay's counters.
func registerAggregator(m *svcTelemetry, as *aggregator.Stats, relay *outbox.Relay) {
	m.Counters("aggregator_records_received_total", "Normalized records received.", "", map[string]*atomic.Int64{"": &as.Received})
	m.Counters("aggregator_events_total", "Normalized events by outcome: applied, duplicate (already applied), conflict (same identity, other content), invalid, future_event_time, late (every window final), state_rejected.",
		"outcome", map[string]*atomic.Int64{"applied": &as.Applied, "duplicate": &as.Duplicates, "conflict": &as.Conflicts, "invalid": &as.Invalid,
			"future_event_time": &as.FutureEvents, "late": &as.Late, "state_rejected": &as.StateRejected})
	m.Counters("aggregator_late_window_updates_dropped_total", "Window updates skipped because that window was already final (part of an event that still updated other windows counts here too).", "", map[string]*atomic.Int64{"": &as.LateWindowDrops})
	m.Counters("aggregator_windows_finalized_total", "Windows finalized.", "", map[string]*atomic.Int64{"": &as.Finalized})
	m.Counters("outbox_rows_written_total", "Window revisions written to the transactional outbox.", "", map[string]*atomic.Int64{"": &as.Emitted})
	m.Counters("aggregator_errors_total", "Aggregator batch failures by kind: store, dlq (dead letter not published), fenced (a newer owner), limit (open window limit), outbox_full (backlog bound), ownership.",
		"kind", map[string]*atomic.Int64{"store": &as.StoreErrors, "dlq": &as.DLQFailures, "fenced": &as.Fenced, "limit": &as.LimitErrors,
			"outbox_full": &as.OutboxFull, "ownership": &as.OwnershipErrors})
	m.Counters("aggregator_sessions_total", "Partition ownership sessions started.", "", map[string]*atomic.Int64{"": &as.Sessions})
	if relay == nil {
		return
	}
	rs := &relay.Stats
	m.Counters("outbox_relay_cycles_total", "Relay cycles.", "", map[string]*atomic.Int64{"": &rs.Cycles})
	m.Counters("outbox_relay_rows_total", "Outbox rows by relay event: claimed, published, parked (refused permanently), pruned (published rows deleted after the horizon).",
		"event", map[string]*atomic.Int64{"claimed": &rs.Claimed, "published": &rs.Published, "parked": &rs.Parked, "pruned": &rs.Pruned})
	m.Counters("outbox_relay_errors_total", "Relay failures by kind: produce, mark, store.",
		"kind", map[string]*atomic.Int64{"produce": &rs.ProduceErrors, "mark": &rs.MarkErrors, "store": &rs.StoreErrors})
}
