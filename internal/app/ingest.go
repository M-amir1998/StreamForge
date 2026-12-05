// Package app wires StreamForge services from configuration and runs them
// with an ordered lifecycle. Command code stays thin; each service has one
// Run function that blocks until ctx is cancelled and shutdown completes.
package app

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
	"google.golang.org/grpc"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/ratelimit"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// RunIngest runs the ingestion gateway until ctx is cancelled.
//
// Shutdown order: readiness false → reject new requests (drain flag) → HTTP
// and gRPC servers stop accepting and wait for in-flight requests (bounded by
// shutdown_timeout) → producer flush/close → admin listener closes last.
func RunIngest(ctx context.Context, cfg config.Ingest, log *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	health := lifecycle.NewHealth()
	m, err := newTelemetry("ingest", cfg.Common, health, log)
	if err != nil {
		return err
	}
	defer m.shutdown(log)
	authn, err := auth.LoadTokenFile(cfg.TokensFile)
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
	var lim *ratelimit.Limiter
	if cfg.TenantRate > 0 || cfg.GlobalRate > 0 {
		if lim, err = ratelimit.New(ratelimit.Config{TenantRate: cfg.TenantRate, TenantBurst: cfg.TenantBurst, GlobalRate: cfg.GlobalRate, GlobalBurst: cfg.GlobalBurst}); err != nil {
			return err
		}
	}
	svc, err := ingress.New(ingress.Config{
		RawTopic: topics.Raw, MaxBatchEvents: cfg.MaxBatchEvents, MaxInFlight: cfg.MaxInFlight, PublishTimeout: cfg.PublishTimeout.Duration,
		TimePolicy: event.TimePolicy{MaxFutureSkew: cfg.MaxFutureSkew.Duration, MaxPastAge: cfg.MaxPastAge.Duration},
	}, schema.Builtin(), tr.Producer, lim)
	if err != nil {
		return err
	}
	is := &svc.Stats
	m.Counters("ingest_events_total", "Submitted events by outcome: accepted (acknowledged by the broker), rejected (invalid), unknown (publication outcome ambiguous).",
		"outcome", map[string]*atomic.Int64{"accepted": &is.Accepted, "rejected": &is.Rejected, "unavailable": &is.Unavailable, "unknown": &is.Unknown})
	m.Counters("ingest_requests_refused_total", "Requests refused before admission by reason: rate_limited, overloaded (in-flight bound), backpressured (producer buffer near capacity).",
		"reason", map[string]*atomic.Int64{"rate_limited": &is.RateLimited, "overloaded": &is.Overloaded, "backpressured": &is.Backpressured})
	m.GaugeFunc("ingest_in_flight_requests", "Requests admitted and not yet answered.", nil, func() float64 { return float64(svc.InFlight()) })
	m.GaugeFunc("ingest_in_flight_capacity", "Bound on admitted requests (max_in_flight).", nil, func() float64 { return float64(svc.InFlightCapacity()) })
	admin := ingress.NewServer(cfg.AdminAddr, lifecycle.AdminMux(health, m.Handler(), cfg.EnablePprof))
	apiMetrics := m.NewHTTP().WithTracer(m.Tracer())

	g, gctx := errgroup.WithContext(ctx)
	m.runProbes(gctx)
	serve := func(name string, srv *http.Server) {
		if srv.Addr == "" {
			return
		}
		g.Go(func() error {
			log.Info("listening", "listener", name, "addr", srv.Addr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("%s listener: %w", name, err)
			}
			return nil
		})
	}
	var api *http.Server
	if cfg.HTTPAddr != "" {
		api = ingress.NewServer(cfg.HTTPAddr, apiMetrics.Wrap("ingest", ingress.HTTPHandler(svc, authn, ingress.HTTPConfig{MaxBatchBytes: cfg.MaxBatchBytes}, log)))
		serve("http", api)
	}
	// The metrics interceptor is outermost, so refused authentication counts.
	grpcSrv := ingress.NewGRPCServer(svc, authn, grpc.UnaryInterceptor(m.GRPC(m.Tracer())))
	if cfg.GRPCAddr != "" {
		lis, err := net.Listen("tcp", cfg.GRPCAddr)
		if err != nil {
			return fmt.Errorf("grpc listener: %w", err)
		}
		g.Go(func() error {
			log.Info("listening", "listener", "grpc", "addr", cfg.GRPCAddr)
			return grpcSrv.Serve(lis)
		})
	}
	serve("admin", admin)
	health.SetReady(true)
	log.Info("ingest ready", "broker", cfg.Broker.Kind)

	g.Go(func() error {
		<-gctx.Done()
		log.Info("shutdown: readiness false, draining")
		health.SetReady(false)
		svc.StartDrain()
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout.Duration)
		defer cancel()
		if api != nil {
			if err := api.Shutdown(sctx); err != nil {
				log.Warn("http shutdown incomplete", "err", err)
			}
		}
		stopped := make(chan struct{})
		go func() { grpcSrv.GracefulStop(); close(stopped) }()
		select {
		case <-stopped:
		case <-sctx.Done():
			grpcSrv.Stop()
		}
		tr.Producer.Close()
		_ = admin.Shutdown(sctx)
		log.Info("shutdown complete", "accepted", svc.Stats.Accepted.Load(), "rejected", svc.Stats.Rejected.Load(),
			"unavailable", svc.Stats.Unavailable.Load(), "unknown", svc.Stats.Unknown.Load())
		return nil
	})
	return g.Wait()
}
