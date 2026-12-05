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

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/M-amir1998/StreamForge/internal/analytics/pgproj"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/query"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/state/postgres"
)

// QueryConfig maps the service configuration to the query package's.
func QueryConfig(cfg config.Query) query.Config {
	l := cfg.Limits
	return query.Config{Stage: cfg.Stage, Metrics: schema.Builtin().MetricNames(), Resolutions: query.DefaultResolutions,
		MaxRows: l.MaxRows, DefaultRows: l.DefaultRows, MaxRange: l.MaxRange.Duration, MaxPoints: l.MaxPoints, MaxScan: l.MaxScan,
		MaxKeys: l.MaxKeys, MaxResponseBytes: l.MaxResponseBytes, Timeout: l.Timeout.Duration, MaxConcurrent: l.MaxConcurrent}
}

// RunQuery serves the read-only analytics API. Both database pools are
// read-only (default_transaction_read_only) with a server-side statement
// timeout equal to the request timeout.
//
// Shutdown order: readiness false → stop accepting and finish in-flight
// requests (bounded) → pools close → admin listener closes last.
func RunQuery(ctx context.Context, cfg config.Query, log *slog.Logger) error {
	if err := cfg.Validate(); err != nil {
		return err
	}
	health := lifecycle.NewHealth()
	m, err := newTelemetry("query", cfg.Common, health, log)
	if err != nil {
		return err
	}
	defer m.shutdown(log)
	qcfg := QueryConfig(cfg)
	if err := qcfg.Validate(); err != nil {
		return err
	}
	authn, err := auth.LoadTokenFile(cfg.TokensFile)
	if err != nil {
		return err
	}
	open := func(p config.Postgres) (*postgres.Store, error) {
		return postgres.Open(ctx, postgres.Config{DSN: p.DSN, Password: p.Password, MaxConns: p.MaxConns, TxTimeout: p.TxTimeout.Duration,
			LockTimeout: p.LockTimeout.Duration, ReadOnly: true, StatementTimeout: cfg.Limits.Timeout.Duration, Tracer: m.pgxTracer()})
	}
	sdb, err := open(cfg.State)
	if err != nil {
		return fmt.Errorf("state database: %w", err)
	}
	defer sdb.Close()
	pdb, err := open(config.Postgres(cfg.Postgres))
	if err != nil {
		return fmt.Errorf("projection database: %w", err)
	}
	defer pdb.Close()
	svc, err := query.New(qcfg, pgproj.New(pdb.Pool(), cfg.Postgres.TxTimeout.Duration), sdb, authn, log, nil)
	if err != nil {
		return err
	}

	m.Pools(map[string]*pgxpool.Pool{"state": sdb.Pool(), "projection": pdb.Pool()})
	health.AddCheck("state", sdb.Ping)
	health.AddCheck("projection", pdb.Ping)
	st := &svc.Stats
	m.Counters("query_requests_total", "Query API requests by result: ok, client_error, unauthorized, overloaded, timeout, backend_error, too_large.",
		"result", map[string]*atomic.Int64{"ok": &st.OK, "client_error": &st.ClientErrors, "unauthorized": &st.Unauthorized, "overloaded": &st.Overloaded,
			"timeout": &st.Timeouts, "backend_error": &st.BackendErrors, "too_large": &st.TooLarge})
	mux := lifecycle.AdminMux(health, m.Handler(), cfg.EnablePprof)
	mux.HandleFunc("GET /status", func(w http.ResponseWriter, _ *http.Request) {
		st := &svc.Stats
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"stage": cfg.Stage, "stats": map[string]int64{
			"requests": st.Requests.Load(), "ok": st.OK.Load(), "client_errors": st.ClientErrors.Load(), "unauthorized": st.Unauthorized.Load(),
			"overloaded": st.Overloaded.Load(), "timeouts": st.Timeouts.Load(), "backend_errors": st.BackendErrors.Load(), "too_large": st.TooLarge.Load(),
		}})
	})
	admin := ingress.NewServer(cfg.AdminAddr, mux)
	api := ingress.NewServer(cfg.HTTPAddr, m.NewHTTP().WithTracer(m.Tracer()).Wrap("query", svc.Handler()))
	g, gctx := errgroup.WithContext(ctx)
	m.runProbes(gctx)
	for name, srv := range map[string]*http.Server{"admin": admin, "query": api} {
		g.Go(func() error {
			log.Info("listening", "listener", name, "addr", srv.Addr)
			if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
				return fmt.Errorf("%s listener: %w", name, err)
			}
			return nil
		})
	}
	health.SetReady(true)
	log.Info("query ready", "stage", cfg.Stage)
	g.Go(func() error {
		<-gctx.Done()
		health.SetReady(false)
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cfg.ShutdownTimeout.Duration)
		defer cancel()
		if err := api.Shutdown(sctx); err != nil {
			log.Warn("query listener shutdown", "err", err)
		}
		_ = admin.Shutdown(sctx)
		log.Info("shutdown complete", "requests", svc.Stats.Requests.Load())
		return nil
	})
	return g.Wait()
}
