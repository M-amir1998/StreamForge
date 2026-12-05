package main

import (
	"context"
	"crypto/tls"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/accounting"
	"github.com/M-amir1998/StreamForge/internal/app"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/buildinfo"
	"github.com/M-amir1998/StreamForge/internal/client"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/lifecycle"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

func runServe(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: expected a service name: ingest | processor | aggregator | sink | query", errUsage)
	}
	name := args[0]
	fs := newFlags("serve "+name, stderr)
	path := fs.String("config", "", "JSON config file (env SF_* overrides it)")
	printCfg := fs.Bool("print-config", false, "print the effective (redacted) configuration and exit")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	switch name {
	case "ingest":
		cfg := config.DefaultIngest()
		if err := config.Load(*path, &cfg, nil); err != nil {
			return err
		}
		if *printCfg {
			b, err := config.Redacted(cfg)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(stdout, string(b))
			return err
		}
		log := lifecycle.NewLogger("ingest", buildinfo.Get().Version, cfg.LogLevel, cfg.LogRepeatLimit)
		return app.RunIngest(ctx, cfg, log)
	case "processor":
		cfg := config.DefaultProcessor()
		if err := config.Load(*path, &cfg, nil); err != nil {
			return err
		}
		if *printCfg {
			b, err := config.Redacted(cfg)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(stdout, string(b))
			return err
		}
		log := lifecycle.NewLogger("processor", buildinfo.Get().Version, cfg.LogLevel, cfg.LogRepeatLimit)
		return app.RunProcessor(ctx, cfg, log)
	case "aggregator":
		cfg := config.DefaultAggregator()
		if err := config.Load(*path, &cfg, nil); err != nil {
			return err
		}
		if *printCfg {
			b, err := config.Redacted(cfg)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(stdout, string(b))
			return err
		}
		log := lifecycle.NewLogger("aggregator", buildinfo.Get().Version, cfg.LogLevel, cfg.LogRepeatLimit)
		return app.RunAggregator(ctx, cfg, log)
	case "sink":
		cfg := config.DefaultSink()
		if err := config.Load(*path, &cfg, nil); err != nil {
			return err
		}
		if *printCfg {
			b, err := config.Redacted(cfg)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(stdout, string(b))
			return err
		}
		log := lifecycle.NewLogger("sink", buildinfo.Get().Version, cfg.LogLevel, cfg.LogRepeatLimit)
		return app.RunSink(ctx, cfg, log)
	case "query":
		cfg := config.DefaultQuery()
		if err := config.Load(*path, &cfg, nil); err != nil {
			return err
		}
		if *printCfg {
			b, err := config.Redacted(cfg)
			if err != nil {
				return err
			}
			_, err = fmt.Fprintln(stdout, string(b))
			return err
		}
		log := lifecycle.NewLogger("query", buildinfo.Get().Version, cfg.LogLevel, cfg.LogRepeatLimit)
		return app.RunQuery(ctx, cfg, log)
	default:
		return fmt.Errorf("%w: unknown service %q", errUsage, name)
	}
}

// runAuth implements `streamforge auth gen-token`.
func runAuth(_ context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] != "gen-token" {
		return fmt.Errorf("%w: expected 'auth gen-token'", errUsage)
	}
	fs := newFlags("auth gen-token", stderr)
	tenant := fs.String("tenant", "", "tenant id")
	subject := fs.String("subject", "local-dev", "subject (who uses the token)")
	scopes := fs.String("scopes", "ingest", "comma-separated scopes: ingest,query,admin")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	tok, h, err := auth.GenerateToken()
	if err != nil {
		return err
	}
	entry := auth.TokenEntry{TokenSHA256: h, Subject: *subject, TenantID: *tenant, Scopes: strings.Split(*scopes, ",")}
	if _, err := auth.NewStaticTokens([]auth.TokenEntry{entry}); err != nil {
		return err
	}
	fmt.Fprintf(stderr, "token (store it in a secret; it is not recoverable from the hash):\n")
	fmt.Fprintln(stdout, tok)
	fmt.Fprintf(stderr, "token file entry:\n{\"token_sha256\":%q,\"subject\":%q,\"tenant_id\":%q,\"scopes\":[\"%s\"]}\n",
		h, *subject, *tenant, strings.ReplaceAll(*scopes, ",", `","`))
	return nil
}

// runSend generates synthetic events and submits them (sample client).
func runSend(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("send", stderr)
	target := fs.String("url", "http://127.0.0.1:8080", "REST base URL")
	grpcAddr := fs.String("grpc", "", "gRPC address (host:port); when set gRPC is used instead of REST")
	grpcTLS := fs.Bool("grpc-tls", false, "use TLS for gRPC")
	n := fs.Int("events", 100, "events to send (max 1e6)")
	batch := fs.Int("batch", 50, "events per request")
	seed := fs.Uint64("seed", 1, "workload seed (stable event IDs for a seed)")
	tenantHint := fs.String("tenant", "tenant-a", "tenant label for generated items (the server derives the real tenant from the token)")
	timeout := fs.Duration("timeout", 2*time.Minute, "overall deadline")
	outcomes := fs.String("outcomes", "", "write each event's final outcome as JSON lines {event_id, outcome, code} (input of streamforge accounting)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	var outw *json.Encoder
	if *outcomes != "" {
		of, err := os.OpenFile(*outcomes, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
		if err != nil {
			return err
		}
		defer of.Close()
		outw = json.NewEncoder(of)
	}
	record := func(id, outcome, code string) error {
		if outw == nil {
			return nil
		}
		return outw.Encode(accounting.Attempt{EventID: id, Outcome: outcome, Code: code})
	}
	// A batch whose call failed has an unknown outcome for every event.
	failed := func(subs []*event.Submission) {
		for _, sub := range subs {
			_ = record(sub.EventID, string(ingress.OutcomeUnknown), "client_error")
		}
	}
	token := os.Getenv("SF_TOKEN")
	if p := os.Getenv("SF_TOKEN_FILE"); token == "" && p != "" {
		b, err := os.ReadFile(p) //nolint:gosec // operator-provided secret path
		if err != nil {
			return err
		}
		token = strings.TrimSpace(string(b))
	}
	if token == "" {
		return fmt.Errorf("%w: set SF_TOKEN or SF_TOKEN_FILE (tokens are never accepted as flags)", errUsage)
	}
	if *n < 1 || *n > 1_000_000 || *batch < 1 || *batch > 10000 {
		return fmt.Errorf("%w: events in [1,1e6], batch in [1,10000]", errUsage)
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	spec := workload.DefaultSpec()
	spec.Seed, spec.Tenants = *seed, []string{*tenantHint}
	spec.Start = time.Now().UTC().Add(-time.Duration(*n) * spec.Step)
	gen, err := workload.New(spec)
	if err != nil {
		return err
	}
	pol := retry.Policy{Initial: 100 * time.Millisecond, Max: 5 * time.Second, MaxAttempts: 6}
	counts := map[string]int{}
	var hc *client.HTTP
	var gc *client.GRPC
	if *grpcAddr != "" {
		creds := insecure.NewCredentials()
		if *grpcTLS {
			creds = credentials.NewTLS(&tls.Config{MinVersion: tls.VersionTLS12})
		}
		conn, err := grpc.NewClient(*grpcAddr, grpc.WithTransportCredentials(creds))
		if err != nil {
			return err
		}
		defer conn.Close()
		gc = &client.GRPC{Client: sfv1.NewIngestServiceClient(conn), Token: token, Retry: pol}
	} else {
		hc = &client.HTTP{BaseURL: strings.TrimRight(*target, "/"), Token: token, Retry: pol}
	}
	start := time.Now()
	for sent := 0; sent < *n; {
		k := min(*batch, *n-sent)
		subs := make([]*event.Submission, k)
		for i := range subs {
			subs[i] = gen.Next().Sub
		}
		if gc != nil {
			res, err := gc.SendBatch(ctx, subs)
			if err != nil {
				failed(subs)
				return fmt.Errorf("after %d events: %w", sent, err)
			}
			for _, r := range res {
				o := strings.ToLower(strings.TrimPrefix(r.GetOutcome().String(), "OUTCOME_"))
				counts[o]++
				if err := record(r.GetEventId(), o, r.GetCode()); err != nil {
					return err
				}
			}
		} else {
			res, err := hc.SendBatch(ctx, subs)
			if err != nil {
				failed(subs)
				return fmt.Errorf("after %d events: %w", sent, err)
			}
			for _, r := range res {
				counts[string(r.Outcome)]++
				if err := record(r.EventID, string(r.Outcome), r.Code); err != nil {
					return err
				}
			}
		}
		sent += k
	}
	el := time.Since(start)
	fmt.Fprintf(stdout, "sent=%d accepted=%d rejected=%d unknown=%d elapsed=%s (sample client; not a benchmark)\n",
		*n, counts[string(ingress.OutcomeAccepted)], counts[string(ingress.OutcomeRejected)], counts[string(ingress.OutcomeUnknown)], el.Round(time.Millisecond))
	return nil
}
