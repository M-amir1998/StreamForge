package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"

	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/loadgen"
	"github.com/M-amir1998/StreamForge/internal/storageguard"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

// loadConfig is what config.json records: everything that shaped the run,
// without tokens or local paths.
type loadConfig struct {
	RunID     string            `json:"run_id"`
	Transport string            `json:"transport"`
	Target    string            `json:"target"`
	Tenants   []string          `json:"tenants"`
	Load      loadgen.Config    `json:"load"`
	Workload  workloadConfig    `json:"workload"`
	Gateway   *gatewayLimits    `json:"gateway_limits,omitempty"`
	Labels    map[string]string `json:"labels,omitempty"`
}

type workloadConfig struct {
	Seed          uint64        `json:"seed"`
	Types         []string      `json:"types"`
	Sources       int           `json:"sources_per_tenant"`
	Entities      int           `json:"entities"`
	Disorder      time.Duration `json:"disorder"`
	DuplicateRate float64       `json:"duplicate_rate"`
	InvalidRate   float64       `json:"invalid_rate"`
	HotKeyRate    float64       `json:"hot_key_rate"`
	LateRate      float64       `json:"late_rate"`
	LateBy        time.Duration `json:"late_by"`
	LateAfter     int           `json:"late_after"`
	PadBytes      int           `json:"pad_bytes"`
	IDPrefix      string        `json:"id_prefix"`
	EventTime     string        `json:"event_time"`
}

// gatewayLimits are the ingest settings that bound what a run can measure.
type gatewayLimits struct {
	MaxBatchEvents int     `json:"max_batch_events"`
	MaxInFlight    int     `json:"max_in_flight"`
	TenantRate     float64 `json:"tenant_rate"`
	TenantBurst    float64 `json:"tenant_burst"`
	GlobalRate     float64 `json:"global_rate"`
	GlobalBurst    float64 `json:"global_burst"`
	Partitions     int32   `json:"partitions"`
}

// runLoad drives a synthetic workload against the gateway and writes a run directory.
func runLoad(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("load", stderr)
	url := fs.String("url", "http://127.0.0.1:8080", "REST base URL")
	grpcAddr := fs.String("grpc", "", "gRPC address (host:port); when set gRPC is used instead of REST")
	tokensFile := fs.String("tokens-file", os.Getenv("SF_LOAD_TOKENS_FILE"), `JSON {"tenant": "token"} (env SF_LOAD_TOKENS_FILE); or SF_TOKEN/SF_TOKEN_FILE for one -tenants entry`)
	tenantsFlag := fs.String("tenants", "", "comma-separated tenants to generate (default: every tenant in the tokens file)")
	gatewayCfg := fs.String("gateway-config", "", "ingest config file whose limits are recorded in config.json")
	root := fs.String("results", "results", "results root; the run writes <results>/<run-id>/")
	reserveGiB := fs.Float64("reserve-gib", float64(storageguard.DefaultReserveBytes>>30), "refuse to run when free disk is below this")
	writeOutcomes := fs.Bool("outcomes", true, "write outcomes.jsonl (one line per attempted event; input of streamforge accounting)")
	writeEvents := fs.Bool("events", false, "also write events.jsonl: every attempted event as sent, with tenant, kind and outcome (oracle input)")
	var labels labelFlag
	fs.Var(&labels, "label", "k=v recorded in config.json (repeatable), e.g. study=A")

	c := loadgen.Config{}
	fs.StringVar(&c.Mode, "mode", loadgen.ModeOpen, "open (scheduled arrivals) or closed (workers send back to back)")
	fs.StringVar(&c.Shape, "shape", loadgen.ShapeSteady, "open loop: steady, ramp or burst")
	fs.Float64Var(&c.Rate, "rate", 100, "events/s: steady rate, ramp start or burst base")
	fs.Float64Var(&c.PeakRate, "peak-rate", 0, "events/s: ramp end or burst rate")
	fs.DurationVar(&c.BurstEvery, "burst-every", 10*time.Second, "burst period")
	fs.DurationVar(&c.BurstFor, "burst-for", 2*time.Second, "burst length")
	fs.DurationVar(&c.Duration, "duration", 30*time.Second, "run length including warm-up")
	fs.DurationVar(&c.Warmup, "warmup", 5*time.Second, "left out of the measured window")
	fs.IntVar(&c.Batch, "batch", 50, "events per request")
	fs.IntVar(&c.InFlight, "in-flight", 64, "open: max concurrent requests (more are shed); closed: workers")
	fs.DurationVar(&c.RequestTimeout, "request-timeout", 10*time.Second, "per-request deadline (then the outcome is unknown)")
	fs.DurationVar(&c.LateSlack, "late-slack", 10*time.Millisecond, "a request starting later than this after its schedule is a late start")
	fs.Int64Var(&c.MaxEvents, "max-events", 0, "cap on scheduled events (0: the 1e6 bound)")

	s := workload.DefaultSpec()
	types := fs.String("types", "", "comma-separated event types (default all)")
	fs.Uint64Var(&s.Seed, "seed", 1, "workload seed")
	fs.IntVar(&s.Sources, "sources", 8, "sources per tenant (the partition key is tenant/source)")
	fs.IntVar(&s.Entities, "entities", 16, "entities per type and tenant")
	fs.DurationVar(&s.Disorder, "disorder", 0, "event time shifted back by up to this")
	fs.Float64Var(&s.DuplicateRate, "duplicate-rate", 0, "fraction of exact resends of earlier events")
	fs.Float64Var(&s.InvalidRate, "invalid-rate", 0, "fraction of schema-invalid events")
	fs.Float64Var(&s.HotKeyRate, "hot-key-rate", 0, "fraction of events on one source (one partition)")
	fs.Float64Var(&s.LateRate, "late-rate", 0, "fraction of new events made late by -late-by (after the first -late-after)")
	fs.DurationVar(&s.LateBy, "late-by", 0, "how far behind the stream a late event's time is")
	fs.IntVar(&s.LateAfter, "late-after", 0, "new events generated before late ones may start")
	fs.IntVar(&s.PadBytes, "pad-bytes", 0, fmt.Sprintf("valid filler per event, up to %d bytes", workload.MaxPadBytes))
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("%w: unexpected arguments %v", errUsage, fs.Args())
	}
	if err := c.Validate(); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if *types != "" {
		s.Types = strings.Split(*types, ",")
	}
	tokens, err := loadTokens(*tokensFile)
	if err != nil {
		return err
	}
	if *tenantsFlag != "" {
		s.Tenants = strings.Split(*tenantsFlag, ",")
	} else {
		s.Tenants = s.Tenants[:0]
		for t := range tokens {
			s.Tenants = append(s.Tenants, t)
		}
		slices.Sort(s.Tenants)
	}
	if len(tokens) == 1 && len(s.Tenants) == 1 {
		for k, v := range tokens {
			if k == "" { // SF_TOKEN: bound to the single tenant asked for
				tokens = map[string]string{s.Tenants[0]: v}
			}
		}
	}
	for _, t := range s.Tenants {
		if tokens[t] == "" {
			return fmt.Errorf("%w: no token for tenant %q", errUsage, t)
		}
	}
	var gw *gatewayLimits
	if *gatewayCfg != "" {
		ic := config.DefaultIngest()
		if err := config.Load(*gatewayCfg, &ic, nil); err != nil {
			return err
		}
		gw = &gatewayLimits{MaxBatchEvents: ic.MaxBatchEvents, MaxInFlight: ic.MaxInFlight, TenantRate: ic.TenantRate,
			TenantBurst: ic.TenantBurst, GlobalRate: ic.GlobalRate, GlobalBurst: ic.GlobalBurst, Partitions: ic.Broker.Partitions}
	}

	if err := os.MkdirAll(*root, 0o755); err != nil {
		return err
	}
	free, _, err := storageguard.DiskFree(*root)
	if err != nil {
		return fmt.Errorf("load: free disk: %w", err)
	}
	if reserve := uint64(*reserveGiB * (1 << 30)); free < reserve {
		return fmt.Errorf("load: free disk %.1f GiB is below the %.1f GiB reserve; not running", float64(free)/(1<<30), *reserveGiB)
	}

	id := loadgen.NewRunID(time.Now())
	s.IDPrefix = id + "."
	run, err := loadgen.CreateRun(*root, id)
	if err != nil {
		return err
	}
	var target loadgen.Target
	transport, where := "http", *url
	if *grpcAddr != "" {
		conn, err := grpc.NewClient(*grpcAddr, grpc.WithTransportCredentials(insecure.NewCredentials()))
		if err != nil {
			return err
		}
		defer conn.Close()
		target, transport, where = loadgen.NewGRPCTarget(conn, tokens), "grpc", *grpcAddr
	} else {
		target = loadgen.NewHTTPTarget(strings.TrimRight(*url, "/"), tokens, c.InFlight)
	}
	cfgRec := loadConfig{RunID: id, Transport: transport, Target: where, Tenants: s.Tenants, Load: c, Gateway: gw, Labels: labels.m,
		Workload: workloadConfig{Seed: s.Seed, Types: s.Types, Sources: s.Sources, Entities: s.Entities, Disorder: s.Disorder,
			DuplicateRate: s.DuplicateRate, InvalidRate: s.InvalidRate, HotKeyRate: s.HotKeyRate, LateRate: s.LateRate, LateBy: s.LateBy, LateAfter: s.LateAfter, PadBytes: s.PadBytes, IDPrefix: s.IDPrefix,
			EventTime: "scheduled send time minus disorder"}}
	if err := run.WriteJSON("config.json", cfgRec); err != nil {
		return err
	}
	if err := run.WriteJSON("system.json", loadgen.HostSystem()); err != nil {
		return err
	}
	var out io.Writer
	var of *os.File
	if *writeOutcomes {
		of, err = os.OpenFile(run.Path("outcomes.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644)
		if err != nil {
			return err
		}
		defer of.Close()
		out = of
	}
	d, err := loadgen.New(c, s, target, out)
	if err != nil {
		return err
	}
	var ef *os.File
	if *writeEvents {
		if ef, err = os.OpenFile(run.Path("events.jsonl"), os.O_CREATE|os.O_WRONLY|os.O_EXCL, 0o644); err != nil {
			return err
		}
		defer ef.Close()
		if err := d.RecordEvents(ef); err != nil {
			return err
		}
	}
	fmt.Fprintf(stderr, "run %s: %s %s, %s for %v\n", id, transport, c.Mode, c.Shape, c.Duration)
	rep, runErr := d.Run(ctx)
	if of != nil {
		runErr = errors.Join(runErr, of.Close())
		of = nil
	}
	if ef != nil {
		runErr = errors.Join(runErr, ef.Close())
		ef = nil
	}
	status := "completed"
	if rep.Canceled {
		status = "canceled"
	}
	if runErr != nil {
		status = "failed"
	}
	err = errors.Join(runErr,
		run.WriteJSON("metrics.json", rep),
		run.WriteTimeline("metrics.csv", rep.Timeline),
		run.WriteJSON("latency.json", map[string]loadgen.Summary{"latency": rep.Latency, "service_time": rep.Service, "start_lag": rep.StartLag}))
	err = errors.Join(err, run.Finish(loadgen.Manifest{RunID: id, Kind: "load", Status: status, Started: rep.Started, Finished: rep.Finished,
		Notes: []string{"latency is per request from its scheduled time; goodput needs streamforge accounting after the pipeline drains"}}))
	m := rep.Measured
	fmt.Fprintf(stdout, "run %s %s\n  offered %.1f/s  attempted %.1f/s  accepted %.1f/s  (measured %.0fs)\n", id, status,
		rep.OfferedRate, rep.AttemptedRate, rep.AcceptedRate, rep.MeasuredSeconds)
	fmt.Fprintf(stdout, "  events: scheduled %d attempted %d shed %d  classes %v  late starts %d/%d requests\n",
		m.Scheduled, m.Attempted, m.Shed, m.Classes, m.LateStarts, m.Requests)
	fmt.Fprintf(stdout, "  latency ms (from schedule): p50 %.1f p95 %.1f p99 %.1f max %.1f;  service p99 %.1f;  start lag p99 %.1f\n",
		rep.Latency.P50MS, rep.Latency.P95MS, rep.Latency.P99MS, rep.Latency.MaxMS, rep.Service.P99MS, rep.StartLag.P99MS)
	fmt.Fprintf(stdout, "  results in %s\n", run.Dir)
	return err
}

// loadTokens reads {"tenant": "token"} from path, or one token from
// SF_TOKEN / SF_TOKEN_FILE (tenant ""), never from a flag.
func loadTokens(path string) (map[string]string, error) {
	if path != "" {
		b, err := os.ReadFile(path) //nolint:gosec // operator-provided secret path
		if err != nil {
			return nil, err
		}
		var m map[string]string
		if err := json.Unmarshal(b, &m); err != nil || len(m) == 0 {
			return nil, fmt.Errorf("%w: tokens file must be a non-empty JSON object {\"tenant\": \"token\"}", errUsage)
		}
		return m, nil
	}
	tok := os.Getenv("SF_TOKEN")
	if p := os.Getenv("SF_TOKEN_FILE"); tok == "" && p != "" {
		b, err := os.ReadFile(p) //nolint:gosec // operator-provided secret path
		if err != nil {
			return nil, err
		}
		tok = strings.TrimSpace(string(b))
	}
	if tok == "" {
		return nil, fmt.Errorf("%w: set -tokens-file (SF_LOAD_TOKENS_FILE), SF_TOKEN or SF_TOKEN_FILE", errUsage)
	}
	return map[string]string{"": tok}, nil
}

type labelFlag struct{ m map[string]string }

func (l *labelFlag) String() string { return "" }

func (l *labelFlag) Set(v string) error {
	k, val, ok := strings.Cut(v, "=")
	if !ok || k == "" || len(v) > 128 {
		return errors.New("want k=v")
	}
	if l.m == nil {
		l.m = map[string]string{}
	}
	l.m[k] = val
	return nil
}
