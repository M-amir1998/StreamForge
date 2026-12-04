package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/app"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/replay"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// dlqFlags are the flags shared by dlq list and dlq replay.
type dlqFlags struct {
	config, tokens, tokenFile                    *string
	eventType, reason, stage, ids, from, to, ten *string
	maxRecords                                   *int
	maxBytes                                     *int64
	timeout                                      *time.Duration
}

func newDLQFlags(fs *flag.FlagSet) *dlqFlags {
	return &dlqFlags{
		config:     fs.String("config", "", "service config with the broker settings (configs/local/processor.json; env SF_* overrides it)"),
		tokens:     fs.String("tokens", os.Getenv("SF_TOKENS_FILE"), "token hash file (env SF_TOKENS_FILE)"),
		tokenFile:  fs.String("token-file", os.Getenv("SF_ADMIN_TOKEN_FILE"), "file holding an admin bearer token (env SF_ADMIN_TOKEN_FILE); never pass the token itself"),
		ten:        fs.String("tenant", "", "tenant (default and only allowed value: the admin token's tenant)"),
		eventType:  fs.String("type", "", "event type"),
		reason:     fs.String("reason-code", "", "reason code (e.g. future_event_time)"),
		stage:      fs.String("stage", "", "stage that dead-lettered (processor, aggregator, analytics_sink)"),
		ids:        fs.String("ids", "", "comma-separated event IDs"),
		from:       fs.String("from", "", "last failure at or after (RFC 3339)"),
		to:         fs.String("to", "", "last failure before (RFC 3339)"),
		maxRecords: fs.Int("max-records", 1000, fmt.Sprintf("stop after this many matches (max %d)", replay.MaxRecordsLimit)),
		maxBytes:   fs.Int64("max-bytes", 16<<20, fmt.Sprintf("stop before the matched originals exceed this many bytes (max %d)", replay.MaxBytesLimit)),
		timeout:    fs.Duration("timeout", 2*time.Minute, "bound on the whole command"),
	}
}

// principal authenticates the admin token. The token is read from a file
// and never printed.
func (f *dlqFlags) principal() (auth.Principal, error) {
	if *f.tokens == "" || *f.tokenFile == "" {
		return auth.Principal{}, fmt.Errorf("%w: -tokens (SF_TOKENS_FILE) and -token-file (SF_ADMIN_TOKEN_FILE) are required", errUsage)
	}
	authn, err := auth.LoadTokenFile(*f.tokens)
	if err != nil {
		return auth.Principal{}, err
	}
	b, err := os.ReadFile(*f.tokenFile)
	if err != nil {
		return auth.Principal{}, fmt.Errorf("token file: %w", err)
	}
	if len(b) > 1024 {
		return auth.Principal{}, errors.New("token file too large")
	}
	p, err := authn.Authenticate(context.Background(), strings.TrimSpace(string(b)))
	if err != nil {
		return auth.Principal{}, err
	}
	if !p.Has(auth.ScopeAdmin) {
		return auth.Principal{}, fmt.Errorf("%w: dlq operations need the admin scope", auth.ErrForbidden)
	}
	return p, nil
}

func (f *dlqFlags) filter(p auth.Principal, quarantine bool) (replay.Filter, error) {
	flt := replay.Filter{TenantID: p.TenantID, EventType: *f.eventType, Reason: *f.reason, Stage: *f.stage,
		MaxRecords: *f.maxRecords, MaxBytes: *f.maxBytes}
	if *f.ten != "" && *f.ten != p.TenantID {
		return flt, fmt.Errorf("%w: the admin token is bound to tenant %q", auth.ErrForbidden, p.TenantID)
	}
	if quarantine {
		flt.TenantID = "" // quarantine records have no trustworthy tenant
	}
	if *f.ids != "" {
		flt.EventIDs = strings.Split(*f.ids, ",")
	}
	for _, t := range []struct {
		s   string
		dst *time.Time
	}{{*f.from, &flt.From}, {*f.to, &flt.To}} {
		if t.s == "" {
			continue
		}
		v, err := time.Parse(time.RFC3339Nano, t.s)
		if err != nil {
			return flt, fmt.Errorf("%w: %v", errUsage, err)
		}
		*t.dst = v.UTC()
	}
	return flt, flt.Validate()
}

func (f *dlqFlags) transport(ctx context.Context) (*app.Transport, error) {
	cfg := config.DefaultProcessor()
	if err := config.Load(*f.config, &cfg, nil); err != nil {
		return nil, err
	}
	if cfg.Broker.Kind != "kafka" {
		return nil, fmt.Errorf("%w: dlq tools need broker.kind kafka (the memory broker is process-local)", errUsage)
	}
	if err := cfg.Broker.Validate(); err != nil {
		return nil, err
	}
	return app.OpenTransport(ctx, cfg.Broker, slog.New(slog.DiscardHandler))
}

type listLine struct {
	Partition         int32     `json:"partition"`
	Offset            int64     `json:"offset"`
	Kind              string    `json:"kind"`
	TenantID          string    `json:"tenant_id,omitempty"`
	EventID           string    `json:"event_id,omitempty"`
	EventType         string    `json:"event_type,omitempty"`
	Stage             string    `json:"stage"`
	ProcessingVersion string    `json:"processing_version"`
	ReasonCode        string    `json:"reason_code"`
	ErrorDetail       string    `json:"error_detail"`
	Attempts          int       `json:"attempts"`
	FirstFailureAt    time.Time `json:"first_failure_at"`
	LastFailureAt     time.Time `json:"last_failure_at"`
	ReplayID          string    `json:"replay_id,omitempty"`
	ReplayLineage     []string  `json:"replay_lineage,omitempty"`
	OriginalBytes     int       `json:"original_bytes"`
	OriginalTruncated bool      `json:"original_truncated,omitempty"`
}

// runDLQ implements `streamforge dlq list | replay`.
func runDLQ(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || (args[0] != "list" && args[0] != "replay") {
		return fmt.Errorf("%w: expected 'dlq list' or 'dlq replay'", errUsage)
	}
	sub := args[0]
	fs := newFlags("dlq "+sub, stderr)
	f := newDLQFlags(fs)
	quarantine := fs.Bool("quarantine", false, "list the restricted quarantine topic (metadata only; never replayable)")
	execute := fs.Bool("execute", false, "replay: publish (default is a dry run that publishes nothing)")
	reason := fs.String("reason", "", "replay: audit reason (required with -execute)")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	if sub == "replay" && *quarantine {
		return fmt.Errorf("%w: quarantine records are never replayed", errUsage)
	}
	if *execute && sub != "replay" {
		return fmt.Errorf("%w: -execute applies to dlq replay", errUsage)
	}
	if *execute && len(strings.TrimSpace(*reason)) < replay.MinReasonLen {
		return fmt.Errorf("%w: -execute needs -reason (at least %d characters) for the audit trail", errUsage, replay.MinReasonLen)
	}
	p, err := f.principal()
	if err != nil {
		return err
	}
	flt, err := f.filter(p, *quarantine)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, *f.timeout)
	defer cancel()
	tr, err := f.transport(ctx)
	if err != nil {
		return err
	}
	defer tr.Close()
	topic := topics.DLQ
	if *quarantine {
		topic = topics.Quarantine
	}
	scan, err := replay.Read(ctx, tr.ReadTopic, topic, flt)
	if err != nil {
		return err
	}
	enc := json.NewEncoder(stdout)
	limited := ""
	if scan.Limited {
		limited = " (limit reached: more records may match)"
	}
	if sub == "list" {
		for _, e := range scan.Entries {
			r := e.Record
			if err := enc.Encode(listLine{Partition: e.Partition, Offset: e.Offset, Kind: string(r.Kind), TenantID: r.TenantID, EventID: r.EventID,
				EventType: r.EventType, Stage: r.Stage, ProcessingVersion: r.ProcessingVersion, ReasonCode: r.ReasonCode, ErrorDetail: r.ErrorDetail,
				Attempts: r.Attempts, FirstFailureAt: r.FirstFailureAt, LastFailureAt: r.LastFailureAt, ReplayID: r.ReplayID, ReplayLineage: r.ReplayLineage,
				OriginalBytes: len(r.Original) + len(r.OriginalBase64), OriginalTruncated: r.OriginalTruncated}); err != nil {
				return err
			}
		}
		fmt.Fprintf(stderr, "%s: read %d records (%d undecodable), %d match%s\n", topic, scan.Read, scan.Undecodable, len(scan.Entries), limited)
		return nil
	}
	actions := replay.Plan(scan.Entries)
	targets, skips := map[string]int{}, map[string]int{}
	for _, a := range actions {
		line := map[string]any{"partition": a.Partition, "offset": a.Offset, "event_id": a.Record.EventID, "stage": a.Record.Stage, "reason_code": a.Record.ReasonCode}
		if a.Target != "" {
			line["target"] = a.Target
			targets[a.Target]++
		} else {
			line["skip"] = a.Skip
			skips[a.Skip]++
		}
		if err := enc.Encode(line); err != nil {
			return err
		}
	}
	if !*execute {
		fmt.Fprintf(stderr, "dry run: %d matched%s; would replay %v, skip %v. Nothing was published; run with -execute -reason \"...\"\n",
			len(actions), limited, targets, skips)
		return nil
	}
	id := replay.NewReplayID(time.Now())
	res, err := replay.Execute(ctx, tr.Producer, replay.Request{ReplayID: id, Actor: p.Subject, TenantID: p.TenantID, Reason: strings.TrimSpace(*reason),
		Filter: flt}, actions)
	fmt.Fprintf(stderr, "replay %s: replayed %d, skipped %d, failed %d (audit on %s)\n", id, res.Replayed, res.Skipped, res.Failed, topics.Audit)
	return err
}
