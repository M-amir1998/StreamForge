package config

import (
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestPrecedenceFileThenEnv(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "c.json")
	if err := os.WriteFile(path, []byte(`{"http_addr":"127.0.0.1:1111","publish_timeout":"3s","broker":{"kind":"memory"},"log_level":"debug"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	c := DefaultIngest()
	if err := Load(path, &c, env(map[string]string{"SF_INGEST_HTTP_ADDR": "127.0.0.1:2222", "SF_TENANT_RATE": "5", "SF_KAFKA_BROKERS": "a:1, b:2"})); err != nil {
		t.Fatal(err)
	}
	if c.HTTPAddr != "127.0.0.1:2222" || c.PublishTimeout.Duration != 3*time.Second || c.TenantRate != 5 || c.LogLevel != "debug" ||
		c.Broker.Kind != "memory" || len(c.Broker.Brokers) != 2 || c.Broker.Brokers[1] != "b:2" || c.MaxBatchEvents != 500 {
		t.Fatalf("%+v", c)
	}
}

func TestStrictFile(t *testing.T) {
	path := filepath.Join(t.TempDir(), "c.json")
	_ = os.WriteFile(path, []byte(`{"http_adr":"x"}`), 0o600)
	c := DefaultIngest()
	if err := Load(path, &c, env(nil)); err == nil {
		t.Fatal("unknown field accepted")
	}
}

func TestValidation(t *testing.T) {
	base := func() Ingest { c := DefaultIngest(); c.TokensFile = "x"; c.Broker.Kind = "memory"; return c }
	c := base()
	if err := c.Validate(); err != nil {
		t.Fatal(err)
	}
	bad := []func(*Ingest){
		func(c *Ingest) { c.HTTPAddr = "0.0.0.0:8080" },
		func(c *Ingest) { c.HTTPAddr = "127.0.0.1:99999" },
		func(c *Ingest) { c.TokensFile = "" },
		func(c *Ingest) { c.MaxInFlight = -1 },
		func(c *Ingest) { c.Broker.Kind = "rabbit" },
		func(c *Ingest) { c.Broker.Kind = "kafka"; c.Broker.Brokers = []string{"nohost"} },
		func(c *Ingest) { c.TenantRate = 5; c.TenantBurst = 0 },
		func(c *Ingest) { c.LogLevel = "loud" },
		func(c *Ingest) { c.LogRepeatLimit = -1 },
		func(c *Ingest) { c.TraceExporter = "otlp" },
		func(c *Ingest) { c.TraceExporter = "file" }, // no trace_file
		func(c *Ingest) { c.TraceExporter, c.TraceFile, c.TraceMaxBytes = "file", "t.jsonl", 2<<30 },
		func(c *Ingest) { c.TraceExporter, c.TraceFile, c.TraceSampleRatio = "file", "t.jsonl", 0 },
		func(c *Ingest) { c.ProbeInterval = Duration{time.Millisecond} },
	}
	for i, m := range bad {
		c := base()
		m(&c)
		if err := c.Validate(); err == nil {
			t.Errorf("mutation %d accepted", i)
		}
	}
	c = base()
	c.TraceExporter, c.TraceFile = "file", "t.jsonl"
	if err := c.Validate(); err != nil || c.LogRepeatLimit != 20 || c.TraceMaxBytes != 64<<20 || c.TraceSampleRatio != 1 {
		t.Fatalf("file tracing with defaults rejected: %v %+v", err, c.Common)
	}
	c = base()
	c.HTTPAddr, c.AllowPublicBind = "0.0.0.0:8080", true
	if err := c.Validate(); err != nil {
		t.Fatalf("explicit public bind rejected: %v", err)
	}
}

type withSecret struct {
	DSN  string `json:"dsn" env:"SF_DSN" secret:"true"`
	Name string `json:"name" env:"SF_NAME"`
}

func TestSecretsOnlyFromFiles(t *testing.T) {
	var c withSecret
	if err := Load("", &c, env(map[string]string{"SF_DSN": "postgres://u:p@h/db"})); err == nil || !strings.Contains(err.Error(), "_FILE") {
		t.Fatalf("inline secret accepted: %v", err)
	}
	p := filepath.Join(t.TempDir(), "dsn")
	_ = os.WriteFile(p, []byte("postgres://u:p@h/db\n"), 0o600)
	if err := Load("", &c, env(map[string]string{"SF_DSN_FILE": p})); err != nil || c.DSN != "postgres://u:p@h/db" {
		t.Fatalf("%v %q", err, c.DSN)
	}
	out, _ := Redacted(c)
	if strings.Contains(string(out), "u:p@") || !strings.Contains(string(out), "[redacted]") {
		t.Fatalf("not redacted: %s", out)
	}
}

func TestAggregatorConfig(t *testing.T) {
	c := DefaultAggregator()
	if err := c.Validate(); err != nil {
		t.Fatalf("defaults: %v", err)
	}
	for name, mut := range map[string]func(*Aggregator){
		"lanes":       func(c *Aggregator) { c.Consumer.Lanes = 2 },
		"tx timeout":  func(c *Aggregator) { c.Postgres.TxTimeout = c.Consumer.DrainTimeout },
		"lock":        func(c *Aggregator) { c.Postgres.LockTimeout = c.Postgres.TxTimeout },
		"window":      func(c *Aggregator) { c.WindowSize = Duration{1500 * time.Millisecond} },
		"slide":       func(c *Aggregator) { c.WindowSlide = Duration{7 * time.Second} },
		"no slide":    func(c *Aggregator) { c.WindowSlide = Duration{} },
		"disorder":    func(c *Aggregator) { c.OutOfOrder = Duration{-time.Second} },
		"lateness":    func(c *Aggregator) { c.AllowedLateness = Duration{8 * 24 * time.Hour} },
		"open":        func(c *Aggregator) { c.MaxOpenWindows = 0 },
		"skew":        func(c *Aggregator) { c.MaxFutureSkew = Duration{} },
		"outbox":      func(c *Aggregator) { c.MaxPendingOutbox = 0 },
		"relay lease": func(c *Aggregator) { c.Relay.Lease = c.Broker.ProduceTimeout },
		"relay batch": func(c *Aggregator) { c.Relay.Batch = 0 },
		"dsn":         func(c *Aggregator) { c.Postgres.DSN = "" },
		"stage":       func(c *Aggregator) { c.StateStage = "" },
		"max conns":   func(c *Aggregator) { c.Postgres.MaxConns = 0 },
	} {
		c := DefaultAggregator()
		mut(&c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// The password never comes from the file or the plain variable.
	var a Aggregator = DefaultAggregator()
	if err := Load("", &a, env(map[string]string{"SF_POSTGRES_PASSWORD": "x"})); err == nil {
		t.Fatal("inline password accepted")
	}
}

func TestSinkConfig(t *testing.T) {
	c := DefaultSink()
	if err := c.Validate(); err != nil {
		t.Fatalf("defaults: %v", err)
	}
	for name, mut := range map[string]func(*Sink){
		"tx timeout": func(c *Sink) { c.Postgres.TxTimeout = c.Consumer.DrainTimeout },
		"dsn":        func(c *Sink) { c.Postgres.DSN = "" },
		"group":      func(c *Sink) { c.Consumer.Group = "" },
		"admin":      func(c *Sink) { c.AdminAddr = "0.0.0.0:9184" },
		"max conns":  func(c *Sink) { c.Postgres.MaxConns = 0 },
	} {
		c := DefaultSink()
		mut(&c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// The projection database has its own variables; the state database's
	// do not leak into it.
	s := DefaultSink()
	if err := Load("", &s, env(map[string]string{"SF_POSTGRES_DSN": "postgres://state@h/db", "SF_ANALYTICS_POSTGRES_DSN": "postgres://proj@h2/db"})); err != nil || s.Postgres.DSN != "postgres://proj@h2/db" {
		t.Fatalf("%v %q", err, s.Postgres.DSN)
	}
	if err := Load("", &s, env(map[string]string{"SF_ANALYTICS_POSTGRES_PASSWORD": "x"})); err == nil {
		t.Fatal("inline projection password accepted")
	}
}

func TestQueryConfig(t *testing.T) {
	c := DefaultQuery()
	c.TokensFile = "tokens.json"
	if err := c.Validate(); err != nil {
		t.Fatalf("defaults: %v", err)
	}
	for name, mut := range map[string]func(*Query){
		"tokens":    func(c *Query) { c.TokensFile = "" },
		"stage":     func(c *Query) { c.Stage = "" },
		"public":    func(c *Query) { c.HTTPAddr = "0.0.0.0:8081" },
		"migrate":   func(c *Query) { c.Postgres.Migrate = true },
		"state dsn": func(c *Query) { c.State.DSN = "" },
		"timeout":   func(c *Query) { c.Limits.Timeout = Duration{} },
	} {
		c := DefaultQuery()
		c.TokensFile = "tokens.json"
		mut(&c)
		if c.Validate() == nil {
			t.Errorf("%s: accepted", name)
		}
	}
	// Two databases, two sets of variables.
	q := DefaultQuery()
	if err := Load("", &q, env(map[string]string{"SF_POSTGRES_DSN": "postgres://state@h/db", "SF_ANALYTICS_POSTGRES_DSN": "postgres://proj@h2/db",
		"SF_QUERY_MAX_ROWS": "50"})); err != nil || q.State.DSN != "postgres://state@h/db" || q.Postgres.DSN != "postgres://proj@h2/db" || q.Limits.MaxRows != 50 {
		t.Fatalf("%v %+v", err, q)
	}
	s := DefaultSink()
	s.Prune.After = Duration{time.Second}
	if s.Validate() == nil {
		t.Fatal("prune after 1s accepted")
	}
}

// The local profile's files load strictly and validate.
func TestLocalConfigsValidate(t *testing.T) {
	type validator interface{ Validate() error }
	for file, cfg := range map[string]validator{
		"ingest.json": new(Ingest), "processor.json": new(Processor), "aggregator.json": new(Aggregator),
		"sink.json": new(Sink), "query.json": new(Query),
	} {
		switch c := cfg.(type) {
		case *Ingest:
			*c = DefaultIngest()
		case *Processor:
			*c = DefaultProcessor()
		case *Aggregator:
			*c = DefaultAggregator()
		case *Sink:
			*c = DefaultSink()
		case *Query:
			*c = DefaultQuery()
		}
		if err := Load("../../configs/local/"+file, cfg, env(nil)); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
		if err := cfg.Validate(); err != nil {
			t.Fatalf("%s: %v", file, err)
		}
	}
}
