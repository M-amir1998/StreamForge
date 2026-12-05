package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Common settings shared by every service.
type Common struct {
	LogLevel        string   `json:"log_level" env:"SF_LOG_LEVEL"`
	AdminAddr       string   `json:"admin_addr" env:"SF_ADMIN_ADDR"`
	AllowPublicBind bool     `json:"allow_public_bind" env:"SF_ALLOW_PUBLIC_BIND"`
	ShutdownTimeout Duration `json:"shutdown_timeout" env:"SF_SHUTDOWN_TIMEOUT"`
	EnablePprof     bool     `json:"enable_pprof" env:"SF_ENABLE_PPROF"`
	// ProbeInterval is how often background telemetry probes (consumer lag,
	// outbox backlog, watermarks) observe the broker and the database; a
	// /metrics scrape never does.
	ProbeInterval Duration `json:"probe_interval" env:"SF_PROBE_INTERVAL"`
	// LogRepeatLimit bounds warning and error records per message per
	// minute (repetitive failures); the rest are dropped and the count is
	// reported on the message's next record. 0 disables the bound.
	LogRepeatLimit int `json:"log_repeat_limit" env:"SF_LOG_REPEAT_LIMIT"`
	// Tracing: exporter none (default) or file (JSON spans, bounded by
	// trace_max_bytes); trace_sample_ratio of new traces is recorded.
	TraceExporter    string  `json:"trace_exporter" env:"SF_TRACE_EXPORTER"`
	TraceFile        string  `json:"trace_file" env:"SF_TRACE_FILE"`
	TraceMaxBytes    int64   `json:"trace_max_bytes" env:"SF_TRACE_MAX_BYTES"`
	TraceSampleRatio float64 `json:"trace_sample_ratio" env:"SF_TRACE_SAMPLE_RATIO"`
	// DiskPath, if set, is a path on the filesystem the service depends on
	// (its data or trace volume); a probe reports its free bytes against
	// DiskReserveBytes. Unset: no disk metrics.
	DiskPath         string `json:"disk_path" env:"SF_DISK_PATH"`
	DiskReserveBytes int64  `json:"disk_reserve_bytes" env:"SF_DISK_RESERVE_BYTES"`
}

// Broker selects and configures the transport.
type Broker struct {
	Kind           string   `json:"kind" env:"SF_BROKER_KIND"` // kafka | memory (dev only)
	Brokers        []string `json:"brokers" env:"SF_KAFKA_BROKERS"`
	ClientID       string   `json:"client_id" env:"SF_KAFKA_CLIENT_ID"`
	Partitions     int32    `json:"partitions" env:"SF_TOPIC_PARTITIONS"`
	ProduceTimeout Duration `json:"produce_timeout" env:"SF_PRODUCE_TIMEOUT"`
	// MaxBufferedRecords bounds the producer's in-memory buffer.
	MaxBufferedRecords int `json:"max_buffered_records" env:"SF_PRODUCER_MAX_BUFFERED"`
	// SessionTimeout and RebalanceTimeout configure consumer-group membership.
	SessionTimeout   Duration `json:"session_timeout" env:"SF_GROUP_SESSION_TIMEOUT"`
	RebalanceTimeout Duration `json:"rebalance_timeout" env:"SF_GROUP_REBALANCE_TIMEOUT"`
}

// Validate checks broker settings.
func (b *Broker) Validate() error {
	switch b.Kind {
	case "memory":
	case "kafka":
		if len(b.Brokers) == 0 {
			return errors.New("config: broker.brokers required for kafka")
		}
		for _, a := range b.Brokers {
			if !strings.Contains(a, ":") {
				return fmt.Errorf("config: broker address %q must be host:port", a)
			}
		}
	default:
		return fmt.Errorf("config: unsupported broker kind %q", b.Kind)
	}
	if b.Partitions < 1 || b.Partitions > 1024 {
		return errors.New("config: partitions must be in [1,1024]")
	}
	if b.ProduceTimeout.Duration <= 0 || b.MaxBufferedRecords <= 0 {
		return errors.New("config: produce_timeout and max_buffered_records must be positive")
	}
	if b.SessionTimeout.Duration < time.Second || b.RebalanceTimeout.Duration < b.SessionTimeout.Duration {
		return errors.New("config: session_timeout must be >= 1s and rebalance_timeout >= session_timeout")
	}
	return nil
}

// Consumer configures the partition-aware consumer runtime.
type Consumer struct {
	Group          string   `json:"group" env:"SF_CONSUMER_GROUP"`
	MaxPoll        int      `json:"max_poll" env:"SF_CONSUMER_MAX_POLL"`
	Lanes          int      `json:"lanes" env:"SF_CONSUMER_LANES"`
	MaxBatch       int      `json:"max_batch" env:"SF_CONSUMER_MAX_BATCH"`
	HighWatermark  int      `json:"high_watermark" env:"SF_CONSUMER_HIGH_WATERMARK"`
	LowWatermark   int      `json:"low_watermark" env:"SF_CONSUMER_LOW_WATERMARK"`
	CommitInterval Duration `json:"commit_interval" env:"SF_CONSUMER_COMMIT_INTERVAL"`
	DrainTimeout   Duration `json:"drain_timeout" env:"SF_CONSUMER_DRAIN_TIMEOUT"`
	// Failpoint arms a controlled crash for failure studies (package
	// failpoint): "after_handle:N" exits after the Nth successful handler
	// attempt, before its offsets are marked complete. Empty in every shipped
	// configuration.
	Failpoint string `json:"failpoint" env:"SF_FAILPOINT"`
}

// Validate checks consumer bounds (relationships with the rebalance timeout
// are checked by the runtime).
func (c *Consumer) Validate() error {
	if !topics.ValidName(c.Group) {
		return fmt.Errorf("config: consumer group %q", c.Group)
	}
	if c.MaxPoll < 1 || c.MaxPoll > 100000 || c.Lanes < 1 || c.Lanes > 64 || c.MaxBatch < 1 || c.MaxBatch > 10000 {
		return errors.New("config: consumer max_poll/lanes/max_batch out of range")
	}
	if c.HighWatermark < 1 || c.LowWatermark < 0 || c.LowWatermark >= c.HighWatermark {
		return errors.New("config: consumer watermarks must satisfy 0 <= low < high")
	}
	if c.CommitInterval.Duration <= 0 || c.DrainTimeout.Duration <= 0 {
		return errors.New("config: consumer commit_interval and drain_timeout must be positive")
	}
	return nil
}

// Processor configures the normalization service.
type Processor struct {
	Common
	Broker        Broker          `json:"broker"`
	Consumer      Consumer        `json:"consumer"`
	Pipeline      pipeline.Config `json:"pipeline"`
	MaxFutureSkew Duration        `json:"max_future_skew" env:"SF_MAX_FUTURE_SKEW"`
	MaxPastAge    Duration        `json:"max_past_age" env:"SF_MAX_PAST_AGE"`
}

// DefaultProcessor returns the processor defaults.
func DefaultProcessor() Processor {
	return Processor{
		Common: DefaultCommon("127.0.0.1:9182"), Broker: DefaultBroker(),
		Consumer: Consumer{Group: "sf-processor", MaxPoll: 500, Lanes: 4, MaxBatch: 100, HighWatermark: 2000, LowWatermark: 1000,
			CommitInterval: Duration{time.Second}, DrainTimeout: Duration{10 * time.Second}},
		Pipeline:      pipeline.Config{Version: "v1"},
		MaxFutureSkew: Duration{5 * time.Minute}, MaxPastAge: Duration{30 * 24 * time.Hour},
	}
}

// Validate checks the processor configuration.
func (c *Processor) Validate() error {
	if err := c.ValidateCommon(); err != nil {
		return err
	}
	if err := c.Broker.Validate(); err != nil {
		return err
	}
	if err := c.Consumer.Validate(); err != nil {
		return err
	}
	if c.MaxFutureSkew.Duration < 0 || c.MaxPastAge.Duration < 0 {
		return errors.New("config: invalid time policy")
	}
	return c.Pipeline.Validate()
}

// Postgres configures the state database. The password is accepted only
// from SF_POSTGRES_PASSWORD_FILE (a mounted secret); a DSN carrying a
// password is refused at startup.
type Postgres struct {
	DSN      string `json:"dsn" env:"SF_POSTGRES_DSN"`
	Password string `json:"-" env:"SF_POSTGRES_PASSWORD" secret:"true"`
	MaxConns int32  `json:"max_conns" env:"SF_POSTGRES_MAX_CONNS"`
	// TxTimeout bounds one state transaction; LockTimeout bounds a row-lock wait.
	TxTimeout   Duration `json:"tx_timeout" env:"SF_POSTGRES_TX_TIMEOUT"`
	LockTimeout Duration `json:"lock_timeout" env:"SF_POSTGRES_LOCK_TIMEOUT"`
	// Migrate applies pending forward-only migrations at startup.
	Migrate bool `json:"migrate" env:"SF_POSTGRES_MIGRATE"`
}

// Validate checks database settings.
func (p *Postgres) Validate() error {
	if p.DSN == "" {
		return errors.New("config: postgres.dsn (SF_POSTGRES_DSN) is required")
	}
	if p.MaxConns < 1 || p.MaxConns > 100 {
		return errors.New("config: postgres.max_conns must be in [1,100]")
	}
	if p.TxTimeout.Duration <= 0 || p.LockTimeout.Duration <= 0 || p.LockTimeout.Duration >= p.TxTimeout.Duration {
		return errors.New("config: postgres timeouts must satisfy 0 < lock_timeout < tx_timeout")
	}
	return nil
}

// Aggregator configures the window aggregation service.
type Aggregator struct {
	Common
	Broker   Broker   `json:"broker"`
	Consumer Consumer `json:"consumer"`
	Postgres Postgres `json:"postgres"`
	// StateStage namespaces durable state and carries the aggregation
	// version: changing the window definition requires a new stage.
	StateStage string   `json:"state_stage" env:"SF_AGG_STATE_STAGE"`
	WindowSize Duration `json:"window_size" env:"SF_AGG_WINDOW_SIZE"`
	// WindowSlide < WindowSize gives sliding windows; equal means tumbling.
	WindowSlide Duration `json:"window_slide" env:"SF_AGG_WINDOW_SLIDE"`
	// OutOfOrder is the disorder bound: watermark = max event time − out_of_order.
	OutOfOrder Duration `json:"out_of_order" env:"SF_AGG_OUT_OF_ORDER"`
	// AllowedLateness keeps a window updatable after the watermark passed its end.
	AllowedLateness Duration `json:"allowed_lateness" env:"SF_AGG_ALLOWED_LATENESS"`
	// MaxOpenWindows bounds non-final window rows per (partition, tenant).
	MaxOpenWindows int64 `json:"max_open_windows" env:"SF_AGG_MAX_OPEN_WINDOWS"`
	// MaxFutureSkew dead-letters events later than now + skew.
	MaxFutureSkew Duration `json:"max_future_skew" env:"SF_AGG_MAX_FUTURE_SKEW"`
	// MaxPendingOutbox bounds unpublished outbox rows per input partition;
	// beyond it the partition stalls until the relay catches up.
	MaxPendingOutbox int64 `json:"max_pending_outbox" env:"SF_AGG_MAX_PENDING_OUTBOX"`
	Relay            Relay `json:"relay"`
}

// Relay configures the outbox relay that runs inside the aggregator.
type Relay struct {
	Enabled bool `json:"enabled" env:"SF_RELAY_ENABLED"`
	Batch   int  `json:"batch" env:"SF_RELAY_BATCH"`
	// Lease must exceed the broker produce timeout (validated: at least twice).
	Lease      Duration `json:"lease" env:"SF_RELAY_LEASE"`
	Interval   Duration `json:"interval" env:"SF_RELAY_INTERVAL"`
	PruneAfter Duration `json:"prune_after" env:"SF_RELAY_PRUNE_AFTER"`
	PruneEvery Duration `json:"prune_every" env:"SF_RELAY_PRUNE_EVERY"`
}

// Window returns the configured window definition.
func (c *Aggregator) Window() window.Spec {
	return window.Spec{Size: c.WindowSize.Duration, Slide: c.WindowSlide.Duration, OutOfOrder: c.OutOfOrder.Duration, Lateness: c.AllowedLateness.Duration}
}

// DefaultAggregator returns the aggregator defaults.
func DefaultAggregator() Aggregator {
	return Aggregator{
		Common: DefaultCommon("127.0.0.1:9183"), Broker: DefaultBroker(),
		// One lane per partition: batches of a partition serialize on its
		// ownership row anyway, and larger batches amortize transactions.
		// The group changes with the stage: a new stage under the old group
		// would start from the old stage's committed offsets and miss history.
		Consumer: Consumer{Group: "sf-aggregator-v2", MaxPoll: 1000, Lanes: 1, MaxBatch: 500, HighWatermark: 5000, LowWatermark: 2500,
			CommitInterval: Duration{time.Second}, DrainTimeout: Duration{10 * time.Second}},
		Postgres: Postgres{DSN: "postgres://streamforge@127.0.0.1:5432/streamforge?sslmode=disable", MaxConns: 8,
			TxTimeout: Duration{5 * time.Second}, LockTimeout: Duration{2 * time.Second}, Migrate: true},
		// agg.v2: the event-time definition (milestone 9) is a new stage; the
		// milestone-8 stage agg.v1 had no watermark or lateness.
		StateStage: "agg.v2", WindowSize: Duration{time.Minute}, WindowSlide: Duration{time.Minute},
		OutOfOrder: Duration{10 * time.Second}, AllowedLateness: Duration{time.Minute}, MaxOpenWindows: 10_000, MaxPendingOutbox: 100_000,
		MaxFutureSkew: Duration{5 * time.Minute},
		Relay: Relay{Enabled: true, Batch: 500, Lease: Duration{30 * time.Second}, Interval: Duration{200 * time.Millisecond},
			PruneAfter: Duration{24 * time.Hour}, PruneEvery: Duration{time.Minute}},
	}
}

// Validate checks the aggregator configuration.
func (c *Aggregator) Validate() error {
	if err := c.ValidateCommon(); err != nil {
		return err
	}
	if err := c.Broker.Validate(); err != nil {
		return err
	}
	if err := c.Consumer.Validate(); err != nil {
		return err
	}
	if err := c.Postgres.Validate(); err != nil {
		return err
	}
	// One lane per partition: batches of a partition must apply in offset
	// order, or durable partition progress (GREATEST) could pass offsets
	// another lane has not applied yet.
	if c.Consumer.Lanes != 1 {
		return errors.New("config: aggregator consumer.lanes must be 1")
	}
	// A transaction in flight at revoke must finish inside the drain bound.
	if c.Postgres.TxTimeout.Duration >= c.Consumer.DrainTimeout.Duration {
		return errors.New("config: postgres.tx_timeout must be below consumer.drain_timeout")
	}
	if c.StateStage == "" || len(c.StateStage) > 128 {
		return errors.New("config: state_stage must be 1..128 bytes")
	}
	if err := c.Window().Validate(); err != nil {
		return fmt.Errorf("config: %w", err)
	}
	if c.MaxOpenWindows < 1 || c.MaxOpenWindows > 10_000_000 {
		return errors.New("config: max_open_windows must be in [1,10000000]")
	}
	if c.MaxFutureSkew.Duration <= 0 || c.MaxFutureSkew.Duration > 24*time.Hour {
		return errors.New("config: max_future_skew must be in (0,24h]")
	}
	if c.MaxPendingOutbox < 1 || c.MaxPendingOutbox > 100_000_000 {
		return errors.New("config: max_pending_outbox must be in [1,100000000]")
	}
	r := c.Relay
	switch {
	case r.Batch < 1 || r.Batch > 10_000:
		return errors.New("config: relay.batch must be in [1,10000]")
	case r.Lease.Duration < 2*c.Broker.ProduceTimeout.Duration:
		// A publish still in flight when its lease expires is claimed and
		// published again by another relay.
		return errors.New("config: relay.lease must be at least twice broker.produce_timeout")
	case r.Interval.Duration <= 0 || r.PruneEvery.Duration <= 0 || r.PruneAfter.Duration < 0:
		return errors.New("config: relay.interval and relay.prune_every must be positive, relay.prune_after not negative")
	}
	return nil
}

// Ingest configures the ingestion gateway.
type Ingest struct {
	Common
	Broker         Broker   `json:"broker"`
	HTTPAddr       string   `json:"http_addr" env:"SF_INGEST_HTTP_ADDR"`
	GRPCAddr       string   `json:"grpc_addr" env:"SF_INGEST_GRPC_ADDR"`
	TokensFile     string   `json:"tokens_file" env:"SF_TOKENS_FILE"`
	MaxBatchEvents int      `json:"max_batch_events" env:"SF_MAX_BATCH_EVENTS"`
	MaxBatchBytes  int64    `json:"max_batch_bytes" env:"SF_MAX_BATCH_BYTES"`
	MaxInFlight    int      `json:"max_in_flight" env:"SF_MAX_IN_FLIGHT"`
	PublishTimeout Duration `json:"publish_timeout" env:"SF_PUBLISH_TIMEOUT"`
	MaxFutureSkew  Duration `json:"max_future_skew" env:"SF_MAX_FUTURE_SKEW"`
	MaxPastAge     Duration `json:"max_past_age" env:"SF_MAX_PAST_AGE"`
	TenantRate     float64  `json:"tenant_rate" env:"SF_TENANT_RATE"`
	TenantBurst    float64  `json:"tenant_burst" env:"SF_TENANT_BURST"`
	GlobalRate     float64  `json:"global_rate" env:"SF_GLOBAL_RATE"`
	GlobalBurst    float64  `json:"global_burst" env:"SF_GLOBAL_BURST"`
}

// DefaultCommon returns safe defaults (loopback binds).
func DefaultCommon(adminAddr string) Common {
	return Common{LogLevel: "info", AdminAddr: adminAddr, ShutdownTimeout: Duration{20 * time.Second}, ProbeInterval: Duration{15 * time.Second},
		LogRepeatLimit: 20, TraceExporter: "none", TraceMaxBytes: 64 << 20, TraceSampleRatio: 1, DiskReserveBytes: 30 << 30}
}

// DefaultBroker returns local defaults.
func DefaultBroker() Broker {
	return Broker{Kind: "kafka", Brokers: []string{"127.0.0.1:9092"}, ClientID: "streamforge", Partitions: 4,
		ProduceTimeout: Duration{5 * time.Second}, MaxBufferedRecords: 10000,
		SessionTimeout: Duration{15 * time.Second}, RebalanceTimeout: Duration{45 * time.Second}}
}

// DefaultIngest returns the ingest defaults.
func DefaultIngest() Ingest {
	return Ingest{
		Common: DefaultCommon("127.0.0.1:9181"), Broker: DefaultBroker(),
		HTTPAddr: "127.0.0.1:8080", GRPCAddr: "127.0.0.1:8090",
		MaxBatchEvents: 500, MaxBatchBytes: 4 << 20, MaxInFlight: 256,
		PublishTimeout: Duration{5 * time.Second}, MaxFutureSkew: Duration{5 * time.Minute}, MaxPastAge: Duration{30 * 24 * time.Hour},
		TenantRate: 2000, TenantBurst: 4000, GlobalRate: 10000, GlobalBurst: 20000,
	}
}

// ValidateCommon checks shared settings.
func (c *Common) ValidateCommon() error {
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		return fmt.Errorf("config: log_level %q", c.LogLevel)
	}
	if c.ShutdownTimeout.Duration <= 0 || c.ShutdownTimeout.Duration > 10*time.Minute {
		return errors.New("config: shutdown_timeout must be in (0,10m]")
	}
	if c.ProbeInterval.Duration < 100*time.Millisecond || c.ProbeInterval.Duration > 10*time.Minute {
		return errors.New("config: probe_interval must be in [100ms,10m]")
	}
	if c.DiskReserveBytes < 0 {
		return errors.New("config: disk_reserve_bytes must not be negative")
	}
	if c.LogRepeatLimit < 0 || c.LogRepeatLimit > 100_000 {
		return errors.New("config: log_repeat_limit must be in [0,100000]")
	}
	switch c.TraceExporter {
	case "", "none":
	case "file":
		if c.TraceFile == "" {
			return errors.New("config: trace_exporter file needs trace_file")
		}
		if c.TraceMaxBytes <= 0 || c.TraceMaxBytes > 1<<30 {
			return errors.New("config: trace_max_bytes must be in (0,1GiB]")
		}
		if c.TraceSampleRatio <= 0 || c.TraceSampleRatio > 1 {
			return errors.New("config: trace_sample_ratio must be in (0,1]")
		}
	default:
		return fmt.Errorf("config: trace_exporter %q (none or file)", c.TraceExporter)
	}
	return CheckListenAddr("admin_addr", c.AdminAddr, c.AllowPublicBind)
}

// Validate checks the ingest configuration.
func (c *Ingest) Validate() error {
	if err := c.ValidateCommon(); err != nil {
		return err
	}
	if err := c.Broker.Validate(); err != nil {
		return err
	}
	if c.HTTPAddr == "" && c.GRPCAddr == "" {
		return errors.New("config: at least one of http_addr, grpc_addr is required")
	}
	for name, a := range map[string]string{"http_addr": c.HTTPAddr, "grpc_addr": c.GRPCAddr} {
		if err := CheckListenAddr(name, a, c.AllowPublicBind); err != nil {
			return err
		}
	}
	if c.TokensFile == "" {
		return errors.New("config: tokens_file (SF_TOKENS_FILE) is required: the gateway never runs unauthenticated")
	}
	if c.MaxBatchEvents < 1 || c.MaxBatchEvents > 10000 || c.MaxBatchBytes < 1<<10 || c.MaxBatchBytes > 64<<20 || c.MaxInFlight < 1 {
		return errors.New("config: batch/in-flight bounds out of range")
	}
	if c.PublishTimeout.Duration <= 0 || c.MaxFutureSkew.Duration < 0 || c.MaxPastAge.Duration < 0 {
		return errors.New("config: invalid timeouts")
	}
	if c.TenantRate < 0 || c.GlobalRate < 0 || c.TenantRate > 0 && c.TenantBurst < 1 || c.GlobalRate > 0 && c.GlobalBurst < 1 {
		return errors.New("config: invalid rate limits")
	}
	if !topics.ValidName(topics.Raw) {
		return errors.New("config: invalid raw topic")
	}
	return nil
}

// AnalyticsPostgres configures the analytics projection's database. It has
// its own environment variables (SF_ANALYTICS_POSTGRES_*), so a process can
// address the state database and the projection database with different
// servers and credentials. The password is accepted only from
// SF_ANALYTICS_POSTGRES_PASSWORD_FILE.
type AnalyticsPostgres struct {
	DSN         string   `json:"dsn" env:"SF_ANALYTICS_POSTGRES_DSN"`
	Password    string   `json:"-" env:"SF_ANALYTICS_POSTGRES_PASSWORD" secret:"true"`
	MaxConns    int32    `json:"max_conns" env:"SF_ANALYTICS_POSTGRES_MAX_CONNS"`
	TxTimeout   Duration `json:"tx_timeout" env:"SF_ANALYTICS_POSTGRES_TX_TIMEOUT"`
	LockTimeout Duration `json:"lock_timeout" env:"SF_ANALYTICS_POSTGRES_LOCK_TIMEOUT"`
	Migrate     bool     `json:"migrate" env:"SF_ANALYTICS_POSTGRES_MIGRATE"`
}

// Validate checks the projection database settings.
func (p *AnalyticsPostgres) Validate() error {
	if p.DSN == "" {
		return errors.New("config: postgres.dsn (SF_ANALYTICS_POSTGRES_DSN) is required")
	}
	pg := Postgres(*p)
	return pg.Validate()
}

// Sink configures the analytics sink (serve sink): it consumes the
// aggregate topic into the analytics projection. Postgres is the
// projection's database (schema sf_analytics); it may be the state
// database or another server.
type Sink struct {
	Common
	Broker   Broker            `json:"broker"`
	Consumer Consumer          `json:"consumer"`
	Postgres AnalyticsPostgres `json:"postgres"`
	Prune    ProjectionPrune   `json:"prune"`
}

// ProjectionPrune deletes superseded revisions (a higher revision of the
// same window is stored) inserted more than After ago, Batch rows at a time
// every Every. The latest revision of every window is never deleted.
type ProjectionPrune struct {
	Enabled bool     `json:"enabled" env:"SF_SINK_PRUNE_ENABLED"`
	After   Duration `json:"after" env:"SF_SINK_PRUNE_AFTER"`
	Every   Duration `json:"every" env:"SF_SINK_PRUNE_EVERY"`
	Batch   int      `json:"batch" env:"SF_SINK_PRUNE_BATCH"`
}

// DefaultSink returns the sink defaults.
func DefaultSink() Sink {
	return Sink{
		Common: DefaultCommon("127.0.0.1:9184"), Broker: DefaultBroker(),
		// Inserts are idempotent and order-independent (latest revision
		// wins), so lanes may run in parallel within a partition.
		Consumer: Consumer{Group: "sf-analytics-sink-v1", MaxPoll: 1000, Lanes: 2, MaxBatch: 500, HighWatermark: 5000, LowWatermark: 2500,
			CommitInterval: Duration{time.Second}, DrainTimeout: Duration{10 * time.Second}},
		Postgres: AnalyticsPostgres{DSN: "postgres://streamforge@127.0.0.1:5432/streamforge?sslmode=disable", MaxConns: 4,
			TxTimeout: Duration{5 * time.Second}, LockTimeout: Duration{2 * time.Second}, Migrate: true},
		Prune: ProjectionPrune{Enabled: true, After: Duration{24 * time.Hour}, Every: Duration{time.Minute}, Batch: 10_000},
	}
}

// Validate checks the sink configuration.
func (c *Sink) Validate() error {
	if err := c.ValidateCommon(); err != nil {
		return err
	}
	if err := c.Broker.Validate(); err != nil {
		return err
	}
	if err := c.Consumer.Validate(); err != nil {
		return err
	}
	if err := c.Postgres.Validate(); err != nil {
		return err
	}
	if c.Postgres.TxTimeout.Duration >= c.Consumer.DrainTimeout.Duration {
		return errors.New("config: postgres.tx_timeout must be below consumer.drain_timeout")
	}
	if c.Prune.Enabled && (c.Prune.After.Duration < time.Minute || c.Prune.Every.Duration < time.Second || c.Prune.Batch < 1 || c.Prune.Batch > 1_000_000) {
		return errors.New("config: prune needs after >= 1m, every >= 1s and batch in [1,1e6]")
	}
	return nil
}

// Query configures the analytics query API (serve query). It reads the
// projection (postgres, SF_ANALYTICS_POSTGRES_*) and the state database
// (state, SF_POSTGRES_*) through read-only pools; it never migrates.
type Query struct {
	Common
	HTTPAddr   string            `json:"http_addr" env:"SF_QUERY_HTTP_ADDR"`
	TokensFile string            `json:"tokens_file" env:"SF_TOKENS_FILE"`
	Stage      string            `json:"stage" env:"SF_QUERY_STAGE"` // the aggregator's state_stage
	State      Postgres          `json:"state"`
	Postgres   AnalyticsPostgres `json:"postgres"`
	Limits     QueryLimits       `json:"limits"`
}

// QueryLimits bounds every request.
type QueryLimits struct {
	MaxRows          int      `json:"max_rows" env:"SF_QUERY_MAX_ROWS"`
	DefaultRows      int      `json:"default_rows" env:"SF_QUERY_DEFAULT_ROWS"`
	MaxRange         Duration `json:"max_range" env:"SF_QUERY_MAX_RANGE"`
	MaxPoints        int      `json:"max_points" env:"SF_QUERY_MAX_POINTS"`
	MaxScan          int      `json:"max_scan" env:"SF_QUERY_MAX_SCAN"`
	MaxKeys          int      `json:"max_keys" env:"SF_QUERY_MAX_KEYS"`
	MaxResponseBytes int      `json:"max_response_bytes" env:"SF_QUERY_MAX_RESPONSE_BYTES"`
	Timeout          Duration `json:"timeout" env:"SF_QUERY_TIMEOUT"`
	MaxConcurrent    int      `json:"max_concurrent" env:"SF_QUERY_MAX_CONCURRENT"`
}

// DefaultQuery returns the query service defaults.
func DefaultQuery() Query {
	pg := func() Postgres {
		return Postgres{DSN: "postgres://streamforge@127.0.0.1:5432/streamforge?sslmode=disable", MaxConns: 4,
			TxTimeout: Duration{5 * time.Second}, LockTimeout: Duration{2 * time.Second}}
	}
	return Query{
		Common: DefaultCommon("127.0.0.1:9185"), HTTPAddr: "127.0.0.1:8081", Stage: "agg.v2",
		State: pg(), Postgres: AnalyticsPostgres(pg()),
		Limits: QueryLimits{MaxRows: 1000, DefaultRows: 100, MaxRange: Duration{31 * 24 * time.Hour}, MaxPoints: 1500, MaxScan: 50_000,
			MaxKeys: 1000, MaxResponseBytes: 4 << 20, Timeout: Duration{3 * time.Second}, MaxConcurrent: 16},
	}
}

// Validate checks the query configuration (the limits themselves are
// checked by the query package).
func (c *Query) Validate() error {
	if err := c.ValidateCommon(); err != nil {
		return err
	}
	if err := CheckListenAddr("http_addr", c.HTTPAddr, c.AllowPublicBind); err != nil {
		return err
	}
	switch {
	case c.HTTPAddr == "":
		return errors.New("config: http_addr is required")
	case c.TokensFile == "":
		return errors.New("config: tokens_file (SF_TOKENS_FILE) is required: the query API never runs unauthenticated")
	case c.Stage == "" || len(c.Stage) > 128:
		return errors.New("config: stage (the aggregator's state_stage) is required")
	case c.State.Migrate || c.Postgres.Migrate:
		return errors.New("config: the query service never migrates; set migrate false")
	}
	if err := c.State.Validate(); err != nil {
		return fmt.Errorf("state: %w", err)
	}
	if err := c.Postgres.Validate(); err != nil {
		return err
	}
	if c.Limits.Timeout.Duration <= 0 || c.Limits.Timeout.Duration > time.Minute {
		return errors.New("config: limits.timeout must be in (0,1m]")
	}
	return nil
}
