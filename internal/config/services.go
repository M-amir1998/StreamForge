package config

import (
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Common settings shared by every service.
type Common struct {
	LogLevel        string   `json:"log_level" env:"SF_LOG_LEVEL"`
	AdminAddr       string   `json:"admin_addr" env:"SF_ADMIN_ADDR"`
	AllowPublicBind bool     `json:"allow_public_bind" env:"SF_ALLOW_PUBLIC_BIND"`
	ShutdownTimeout Duration `json:"shutdown_timeout" env:"SF_SHUTDOWN_TIMEOUT"`
	EnablePprof     bool     `json:"enable_pprof" env:"SF_ENABLE_PPROF"`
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
	return Common{LogLevel: "info", AdminAddr: adminAddr, ShutdownTimeout: Duration{20 * time.Second}}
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
