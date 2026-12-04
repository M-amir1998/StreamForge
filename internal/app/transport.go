package app

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/kafka"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Transport bundles the broker clients a service needs.
type Transport struct {
	Producer broker.Producer
	// NewConsumer joins a consumer group.
	NewConsumer func(group string, topicNames []string, l broker.GroupListener) (broker.GroupConsumer, error)
	Admin       broker.OffsetAdmin
	// ReadTopic reads a topic without a group (operator tools).
	ReadTopic broker.ReadTopic
	ensure    func(ctx context.Context, specs []topics.Spec) error
	ping      func(ctx context.Context) error
	close     func()
}

// EnsureTopics provisions topics idempotently (never deletes or repartitions).
func (t *Transport) EnsureTopics(ctx context.Context, specs []topics.Spec) error {
	return t.ensure(ctx, specs)
}

// Ping checks broker reachability for readiness.
func (t *Transport) Ping(ctx context.Context) error { return t.ping(ctx) }

// Close releases clients.
func (t *Transport) Close() {
	if t.close != nil {
		t.close()
	}
}

// OpenTransport connects to the configured broker.
func OpenTransport(ctx context.Context, cfg config.Broker, log *slog.Logger) (*Transport, error) {
	switch cfg.Kind {
	case "memory":
		log.Warn("using in-memory broker: development only, data is lost on exit and not shared between processes")
		b := memory.New(memory.Config{})
		return &Transport{
			Producer: b.Producer(),
			NewConsumer: func(group string, names []string, l broker.GroupListener) (broker.GroupConsumer, error) {
				return b.NewConsumer(group, names, l, memory.ResetEarliest)
			},
			Admin:     b,
			ReadTopic: b.ReadTopic,
			ensure: func(_ context.Context, specs []topics.Spec) error {
				for _, s := range specs {
					if err := b.CreateTopic(s.Name, s.Partitions); err != nil {
						return err
					}
				}
				return nil
			},
			ping: func(context.Context) error { return nil },
		}, nil
	case "kafka":
		return openKafka(ctx, cfg, log)
	default:
		return nil, fmt.Errorf("app: unsupported broker kind %q", cfg.Kind)
	}
}

// MetricsHandler returns the Prometheus handler (wired in the observability milestone).
func MetricsHandler() http.Handler { return metricsHandler }

var metricsHandler http.Handler

func kafkaConfig(cfg config.Broker, log *slog.Logger) kafka.Config {
	return kafka.Config{
		Brokers: cfg.Brokers, ClientID: cfg.ClientID,
		ProduceTimeout: cfg.ProduceTimeout.Duration, MaxBufferedRecords: cfg.MaxBufferedRecords,
		SessionTimeout: cfg.SessionTimeout.Duration, RebalanceTimeout: cfg.RebalanceTimeout.Duration,
		FetchMaxWait: 250 * time.Millisecond, Logger: log,
	}
}

// openKafka connects the franz-go producer and admin clients. Consumers are
// created per group on demand.
func openKafka(ctx context.Context, cfg config.Broker, log *slog.Logger) (*Transport, error) {
	kc := kafkaConfig(cfg, log)
	adm, err := kafka.NewAdmin(kc)
	if err != nil {
		return nil, err
	}
	prod, err := kafka.NewProducer(kc)
	if err != nil {
		adm.Close()
		return nil, err
	}
	pctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := adm.Ping(pctx); err != nil {
		// Not fatal: readiness reports the broker as unavailable until it answers.
		log.Warn("kafka not reachable at startup", "err", err)
	}
	return &Transport{
		Producer: prod,
		NewConsumer: func(group string, names []string, l broker.GroupListener) (broker.GroupConsumer, error) {
			return kafka.NewConsumer(kc, group, names, l)
		},
		Admin: adm,
		ReadTopic: func(ctx context.Context, topic string, fn func(*broker.Record) error) error {
			return kafka.ReadTopic(ctx, kc, topic, fn)
		},
		ensure: adm.EnsureTopics,
		ping:   adm.Ping,
		close: func() {
			prod.Close()
			adm.Close()
		},
	}, nil
}
