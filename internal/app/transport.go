package app

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"

	"github.com/M-amir1998/StreamForge/internal/broker"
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
	ensure      func(ctx context.Context, specs []topics.Spec) error
	ping        func(ctx context.Context) error
	close       func()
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
			Admin: b,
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

// openKafka is replaced when the Kafka adapter is linked in.
var openKafka = func(context.Context, config.Broker, *slog.Logger) (*Transport, error) {
	return nil, fmt.Errorf("app: kafka transport not available in this build")
}
