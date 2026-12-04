package kafka

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/twmb/franz-go/pkg/kadm"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Admin provisions topics and reports lag.
type Admin struct {
	adm *kadm.Client
}

// NewAdmin connects an admin client.
func NewAdmin(cfg Config) (*Admin, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	cl, err := kgo.NewClient(cfg.common()...)
	if err != nil {
		return nil, fmt.Errorf("kafka: admin: %w", err)
	}
	return &Admin{adm: kadm.NewClient(cl)}, nil
}

// Close releases the client.
func (a *Admin) Close() { a.adm.Close() }

// Ping lists brokers to check reachability.
func (a *Admin) Ping(ctx context.Context) error {
	_, err := a.adm.ListBrokers(ctx)
	return err
}

// TopicConfigs returns the configuration a spec asks the broker to apply.
func TopicConfigs(s topics.Spec) map[string]*string {
	str := func(v string) *string { return &v }
	return map[string]*string{
		"retention.ms":        str(strconv.FormatInt(s.RetentionMS, 10)),
		"retention.bytes":     str(strconv.FormatInt(s.RetentionBytes, 10)),
		"segment.bytes":       str(strconv.FormatInt(int64(s.SegmentBytes), 10)),
		"cleanup.policy":      str(s.CleanupPolicy),
		"max.message.bytes":   str(strconv.FormatInt(int64(s.MaxMessageBytes), 10)),
		"min.insync.replicas": str(strconv.FormatInt(int64(s.MinInSyncReplicas), 10)),
	}
}

// ErrPartitionMismatch is returned when an existing topic has a different
// partition count than its spec. Provisioning never repartitions: changing
// the partition count changes key placement and breaks per-key ordering and
// window ownership, so it requires an explicit migration.
var ErrPartitionMismatch = errors.New("kafka: existing topic partition count differs from spec")

// EnsureTopics creates missing topics with their configs. Existing topics are
// left untouched apart from a partition-count check. Topic creation is
// asynchronous in KRaft: it returns only once every created topic is visible
// in metadata with a leader for each partition (bounded by ctx).
func (a *Admin) EnsureTopics(ctx context.Context, specs []topics.Spec) error {
	var created []topics.Spec
	for _, s := range specs {
		if err := s.Validate(); err != nil {
			return err
		}
		resp, err := a.adm.CreateTopics(ctx, s.Partitions, s.ReplicationFactor, TopicConfigs(s), s.Name)
		if err != nil {
			return fmt.Errorf("kafka: create topic %s: %w", s.Name, err)
		}
		r := resp[s.Name]
		switch {
		case r.Err == nil:
			created = append(created, s)
			continue
		case errors.Is(r.Err, kerr.TopicAlreadyExists):
			td, err := a.adm.ListTopics(ctx, s.Name)
			if err != nil {
				return fmt.Errorf("kafka: describe topic %s: %w", s.Name, err)
			}
			d, ok := td[s.Name]
			if !ok || d.Err != nil {
				return fmt.Errorf("kafka: describe topic %s: %v", s.Name, d.Err)
			}
			if n := int32(len(d.Partitions)); n != s.Partitions { //nolint:gosec // bounded by broker
				return fmt.Errorf("%w: %s has %d, spec %d", ErrPartitionMismatch, s.Name, n, s.Partitions)
			}
		default:
			return fmt.Errorf("kafka: create topic %s: %w (%s)", s.Name, r.Err, r.ErrMessage)
		}
	}
	for _, s := range created {
		if err := a.waitReady(ctx, s); err != nil {
			return err
		}
	}
	return nil
}

func (a *Admin) waitReady(ctx context.Context, s topics.Spec) error {
	t := time.NewTicker(50 * time.Millisecond)
	defer t.Stop()
	for {
		td, err := a.adm.ListTopics(ctx, s.Name)
		if err == nil {
			if d, ok := td[s.Name]; ok && d.Err == nil && int32(len(d.Partitions)) == s.Partitions { //nolint:gosec // bounded
				ready := true
				for _, p := range d.Partitions {
					if p.Err != nil || p.Leader < 0 {
						ready = false
					}
				}
				if ready {
					return nil
				}
			}
		}
		select {
		case <-ctx.Done():
			return fmt.Errorf("kafka: topic %s not ready: %w", s.Name, ctx.Err())
		case <-t.C:
		}
	}
}

// DescribeConfigs returns the explicitly-set (non-default) config values of a topic.
func (a *Admin) DescribeConfigs(ctx context.Context, topic string) (map[string]string, error) {
	rc, err := a.adm.DescribeTopicConfigs(ctx, topic)
	if err != nil {
		return nil, err
	}
	c, err := rc.On(topic, nil)
	if err != nil {
		return nil, err
	}
	if c.Err != nil {
		return nil, c.Err
	}
	out := map[string]string{}
	for _, kv := range c.Configs {
		if kv.Value != nil {
			out[kv.Key] = *kv.Value
		}
	}
	return out, nil
}

// Partitions returns the partition count of a topic.
func (a *Admin) Partitions(ctx context.Context, topic string) (int32, error) {
	td, err := a.adm.ListTopics(ctx, topic)
	if err != nil {
		return 0, err
	}
	d, ok := td[topic]
	if !ok || errors.Is(d.Err, kerr.UnknownTopicOrPartition) {
		return 0, broker.ErrUnknownTopic
	}
	if d.Err != nil {
		return 0, d.Err
	}
	return int32(len(d.Partitions)), nil //nolint:gosec // bounded by broker
}

// Lag reports end and committed offsets for every partition of topic.
func (a *Admin) Lag(ctx context.Context, group, topic string) (map[int32]broker.PartitionLag, error) {
	ends, err := a.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	if err := ends.Error(); err != nil {
		if errors.Is(err, kerr.UnknownTopicOrPartition) {
			return nil, broker.ErrUnknownTopic
		}
		return nil, err
	}
	starts, err := a.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return nil, err
	}
	committed, err := a.adm.FetchOffsets(ctx, group)
	if err != nil && !errors.Is(err, kerr.GroupIDNotFound) {
		return nil, err
	}
	out := map[int32]broker.PartitionLag{}
	for p, e := range ends[topic] {
		pl := broker.PartitionLag{End: e.Offset, Committed: -1, Lag: -1}
		from := int64(0)
		if s, ok := starts.Lookup(topic, p); ok && s.Err == nil {
			from = s.Offset
		}
		if c, ok := committed.Lookup(topic, p); ok && c.Err == nil && c.At >= 0 {
			pl.Committed = c.At
			from = max(from, c.At)
		}
		if e.Err == nil && e.Offset >= 0 {
			pl.Lag = max(0, e.Offset-from)
		}
		out[p] = pl
	}
	return out, nil
}

// ReadTopic implements broker.ReadTopic: it lists the start and end
// offsets, then consumes the partitions directly (no group, no commits)
// until every partition reached its end offset. ctx bounds the read.
func ReadTopic(ctx context.Context, cfg Config, topic string, fn func(*broker.Record) error) error {
	a, err := NewAdmin(cfg)
	if err != nil {
		return err
	}
	defer a.Close()
	ends, err := a.adm.ListEndOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err := ends.Error(); err != nil {
		if errors.Is(err, kerr.UnknownTopicOrPartition) {
			return broker.ErrUnknownTopic
		}
		return err
	}
	if _, ok := ends[topic]; !ok {
		return broker.ErrUnknownTopic
	}
	starts, err := a.adm.ListStartOffsets(ctx, topic)
	if err != nil {
		return err
	}
	if err := starts.Error(); err != nil {
		return err
	}
	from := map[int32]kgo.Offset{}
	remaining := map[int32]int64{}
	for p, e := range ends[topic] {
		s, ok := starts.Lookup(topic, p)
		if !ok {
			return fmt.Errorf("kafka: no start offset for %s/%d", topic, p)
		}
		if e.Offset > s.Offset {
			from[p], remaining[p] = kgo.NewOffset().At(s.Offset), e.Offset
		}
	}
	if len(remaining) == 0 {
		return nil
	}
	opts := append(cfg.common(), kgo.ConsumePartitions(map[string]map[int32]kgo.Offset{topic: from}), kgo.FetchMaxWait(500*time.Millisecond))
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return err
	}
	defer cl.Close()
	for len(remaining) > 0 {
		fs := cl.PollFetches(ctx)
		if err := ctx.Err(); err != nil {
			return err
		}
		var ferr error
		fs.EachError(func(_ string, _ int32, err error) {
			if ferr == nil {
				ferr = err
			}
		})
		if ferr != nil {
			return ferr
		}
		fs.EachRecord(func(kr *kgo.Record) {
			end, ok := remaining[kr.Partition]
			if ferr != nil || !ok || kr.Offset >= end {
				return
			}
			ferr = fn(fromKgo(kr))
			if kr.Offset+1 >= end {
				delete(remaining, kr.Partition)
			}
		})
		if ferr != nil {
			return ferr
		}
	}
	return nil
}
