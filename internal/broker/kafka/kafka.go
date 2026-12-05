// Package kafka implements the broker interfaces with franz-go against an
// Apache Kafka (KRaft) cluster.
//
// Durability policy: producers use acks=all with franz-go's idempotent
// producer (the default with acks=all), so broker-side retries inside one
// producer session do not create duplicates. Duplicates across sessions or
// client retries are still possible and are handled downstream by the
// PostgreSQL inbox keyed by (tenant_id, event_id).
//
// Consumer groups use the classic protocol with the cooperative-sticky
// balancer and manual commits. The classic OffsetCommit API validates only
// the member ID and generation, not partition ownership, so this adapter
// tracks the current assignment itself and refuses commits for partitions it
// does not own (broker.ErrNotOwner).
package kafka

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
	"github.com/twmb/franz-go/pkg/kmsg"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// Config configures the franz-go clients.
type Config struct {
	Brokers  []string
	ClientID string
	// ProduceTimeout bounds how long a record may wait for acknowledgement
	// inside the client (RecordDeliveryTimeout). Callers should also pass a
	// context deadline.
	ProduceTimeout time.Duration
	// MaxBufferedRecords bounds the producer buffer; Produce blocks (bounded
	// by its context) when it is full.
	MaxBufferedRecords int
	// SessionTimeout and RebalanceTimeout configure group membership.
	SessionTimeout   time.Duration
	RebalanceTimeout time.Duration
	// FetchMaxWait bounds broker-side long polling.
	FetchMaxWait time.Duration
	// ResetToLatest starts groups without committed offsets at the log end
	// instead of the log start.
	ResetToLatest bool
	Logger        *slog.Logger
}

func (c Config) common() []kgo.Opt {
	opts := []kgo.Opt{
		kgo.SeedBrokers(c.Brokers...),
		kgo.DialTimeout(5 * time.Second),
		kgo.RetryTimeout(30 * time.Second),
	}
	if c.ClientID != "" {
		opts = append(opts, kgo.ClientID(c.ClientID))
	}
	return opts
}

// Producer publishes with acks=all.
type Producer struct {
	cl       *kgo.Client
	capacity int64
	// produce is cl.Produce; tests replace it to hold callbacks back.
	produce func(context.Context, *kgo.Record, func(*kgo.Record, error))
}

// NewProducer connects a producer. It does not create topics: auto topic
// creation is disabled and producing to an unknown topic fails.
func NewProducer(cfg Config) (*Producer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	opts := append(cfg.common(),
		kgo.RequiredAcks(kgo.AllISRAcks()),
		// Keys are hashed with Kafka's murmur2, so partition placement matches
		// broker.PartitionForKey and the Java client.
		kgo.RecordPartitioner(kgo.StickyKeyPartitioner(nil)),
		kgo.ProducerLinger(2*time.Millisecond),
	)
	if cfg.MaxBufferedRecords > 0 {
		opts = append(opts, kgo.MaxBufferedRecords(cfg.MaxBufferedRecords))
	}
	if cfg.ProduceTimeout > 0 {
		opts = append(opts, kgo.RecordDeliveryTimeout(cfg.ProduceTimeout))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka: producer: %w", err)
	}
	return &Producer{cl: cl, capacity: int64(cfg.MaxBufferedRecords), produce: cl.Produce}, nil
}

// Buffered implements broker.BufferReporter.
func (p *Producer) Buffered() int64 { return p.cl.BufferedProduceRecords() }

// BufferCapacity implements broker.BufferReporter (0 = franz-go default, unreported).
func (p *Producer) BufferCapacity() int64 { return p.capacity }

// Ping checks that at least one broker answers.
func (p *Producer) Ping(ctx context.Context) error { return p.cl.Ping(ctx) }

// Close flushes nothing: callers wait for their own Produce calls. Records
// still buffered fail with an ambiguous error.
func (p *Producer) Close() { p.cl.Close() }

// Produce publishes records and returns positional results once each record
// is acknowledged or failed, or when ctx ends, whichever comes first.
//
// franz-go fails a buffered record when its context ends, but not a record
// already sent in a produce request: with the idempotent producer it waits for
// that request's answer. If the broker disappears mid-request (failure study F:
// Kafka stopped under load), the callback can take far longer than the
// caller's deadline. Produce therefore stops waiting when ctx ends and reports
// every unfinished record as ambiguous: it may still be written later. Late
// callbacks only release their slot; they never touch the returned results or
// the caller's records.
func (p *Producer) Produce(ctx context.Context, recs ...*broker.Record) []broker.ProduceResult {
	res := make([]broker.ProduceResult, len(recs))
	var (
		mu       sync.Mutex
		finished = make([]bool, len(recs))
		returned bool
		left     = len(recs)
		all      = make(chan struct{})
	)
	if left == 0 {
		return res
	}
	for i, r := range recs {
		p.produce(ctx, toKgo(r), func(kr *kgo.Record, err error) {
			mu.Lock()
			defer mu.Unlock()
			if returned {
				return
			}
			finished[i] = true
			if err != nil {
				res[i].Err = classifyProduce(err)
			} else {
				res[i].Partition, res[i].Offset = kr.Partition, kr.Offset
				r.Partition, r.Offset = kr.Partition, kr.Offset
			}
			if left--; left == 0 {
				close(all)
			}
		})
	}
	select {
	case <-all:
	case <-ctx.Done():
	}
	mu.Lock()
	defer mu.Unlock()
	returned = true
	for i := range res {
		if !finished[i] {
			res[i].Err = fmt.Errorf("%w: no acknowledgement before the deadline: %w", broker.ErrAmbiguous, context.Cause(ctx))
		}
	}
	return res
}

func toKgo(r *broker.Record) *kgo.Record {
	kr := &kgo.Record{Topic: r.Topic, Key: r.Key, Value: r.Value, Timestamp: r.Timestamp}
	if len(r.Headers) > 0 {
		kr.Headers = make([]kgo.RecordHeader, len(r.Headers))
		for i, h := range r.Headers {
			kr.Headers[i] = kgo.RecordHeader{Key: h.Key, Value: h.Value}
		}
	}
	return kr
}

func fromKgo(kr *kgo.Record) *broker.Record {
	r := &broker.Record{Topic: kr.Topic, Partition: kr.Partition, Offset: kr.Offset, Key: kr.Key, Value: kr.Value, Timestamp: kr.Timestamp}
	if len(kr.Headers) > 0 {
		r.Headers = make([]broker.Header, len(kr.Headers))
		for i, h := range kr.Headers {
			r.Headers[i] = broker.Header{Key: h.Key, Value: h.Value}
		}
	}
	return r
}

// classifyProduce maps a franz-go produce error to the broker contract.
// Only failures known to happen before any write are definite; everything
// else (timeouts, exhausted retries, cancellation, client shutdown and any
// unrecognized error) is ambiguous: the record may have been written.
func classifyProduce(err error) error {
	switch {
	case errors.Is(err, kerr.MessageTooLarge), errors.Is(err, kerr.RecordListTooLarge):
		return fmt.Errorf("%w: %w", broker.ErrRecordTooLarge, err)
	case errors.Is(err, kerr.UnknownTopicOrPartition):
		return fmt.Errorf("%w: %w", broker.ErrUnknownTopic, err)
	case errors.Is(err, kerr.TopicAuthorizationFailed), errors.Is(err, kerr.ClusterAuthorizationFailed),
		errors.Is(err, kerr.InvalidTopicException), errors.Is(err, kerr.InvalidRecord):
		return fmt.Errorf("%w: %w", broker.ErrUnavailable, err)
	default:
		return fmt.Errorf("%w: %w", broker.ErrAmbiguous, err)
	}
}

// Consumer is a consumer-group member with manual commits.
type Consumer struct {
	cl       *kgo.Client
	listener broker.GroupListener

	mu    sync.Mutex
	owned map[broker.TopicPartition]bool
	gen   int64 // incremented on every assignment change (diagnostics)
}

// NewConsumer joins group and subscribes to topicNames.
//
// The client uses BlockRebalanceOnPoll: records returned by Poll keep
// rebalances blocked until the next Poll or Close call, and polls wait while a
// rebalance callback runs. Listener callbacks therefore run on franz-go's
// group goroutine but only while the caller is inside Poll or Close — never
// between a Poll's return and the next call — which matches the memory broker
// and lets the caller dispatch and commit polled records without racing a
// revocation. The caller must call Poll regularly (well within the rebalance
// timeout) so pending rebalances are not starved.
func NewConsumer(cfg Config, group string, topicNames []string, l broker.GroupListener) (*Consumer, error) {
	if len(cfg.Brokers) == 0 {
		return nil, errors.New("kafka: no brokers configured")
	}
	if group == "" || len(topicNames) == 0 {
		return nil, errors.New("kafka: group and topics required")
	}
	c := &Consumer{listener: l, owned: map[broker.TopicPartition]bool{}}
	reset := kgo.NewOffset().AtStart()
	if cfg.ResetToLatest {
		reset = kgo.NewOffset().AtEnd()
	}
	opts := append(cfg.common(),
		kgo.ConsumerGroup(group),
		kgo.ConsumeTopics(topicNames...),
		kgo.DisableAutoCommit(),
		kgo.BlockRebalanceOnPoll(),
		kgo.Balancers(kgo.CooperativeStickyBalancer()),
		kgo.ConsumeResetOffset(reset),
		kgo.OnPartitionsAssigned(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			if len(m) == 0 {
				return
			}
			c.setOwned(m, true)
			if l != nil {
				l.OnAssigned(ctx, broker.Assignment(m))
			}
		}),
		kgo.OnPartitionsRevoked(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			if len(m) == 0 {
				return // called at the end of every session, even with nothing revoked
			}
			// The listener commits while the partitions are still owned.
			if l != nil {
				l.OnRevoked(ctx, broker.Assignment(m))
			}
			c.setOwned(m, false)
		}),
		kgo.OnPartitionsLost(func(ctx context.Context, _ *kgo.Client, m map[string][]int32) {
			if len(m) == 0 {
				return
			}
			c.setOwned(m, false)
			if l != nil {
				l.OnLost(ctx, broker.Assignment(m))
			}
		}),
	)
	if cfg.SessionTimeout > 0 {
		opts = append(opts, kgo.SessionTimeout(cfg.SessionTimeout))
	}
	if cfg.RebalanceTimeout > 0 {
		opts = append(opts, kgo.RebalanceTimeout(cfg.RebalanceTimeout))
	}
	if cfg.FetchMaxWait > 0 {
		opts = append(opts, kgo.FetchMaxWait(cfg.FetchMaxWait))
	}
	cl, err := kgo.NewClient(opts...)
	if err != nil {
		return nil, fmt.Errorf("kafka: consumer: %w", err)
	}
	c.cl = cl
	return c, nil
}

func (c *Consumer) setOwned(m map[string][]int32, own bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	for t, ps := range m {
		for _, p := range ps {
			tp := broker.TopicPartition{Topic: t, Partition: p}
			if own {
				c.owned[tp] = true
			} else {
				delete(c.owned, tp)
			}
		}
	}
	c.gen++
}

// Owns reports whether the member currently owns tp.
func (c *Consumer) Owns(tp broker.TopicPartition) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.owned[tp]
}

// Poll returns up to max records from owned, unpaused partitions.
func (c *Consumer) Poll(ctx context.Context, maxRecords int) (broker.Fetch, error) {
	// The previous poll's records have been dispatched by now: let any
	// pending rebalance proceed (it runs while PollRecords waits).
	c.cl.AllowRebalance()
	fs := c.cl.PollRecords(ctx, maxRecords)
	if fs.IsClientClosed() {
		return broker.Fetch{}, broker.ErrClosed
	}
	if err := ctx.Err(); err != nil && fs.NumRecords() == 0 {
		return broker.Fetch{}, err
	}
	var firstErr error
	fs.EachError(func(t string, p int32, err error) {
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return
		}
		if firstErr == nil {
			firstErr = fmt.Errorf("kafka: fetch %s[%d]: %w", t, p, err)
		}
	})
	out := broker.Fetch{Records: make([]*broker.Record, 0, fs.NumRecords())}
	fs.EachRecord(func(kr *kgo.Record) { out.Records = append(out.Records, fromKgo(kr)) })
	if len(out.Records) == 0 && firstErr != nil {
		return out, firstErr
	}
	return out, nil
}

// Commit synchronously stores next-offsets for owned partitions.
func (c *Consumer) Commit(ctx context.Context, offsets map[broker.TopicPartition]int64) error {
	if len(offsets) == 0 {
		return nil
	}
	req := map[string]map[int32]kgo.EpochOffset{}
	c.mu.Lock()
	for tp, off := range offsets {
		if !c.owned[tp] {
			c.mu.Unlock()
			return fmt.Errorf("%w: %s", broker.ErrNotOwner, tp)
		}
		if req[tp.Topic] == nil {
			req[tp.Topic] = map[int32]kgo.EpochOffset{}
		}
		req[tp.Topic][tp.Partition] = kgo.EpochOffset{Epoch: -1, Offset: off}
	}
	c.mu.Unlock()
	var cerr error
	c.cl.CommitOffsetsSync(ctx, req, func(_ *kgo.Client, _ *kmsg.OffsetCommitRequest, resp *kmsg.OffsetCommitResponse, err error) {
		if err != nil {
			cerr = classifyCommit(err)
			return
		}
		for _, t := range resp.Topics {
			for _, p := range t.Partitions {
				if e := kerr.ErrorForCode(p.ErrorCode); e != nil && cerr == nil {
					cerr = fmt.Errorf("%s[%d]: %w", t.Topic, p.Partition, classifyCommit(e))
				}
			}
		}
	})
	return cerr
}

func classifyCommit(err error) error {
	switch {
	case errors.Is(err, kerr.IllegalGeneration), errors.Is(err, kerr.UnknownMemberID),
		errors.Is(err, kerr.FencedInstanceID), errors.Is(err, kerr.StaleMemberEpoch),
		errors.Is(err, kerr.RebalanceInProgress):
		return fmt.Errorf("%w: %w", broker.ErrStaleGeneration, err)
	case errors.Is(err, kgo.ErrClientClosed):
		return fmt.Errorf("%w: %w", broker.ErrClosed, err)
	default:
		return fmt.Errorf("kafka: commit: %w", err)
	}
}

// Pause stops fetching tps without giving up ownership.
func (c *Consumer) Pause(tps ...broker.TopicPartition) {
	c.cl.PauseFetchPartitions(toMap(tps))
}

// Resume undoes Pause.
func (c *Consumer) Resume(tps ...broker.TopicPartition) {
	c.cl.ResumeFetchPartitions(toMap(tps))
}

func toMap(tps []broker.TopicPartition) map[string][]int32 {
	m := map[string][]int32{}
	for _, tp := range tps {
		m[tp.Topic] = append(m[tp.Topic], tp.Partition)
	}
	return m
}

// Close leaves the group (running OnRevoked for owned partitions so the
// listener can commit) and closes the client.
func (c *Consumer) Close(ctx context.Context) error {
	c.cl.AllowRebalance() // leaving runs OnRevoked, which waits for released polls
	err := c.cl.LeaveGroupContext(ctx)
	c.cl.Close()
	if err != nil && !errors.Is(err, kgo.ErrClientClosed) {
		return fmt.Errorf("kafka: leave group: %w", err)
	}
	return nil
}
