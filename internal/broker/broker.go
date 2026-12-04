// Package broker defines StreamForge's transport abstraction over a
// Kafka-compatible log. It intentionally models Kafka semantics (partitions,
// offsets, consumer groups, generations, committed offsets) instead of a
// generic queue, so that the in-memory implementation used in unit tests and
// the franz-go implementation used against a real broker obey the same rules.
//
// Two implementations exist:
//   - internal/broker/memory: deterministic, in-process, with fault injection.
//     Results obtained with it are labeled "synthetic in-process" and never
//     counted as real broker integration.
//   - internal/broker/kafka: franz-go client for Apache Kafka (KRaft).
package broker

import (
	"context"
	"errors"
	"fmt"
	"time"
)

// Header is a record header.
type Header struct {
	Key   string
	Value []byte
}

// Record is a broker record. Offset/Partition are set by the broker on produce
// and populated on consume.
type Record struct {
	Topic     string
	Partition int32
	Offset    int64
	Key       []byte
	Value     []byte
	Headers   []Header
	Timestamp time.Time
}

// HeaderValue returns the first header with key k.
func (r *Record) HeaderValue(k string) ([]byte, bool) {
	for _, h := range r.Headers {
		if h.Key == k {
			return h.Value, true
		}
	}
	return nil, false
}

// TopicPartition identifies a partition.
type TopicPartition struct {
	Topic     string
	Partition int32
}

func (tp TopicPartition) String() string { return fmt.Sprintf("%s[%d]", tp.Topic, tp.Partition) }

// ProduceResult reports the outcome of one record in a Produce call.
type ProduceResult struct {
	Partition int32
	Offset    int64
	Err       error
}

// Producer publishes records and waits for broker acknowledgement according
// to its configured durability policy (acks=all for the Kafka adapter).
type Producer interface {
	// Produce publishes records (partitioned by key) and blocks until every
	// record is acknowledged or failed. Results are positional. A non-nil
	// per-record error may be ambiguous (see IsAmbiguous): the record may or
	// may not have been written.
	Produce(ctx context.Context, recs ...*Record) []ProduceResult
	Close()
}

// BufferReporter is implemented by producers with a bounded client-side
// buffer, so admission can reject explicitly before the buffer is full
// instead of letting requests wait for their publish deadline.
type BufferReporter interface {
	Buffered() int64
	BufferCapacity() int64
}

// Assignment maps topics to partitions.
type Assignment map[string][]int32

// TopicPartitions flattens an assignment.
func (a Assignment) TopicPartitions() []TopicPartition {
	var out []TopicPartition
	for t, ps := range a {
		for _, p := range ps {
			out = append(out, TopicPartition{t, p})
		}
	}
	return out
}

// GroupListener receives partition ownership changes. Both implementations
// run callbacks only while the member is inside Poll or Close (the memory
// broker on the calling goroutine, the Kafka adapter on franz-go's group
// goroutine with rebalances gated on polls). Records returned by a Poll are
// therefore owned until the next Poll/Close call, and the caller can dispatch
// and commit them without racing a revocation. Commits made inside OnRevoked
// are valid; after it returns, Polls return no records of the revoked
// partitions.
type GroupListener interface {
	// OnAssigned is called when partitions are newly owned.
	OnAssigned(ctx context.Context, a Assignment)
	// OnRevoked is called when partitions are about to be taken away in a
	// cooperative/eager rebalance. Commits made inside the callback are valid.
	OnRevoked(ctx context.Context, a Assignment)
	// OnLost is called when ownership was lost without the chance to commit
	// (session expiry, fencing). Commits for these partitions will fail.
	OnLost(ctx context.Context, a Assignment)
}

// Fetch is a batch of polled records.
type Fetch struct {
	Records []*Record
}

// GroupConsumer is a consumer-group member with manual offset commits.
// It is not safe for concurrent use except Commit, which may also be called
// from listener callbacks. Poll must be called regularly: pending rebalances
// proceed only inside Poll or Close.
type GroupConsumer interface {
	// Poll waits for records from owned, unpaused partitions, or until ctx is done.
	Poll(ctx context.Context, max int) (Fetch, error)
	// Commit stores next-offsets-to-consume. It fails with ErrNotOwner or
	// ErrStaleGeneration when the member no longer owns a partition.
	Commit(ctx context.Context, offsets map[TopicPartition]int64) error
	// Pause stops fetching from partitions without giving up ownership.
	Pause(tps ...TopicPartition)
	// Resume undoes Pause.
	Resume(tps ...TopicPartition)
	// Close leaves the group (revoking partitions) and releases resources.
	Close(ctx context.Context) error
}

// EndOffsets reports log-end and committed offsets for lag computation.
type OffsetAdmin interface {
	// Lag returns per-partition lag (end - committed); committed = -1 means unknown/none.
	Lag(ctx context.Context, group, topic string) (map[int32]PartitionLag, error)
}

// PartitionLag describes consumer lag for one partition.
type PartitionLag struct {
	End       int64
	Committed int64 // -1 if no committed offset
	Lag       int64 // End - max(Committed, start); -1 if unknown
}

// ReadTopic reads every partition of a topic from its start offset to the
// end offset observed when the call began, calling fn for each record in
// offset order per partition. It uses no consumer group and commits
// nothing; records appended during the read are not returned. An error
// from fn stops the read and is returned.
type ReadTopic func(ctx context.Context, topic string, fn func(*Record) error) error

// Errors shared by implementations.
var (
	ErrNotOwner        = errors.New("broker: partition not owned by this member")
	ErrStaleGeneration = errors.New("broker: stale group generation")
	ErrClosed          = errors.New("broker: client closed")
	ErrUnknownTopic    = errors.New("broker: unknown topic")
	ErrRecordTooLarge  = errors.New("broker: record too large")
	ErrUnavailable     = errors.New("broker: unavailable")
	// ErrAmbiguous wraps produce failures whose outcome is unknown.
	ErrAmbiguous = errors.New("broker: produce outcome unknown")
)

// IsAmbiguous reports whether a produce error leaves the write outcome unknown.
// Callers must not treat such a record as rejected; retry with the same identity.
func IsAmbiguous(err error) bool {
	return errors.Is(err, ErrAmbiguous) || errors.Is(err, context.DeadlineExceeded) || errors.Is(err, context.Canceled)
}
