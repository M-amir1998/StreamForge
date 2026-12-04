// Package memory is a deterministic in-process implementation of the broker
// contracts for unit tests, simulations and the native demo.
//
// It models: partitioned append-only logs with offsets and bounded retention;
// key partitioning identical to Kafka's default partitioner; consumer groups
// with cooperative (incremental) rebalancing, where a partition is handed to a
// new owner only after the previous owner ran OnRevoked; per-group committed
// offsets with ownership fencing; pause/resume; consumer lag; and fault
// injection (failed produce, lost acknowledgement after write, failed commit,
// session expiry / lost ownership).
//
// Limitations (explicit): no replication, no transactions, no time-based
// retention, no network or batching behaviour, no fetch size limits, no
// heartbeats. Performance numbers measured with this broker are synthetic
// in-process figures, not streaming-system results.
package memory

import (
	"context"
	"fmt"
	"slices"
	"sort"
	"sync"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// Config bounds broker memory.
type Config struct {
	MaxRecordsPerPartition int // oldest records are trimmed beyond this; default 100000
	MaxRecordBytes         int // default 1 MiB
	// Now supplies record timestamps; default time.Now.
	Now func() time.Time
}

// Faults are optional injection hooks; nil hooks are no-ops. Hooks are called
// with the broker lock held and must not call back into the broker.
type Faults struct {
	// ProduceError fails a record before it is written.
	ProduceError func(r *broker.Record) error
	// AckLost writes the record but reports an ambiguous error to the producer.
	AckLost func(r *broker.Record) bool
	// CommitError fails a commit for a partition.
	CommitError func(group string, tp broker.TopicPartition) error
}

// Broker is the in-memory log.
type Broker struct {
	mu     sync.Mutex
	cfg    Config
	topics map[string]*topic
	groups map[string]*group
	notify chan struct{}
	faults Faults
	rr     uint64
}

type topic struct {
	parts []*plog
}

type plog struct {
	start int64 // offset of recs[0]
	recs  []broker.Record
}

func (p *plog) end() int64 { return p.start + int64(len(p.recs)) }

type group struct {
	id         string
	generation int64
	members    []*Consumer
	target     map[*Consumer]map[broker.TopicPartition]bool
	owner      map[broker.TopicPartition]*Consumer
	committed  map[broker.TopicPartition]int64
}

// New returns an empty broker.
func New(cfg Config) *Broker {
	if cfg.MaxRecordsPerPartition <= 0 {
		cfg.MaxRecordsPerPartition = 100000
	}
	if cfg.MaxRecordBytes <= 0 {
		cfg.MaxRecordBytes = 1 << 20
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	return &Broker{cfg: cfg, topics: map[string]*topic{}, groups: map[string]*group{}, notify: make(chan struct{})}
}

// SetFaults replaces the fault hooks.
func (b *Broker) SetFaults(f Faults) {
	b.mu.Lock()
	b.faults = f
	b.mu.Unlock()
}

// broadcast wakes every waiter. Caller holds b.mu.
func (b *Broker) broadcast() {
	close(b.notify)
	b.notify = make(chan struct{})
}

// CreateTopic creates a topic idempotently. Re-creating with a different
// partition count is an error (no silent repartitioning).
func (b *Broker) CreateTopic(name string, partitions int32) error {
	if partitions <= 0 {
		return fmt.Errorf("memory: partitions must be positive")
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	if t, ok := b.topics[name]; ok {
		if int32(len(t.parts)) != partitions { //nolint:gosec // small
			return fmt.Errorf("memory: topic %s exists with %d partitions", name, len(t.parts))
		}
		return nil
	}
	t := &topic{parts: make([]*plog, partitions)}
	for i := range t.parts {
		t.parts[i] = &plog{}
	}
	b.topics[name] = t
	return nil
}

// Partitions returns the partition count of a topic.
func (b *Broker) Partitions(name string) (int32, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.topics[name]
	if !ok {
		return 0, broker.ErrUnknownTopic
	}
	return int32(len(t.parts)), nil //nolint:gosec // small
}

// Records returns a copy of a partition's retained records (test helper).
func (b *Broker) Records(topicName string, partition int32) []broker.Record {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.topics[topicName]
	if !ok || int(partition) >= len(t.parts) {
		return nil
	}
	return slices.Clone(t.parts[partition].recs)
}

// ReadTopic implements broker.ReadTopic over a snapshot of the topic.
func (b *Broker) ReadTopic(ctx context.Context, topic string, fn func(*broker.Record) error) error {
	if _, err := b.Partitions(topic); err != nil {
		return err
	}
	for _, r := range b.AllRecords(topic) {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := fn(&r); err != nil {
			return err
		}
	}
	return nil
}

// AllRecords returns all retained records of a topic ordered by partition then offset.
func (b *Broker) AllRecords(topicName string) []broker.Record {
	n, err := b.Partitions(topicName)
	if err != nil {
		return nil
	}
	var out []broker.Record
	for p := int32(0); p < n; p++ {
		out = append(out, b.Records(topicName, p)...)
	}
	return out
}

// Committed returns the committed offset of a group partition (-1 if none).
func (b *Broker) Committed(groupID string, tp broker.TopicPartition) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g, ok := b.groups[groupID]; ok {
		if off, ok := g.committed[tp]; ok {
			return off
		}
	}
	return -1
}

// Lag implements broker.OffsetAdmin.
func (b *Broker) Lag(_ context.Context, groupID, topicName string) (map[int32]broker.PartitionLag, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	t, ok := b.topics[topicName]
	if !ok {
		return nil, broker.ErrUnknownTopic
	}
	out := map[int32]broker.PartitionLag{}
	g := b.groups[groupID]
	for i, p := range t.parts {
		tp := broker.TopicPartition{Topic: topicName, Partition: int32(i)} //nolint:gosec // small
		pl := broker.PartitionLag{End: p.end(), Committed: -1}
		from := p.start
		if g != nil {
			if c, ok := g.committed[tp]; ok {
				pl.Committed = c
				from = max(c, p.start)
			}
		}
		pl.Lag = pl.End - from
		out[tp.Partition] = pl
	}
	return out, nil
}

// Producer returns a producer bound to the broker.
func (b *Broker) Producer() broker.Producer { return &producer{b: b} }

type producer struct{ b *Broker }

func (p *producer) Close() {}

func (p *producer) Produce(ctx context.Context, recs ...*broker.Record) []broker.ProduceResult {
	res := make([]broker.ProduceResult, len(recs))
	if err := ctx.Err(); err != nil {
		for i := range res {
			res[i].Err = err
		}
		return res
	}
	b := p.b
	b.mu.Lock()
	defer b.mu.Unlock()
	wrote := false
	for i, r := range recs {
		t, ok := b.topics[r.Topic]
		if !ok {
			res[i].Err = broker.ErrUnknownTopic
			continue
		}
		if len(r.Key)+len(r.Value) > b.cfg.MaxRecordBytes {
			res[i].Err = broker.ErrRecordTooLarge
			continue
		}
		if b.faults.ProduceError != nil {
			if err := b.faults.ProduceError(r); err != nil {
				res[i].Err = err
				continue
			}
		}
		n := int32(len(t.parts)) //nolint:gosec // small
		var part int32
		if len(r.Key) > 0 {
			part = broker.PartitionForKey(r.Key, n)
		} else {
			part = int32(b.rr % uint64(n)) //nolint:gosec // bounded by n
			b.rr++
		}
		pl := t.parts[part]
		stored := broker.Record{
			Topic: r.Topic, Partition: part, Offset: pl.end(),
			Key: slices.Clone(r.Key), Value: slices.Clone(r.Value), Headers: slices.Clone(r.Headers),
			Timestamp: b.cfg.Now(),
		}
		pl.recs = append(pl.recs, stored)
		if over := len(pl.recs) - b.cfg.MaxRecordsPerPartition; over > 0 {
			pl.recs = slices.Delete(pl.recs, 0, over)
			pl.start += int64(over)
		}
		wrote = true
		r.Partition, r.Offset = part, stored.Offset
		res[i] = broker.ProduceResult{Partition: part, Offset: stored.Offset}
		if b.faults.AckLost != nil && b.faults.AckLost(r) {
			res[i].Err = fmt.Errorf("%w: acknowledgement lost after write", broker.ErrAmbiguous)
		}
	}
	if wrote {
		b.broadcast()
	}
	return res
}

// ResetPolicy chooses the start position when a group has no committed offset.
type ResetPolicy int

// Reset policies.
const (
	ResetEarliest ResetPolicy = iota
	ResetLatest
)

// Consumer is a group member. Poll and the listener callbacks run on the
// caller's goroutine; Commit may be called concurrently.
type Consumer struct {
	b        *Broker
	group    string
	topics   []string
	listener broker.GroupListener
	reset    ResetPolicy

	// Guarded by b.mu.
	owned     map[broker.TopicPartition]bool
	positions map[broker.TopicPartition]int64
	paused    map[broker.TopicPartition]bool
	expired   bool // session expired: partitions were reassigned without revoke
	closed    bool
	rrIdx     int
}

// NewConsumer joins a group. listener may be nil.
func (b *Broker) NewConsumer(groupID string, topics []string, listener broker.GroupListener, reset ResetPolicy) (*Consumer, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for _, t := range topics {
		if _, ok := b.topics[t]; !ok {
			return nil, fmt.Errorf("%w: %s", broker.ErrUnknownTopic, t)
		}
	}
	c := &Consumer{
		b: b, group: groupID, topics: slices.Clone(topics), listener: listener, reset: reset,
		owned: map[broker.TopicPartition]bool{}, positions: map[broker.TopicPartition]int64{}, paused: map[broker.TopicPartition]bool{},
	}
	g, ok := b.groups[groupID]
	if !ok {
		g = &group{id: groupID, owner: map[broker.TopicPartition]*Consumer{}, committed: map[broker.TopicPartition]int64{}}
		b.groups[groupID] = g
	}
	g.members = append(g.members, c)
	b.rebalance(g)
	return c, nil
}

// rebalance computes a new target assignment (round-robin over sorted
// partitions, members in join order). Caller holds b.mu.
func (b *Broker) rebalance(g *group) {
	g.generation++
	g.target = map[*Consumer]map[broker.TopicPartition]bool{}
	for _, m := range g.members {
		g.target[m] = map[broker.TopicPartition]bool{}
	}
	if len(g.members) > 0 {
		var all []broker.TopicPartition
		seen := map[string]bool{}
		for _, m := range g.members {
			for _, t := range m.topics {
				if seen[t] {
					continue
				}
				seen[t] = true
				for p := range b.topics[t].parts {
					all = append(all, broker.TopicPartition{Topic: t, Partition: int32(p)}) //nolint:gosec // small
				}
			}
		}
		sort.Slice(all, func(i, j int) bool {
			if all[i].Topic != all[j].Topic {
				return all[i].Topic < all[j].Topic
			}
			return all[i].Partition < all[j].Partition
		})
		// Stable assignment: keep current owners where still members, then fill.
		quota := (len(all) + len(g.members) - 1) / len(g.members)
		var unassigned []broker.TopicPartition
		for _, tp := range all {
			if o, ok := g.owner[tp]; ok && g.target[o] != nil && len(g.target[o]) < quota && slices.Contains(o.topics, tp.Topic) {
				g.target[o][tp] = true
				continue
			}
			unassigned = append(unassigned, tp)
		}
		for _, tp := range unassigned {
			// Least-loaded member subscribed to the topic, ties by join order.
			var best *Consumer
			for _, m := range g.members {
				if !slices.Contains(m.topics, tp.Topic) {
					continue
				}
				if best == nil || len(g.target[m]) < len(g.target[best]) {
					best = m
				}
			}
			if best != nil {
				g.target[best][tp] = true
			}
		}
	}
	b.broadcast()
}

// Generation returns the group's current generation (test helper).
func (b *Broker) Generation(groupID string) int64 {
	b.mu.Lock()
	defer b.mu.Unlock()
	if g, ok := b.groups[groupID]; ok {
		return g.generation
	}
	return 0
}

// ExpireSession simulates a session timeout: the member is removed from its
// group and its partitions become assignable immediately, without OnRevoked.
// The member observes OnLost at its next Poll and its commits are fenced.
func (b *Broker) ExpireSession(c *Consumer) {
	b.mu.Lock()
	defer b.mu.Unlock()
	g := b.groups[c.group]
	g.members = slices.DeleteFunc(g.members, func(m *Consumer) bool { return m == c })
	for tp, o := range g.owner {
		if o == c {
			delete(g.owner, tp)
		}
	}
	c.expired = true
	b.rebalance(g)
}

// sync applies pending assignment changes. It invokes callbacks without the
// lock held. Returns an error if the consumer is closed.
func (c *Consumer) sync(ctx context.Context) error {
	b := c.b
	b.mu.Lock()
	if c.closed {
		b.mu.Unlock()
		return broker.ErrClosed
	}
	if c.expired {
		lost := c.ownedAssignment()
		c.owned = map[broker.TopicPartition]bool{}
		c.positions = map[broker.TopicPartition]int64{}
		c.expired = false
		// Rejoin as a new member (as a real client would after a session timeout).
		g := b.groups[c.group]
		g.members = append(g.members, c)
		b.rebalance(g)
		b.mu.Unlock()
		if c.listener != nil && len(lost) > 0 {
			c.listener.OnLost(ctx, lost)
		}
		b.mu.Lock()
	}
	g := b.groups[c.group]
	target := g.target[c]
	revoke := broker.Assignment{}
	for tp := range c.owned {
		if !target[tp] {
			revoke[tp.Topic] = append(revoke[tp.Topic], tp.Partition)
		}
	}
	b.mu.Unlock()
	if len(revoke) > 0 {
		// Still the owner during the callback: commits are valid here.
		if c.listener != nil {
			c.listener.OnRevoked(ctx, revoke)
		}
		b.mu.Lock()
		for _, tp := range revoke.TopicPartitions() {
			delete(c.owned, tp)
			delete(c.positions, tp)
			delete(c.paused, tp)
			if g.owner[tp] == c {
				delete(g.owner, tp)
			}
		}
		b.broadcast()
		b.mu.Unlock()
	}
	b.mu.Lock()
	assign := broker.Assignment{}
	for tp := range g.target[c] {
		if c.owned[tp] {
			continue
		}
		if o, taken := g.owner[tp]; taken && o != c {
			continue // previous owner has not released it yet (cooperative protocol)
		}
		g.owner[tp] = c
		c.owned[tp] = true
		pos, ok := g.committed[tp]
		pl := b.topics[tp.Topic].parts[tp.Partition]
		if !ok {
			pos = pl.start
			if c.reset == ResetLatest {
				pos = pl.end()
			}
		}
		pos = max(pos, pl.start) // committed offset trimmed by retention → earliest
		c.positions[tp] = pos
		assign[tp.Topic] = append(assign[tp.Topic], tp.Partition)
	}
	b.mu.Unlock()
	if len(assign) > 0 && c.listener != nil {
		for t := range assign {
			slices.Sort(assign[t])
		}
		c.listener.OnAssigned(ctx, assign)
	}
	return nil
}

func (c *Consumer) ownedAssignment() broker.Assignment {
	a := broker.Assignment{}
	for tp := range c.owned {
		a[tp.Topic] = append(a[tp.Topic], tp.Partition)
	}
	for t := range a {
		slices.Sort(a[t])
	}
	return a
}

// Assignment returns currently owned partitions (test helper).
func (c *Consumer) Assignment() broker.Assignment {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	return c.ownedAssignment()
}

// Poll implements broker.GroupConsumer.
func (c *Consumer) Poll(ctx context.Context, maxRecords int) (broker.Fetch, error) {
	if maxRecords <= 0 {
		maxRecords = 500
	}
	for {
		if err := c.sync(ctx); err != nil {
			return broker.Fetch{}, err
		}
		b := c.b
		b.mu.Lock()
		g := b.groups[c.group]
		// If a rebalance is pending for us, loop to apply it before fetching.
		pending := false
		for tp := range g.target[c] {
			if !c.owned[tp] {
				if _, taken := g.owner[tp]; !taken {
					pending = true
				}
			}
		}
		for tp := range c.owned {
			if !g.target[c][tp] {
				pending = true
			}
		}
		if pending || c.expired {
			b.mu.Unlock()
			continue
		}
		tps := make([]broker.TopicPartition, 0, len(c.owned))
		for tp := range c.owned {
			if !c.paused[tp] {
				tps = append(tps, tp)
			}
		}
		sort.Slice(tps, func(i, j int) bool {
			if tps[i].Topic != tps[j].Topic {
				return tps[i].Topic < tps[j].Topic
			}
			return tps[i].Partition < tps[j].Partition
		})
		var out []*broker.Record
		for k := 0; k < len(tps) && len(out) < maxRecords; k++ {
			tp := tps[(c.rrIdx+k)%len(tps)]
			pl := b.topics[tp.Topic].parts[tp.Partition]
			pos := max(c.positions[tp], pl.start)
			for pos < pl.end() && len(out) < maxRecords {
				r := pl.recs[pos-pl.start]
				r.Key, r.Value, r.Headers = slices.Clone(r.Key), slices.Clone(r.Value), slices.Clone(r.Headers)
				out = append(out, &r)
				pos++
			}
			c.positions[tp] = pos
		}
		if len(tps) > 0 {
			c.rrIdx = (c.rrIdx + 1) % len(tps)
		}
		wait := b.notify
		b.mu.Unlock()
		if len(out) > 0 {
			return broker.Fetch{Records: out}, nil
		}
		select {
		case <-ctx.Done():
			return broker.Fetch{}, ctx.Err()
		case <-wait:
		}
	}
}

// Commit implements broker.GroupConsumer.
func (c *Consumer) Commit(_ context.Context, offsets map[broker.TopicPartition]int64) error {
	b := c.b
	b.mu.Lock()
	defer b.mu.Unlock()
	if c.closed {
		return broker.ErrClosed
	}
	g := b.groups[c.group]
	for tp := range offsets {
		if c.expired {
			return fmt.Errorf("%w: %s (session expired)", broker.ErrStaleGeneration, tp)
		}
		if !c.owned[tp] || g.owner[tp] != c {
			return fmt.Errorf("%w: %s", broker.ErrNotOwner, tp)
		}
		if b.faults.CommitError != nil {
			if err := b.faults.CommitError(c.group, tp); err != nil {
				return err
			}
		}
	}
	for tp, off := range offsets {
		g.committed[tp] = off
	}
	return nil
}

// Pause implements broker.GroupConsumer.
func (c *Consumer) Pause(tps ...broker.TopicPartition) {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	for _, tp := range tps {
		c.paused[tp] = true
	}
}

// Resume implements broker.GroupConsumer.
func (c *Consumer) Resume(tps ...broker.TopicPartition) {
	c.b.mu.Lock()
	defer c.b.mu.Unlock()
	for _, tp := range tps {
		delete(c.paused, tp)
	}
	c.b.broadcast()
}

// Close leaves the group: owned partitions are revoked through the listener
// (so the caller can commit), then released.
func (c *Consumer) Close(ctx context.Context) error {
	b := c.b
	b.mu.Lock()
	if c.closed {
		b.mu.Unlock()
		return nil
	}
	owned := c.ownedAssignment()
	b.mu.Unlock()
	if c.listener != nil && len(owned) > 0 {
		c.listener.OnRevoked(ctx, owned)
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	c.closed = true
	g := b.groups[c.group]
	g.members = slices.DeleteFunc(g.members, func(m *Consumer) bool { return m == c })
	for tp, o := range g.owner {
		if o == c {
			delete(g.owner, tp)
		}
	}
	c.owned = nil
	b.rebalance(g)
	return nil
}

var _ broker.GroupConsumer = (*Consumer)(nil)
var _ broker.OffsetAdmin = (*Broker)(nil)
