package state

import (
	"context"
	"math/big"
	"sort"
	"sync"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// Memory is an in-process transactional fake of Store: every Apply validates
// and computes its effects first, then mutates under one lock, so a failing
// batch leaves no partial state. It is for unit tests and the native demo;
// it is not durable.
type Memory struct {
	mu        sync.Mutex
	owners    map[ownerKey]int64
	inbox     map[inboxKey]string // -> semantic hash
	conflicts map[inboxKey]map[string]bool
	windows   map[WindowKey]*Window
	progress  map[ownerKey]Progress
	// Hooks for fault injection (called with the lock held).
	FailBeforeCommit func(b Batch) error
	FailAfterCommit  func(b Batch) error
}

type ownerKey struct {
	stage string
	tp    broker.TopicPartition
}

type inboxKey struct{ tenant, stage, eventID string }

// NewMemory returns an empty fake store.
func NewMemory() *Memory {
	return &Memory{owners: map[ownerKey]int64{}, inbox: map[inboxKey]string{}, conflicts: map[inboxKey]map[string]bool{},
		windows: map[WindowKey]*Window{}, progress: map[ownerKey]Progress{}}
}

// Acquire implements Store.
func (m *Memory) Acquire(ctx context.Context, stage string, tp broker.TopicPartition, _ string) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	k := ownerKey{stage, tp}
	m.owners[k]++
	return m.owners[k], nil
}

// Apply implements Store.
func (m *Memory) Apply(ctx context.Context, b Batch) (ApplyResult, error) {
	if err := ctx.Err(); err != nil {
		return ApplyResult{}, err
	}
	p, err := Prepare(&b, true)
	if err != nil {
		return ApplyResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	ok := ownerKey{b.Stage, b.Partition}
	if m.owners[ok] != b.Epoch {
		return ApplyResult{}, ErrFenced
	}
	if m.FailBeforeCommit != nil {
		if err := m.FailBeforeCommit(b); err != nil {
			return ApplyResult{}, err
		}
	}
	res := ApplyResult{Duplicates: p.Duplicates, Conflicts: append([]Conflict(nil), p.Conflicts...)}
	var fresh []Contribution
	for _, c := range p.Unique {
		k := inboxKey{c.TenantID, b.Stage, c.EventID}
		if h, ok := m.inbox[k]; ok {
			if h == c.SemanticHash {
				res.Duplicates++
			} else {
				res.Conflicts = append(res.Conflicts, Conflict{TenantID: c.TenantID, EventID: c.EventID, ExistingHash: h, NewHash: c.SemanticHash, Offset: c.Offset})
			}
			continue
		}
		fresh = append(fresh, c)
	}
	// Commit point: everything below mutates.
	for _, c := range fresh {
		m.inbox[inboxKey{c.TenantID, b.Stage, c.EventID}] = c.SemanticHash
	}
	for _, cf := range res.Conflicts {
		k := inboxKey{cf.TenantID, b.Stage, cf.EventID}
		if m.conflicts[k] == nil {
			m.conflicts[k] = map[string]bool{}
		}
		m.conflicts[k][cf.NewHash] = true
	}
	for _, d := range WindowDeltas(b.Stage, b.WindowSize, fresh) {
		w := m.windows[d.Key]
		if w == nil {
			m.windows[d.Key] = &Window{Key: d.Key, EventType: d.EventType, Entity: d.Entity, Count: d.Count,
				Sum: new(big.Int).Set(d.Sum), Min: big.NewInt(d.Min), Max: big.NewInt(d.Max), Revision: 1}
			continue
		}
		w.Count += d.Count
		w.Sum.Add(w.Sum, d.Sum)
		if big.NewInt(d.Min).Cmp(w.Min) < 0 {
			w.Min = big.NewInt(d.Min)
		}
		if big.NewInt(d.Max).Cmp(w.Max) > 0 {
			w.Max = big.NewInt(d.Max)
		}
		w.Revision++
	}
	pr := m.progress[ok]
	pr.NextOffset = max(pr.NextOffset, b.NextOffset)
	if t := MaxEventTime(b.Contributions); t.After(pr.MaxEventTime) {
		pr.MaxEventTime = t
	}
	m.progress[ok] = pr
	res.Applied = len(fresh)
	if m.FailAfterCommit != nil {
		if err := m.FailAfterCommit(b); err != nil {
			return ApplyResult{}, err // committed, but the caller sees a failure (ambiguous)
		}
	}
	return res, nil
}

// Windows implements Store.
func (m *Memory) Windows(_ context.Context, stage, tenantID string, limit int) ([]Window, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var out []Window
	for k, w := range m.windows {
		if k.Stage == stage && k.TenantID == tenantID {
			cp := *w
			cp.Sum, cp.Min, cp.Max = new(big.Int).Set(w.Sum), new(big.Int).Set(w.Min), new(big.Int).Set(w.Max)
			out = append(out, cp)
		}
	}
	sort.Slice(out, func(i, j int) bool { return lessKey(out[i].Key, out[j].Key) })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Progress implements Store.
func (m *Memory) Progress(_ context.Context, stage string, tp broker.TopicPartition) (Progress, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	p, ok := m.progress[ownerKey{stage, tp}]
	if !ok {
		return Progress{}, ErrNotFound
	}
	return p, nil
}

// InboxCount implements Store.
func (m *Memory) InboxCount(_ context.Context, stage string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var n int64
	for k := range m.inbox {
		if k.stage == stage {
			n++
		}
	}
	return n, nil
}

// Close implements Store.
func (m *Memory) Close() {}

var _ Store = (*Memory)(nil)
