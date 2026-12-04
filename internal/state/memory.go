package state

import (
	"context"
	"math/big"
	"sort"
	"sync"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Memory is an in-process transactional fake of Store: every Apply plans
// and checks its effects first, then mutates under one lock, so a failing
// batch leaves no partial state. It is for unit tests and the native demo;
// it is not durable.
type Memory struct {
	mu        sync.Mutex
	stages    map[string]*memStage
	owners    map[ownerKey]int64
	inbox     map[inboxKey]string // -> semantic hash
	conflicts map[inboxKey]map[string]bool
	windows   map[WindowKey]*Window
	marks     map[markKey]*memMark
	progress  map[ownerKey]Progress
	// Hooks for fault injection (called with the lock held).
	FailBeforeCommit func(b Batch) error
	FailAfterCommit  func(b Batch) error
}

type memStage struct {
	def   StageDef
	ended bool
}

type ownerKey struct {
	stage string
	tp    broker.TopicPartition
}

type inboxKey struct{ tenant, stage, eventID string }

type markKey struct {
	stage     string
	partition int32
	tenant    string
}

type memMark struct {
	max  window.Mark
	open int64
}

// NewMemory returns an empty fake store.
func NewMemory() *Memory {
	return &Memory{stages: map[string]*memStage{}, owners: map[ownerKey]int64{}, inbox: map[inboxKey]string{},
		conflicts: map[inboxKey]map[string]bool{}, windows: map[WindowKey]*Window{}, marks: map[markKey]*memMark{},
		progress: map[ownerKey]Progress{}}
}

// Register implements Store.
func (m *Memory) Register(_ context.Context, d StageDef) error {
	if err := d.Validate(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if st, ok := m.stages[d.Name]; ok {
		if st.def != d {
			return ErrStageMismatch
		}
		return nil
	}
	m.stages[d.Name] = &memStage{def: d}
	return nil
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

func copyWindow(w *Window) *Window {
	cp := *w
	cp.Sum, cp.Min, cp.Max = new(big.Int).Set(w.Sum), new(big.Int).Set(w.Min), new(big.Int).Set(w.Max)
	return &cp
}

// Apply implements Store.
func (m *Memory) Apply(ctx context.Context, b Batch) (ApplyResult, error) {
	if err := ctx.Err(); err != nil {
		return ApplyResult{}, err
	}
	if err := b.Validate(true); err != nil {
		return ApplyResult{}, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.stages[b.Stage]
	if !ok {
		return ApplyResult{}, ErrNotRegistered
	}
	if st.def.Window != b.Window || st.def.Topic != b.Partition.Topic {
		return ApplyResult{}, ErrStageMismatch
	}
	ok2 := ownerKey{b.Stage, b.Partition}
	if m.owners[ok2] != b.Epoch {
		return ApplyResult{}, ErrFenced
	}
	if m.FailBeforeCommit != nil {
		if err := m.FailBeforeCommit(b); err != nil {
			return ApplyResult{}, err
		}
	}
	part := b.Partition.Partition
	existing := map[Identity]string{}
	for _, id := range b.Identities() {
		if h, ok := m.inbox[inboxKey{id.TenantID, b.Stage, id.EventID}]; ok {
			existing[id] = h
		}
	}
	marks := map[string]window.Mark{}
	for _, t := range b.Tenants() {
		if mm := m.marks[markKey{b.Stage, part, t}]; mm != nil {
			marks[t] = mm.max
		}
	}
	p := MakePlan(&b, existing, marks, st.ended)

	// Stage window changes on copies; check ownership.
	staged := map[WindowKey]*Window{}
	created := map[string]int64{}
	for _, d := range p.Deltas {
		w := m.windows[d.Key]
		if w == nil {
			staged[d.Key] = &Window{Key: d.Key, End: d.End, Partition: part, EventType: d.EventType, Entity: d.Entity, Count: d.Count,
				Sum: new(big.Int).Set(d.Sum), Min: big.NewInt(d.Min), Max: big.NewInt(d.Max), Revision: 1}
			created[d.Key.TenantID]++
			continue
		}
		if w.Partition != part || w.FinalizedBy != "" {
			return ApplyResult{}, ErrOwnership
		}
		w = copyWindow(w)
		w.Count += d.Count
		w.Sum.Add(w.Sum, d.Sum)
		if big.NewInt(d.Min).Cmp(w.Min) < 0 {
			w.Min = big.NewInt(d.Min)
		}
		if big.NewInt(d.Max).Cmp(w.Max) > 0 {
			w.Max = big.NewInt(d.Max)
		}
		w.Revision++
		staged[d.Key] = w
	}
	// Finalize windows of the streams whose watermark advanced.
	finalized := map[string]int64{}
	consider := func(k WindowKey, w *Window) {
		mk, ok := p.Marks[k.TenantID]
		if !ok || k.Stage != b.Stage || w.Partition != part || w.FinalizedBy != "" || !b.Window.Final(k.Start, mk) {
			return
		}
		if _, isStaged := staged[k]; !isStaged {
			w = copyWindow(w)
		}
		w.FinalizedBy = FinalizedByWatermark
		staged[k] = w
		finalized[k.TenantID]++
	}
	for k, w := range m.windows {
		if _, ok := staged[k]; !ok {
			consider(k, w)
		}
	}
	for k, w := range staged {
		if w.FinalizedBy == "" {
			consider(k, w)
		}
	}
	// Limits are checked after finalization.
	open := map[string]int64{}
	for t := range p.Marks {
		cur := int64(0)
		if mm := m.marks[markKey{b.Stage, part, t}]; mm != nil {
			cur = mm.open
		}
		open[t] = cur + created[t] - finalized[t]
		if open[t] > b.MaxOpenWindows {
			return ApplyResult{}, ErrStateLimit
		}
	}

	// Commit point: everything below mutates.
	for _, c := range p.Applied {
		m.inbox[inboxKey{c.TenantID, b.Stage, c.EventID}] = c.SemanticHash
	}
	for _, cf := range p.Result.Conflicts {
		k := inboxKey{cf.TenantID, b.Stage, cf.EventID}
		if m.conflicts[k] == nil {
			m.conflicts[k] = map[string]bool{}
		}
		m.conflicts[k][cf.NewHash] = true
	}
	for k, w := range staged {
		m.windows[k] = w
	}
	for t, mk := range p.Marks {
		m.marks[markKey{b.Stage, part, t}] = &memMark{max: window.Mark{MaxEventTime: mk.MaxEventTime}, open: open[t]}
	}
	pr := m.progress[ok2]
	pr.NextOffset = max(pr.NextOffset, b.NextOffset)
	if p.MaxTime.After(pr.MaxEventTime) {
		pr.MaxEventTime = p.MaxTime
	}
	m.progress[ok2] = pr
	res := p.Result
	for _, n := range finalized {
		res.Finalized += int(n)
	}
	if m.FailAfterCommit != nil {
		if err := m.FailAfterCommit(b); err != nil {
			return ApplyResult{}, err // committed, but the caller sees a failure (ambiguous)
		}
	}
	return res, nil
}

// EndOfInput implements Store.
func (m *Memory) EndOfInput(_ context.Context, stage string) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st, ok := m.stages[stage]
	if !ok {
		return 0, ErrNotRegistered
	}
	st.ended = true
	var n int64
	for k, w := range m.windows {
		if k.Stage == stage && w.FinalizedBy == "" {
			w = copyWindow(w)
			w.FinalizedBy = FinalizedByEndOfInput
			m.windows[k] = w
			n++
		}
	}
	for k, mm := range m.marks {
		if k.stage == stage {
			mm.open = 0
		}
	}
	return n, nil
}

// Windows implements Store.
func (m *Memory) Windows(_ context.Context, stage, tenantID string, limit int) ([]Window, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.stages[stage]
	var out []Window
	for k, w := range m.windows {
		if k.Stage != stage || k.TenantID != tenantID {
			continue
		}
		cp := *copyWindow(w)
		switch {
		case cp.FinalizedBy != "":
			cp.Status = window.Final
		case st != nil:
			var mk window.Mark
			if mm := m.marks[markKey{stage, w.Partition, tenantID}]; mm != nil {
				mk = mm.max
			}
			mk.EndOfInput = st.ended
			cp.Status = st.def.Window.StatusOf(k.Start, mk)
		default:
			cp.Status = window.Open
		}
		out = append(out, cp)
	}
	sort.Slice(out, func(i, j int) bool { return lessKey(out[i].Key, out[j].Key) })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Watermarks implements Store.
func (m *Memory) Watermarks(_ context.Context, stage string) ([]StreamMark, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	ended := m.stages[stage] != nil && m.stages[stage].ended
	var out []StreamMark
	for k, mm := range m.marks {
		if k.stage == stage {
			mk := mm.max
			mk.EndOfInput = ended
			out = append(out, StreamMark{Partition: k.partition, TenantID: k.tenant, Mark: mk, OpenWindows: mm.open})
		}
	}
	sort.Slice(out, func(i, j int) bool {
		if out[i].Partition != out[j].Partition {
			return out[i].Partition < out[j].Partition
		}
		return out[i].TenantID < out[j].TenantID
	})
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
