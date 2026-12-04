package state

import (
	"context"
	"math/big"
	"slices"
	"sort"
	"sync"
	"time"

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
	inbox     map[inboxKey]memInbox
	conflicts map[inboxKey]map[string]bool
	windows   map[WindowKey]*Window
	marks     map[markKey]*memMark
	progress  map[ownerKey]Progress
	outbox    []*memOutbox
	outboxSeq int64
	// Now is the clock for outbox leases (default time.Now).
	Now func() time.Time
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

type memInbox struct {
	hash  string
	entry InboxEntry
}

type markKey struct {
	stage     string
	partition int32
	tenant    string
}

type memMark struct {
	max  window.Mark
	open int64
}

type memOutbox struct {
	row         OutboxRow
	stage       string
	leaseOwner  string
	leaseUntil  time.Time
	publishedAt time.Time
	parkedAt    time.Time
	lastErr     string
}

func (m *Memory) now() time.Time {
	if m.Now != nil {
		return m.Now()
	}
	return time.Now()
}

// NewMemory returns an empty fake store.
func NewMemory() *Memory {
	return &Memory{stages: map[string]*memStage{}, owners: map[ownerKey]int64{}, inbox: map[inboxKey]memInbox{},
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
	if m.owners[ownerKey{b.Stage, b.Partition}] != b.Epoch {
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
			existing[id] = h.hash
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
				Sum: new(big.Int).Set(d.Sum), Min: big.NewInt(d.Min), Max: big.NewInt(d.Max), Revision: d.Count}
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
		w.Revision = w.Count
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
		w.Revision = w.Count + 1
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
	// One outbox row per changed window, in key order; bounded backlog.
	ok2 := ownerKey{b.Stage, b.Partition}
	if m.progress[ok2].OutboxPending+int64(len(staged)) > b.MaxPendingOutbox {
		return ApplyResult{}, ErrOutboxFull
	}

	// Commit point: everything below mutates.
	for _, c := range p.Applied {
		m.inbox[inboxKey{c.TenantID, b.Stage, c.EventID}] = memInbox{hash: c.SemanticHash, entry: InboxEntry{EventID: c.EventID,
			EventTime: c.EventTime.UTC(), IngestedAt: c.IngestedAt.UTC(), ProcessedAt: m.now().UTC(), SourceTopic: b.Partition.Topic,
			SourcePartition: part, SourceOffset: c.Offset}}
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
	m.emit(b.Stage, staged)
	for t, mk := range p.Marks {
		m.marks[markKey{b.Stage, part, t}] = &memMark{max: window.Mark{MaxEventTime: mk.MaxEventTime}, open: open[t]}
	}
	pr := m.progress[ok2]
	pr.OutboxPending += int64(len(staged))
	pr.NextOffset = max(pr.NextOffset, b.NextOffset)
	if p.MaxTime.After(pr.MaxEventTime) {
		pr.MaxEventTime = p.MaxTime
	}
	m.progress[ok2] = pr
	res := p.Result
	res.Emitted = len(staged)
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
	changed := map[WindowKey]*Window{}
	for k, w := range m.windows {
		if k.Stage == stage && w.FinalizedBy == "" {
			w = copyWindow(w)
			w.FinalizedBy = FinalizedByEndOfInput
			w.Revision = w.Count + 1
			m.windows[k] = w
			changed[k] = w
			if w.Partition >= 0 {
				ok := ownerKey{stage, broker.TopicPartition{Topic: st.def.Topic, Partition: w.Partition}}
				pr := m.progress[ok]
				pr.OutboxPending++
				m.progress[ok] = pr
			}
		}
	}
	m.emit(stage, changed)
	n := int64(len(changed))
	for k, mm := range m.marks {
		if k.stage == stage {
			mm.open = 0
		}
	}
	return n, nil
}

// Tenants returns the tenants that have windows in stage, sorted.
func (m *Memory) Tenants(_ context.Context, stage string) ([]string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	seen := map[string]bool{}
	var out []string
	for k := range m.windows {
		if k.Stage == stage && !seen[k.TenantID] {
			seen[k.TenantID] = true
			out = append(out, k.TenantID)
		}
	}
	sort.Strings(out)
	return out, nil
}

// StageDef returns a registered stage's definition (ErrNotRegistered if
// none).
func (m *Memory) StageDef(_ context.Context, stage string) (StageDef, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	st := m.stages[stage]
	if st == nil {
		return StageDef{}, ErrNotRegistered
	}
	return st.def, nil
}

// WindowsAfter returns a tenant's windows in key order, strictly after the
// key after (nil: from the beginning).
func (m *Memory) WindowsAfter(ctx context.Context, stage, tenantID string, after *WindowKey, limit int) ([]Window, error) {
	all, err := m.Windows(ctx, stage, tenantID, 0)
	if err != nil {
		return nil, err
	}
	var from WindowKey
	if after != nil {
		from = *after
		from.TenantID = tenantID // the cursor orders within the tenant
	}
	out := all[:0]
	for _, w := range all {
		if after == nil || lessKey(from, w.Key) {
			out = append(out, w)
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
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

// Events returns a tenant's applied identities of a stage in event ID
// order (byte order), strictly after the ID after ("" starts at the
// beginning).
func (m *Memory) Events(_ context.Context, stage, tenantID, after string, limit int) ([]InboxEntry, error) {
	m.mu.Lock()
	var out []InboxEntry
	for k, v := range m.inbox {
		if k.stage == stage && k.tenant == tenantID && k.eventID > after {
			out = append(out, v.entry)
		}
	}
	m.mu.Unlock()
	sort.Slice(out, func(i, j int) bool { return out[i].EventID < out[j].EventID })
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// Lookup reports which of ids a tenant's stage applied, and which were
// also seen with conflicting content. Both results are sorted.
func (m *Memory) Lookup(_ context.Context, stage, tenantID string, ids []string) (applied, conflicted []string, err error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		k := inboxKey{tenantID, stage, id}
		if _, ok := m.inbox[k]; ok {
			applied = append(applied, id)
		}
		if len(m.conflicts[k]) > 0 {
			conflicted = append(conflicted, id)
		}
	}
	sort.Strings(applied)
	sort.Strings(conflicted)
	return slices.Compact(applied), slices.Compact(conflicted), nil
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

// emit appends one outbox snapshot per changed window, in key order.
// Called with the lock held.
func (m *Memory) emit(stage string, changed map[WindowKey]*Window) {
	keys := make([]WindowKey, 0, len(changed))
	for k := range changed {
		keys = append(keys, k)
	}
	sort.Slice(keys, func(i, j int) bool { return lessKey(keys[i], keys[j]) })
	now := m.now()
	for _, k := range keys {
		snap := *copyWindow(changed[k])
		snap.Status = ""
		if snap.FinalizedBy != "" {
			snap.Status = window.Final
		}
		m.outboxSeq++
		m.outbox = append(m.outbox, &memOutbox{row: OutboxRow{ID: m.outboxSeq, Window: snap, CreatedAt: now}, stage: stage})
	}
}

func cloneRow(r OutboxRow) OutboxRow {
	r.Window = *copyWindow(&r.Window)
	return r
}

// Claim implements Outbox.
func (m *Memory) Claim(ctx context.Context, owner string, limit int, lease time.Duration) ([]OutboxRow, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	var out []OutboxRow
	for _, o := range m.outbox {
		if len(out) >= limit {
			break
		}
		if !o.publishedAt.IsZero() || !o.parkedAt.IsZero() || (o.leaseOwner != "" && now.Before(o.leaseUntil)) {
			continue
		}
		o.leaseOwner, o.leaseUntil = owner, now.Add(lease)
		o.row.Attempts++
		out = append(out, cloneRow(o.row))
	}
	return out, nil
}

func (m *Memory) find(id int64) *memOutbox {
	i := sort.Search(len(m.outbox), func(i int) bool { return m.outbox[i].row.ID >= id })
	if i < len(m.outbox) && m.outbox[i].row.ID == id {
		return m.outbox[i]
	}
	return nil
}

// MarkPublished implements Outbox.
func (m *Memory) MarkPublished(ctx context.Context, ids []int64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.now()
	for _, id := range ids {
		o := m.find(id)
		if o == nil || !o.publishedAt.IsZero() {
			continue
		}
		o.publishedAt, o.leaseOwner = now, ""
		if p := o.row.Window.Partition; p >= 0 {
			ok := ownerKey{o.stage, broker.TopicPartition{Topic: m.stages[o.stage].def.Topic, Partition: p}}
			pr := m.progress[ok]
			pr.OutboxPending--
			m.progress[ok] = pr
		}
	}
	return nil
}

// Release implements Outbox.
func (m *Memory) Release(_ context.Context, owner string, ids []int64) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, id := range ids {
		if o := m.find(id); o != nil && o.leaseOwner == owner {
			o.leaseOwner, o.leaseUntil = "", time.Time{}
		}
	}
	return nil
}

// Park implements Outbox.
func (m *Memory) Park(_ context.Context, id int64, reason string) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	if o := m.find(id); o != nil && o.publishedAt.IsZero() {
		o.parkedAt, o.lastErr, o.leaseOwner = m.now(), reason, ""
	}
	return nil
}

// Prune implements Outbox.
func (m *Memory) Prune(_ context.Context, olderThan time.Duration, limit int) (int64, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	cut := m.now().Add(-olderThan)
	kept := m.outbox[:0]
	var n int64
	for _, o := range m.outbox {
		if n < int64(limit) && !o.publishedAt.IsZero() && o.publishedAt.Before(cut) {
			n++
			continue
		}
		kept = append(kept, o)
	}
	m.outbox = kept
	return n, nil
}

// OutboxStats implements Outbox.
func (m *Memory) OutboxStats(context.Context) (OutboxStats, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	var s OutboxStats
	for _, o := range m.outbox {
		if !o.publishedAt.IsZero() {
			continue
		}
		s.Pending++
		if !o.parkedAt.IsZero() {
			s.Parked++
		}
		if s.OldestPending.IsZero() || o.row.CreatedAt.Before(s.OldestPending) {
			s.OldestPending = o.row.CreatedAt
		}
	}
	return s, nil
}

// Close implements Store.
func (m *Memory) Close() {}

var (
	_ Store  = (*Memory)(nil)
	_ Outbox = (*Memory)(nil)
)
