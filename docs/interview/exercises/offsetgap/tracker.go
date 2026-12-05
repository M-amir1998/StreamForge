//go:build exercise

// Package offsetgap is an interview exercise, not production code. It holds
// a small commit-point tracker with a deliberate bug. The real tracker is
// internal/consumer/tracker.go; do not read it until you have found the bug
// yourself.
//
// The tracker answers one question for one partition: which offset may the
// consumer commit? Kafka's committed offset is the next offset to consume, so
// after records 10 and 11 are handled the commit point is 12.
//
// Records are registered in fetch order (strictly increasing offsets) and
// completed in any order, because several workers handle them concurrently.
package offsetgap

// Tracker computes the contiguous committable prefix of one partition.
// It is not safe for concurrent use; the caller holds a lock.
type Tracker struct {
	registered map[int64]bool // fetched offsets that are not committable yet
	done       map[int64]bool // registered offsets whose effect is durable
	last       int64          // last registered offset, -1 if none
	cursor     int64          // lowest offset not known to be complete
	next       int64          // commit point (next offset to consume), -1 if none
}

// New returns an empty tracker.
func New() *Tracker {
	return &Tracker{registered: map[int64]bool{}, done: map[int64]bool{}, last: -1, next: -1}
}

// Add registers a fetched offset. It returns false for an offset at or below
// the last registered one (a duplicate delivery).
func (t *Tracker) Add(off int64) bool {
	if off <= t.last {
		return false
	}
	if t.last == -1 {
		t.cursor = off // nothing before the first fetched record is ours to commit
	}
	t.last = off
	t.registered[off] = true
	return true
}

// Complete marks a registered offset as durably handled. Unknown offsets are
// ignored.
func (t *Tracker) Complete(off int64) {
	if !t.registered[off] {
		return
	}
	t.done[off] = true
	// Advance the commit point over the completed prefix.
	for t.done[t.cursor] {
		delete(t.done, t.cursor)
		delete(t.registered, t.cursor)
		t.cursor++
		t.next = t.cursor
	}
}

// Committable returns the offset to commit, or -1 if no prefix is complete.
func (t *Tracker) Committable() int64 { return t.next }

// Pending returns the number of registered offsets that are not committable yet.
func (t *Tracker) Pending() int { return len(t.registered) }
