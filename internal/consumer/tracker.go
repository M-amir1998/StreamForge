package consumer

import (
	"sort"
	"time"
)

// tracker computes the contiguous committable prefix of one partition
// session. Offsets are registered in dispatch order (strictly increasing,
// not necessarily consecutive: Kafka offsets may have gaps from compaction
// or transaction markers) and completed in any order. The commit point is
// one past the last offset of the longest fully-completed prefix.
//
// Memory is bounded by the number of dispatched-but-uncommittable offsets,
// which the runtime bounds with its queue watermarks.
type tracker struct {
	offs []int64 // pending window, increasing
	done []bool
	at   []time.Time // dispatch time per entry
	head int         // first pending index in offs/done
	last int64       // last registered offset, -1 if none
	next int64       // commit point (offset+1 of last contiguous completion), -1 if none
}

func newTracker() *tracker { return &tracker{last: -1, next: -1} }

// add registers a dispatched offset. It returns false for an offset at or
// below the last registered one (a duplicate delivery within the session).
func (t *tracker) add(off int64, now time.Time) bool {
	if off <= t.last {
		return false
	}
	t.last = off
	t.offs = append(t.offs, off)
	t.done = append(t.done, false)
	t.at = append(t.at, now)
	return true
}

// oldest returns the dispatch time of the oldest not-yet-committable record.
func (t *tracker) oldest() (time.Time, bool) {
	if t.head == len(t.offs) {
		return time.Time{}, false
	}
	return t.at[t.head], true
}

// complete marks a registered offset as durably handled.
func (t *tracker) complete(off int64) {
	w := t.offs[t.head:]
	i := sort.Search(len(w), func(i int) bool { return w[i] >= off })
	if i == len(w) || w[i] != off {
		return // already compacted (completed earlier) or never registered
	}
	t.done[t.head+i] = true
	for t.head < len(t.offs) && t.done[t.head] {
		t.next = t.offs[t.head] + 1
		t.head++
	}
	// Compact once the consumed head dominates the slice.
	if t.head > 1024 && t.head*2 > len(t.offs) {
		n := copy(t.offs, t.offs[t.head:])
		copy(t.done, t.done[t.head:])
		copy(t.at, t.at[t.head:])
		t.offs, t.done, t.at, t.head = t.offs[:n], t.done[:n], t.at[:n], 0
	}
}

// committable returns the next offset to commit, or -1 if nothing completed.
func (t *tracker) committable() int64 { return t.next }

// pending returns the number of registered, not yet committable offsets.
func (t *tracker) pending() int { return len(t.offs) - t.head }
