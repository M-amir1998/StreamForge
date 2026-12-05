# Exercise 1: fix an offset-gap bug

**Goal.** Find and fix the bug in a small commit-point tracker, then explain what it would do to a running
consumer.

**Fixture.** [`offsetgap/tracker.go`](offsetgap/tracker.go) and its tests. It is a standalone copy of the idea
behind `tracker` in [`internal/consumer/tracker.go`](../../../internal/consumer/tracker.go), with a deliberate
bug. Do not open the real tracker until you have a fix.

## Background

- Several lanes handle the records of one partition concurrently, so records complete out of order.
- The consumer may commit offset *N* only when every fetched record below *N* is durably handled. This is
  the *contiguous prefix* rule (`Runtime.commit` in
  [`internal/consumer/runtime.go`](../../../internal/consumer/runtime.go)).
- Kafka's committed offset means "next record to consume", so the commit point is one past the last
  completed record.

## Steps

1. Run the tests and read the failures.

   ```bash
   source scripts/env.sh
   go test -tags exercise -count=1 ./docs/interview/exercises/offsetgap/
   ```

   Output before the fix:

   ```text
   --- FAIL: TestOffsetGap (0.00s)
       tracker_test.go:42: committable 12 after completing every fetched record; want 15 (pending 2)
   --- FAIL: TestGapAfterADrainedPrefix (0.00s)
       tracker_test.go:65: committable 3; want 7
   --- FAIL: TestRandomGapsAndOrder (0.00s)
       tracker_test.go:107: round 0: committable 4; want 6
   FAIL
   ```

2. Find the assumption in `Tracker.Complete` that the failing inputs break.
3. Describe the production symptom before you fix anything: what would an operator see on `/status`, on the
   lag dashboard and in the commit metrics?
4. Fix the tracker. All five tests must pass, including `TestNeverCommitsPastAnIncompleteRecord`, which
   catches the tempting wrong fix.
5. Compare your fix with `tracker.complete` in the real code. It uses binary search over a window and compacts
   the slice. Why does it need compaction?

## Verify

```bash
go test -tags exercise -count=1 -v ./docs/interview/exercises/offsetgap/
go test -count=1 -run Tracker -v ./internal/consumer/    # the real tracker's tests
```

<details>
<summary>Hint 1</summary>

Offset 12 is never fetched in `TestOffsetGap`. Compaction removes records, and transaction markers occupy
offsets that are never delivered. Which line assumes the next record is at `cursor + 1`?

</details>

<details>
<summary>Hint 2</summary>

Skipping "unregistered" offsets inside the loop is a half-fix: it breaks when the gap comes right after a
fully drained prefix (`TestGapAfterADrainedPrefix`), because the cursor then sits on an offset that will
never be registered. Walk the offsets you actually registered, in order.

</details>

<details>
<summary>Production symptom</summary>

The commit point stops at the first gap and never moves again for that partition session:

- `/status` shows `committable` stuck and `pending` growing until it reaches `high_watermark`; then the
  partition shows `paused: true`.
- Consumer lag for that partition grows without bound while other partitions are fine.
- Nothing is lost and nothing is skipped: the failure is a stall. After a restart the same records are
  redelivered (at-least-once) and the stall comes back at the same gap.

The opposite bug, committing `max(completed) + 1`, is worse: it commits past a record that is still being
handled. If the process then crashes, that record is never redelivered. That is silent loss.

</details>

<details>
<summary>Solution (verified against the five tests)</summary>

Keep the registered offsets in fetch order and walk them, never `offset + 1`:

```go
//go:build exercise

package offsetgap

// Tracker computes the contiguous committable prefix of one partition.
type Tracker struct {
	offs []int64        // registered offsets in fetch order (increasing, maybe with gaps)
	done map[int64]bool // completed offsets at or after head
	head int            // index in offs of the first offset that is not committable
	last int64          // last registered offset, -1 if none
	next int64          // commit point, -1 if none
}

// New returns an empty tracker.
func New() *Tracker { return &Tracker{done: map[int64]bool{}, last: -1, next: -1} }

// Add registers a fetched offset; false for a duplicate or older offset.
func (t *Tracker) Add(off int64) bool {
	if off <= t.last {
		return false
	}
	t.last = off
	t.offs = append(t.offs, off)
	return true
}

// Complete marks a registered offset as durably handled.
func (t *Tracker) Complete(off int64) {
	if off > t.last {
		return // never registered
	}
	t.done[off] = true
	// Walk the registered offsets, not off+1: a gap is simply not in offs.
	for t.head < len(t.offs) && t.done[t.offs[t.head]] {
		delete(t.done, t.offs[t.head])
		t.next = t.offs[t.head] + 1
		t.head++
	}
}

// Committable returns the offset to commit, or -1.
func (t *Tracker) Committable() int64 { return t.next }

// Pending returns the number of registered offsets that are not committable yet.
func (t *Tracker) Pending() int { return len(t.offs) - t.head }
```

Two weaknesses remain, and the real tracker handles both:

- `offs` grows forever. The real tracker copies the live window to the front once the consumed head
  dominates the slice.
- `Complete` of an offset that was never registered, but is below `last`, leaves an entry in `done`. The
  real tracker binary-searches the live window and ignores unknown offsets.

</details>

## Follow-up questions

- Why does the runtime never drop a record of an owned partition, even when it looks safe to? (Read the
  comment on `Runtime.dispatch`. There is no seek: a skipped record is lost once a later offset is committed.)
- Why are commits serialized by `commitMu` in `Runtime.commit`? What could go wrong with two concurrent
  commits for the same partition?
