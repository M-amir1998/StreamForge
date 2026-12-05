//go:build exercise

package offsetgap

import (
	"math/rand/v2"
	"testing"
)

// Consecutive offsets: passes even with the bug.
func TestConsecutiveOffsets(t *testing.T) {
	tr := New()
	for o := int64(0); o < 5; o++ {
		tr.Add(o)
	}
	tr.Complete(1)
	if got := tr.Committable(); got != -1 {
		t.Fatalf("committable %d before offset 0 completed; want -1", got)
	}
	for _, o := range []int64{0, 3, 2, 4} {
		tr.Complete(o)
	}
	if got := tr.Committable(); got != 5 {
		t.Fatalf("committable %d; want 5", got)
	}
}

// Kafka offsets are not always consecutive: compaction removes records and
// transaction markers occupy offsets that are never delivered. Here offset 12
// never arrives.
func TestOffsetGap(t *testing.T) {
	tr := New()
	for _, o := range []int64{10, 11, 13, 14} {
		if !tr.Add(o) {
			t.Fatalf("add %d refused", o)
		}
	}
	for _, o := range []int64{13, 10, 14, 11} {
		tr.Complete(o)
	}
	if got := tr.Committable(); got != 15 {
		t.Fatalf("committable %d after completing every fetched record; want 15 (pending %d)", got, tr.Pending())
	}
	if p := tr.Pending(); p != 0 {
		t.Fatalf("pending %d; want 0", p)
	}
}

// A gap right after a fully committed prefix: the next fetch starts at 5,
// not at the old commit point 3.
func TestGapAfterADrainedPrefix(t *testing.T) {
	tr := New()
	tr.Add(1)
	tr.Add(2)
	tr.Complete(1)
	tr.Complete(2)
	if got := tr.Committable(); got != 3 {
		t.Fatalf("committable %d; want 3", got)
	}
	tr.Add(5)
	tr.Add(6)
	tr.Complete(6)
	tr.Complete(5)
	if got := tr.Committable(); got != 7 {
		t.Fatalf("committable %d; want 7", got)
	}
}

// Safety: never commit past a record that is not complete, gaps or not.
// A "fix" that commits max(completed)+1 fails here.
func TestNeverCommitsPastAnIncompleteRecord(t *testing.T) {
	tr := New()
	for _, o := range []int64{10, 11, 13, 14} {
		tr.Add(o)
	}
	tr.Complete(10)
	tr.Complete(14)
	if got := tr.Committable(); got != 11 {
		t.Fatalf("committable %d; want 11 (11 and 13 are not complete)", got)
	}
}

// Property: for random gaps and completion orders, the commit point is one
// past the last offset of the longest completed prefix.
func TestRandomGapsAndOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for round := range 20 {
		tr := New()
		n := 500 + round
		offs := make([]int64, n)
		var o int64
		for i := range offs {
			o += 1 + int64(rng.IntN(3)) // gaps of 0, 1 or 2 offsets
			offs[i] = o
			tr.Add(o)
		}
		done := make([]bool, n)
		k, want := 0, int64(-1)
		for _, i := range rng.Perm(n) {
			tr.Complete(offs[i])
			done[i] = true
			for k < n && done[k] {
				want = offs[k] + 1
				k++
			}
			if got := tr.Committable(); got != want {
				t.Fatalf("round %d: committable %d; want %d", round, got, want)
			}
		}
	}
}
