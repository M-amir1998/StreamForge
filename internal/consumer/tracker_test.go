package consumer

import (
	"math/rand/v2"
	"testing"
	"time"
)

func TestTrackerContiguousPrefix(t *testing.T) {
	tr := newTracker()
	if tr.committable() != -1 {
		t.Fatal("empty tracker committable")
	}
	for _, o := range []int64{10, 11, 13, 20} { // gaps are legal Kafka offsets
		if !tr.add(o, time.Time{}) {
			t.Fatalf("add %d", o)
		}
	}
	if tr.add(13, time.Time{}) || tr.add(5, time.Time{}) {
		t.Fatal("duplicate or older offset accepted")
	}
	tr.complete(11)
	if tr.committable() != -1 {
		t.Fatal("committed past an incomplete offset")
	}
	tr.complete(10)
	if tr.committable() != 12 {
		t.Fatalf("got %d want 12", tr.committable())
	}
	tr.complete(20)
	if tr.committable() != 12 {
		t.Fatal("skipped 13")
	}
	tr.complete(13)
	if tr.committable() != 21 || tr.pending() != 0 {
		t.Fatalf("got %d pending %d", tr.committable(), tr.pending())
	}
	tr.complete(13) // idempotent after compaction
	tr.complete(99) // unknown offsets are ignored
	if tr.committable() != 21 {
		t.Fatal("changed by repeated/unknown completion")
	}
}

// Property: for random completion orders the commit point always equals one
// past the largest offset whose whole prefix is complete.
func TestTrackerRandomOrder(t *testing.T) {
	rng := rand.New(rand.NewPCG(1, 2))
	for round := range 50 {
		tr := newTracker()
		n := 3000 + round
		offs := make([]int64, n)
		var o int64
		for i := range offs {
			o += 1 + int64(rng.IntN(3))
			offs[i] = o
			tr.add(o, time.Time{})
		}
		done := make([]bool, n)
		k, want := 0, int64(-1)
		for _, i := range rng.Perm(n) {
			tr.complete(offs[i])
			done[i] = true
			for k < n && done[k] {
				want = offs[k] + 1
				k++
			}
			if got := tr.committable(); got != want {
				t.Fatalf("round %d: got %d want %d", round, got, want)
			}
		}
		if tr.committable() != offs[n-1]+1 || tr.pending() != 0 {
			t.Fatal("not fully committed")
		}
	}
}
