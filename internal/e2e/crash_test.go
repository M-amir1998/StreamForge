package e2e

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Crash points of a processor member, each followed by a takeover from the
// last committed offsets. Invariants for every case: every input event has a
// normalized output (nothing lost), and the commit never passed an event
// whose effect was not written. Duplicates are expected exactly where the
// at-least-once contract allows them.
func TestCrashPoints(t *testing.T) {
	const n = 400
	cases := []struct {
		name string
		// gate freezes the first member at the crash point for target.
		before bool
		// wantDup: target's normalized output must appear twice.
		wantDup bool
	}{
		{name: "before_effect", before: true, wantDup: false},
		{name: "after_effect_before_commit", before: false, wantDup: true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			b := newBroker(t, 2)
			ids := rawEvents(t, b, tc.name, n, 0)
			target := ids[n/2]
			frozen := make(chan struct{})
			var once sync.Once
			hook := func(ctx context.Context, recs []*broker.Record) {
				if containsEvent(recs, target) {
					once.Do(func() { close(frozen) })
					<-ctx.Done() // the process is stuck here until it dies
				}
			}
			gp := &gatedProducer{inner: b.Producer()}
			if tc.before {
				gp.before = hook
			} else {
				gp.after = hook
			}
			m1 := startMember(t, b, memberOpts{producer: gp})
			select {
			case <-frozen:
			case <-time.After(10 * time.Second):
				t.Fatal("crash point not reached")
			}
			m1.crash(t, b)
			m2 := startMember(t, b, memberOpts{})
			waitFor(t, "takeover committed everything", 15*time.Second, allCommitted(b, 2))
			m2.stop(t, true)

			got := normalizedIDs(t, b)
			for _, id := range ids {
				if got[id] == 0 {
					t.Fatalf("event %s lost", id)
				}
			}
			if tc.wantDup && got[target] < 2 {
				t.Fatalf("target written %d times; expected the crashed member's write plus the takeover's", got[target])
			}
			if !tc.wantDup && got[target] != 1 {
				t.Fatalf("target written %d times, want 1", got[target])
			}
		})
	}
}

// Crash after the target's offset was committed: the takeover starts after
// it, so it is not processed again.
func TestCrashAfterCommit(t *testing.T) {
	const n = 400
	b := newBroker(t, 2)
	ids := rawEvents(t, b, "after-commit", n, 0)
	m1 := startMember(t, b, memberOpts{})
	waitFor(t, "first member committed everything", 10*time.Second, allCommitted(b, 2))
	m1.crash(t, b)
	more := rawEvents(t, b, "after-commit-more", 100, 0)
	m2 := startMember(t, b, memberOpts{})
	waitFor(t, "takeover committed everything", 10*time.Second, allCommitted(b, 2))
	m2.stop(t, true)
	got := normalizedIDs(t, b)
	for _, id := range append(ids, more...) {
		if got[id] != 1 {
			t.Fatalf("event %s written %d times, want exactly 1", id, got[id])
		}
	}
	if len(b.AllRecords(topics.DLQ)) != 0 {
		t.Fatal("unexpected dead letters")
	}
}
