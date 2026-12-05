//go:build exercise

package racehunt

import (
	"testing"
	"time"
)

// Every offset is handled once, even though every 10th offset fails twice
// first; an operator polls Status the whole time.
func TestStatusWhileRunning(t *testing.T) {
	offs := make([]int64, 2000)
	for i := range offs {
		offs[i] = int64(i)
	}
	failures := map[int64]int{}
	l := NewLane(offs, func(off int64) error {
		if off%10 == 0 && failures[off] < 2 { // only Run's goroutine touches failures
			failures[off]++
			return ErrTransient
		}
		return nil
	})
	go l.Run()

	polls := 0
	timeout := time.After(10 * time.Second)
	for running := true; running; {
		select {
		case <-l.Done():
			running = false
		case <-timeout:
			t.Fatal("lane did not finish")
		default:
			st := l.Status()
			if st.Handled > len(offs) || st.Attempts > 2 {
				t.Fatalf("impossible status %+v", st)
			}
			polls++
		}
	}
	st := l.Status()
	if st.Handled != len(offs) || st.Queued != 0 || st.Last != int64(len(offs)-1) || st.Attempts != 0 {
		t.Fatalf("final status %+v", st)
	}
	t.Logf("handled %d offsets, %d status polls", st.Handled, polls)
}
