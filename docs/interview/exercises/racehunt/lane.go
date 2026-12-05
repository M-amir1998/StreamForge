//go:build exercise

// Package racehunt is an interview exercise, not production code. It holds a
// deliberate data race. The tests pass without the race detector; run them
// with -race to find it.
//
// Lane is a cut-down version of one lane of the consumer runtime
// (internal/consumer/runtime.go, Runtime.lane and Runtime.Status): a worker
// goroutine handles queued offsets and records progress and failure state,
// while an operator endpoint reads a status snapshot at any time.
package racehunt

import (
	"errors"
	"sync"
)

// Status is a point-in-time view of a lane.
type Status struct {
	Queued   int
	Handled  int
	Attempts int   // attempts of the record that is failing now, 0 if none
	Last     int64 // last handled offset, -1 if none
}

// Lane handles offsets one at a time. Handle may fail; a failed offset is
// retried until it succeeds.
type Lane struct {
	Handle func(off int64) error

	mu       sync.Mutex
	queue    []int64
	handled  int
	attempts int
	last     int64
	done     chan struct{}
}

// NewLane returns a lane for the given offsets. Call Run to start it.
func NewLane(offsets []int64, handle func(int64) error) *Lane {
	return &Lane{Handle: handle, queue: append([]int64(nil), offsets...), last: -1, done: make(chan struct{})}
}

// Run handles every queued offset, then closes Done. It is the only writer
// of the lane's state.
func (l *Lane) Run() {
	defer close(l.done)
	for {
		l.mu.Lock()
		if len(l.queue) == 0 {
			l.mu.Unlock()
			return
		}
		off := l.queue[0]
		l.queue = l.queue[1:]
		l.mu.Unlock()

		for attempt := 1; ; attempt++ {
			err := l.Handle(off)
			if err == nil {
				break
			}
			l.attempts = attempt
		}
		l.attempts = 0
		l.handled++
		l.last = off
	}
}

// Done is closed when Run has handled every offset.
func (l *Lane) Done() <-chan struct{} { return l.done }

// Status returns a snapshot. It may be called from any goroutine.
func (l *Lane) Status() Status {
	l.mu.Lock()
	defer l.mu.Unlock()
	return Status{Queued: len(l.queue), Handled: l.handled, Attempts: l.attempts, Last: l.last}
}

// ErrTransient is what the test handler returns for a failing attempt.
var ErrTransient = errors.New("transient failure")
