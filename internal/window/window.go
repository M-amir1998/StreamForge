// Package window defines StreamForge's event-time window model: window
// assignment (tumbling and sliding), watermarks with bounded disorder, and
// the finality rule that decides whether an event is late. It is pure and
// deterministic: no clocks, no I/O.
//
// Definitions:
//   - A window is the half-open interval [start, start+Size). Window starts
//     are multiples of Slide since the Unix epoch (UTC). Slide == Size gives
//     tumbling windows; Slide < Size (Size a multiple of Slide) gives sliding
//     (hopping) windows, and every instant belongs to exactly Size/Slide
//     windows.
//   - The watermark of a stream is (max event time seen) − OutOfOrder. It
//     never decreases because the maximum never decreases. Before the first
//     event there is no watermark and nothing is final.
//   - A window is final once watermark ≥ end + Lateness (or the stream was
//     declared complete with end of input). Final windows never change again.
//     Between end ≤ watermark and finality the window is "closed": its
//     on-time result is complete, but late events may still update it.
//
// Timestamps before 1970-01-01 are not supported by StreamForge (contracts
// reject them); the arithmetic here still floors correctly for them.
package window

import (
	"errors"
	"fmt"
	"time"
)

// MaxOverlap bounds Size/Slide: the number of windows one event updates.
const MaxOverlap = 60

// Spec is a window definition. A stage has exactly one Spec for its lifetime.
type Spec struct {
	Size       time.Duration
	Slide      time.Duration
	OutOfOrder time.Duration // bounded disorder subtracted from the max event time
	Lateness   time.Duration // how long after the watermark passes the end a window still accepts updates
}

// Tumbling returns a tumbling window spec.
func Tumbling(size, outOfOrder, lateness time.Duration) Spec {
	return Spec{Size: size, Slide: size, OutOfOrder: outOfOrder, Lateness: lateness}
}

// Validate checks the spec.
func (s Spec) Validate() error {
	switch {
	case s.Size < time.Second || s.Size > 7*24*time.Hour || s.Size%time.Second != 0:
		return errors.New("window: size must be whole seconds in [1s,7d]")
	case s.Slide < time.Second || s.Slide > s.Size || s.Slide%time.Second != 0:
		return errors.New("window: slide must be whole seconds in [1s,size]")
	case s.Size%s.Slide != 0:
		return errors.New("window: size must be a multiple of slide")
	case s.Size/s.Slide > MaxOverlap:
		return fmt.Errorf("window: size/slide must be at most %d", MaxOverlap)
	case s.OutOfOrder < 0 || s.OutOfOrder > 24*time.Hour || s.OutOfOrder%time.Millisecond != 0:
		return errors.New("window: out_of_order must be whole milliseconds in [0,24h]")
	case s.Lateness < 0 || s.Lateness > 7*24*time.Hour || s.Lateness%time.Millisecond != 0:
		return errors.New("window: lateness must be whole milliseconds in [0,7d]")
	}
	return nil
}

// Overlap is the number of windows containing any instant.
func (s Spec) Overlap() int { return int(s.Size / s.Slide) }

// IsTumbling reports Slide == Size.
func (s Spec) IsTumbling() bool { return s.Slide == s.Size }

func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
}

// Starts returns the starts of every window containing t, in ascending order.
func (s Spec) Starts(t time.Time) []time.Time {
	us, slide, size := t.UnixMicro(), s.Slide.Microseconds(), s.Size.Microseconds()
	last := floorDiv(us, slide) * slide // latest window start <= t
	n := s.Overlap()
	out := make([]time.Time, 0, n)
	for k := n - 1; k >= 0; k-- {
		start := last - int64(k)*slide
		if start+size > us { // t < end
			out = append(out, time.UnixMicro(start).UTC())
		}
	}
	return out
}

// End returns the exclusive end of the window starting at start.
func (s Spec) End(start time.Time) time.Time { return start.Add(s.Size) }

// Mark is the watermark state of one stream (partition × tenant).
type Mark struct {
	MaxEventTime time.Time // zero until the first applied event
	EndOfInput   bool      // the stream was declared complete: every window is final
}

// Watermark returns the watermark and whether one exists yet.
func (s Spec) Watermark(m Mark) (time.Time, bool) {
	if m.MaxEventTime.IsZero() {
		return time.Time{}, false
	}
	return m.MaxEventTime.Add(-s.OutOfOrder), true
}

// Advance returns m after observing an applied event at t.
func (m Mark) Advance(t time.Time) Mark {
	if t.After(m.MaxEventTime) {
		m.MaxEventTime = t
	}
	return m
}

// Final reports whether the window starting at start is final under m.
func (s Spec) Final(start time.Time, m Mark) bool {
	if m.EndOfInput {
		return true
	}
	wm, ok := s.Watermark(m)
	return ok && !wm.Before(s.End(start).Add(s.Lateness))
}

// Closed reports whether the watermark has passed the window's end (its
// on-time result is complete; it may still take late updates until final).
func (s Spec) Closed(start time.Time, m Mark) bool {
	if m.EndOfInput {
		return true
	}
	wm, ok := s.Watermark(m)
	return ok && !wm.Before(s.End(start))
}

// Status of a window.
type Status string

// Window statuses.
const (
	Open   Status = "open"   // watermark before the end: more on-time events expected
	Closed Status = "closed" // on-time result complete; late updates still possible
	Final  Status = "final"  // never changes again
)

// StatusOf returns the status of the window starting at start under m.
func (s Spec) StatusOf(start time.Time, m Mark) Status {
	switch {
	case s.Final(start, m):
		return Final
	case s.Closed(start, m):
		return Closed
	default:
		return Open
	}
}

// Decision is the outcome for one event.
type Decision struct {
	Apply   []time.Time // window starts the event updates (not final)
	Dropped int         // windows that were already final (late for them)
}

// Late reports whether the event updates no window at all.
func (d Decision) Late() bool { return len(d.Apply) == 0 }

// Decide judges an event at t against the stream's current mark. An event
// updates every window containing it that is not final; it is late only if
// all of them are final (it is then not applied anywhere).
func (s Spec) Decide(t time.Time, m Mark) Decision {
	var d Decision
	for _, st := range s.Starts(t) {
		if s.Final(st, m) {
			d.Dropped++
			continue
		}
		d.Apply = append(d.Apply, st)
	}
	return d
}
