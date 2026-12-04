package window

import (
	"math/rand/v2"
	"testing"
	"time"
)

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func TestValidate(t *testing.T) {
	ok := []Spec{Tumbling(time.Minute, 0, 0), {Size: time.Hour, Slide: time.Minute, OutOfOrder: time.Second, Lateness: time.Hour}}
	for _, s := range ok {
		if err := s.Validate(); err != nil {
			t.Fatalf("%+v: %v", s, err)
		}
	}
	bad := []Spec{
		{Size: 0, Slide: 0},
		{Size: 90 * time.Second, Slide: 60 * time.Second},   // not a multiple
		{Size: time.Minute, Slide: 2 * time.Minute},         // slide > size
		{Size: 2 * time.Hour, Slide: time.Minute},           // overlap 120
		{Size: 1500 * time.Millisecond, Slide: time.Second}, // fractional
		{Size: time.Minute, Slide: time.Minute, OutOfOrder: -1},
		{Size: time.Minute, Slide: time.Minute, Lateness: 8 * 24 * time.Hour},
		{Size: time.Minute, Slide: time.Minute, OutOfOrder: time.Microsecond},
	}
	for _, s := range bad {
		if s.Validate() == nil {
			t.Fatalf("%+v accepted", s)
		}
	}
}

// bruteStarts finds windows containing t by scanning every candidate start.
func bruteStarts(s Spec, t time.Time) []time.Time {
	var out []time.Time
	slide := s.Slide.Microseconds()
	us := t.UnixMicro()
	from := (us/slide - int64(s.Overlap()) - 2) * slide
	for st := from; st <= us+slide; st += slide {
		if st <= us && us < st+s.Size.Microseconds() {
			out = append(out, time.UnixMicro(st).UTC())
		}
	}
	return out
}

func TestStartsMatchesBruteForce(t *testing.T) {
	specs := []Spec{Tumbling(time.Minute, 0, 0), {Size: time.Hour, Slide: 5 * time.Minute}, {Size: 10 * time.Second, Slide: time.Second}, {Size: 7 * time.Second, Slide: 7 * time.Second}}
	r := rand.New(rand.NewPCG(1, 2))
	for _, s := range specs {
		for range 2000 {
			// include pre-epoch instants: the arithmetic must floor correctly
			at := time.UnixMicro(r.Int64N(4e15) - 1e15)
			got, want := s.Starts(at), bruteStarts(s, at)
			if len(got) != s.Overlap() || len(got) != len(want) {
				t.Fatalf("%+v at %v: %v vs %v", s, at, got, want)
			}
			for i := range got {
				if !got[i].Equal(want[i]) {
					t.Fatalf("%+v at %v: %v vs %v", s, at, got, want)
				}
			}
		}
	}
}

func TestExactBoundaries(t *testing.T) {
	s := Spec{Size: 10 * time.Second, Slide: 5 * time.Second}
	// t exactly on a slide boundary belongs to the window starting there, not the one ending there.
	got := s.Starts(t0)
	if len(got) != 2 || !got[0].Equal(t0.Add(-5*time.Second)) || !got[1].Equal(t0) {
		t.Fatalf("boundary: %v", got)
	}
	got = s.Starts(t0.Add(-time.Microsecond))
	if len(got) != 2 || !got[0].Equal(t0.Add(-10*time.Second)) || !got[1].Equal(t0.Add(-5*time.Second)) {
		t.Fatalf("just before: %v", got)
	}
}

func TestWatermarkFinalityAndStatus(t *testing.T) {
	s := Tumbling(time.Minute, 10*time.Second, 30*time.Second)
	var m Mark
	if _, ok := s.Watermark(m); ok || s.Final(t0, m) || s.StatusOf(t0, m) != Open {
		t.Fatal("no watermark before the first event")
	}
	// window [t0, t0+1m): closed at wm >= t0+1m, final at wm >= t0+1m30s.
	m = m.Advance(t0.Add(70 * time.Second)) // wm = t0+60s
	if s.StatusOf(t0, m) != Closed {
		t.Fatalf("status %s", s.StatusOf(t0, m))
	}
	m = m.Advance(t0.Add(30 * time.Second)) // older event: no regression
	if !m.MaxEventTime.Equal(t0.Add(70 * time.Second)) {
		t.Fatal("watermark regressed")
	}
	m = m.Advance(t0.Add(100*time.Second - time.Microsecond)) // wm = t0+90s-1µs
	if s.Final(t0, m) {
		t.Fatal("final one microsecond early")
	}
	m = m.Advance(t0.Add(100 * time.Second)) // wm = t0+90s
	if !s.Final(t0, m) || s.StatusOf(t0, m) != Final {
		t.Fatal("not final at end+lateness")
	}
	if !s.Final(t0.Add(time.Hour), Mark{EndOfInput: true}) {
		t.Fatal("end of input finalizes everything")
	}
}

func TestDecidePartialLateness(t *testing.T) {
	s := Spec{Size: 3 * time.Minute, Slide: time.Minute}
	m := Mark{MaxEventTime: t0.Add(3 * time.Minute)} // wm = t0+3m: windows ending <= t0+3m are final
	// event at t0+1m30s belongs to windows starting t0-1m (final), t0 (final), t0+1m (open)
	d := s.Decide(t0.Add(90*time.Second), m)
	if d.Late() || d.Dropped != 2 || len(d.Apply) != 1 || !d.Apply[0].Equal(t0.Add(time.Minute)) {
		t.Fatalf("decision %+v", d)
	}
	d = s.Decide(t0.Add(-30*time.Second), m)
	if !d.Late() || d.Dropped != 3 {
		t.Fatalf("fully late: %+v", d)
	}
}
