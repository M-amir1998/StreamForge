package window

import (
	"testing"
	"time"
)

func BenchmarkDecide(b *testing.B) {
	t0 := time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)
	for _, s := range []struct {
		name string
		spec Spec
	}{
		{"tumbling-1m", Tumbling(time.Minute, 10*time.Second, time.Minute)},
		{"sliding-5m-1m", Spec{Size: 5 * time.Minute, Slide: time.Minute, OutOfOrder: 10 * time.Second, Lateness: time.Minute}},
	} {
		b.Run(s.name, func(b *testing.B) {
			m := Mark{}.Advance(t0)
			b.ReportAllocs()
			i := 0
			for b.Loop() {
				t := t0.Add(time.Duration(i%600) * 100 * time.Millisecond)
				if d := s.spec.Decide(t, m); d.Late() {
					b.Fatal("late")
				}
				m = m.Advance(t)
				i++
			}
		})
	}
}
