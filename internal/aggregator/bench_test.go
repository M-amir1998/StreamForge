package aggregator

import (
	"fmt"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/state"
)

// One 500-record batch of new events through the aggregator on a fresh
// in-memory store: decoding, identity, window decisions and accumulation.
// PostgreSQL costs are not included (see the system runs). The store is
// rebuilt outside the timer each iteration so the work does not grow.
func BenchmarkHandle500(b *testing.B) {
	vals := make([][]byte, 500)
	for i := range vals {
		vals[i] = normalized(b, "tenant-a", fmt.Sprintf("e-%d", i), fmt.Sprintf("dev-%d", i%16), base.Add(time.Duration(i)*10*time.Millisecond), 21.5, 3)
	}
	b.ReportAllocs()
	for b.Loop() {
		b.StopTimer()
		e := setup(b, state.NewMemory(), nil)
		rs := recs(vals...)
		b.StartTimer()
		if done, err := e.agg.Handle(e.ctx, tp, rs); err != nil || done != len(rs) {
			b.Fatalf("%d %v", done, err)
		}
	}
}
