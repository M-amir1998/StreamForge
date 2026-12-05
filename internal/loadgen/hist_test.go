package loadgen

import (
	"math/rand/v2"
	"slices"
	"testing"
	"time"
)

func TestBucketsAreContiguousAndBounded(t *testing.T) {
	prev := uint64(0)
	for i := 1; i < numBuckets; i++ {
		low, high := bucketUpper(i-1)+1, bucketUpper(i)
		if low != prev+1 && i > 1 || high < low {
			t.Fatalf("bucket %d: [%d,%d] after %d", i, low, high, prev)
		}
		if bucketOf(low) != i || bucketOf(high) != i {
			t.Fatalf("bucket %d: bounds map to %d and %d", i, bucketOf(low), bucketOf(high))
		}
		if low >= sub && float64(high-low+1)/float64(low) > 1.0/64+1e-12 {
			t.Fatalf("bucket %d too wide: [%d,%d]", i, low, high)
		}
		prev = high
	}
	if bucketUpper(numBuckets-1) < uint64(MaxLatency/time.Microsecond) {
		t.Fatalf("last bucket ends at %dus", bucketUpper(numBuckets-1))
	}
}

// Quantiles agree with sorting the raw values within the stated precision.
func TestQuantilesMatchAnExactOracle(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 2))
	var h Histogram
	var raw []time.Duration
	for range 50000 {
		d := time.Duration(r.ExpFloat64()*20e3) * time.Microsecond // mean 20ms
		if r.IntN(100) == 0 {
			d += 2 * time.Second
		}
		raw = append(raw, d)
		h.Record(d)
	}
	slices.Sort(raw)
	for _, q := range []float64{0.5, 0.9, 0.95, 0.99, 0.999} {
		exact := raw[int(q*float64(len(raw))+0.5)-1]
		got := h.Quantile(q)
		if got < exact || float64(got-exact) > float64(exact)/64+float64(time.Microsecond) {
			t.Fatalf("q%.3f: got %v, exact %v", q, got, exact)
		}
	}
	if h.Quantile(1) != raw[len(raw)-1].Truncate(time.Microsecond) {
		t.Fatalf("max %v vs %v", h.Quantile(1), raw[len(raw)-1])
	}
	s := h.Summarize(true)
	var n uint64
	for _, b := range s.Buckets {
		n += b.Count
	}
	if n != 50000 || s.Count != 50000 {
		t.Fatalf("%d in buckets, count %d", n, s.Count)
	}
}

func TestOverflowAndEmpty(t *testing.T) {
	var h Histogram
	if h.Quantile(0.99) != 0 {
		t.Fatal("empty histogram")
	}
	h.Record(2 * MaxLatency)
	h.Record(-time.Second)
	if s := h.Summarize(false); s.Overflow != 1 || s.Count != 2 || h.Quantile(1) != MaxLatency {
		t.Fatalf("%+v %v", s, h.Quantile(1))
	}
}
