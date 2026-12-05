package loadgen

import (
	"math/bits"
	"sync/atomic"
	"time"
)

// Histogram is a fixed-size, lock-free log-linear latency histogram in
// microseconds. Values below 128µs are exact; above, a bucket spans at most
// 1/64 of its lower bound (relative error < 1.6%). Values above MaxLatency
// are counted in the last bucket and in Overflow. Memory is constant.
type Histogram struct {
	counts   [numBuckets]atomic.Uint64
	n        atomic.Uint64
	sumUS    atomic.Uint64
	maxUS    atomic.Uint64
	overflow atomic.Uint64
}

// MaxLatency is the largest value the histogram resolves.
const MaxLatency = time.Hour

const (
	subBits    = 7
	sub        = 1 << subBits // exact range
	half       = sub / 2      // sub-buckets per power of two above it
	maxShift   = 26           // 2^(26+7) µs > 1h
	numBuckets = sub + maxShift*half
)

func bucketOf(us uint64) int {
	if us < sub {
		return int(us)
	}
	shift := bits.Len64(us) - subBits // >= 1
	top := us >> shift                // in [half, sub)
	return sub + (shift-1)*half + int(top-half)
}

// bucketUpper is the largest value in bucket i (in µs).
func bucketUpper(i int) uint64 {
	if i < sub {
		return uint64(i)
	}
	shift := (i-sub)/half + 1
	top := uint64(half + (i-sub)%half)
	return (top+1)<<shift - 1
}

// Record adds one observation; negative durations count as zero.
func (h *Histogram) Record(d time.Duration) {
	us := uint64(max(d, 0) / time.Microsecond)
	if d > MaxLatency {
		h.overflow.Add(1)
		us = uint64(MaxLatency / time.Microsecond)
	}
	h.counts[bucketOf(us)].Add(1)
	h.n.Add(1)
	h.sumUS.Add(us)
	for {
		m := h.maxUS.Load()
		if us <= m || h.maxUS.CompareAndSwap(m, us) {
			break
		}
	}
}

// Count is the number of observations.
func (h *Histogram) Count() uint64 { return h.n.Load() }

// Quantile returns the upper bound of the bucket holding quantile q in
// [0,1] (a value no observation in the bucket exceeds), capped at the
// maximum observed. Zero when empty.
func (h *Histogram) Quantile(q float64) time.Duration {
	n := h.n.Load()
	if n == 0 {
		return 0
	}
	rank := uint64(q*float64(n) + 0.5)
	rank = min(max(rank, 1), n)
	var cum uint64
	for i := range h.counts {
		cum += h.counts[i].Load()
		if cum >= rank {
			return time.Duration(min(bucketUpper(i), h.maxUS.Load())) * time.Microsecond
		}
	}
	return time.Duration(h.maxUS.Load()) * time.Microsecond
}

// Bucket is one non-empty histogram bucket: values in [Low, High] µs.
type Bucket struct {
	LowUS  uint64 `json:"low_us"`
	HighUS uint64 `json:"high_us"`
	Count  uint64 `json:"count"`
}

// Summary is a histogram's serializable form.
type Summary struct {
	Count     uint64   `json:"count"`
	MeanMS    float64  `json:"mean_ms"`
	P50MS     float64  `json:"p50_ms"`
	P90MS     float64  `json:"p90_ms"`
	P95MS     float64  `json:"p95_ms"`
	P99MS     float64  `json:"p99_ms"`
	P999MS    float64  `json:"p999_ms"`
	MaxMS     float64  `json:"max_ms"`
	Overflow  uint64   `json:"overflow,omitempty"`
	Buckets   []Bucket `json:"buckets,omitempty"`
	Precision string   `json:"precision"`
}

func ms(d time.Duration) float64 { return float64(d.Microseconds()) / 1000 }

// Summarize reads the histogram; withBuckets includes the non-empty buckets.
func (h *Histogram) Summarize(withBuckets bool) Summary {
	s := Summary{Count: h.n.Load(), P50MS: ms(h.Quantile(0.5)), P90MS: ms(h.Quantile(0.9)), P95MS: ms(h.Quantile(0.95)),
		P99MS: ms(h.Quantile(0.99)), P999MS: ms(h.Quantile(0.999)), MaxMS: float64(h.maxUS.Load()) / 1000,
		Overflow: h.overflow.Load(), Precision: "quantiles are bucket upper bounds: exact below 128us, within 1.6% above"}
	if s.Count > 0 {
		s.MeanMS = float64(h.sumUS.Load()) / float64(s.Count) / 1000
	}
	if withBuckets {
		for i := range h.counts {
			if c := h.counts[i].Load(); c > 0 {
				low := uint64(0)
				if i > 0 {
					low = bucketUpper(i-1) + 1
				}
				s.Buckets = append(s.Buckets, Bucket{LowUS: low, HighUS: bucketUpper(i), Count: c})
			}
		}
	}
	return s
}
