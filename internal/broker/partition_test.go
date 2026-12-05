package broker

import (
	"fmt"
	"testing"
)

func BenchmarkPartitionForKey(b *testing.B) {
	keys := make([][]byte, 64)
	for i := range keys {
		keys[i] = fmt.Appendf(nil, "tenant-a/src-%d", i)
	}
	b.ReportAllocs()
	i := 0
	for b.Loop() {
		_ = PartitionForKey(keys[i%len(keys)], 4)
		i++
	}
}
