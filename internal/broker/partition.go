package broker

// Murmur2 is Kafka's murmur2 hash (as in the Java client's Utils.murmur2),
// used so that key→partition mapping in the in-memory broker matches the
// default partitioner of Kafka clients (franz-go's StickyKeyPartitioner uses
// the same function for keyed records).
func Murmur2(data []byte) int32 {
	const (
		seed uint32 = 0x9747b28c
		m    uint32 = 0x5bd1e995
		r           = 24
	)
	length := len(data)
	h := seed ^ uint32(length) //nolint:gosec // length of in-memory key
	n := length / 4
	for i := 0; i < n; i++ {
		i4 := i * 4
		k := uint32(data[i4]) | uint32(data[i4+1])<<8 | uint32(data[i4+2])<<16 | uint32(data[i4+3])<<24
		k *= m
		k ^= k >> r
		k *= m
		h *= m
		h ^= k
	}
	switch length % 4 {
	case 3:
		h ^= uint32(data[(length&^3)+2]) << 16
		fallthrough
	case 2:
		h ^= uint32(data[(length&^3)+1]) << 8
		fallthrough
	case 1:
		h ^= uint32(data[length&^3])
		h *= m
	}
	h ^= h >> 13
	h *= m
	h ^= h >> 15
	return int32(h) //nolint:gosec // intentional reinterpretation, as in Java
}

// PartitionForKey maps a non-empty key to a partition exactly like Kafka's
// default partitioner: toPositive(murmur2(key)) % n.
//
// Changing n remaps most keys, so increasing a topic's partition count breaks
// per-key ordering across the change; see docs/architecture/partitioning.md.
func PartitionForKey(key []byte, n int32) int32 {
	if n <= 0 {
		return 0
	}
	return (Murmur2(key) & 0x7fffffff) % n
}
