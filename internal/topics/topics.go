// Package topics declares StreamForge's versioned topics and their
// provisioning specification. Topic names carry a version suffix: a
// breaking change to record format creates a new topic rather than mutating
// the meaning of an existing one.
package topics

import (
	"fmt"
	"regexp"
)

// Topic names.
const (
	Raw        = "sf.raw.v1"
	Normalized = "sf.normalized.v1"
	Aggregate  = "sf.aggregate.v1"
	DLQ        = "sf.dlq.v1"
	Quarantine = "sf.quarantine.v1"
	Audit      = "sf.audit.v1"
)

// Spec is a topic provisioning specification.
type Spec struct {
	Name              string `json:"name"`
	Partitions        int32  `json:"partitions"`
	ReplicationFactor int16  `json:"replication_factor"`
	RetentionMS       int64  `json:"retention_ms"`    // -1 = infinite
	RetentionBytes    int64  `json:"retention_bytes"` // per partition, -1 = unbounded
	// SegmentBytes must be well below RetentionBytes: Kafka deletes only whole
	// rolled segments, so the on-disk bound per partition is about
	// RetentionBytes + SegmentBytes (the active segment is never deleted).
	SegmentBytes      int32  `json:"segment_bytes"`
	CleanupPolicy     string `json:"cleanup_policy"`
	MaxMessageBytes   int32  `json:"max_message_bytes"`
	MinInSyncReplicas int16  `json:"min_insync_replicas"`
	Owner             string `json:"owner"` // producing service (ACL ownership)
	Purpose           string `json:"purpose"`
}

const (
	day = int64(24 * 3600 * 1000)
	mib = int64(1 << 20)
)

// Local returns the single-broker development topology (RF=1: no broker HA).
// Retention is bounded by time and bytes, with 8 MiB segments so that byte
// retention is effective. Worst-case disk with 4 partitions:
// raw 4×(64+8) + normalized 4×(32+8) + aggregate 4×(16+8) + dlq (16+8)
// + quarantine (8+4) + audit (8+4) = 592 MiB (plus small internal topics).
func Local(partitions int32) []Spec {
	if partitions <= 0 {
		partitions = 4
	}
	const seg, small = int32(8 << 20), int32(4 << 20)
	return []Spec{
		{Raw, partitions, 1, 3 * day, 64 * mib, seg, "delete", 1 << 20, 1, "ingest", "accepted raw events (replay source)"},
		{Normalized, partitions, 1, 3 * day, 32 * mib, seg, "delete", 1 << 20, 1, "processor", "validated normalized events, keyed by (tenant, aggregation key)"},
		{Aggregate, partitions, 1, 7 * day, 16 * mib, seg, "delete", 1 << 20, 1, "aggregator (outbox relay)", "versioned window aggregate revisions"},
		{DLQ, 1, 1, 14 * day, 16 * mib, seg, "delete", 1 << 20, 1, "processor/aggregator", "dead letters with tenant identity"},
		{Quarantine, 1, 1, 14 * day, 8 * mib, small, "delete", 1 << 20, 1, "processor/aggregator/sink", "malformed records without trustworthy tenant (restricted)"},
		{Audit, 1, 1, 30 * day, 8 * mib, small, "delete", 1 << 20, 1, "admin/replay CLI", "privileged action audit trail"},
	}
}

var nameRe = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,249}$`)

// Validate checks a spec for obvious misconfiguration.
func (s Spec) Validate() error {
	if !nameRe.MatchString(s.Name) || s.Name == "." || s.Name == ".." {
		return fmt.Errorf("topic %q: invalid name", s.Name)
	}
	if s.Partitions < 1 || s.Partitions > 1024 {
		return fmt.Errorf("topic %s: partitions must be in [1,1024]", s.Name)
	}
	if s.ReplicationFactor < 1 {
		return fmt.Errorf("topic %s: replication factor must be >= 1", s.Name)
	}
	if s.MinInSyncReplicas < 1 || s.MinInSyncReplicas > s.ReplicationFactor {
		return fmt.Errorf("topic %s: min.insync.replicas must be in [1,RF]", s.Name)
	}
	if s.SegmentBytes < 1<<20 || s.RetentionBytes > 0 && int64(s.SegmentBytes) > s.RetentionBytes/2 {
		return fmt.Errorf("topic %s: segment_bytes must be >= 1 MiB and at most half of retention_bytes", s.Name)
	}
	if s.CleanupPolicy != "delete" && s.CleanupPolicy != "compact" {
		return fmt.Errorf("topic %s: unsupported cleanup policy", s.Name)
	}
	return nil
}

// ValidName reports whether name is a legal topic name.
func ValidName(name string) bool { return nameRe.MatchString(name) && name != "." && name != ".." }
