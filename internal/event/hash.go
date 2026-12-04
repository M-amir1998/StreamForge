package event

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"hash"
	"strconv"
	"time"
)

// HashVersion versions the canonical serialization below. Changing the
// serialization requires a new version so stored hashes remain comparable.
const HashVersion = 1

// SemanticHash returns the hex SHA-256 of the canonical serialization (v1):
//
//	"sf-event-v1" || field(tenant_id) || field(event_type) || field(schema_version)
//	  || field(source_id) || field(event_time RFC3339Nano UTC) || field(partition_key)
//	  || field(source_sequence or "") || field(payload canonical JSON)
//
// where field(x) = uvarint(len(x)) || x. Length-prefixing makes the encoding
// unambiguous. event_id is excluded (identity, not content); received_at,
// correlation_id and traceparent are excluded because they legitimately differ
// between retries of the same logical event. The payload must already be in
// canonical form (schema.Registry.Canonicalize) for the hash to be stable.
func SemanticHash(e *Envelope) string {
	h := sha256.New()
	writeField(h, "sf-event-v1")
	writeField(h, e.TenantID)
	writeField(h, e.EventType)
	writeField(h, strconv.Itoa(e.SchemaVersion))
	writeField(h, e.SourceID)
	writeField(h, e.EventTime.UTC().Format(time.RFC3339Nano))
	writeField(h, e.PartitionKey)
	if e.SourceSequence != nil {
		writeField(h, strconv.FormatUint(*e.SourceSequence, 10))
	} else {
		writeField(h, "")
	}
	writeFieldBytes(h, e.Payload)
	return hex.EncodeToString(h.Sum(nil))
}

// PayloadHash hashes only the canonical payload bytes.
func PayloadHash(canonicalPayload []byte) string {
	sum := sha256.Sum256(canonicalPayload)
	return hex.EncodeToString(sum[:])
}

func writeField(h hash.Hash, s string) {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(len(s)))
	h.Write(buf[:n])
	h.Write([]byte(s))
}

func writeFieldBytes(h hash.Hash, b []byte) {
	var buf [binary.MaxVarintLen64]byte
	n := binary.PutUvarint(buf[:], uint64(len(b)))
	h.Write(buf[:n])
	h.Write(b)
}

// DeriveID returns a deterministic 128-bit identifier formatted like a UUID
// (version nibble 8, "custom", RFC 9562) from a namespace and ordered parts.
// It is used for normalized events, aggregate revisions and outbox records so
// that retries and replays produce the same identifier instead of a fresh one.
func DeriveID(namespace string, parts ...string) string {
	h := sha256.New()
	writeField(h, namespace)
	for _, p := range parts {
		writeField(h, p)
	}
	var b [16]byte
	copy(b[:], h.Sum(nil))
	b[6] = (b[6] & 0x0f) | 0x80 // version 8
	b[8] = (b[8] & 0x3f) | 0x80 // RFC 9562 variant
	var out [36]byte
	hex.Encode(out[0:8], b[0:4])
	out[8] = '-'
	hex.Encode(out[9:13], b[4:6])
	out[13] = '-'
	hex.Encode(out[14:18], b[6:8])
	out[18] = '-'
	hex.Encode(out[19:23], b[8:10])
	out[23] = '-'
	hex.Encode(out[24:], b[10:])
	return string(out[:])
}
