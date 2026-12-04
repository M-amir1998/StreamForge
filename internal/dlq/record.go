// Package dlq defines dead-letter and quarantine records.
//
// A dead-letter record is published (and acknowledged by the broker) before
// the failed input's offset is committed, so a terminal failure is never
// silently skipped. Records with a trustworthy tenant go to the DLQ topic;
// records whose envelope cannot be decoded (no trustworthy tenant) go to a
// restricted quarantine topic and are never attributed to an arbitrary tenant.
package dlq

import (
	"encoding/json"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/event"
)

// Version of the DLQ record format.
const Version = 1

// MaxDetailBytes bounds the error detail stored in a record.
const MaxDetailBytes = 512

// MaxOriginalBytes bounds the embedded original record.
const MaxOriginalBytes = event.MaxEnvelopeBytes

// Kind distinguishes dead letters from quarantine.
type Kind string

// Kinds.
const (
	KindDeadLetter Kind = "dead_letter"
	KindQuarantine Kind = "quarantine"
)

// Record is the DLQ wire format (JSON).
type Record struct {
	Version           int       `json:"dlq_version"`
	Kind              Kind      `json:"kind"`
	TenantID          string    `json:"tenant_id,omitempty"`
	EventID           string    `json:"event_id,omitempty"`
	EventType         string    `json:"event_type,omitempty"`
	SchemaVersion     int       `json:"schema_version,omitempty"`
	SourceTopic       string    `json:"source_topic"`
	SourcePartition   int32     `json:"source_partition"`
	SourceOffset      int64     `json:"source_offset"`
	Stage             string    `json:"stage"`
	ProcessingVersion string    `json:"processing_version"`
	ReasonCode        string    `json:"reason_code"`
	ErrorDetail       string    `json:"error_detail"`
	Attempts          int       `json:"attempts"`
	FirstFailureAt    time.Time `json:"first_failure_at"`
	LastFailureAt     time.Time `json:"last_failure_at"`
	// Original is the original record value. The raw topic carries only
	// canonical synthetic events (no credentials: tokens never enter
	// envelopes), so it is included by default to make replay possible;
	// OriginalTruncated is set when it exceeded MaxOriginalBytes.
	Original          json.RawMessage `json:"original,omitempty"`
	OriginalBase64    []byte          `json:"original_b64,omitempty"` // non-JSON originals (quarantine)
	OriginalTruncated bool            `json:"original_truncated,omitempty"`
	ReplayID          string          `json:"replay_id,omitempty"`
	ReplayLineage     []string        `json:"replay_lineage,omitempty"`
}

// Key returns the broker key for the record: tenant/event for dead letters
// (so per-tenant ordering holds), source coordinates for quarantine.
func (r *Record) Key() []byte {
	if r.Kind == KindDeadLetter && r.TenantID != "" {
		return []byte(r.TenantID + "/" + r.EventID)
	}
	return []byte(fmt.Sprintf("quarantine/%s/%d/%d", r.SourceTopic, r.SourcePartition, r.SourceOffset))
}

// Replay headers, set by the replay tool on every record it republishes.
// The stages that dead-letter a replayed record again copy them into the
// new record (ReplayID, ReplayLineage), so a record's replay history
// survives repeated failures.
const (
	HeaderReplayID      = "sf-replay-id"
	HeaderReplayLineage = "sf-replay-lineage" // earlier replay IDs, comma-separated, oldest first
	// MaxReplayIDLen bounds a replay ID; MaxLineage bounds the lineage kept.
	MaxReplayIDLen = 64
	MaxLineage     = 8
)

// ReplayOf returns the replay ID and lineage carried by r's headers
// (values that are too long or malformed are ignored).
func ReplayOf(r *broker.Record) (id string, lineage []string) {
	if v, ok := r.HeaderValue(HeaderReplayID); ok && len(v) <= MaxReplayIDLen && validReplayID(string(v)) {
		id = string(v)
	}
	if v, ok := r.HeaderValue(HeaderReplayLineage); ok && len(v) <= MaxLineage*(MaxReplayIDLen+1) {
		for _, p := range strings.Split(string(v), ",") {
			if p != "" && len(p) <= MaxReplayIDLen && validReplayID(p) && len(lineage) < MaxLineage {
				lineage = append(lineage, p)
			}
		}
	}
	return id, lineage
}

// ValidReplayID reports whether s is a well-formed replay ID.
func ValidReplayID(s string) bool { return len(s) <= MaxReplayIDLen && validReplayID(s) }

func validReplayID(s string) bool {
	for _, c := range s {
		if !(c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9' || c == '-' || c == '_' || c == '.') {
			return false
		}
	}
	return s != ""
}

// Truncate bounds s to n bytes on a UTF-8 boundary.
func Truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}

// SetOriginal stores the original value, as JSON if it is valid JSON, else as bytes.
func (r *Record) SetOriginal(v []byte) {
	if len(v) > MaxOriginalBytes {
		v = v[:MaxOriginalBytes]
		r.OriginalTruncated = true
	}
	if !r.OriginalTruncated && json.Valid(v) {
		r.Original = append(json.RawMessage(nil), v...)
		return
	}
	r.OriginalBase64 = append([]byte(nil), v...)
}

// Encode serializes the record.
func (r *Record) Encode() ([]byte, error) {
	r.Version = Version
	r.ErrorDetail = Truncate(r.ErrorDetail, MaxDetailBytes)
	return json.Marshal(r)
}

// Decode parses a record strictly.
func Decode(b []byte) (*Record, error) {
	var r Record
	if err := event.DecodeStrict(b, &r); err != nil {
		return nil, err
	}
	if r.Version != Version {
		return nil, fmt.Errorf("dlq: unsupported record version %d", r.Version)
	}
	return &r, nil
}
