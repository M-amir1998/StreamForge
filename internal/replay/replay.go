// Package replay lists dead letters and replays them into the pipeline under
// operator control.
//
// A replay republishes a dead letter's original record to the input topic of
// the stage that rejected it: processor dead letters (raw envelopes) to
// sf.events.raw, aggregator dead letters (normalized records) to
// sf.events.normalized. The record keeps its logical identity (tenant and
// event ID, and with it the normalized ID), so the aggregator's inbox
// deduplicates it: an event that was already applied, or a dead letter
// replayed twice, is counted once. Each execution has its own replay ID,
// carried in the sf-replay-id header and copied into any new dead letter,
// with the earlier IDs in sf-replay-lineage.
//
// Not replayable:
//   - quarantine records: they have no trustworthy tenant;
//   - dead letters of other stages (the analytics sink): aggregates are
//     rebuilt from the authoritative state, never re-injected;
//   - records whose original was truncated, or does not decode, or belongs
//     to another tenant than the dead letter says.
//
// The tool never changes consumer group offsets. Execution requires an
// admin principal and a reason, and writes an audit record (sf.audit.v1)
// before replaying anything and another with the outcome.
package replay

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregator"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/dlq"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Hard bounds of one scan or replay.
const (
	MaxRecordsLimit = 100_000
	MaxBytesLimit   = 256 << 20
)

// Filter selects dead letters; every set field must match.
type Filter struct {
	TenantID   string    `json:"tenant_id,omitempty"`
	EventType  string    `json:"event_type,omitempty"`
	Reason     string    `json:"reason_code,omitempty"`
	Stage      string    `json:"stage,omitempty"`
	EventIDs   []string  `json:"event_ids,omitempty"`
	From       time.Time `json:"from,omitzero"` // last failure in [From, To)
	To         time.Time `json:"to,omitzero"`
	MaxRecords int       `json:"max_records"`
	MaxBytes   int64     `json:"max_bytes"` // total original bytes
}

// Validate checks the bounds.
func (f Filter) Validate() error {
	switch {
	case f.MaxRecords < 1 || f.MaxRecords > MaxRecordsLimit:
		return fmt.Errorf("replay: max records must be in [1,%d]", MaxRecordsLimit)
	case f.MaxBytes < 1 || f.MaxBytes > MaxBytesLimit:
		return fmt.Errorf("replay: max bytes must be in [1,%d]", MaxBytesLimit)
	case !f.From.IsZero() && !f.To.IsZero() && !f.To.After(f.From):
		return errors.New("replay: to must be after from")
	case len(f.EventIDs) > MaxRecordsLimit:
		return errors.New("replay: too many event IDs")
	}
	return nil
}

func (f Filter) match(r *dlq.Record) bool {
	return (f.TenantID == "" || r.TenantID == f.TenantID) && (f.EventType == "" || r.EventType == f.EventType) &&
		(f.Reason == "" || r.ReasonCode == f.Reason) && (f.Stage == "" || r.Stage == f.Stage) &&
		(len(f.EventIDs) == 0 || slices.Contains(f.EventIDs, r.EventID)) &&
		(f.From.IsZero() || !r.LastFailureAt.Before(f.From)) && (f.To.IsZero() || r.LastFailureAt.Before(f.To))
}

// Entry is one dead letter with its coordinates in the DLQ topic.
type Entry struct {
	Partition int32
	Offset    int64
	Record    *dlq.Record
}

func originalLen(r *dlq.Record) int64 {
	return int64(len(r.Original) + len(r.OriginalBase64))
}

// Scan is the result of reading a dead-letter topic.
type Scan struct {
	Topic       string
	Entries     []Entry
	Read        int   // records read
	Undecodable int   // records that are not valid DLQ records
	Bytes       int64 // original bytes of the entries
	Limited     bool  // stopped by MaxRecords or MaxBytes: more records may match
}

var errStop = errors.New("stop")

// Read scans topic (the DLQ or quarantine topic) up to its end offsets at
// the start of the call and returns the matching records in topic order
// (partition, offset).
func Read(ctx context.Context, read broker.ReadTopic, topic string, f Filter) (*Scan, error) {
	if err := f.Validate(); err != nil {
		return nil, err
	}
	s := &Scan{Topic: topic}
	err := read(ctx, topic, func(r *broker.Record) error {
		s.Read++
		d, err := dlq.Decode(r.Value)
		if err != nil {
			s.Undecodable++
			return nil
		}
		if !f.match(d) {
			return nil
		}
		if len(s.Entries) == f.MaxRecords || s.Bytes+originalLen(d) > f.MaxBytes {
			s.Limited = true
			return errStop
		}
		s.Entries = append(s.Entries, Entry{Partition: r.Partition, Offset: r.Offset, Record: d})
		s.Bytes += originalLen(d)
		return nil
	})
	if err != nil && !errors.Is(err, errStop) {
		return nil, err
	}
	return s, nil
}

// Skip reasons.
const (
	SkipQuarantine  = "quarantine_not_replayable"
	SkipStage       = "stage_not_replayable"
	SkipOriginal    = "original_unavailable"
	SkipUndecodable = "original_undecodable"
	SkipTenant      = "tenant_mismatch"
	SkipRepeated    = "repeated_dead_letter" // an earlier entry of the plan replays the same event
)

// Action is what a replay does with one entry: republish (Target set) or
// skip (Skip set).
type Action struct {
	Entry
	Target string
	Key    []byte
	Value  []byte
	Skip   string
}

// Plan decides every entry's action. A dead letter that occurs more than
// once (an event dead-lettered again after an earlier replay) is replayed
// once, from its latest occurrence.
func Plan(entries []Entry) []Action {
	last := map[string]int{}
	for i, e := range entries {
		last[e.Record.Stage+"\x00"+e.Record.TenantID+"\x00"+e.Record.EventID] = i
	}
	out := make([]Action, len(entries))
	for i, e := range entries {
		a := Action{Entry: e}
		r := e.Record
		switch {
		case r.Kind == dlq.KindQuarantine || r.TenantID == "":
			a.Skip = SkipQuarantine
		case r.Stage != processor.Stage && r.Stage != aggregator.Stage:
			a.Skip = SkipStage
		case r.OriginalTruncated || len(r.Original) == 0:
			a.Skip = SkipOriginal
		case last[r.Stage+"\x00"+r.TenantID+"\x00"+r.EventID] != i:
			a.Skip = SkipRepeated
		case r.Stage == processor.Stage:
			env, err := event.DecodeEnvelope(r.Original)
			switch {
			case err != nil:
				a.Skip = SkipUndecodable
			case env.TenantID != r.TenantID || env.EventID != r.EventID:
				a.Skip = SkipTenant
			default:
				a.Target, a.Key, a.Value = topics.Raw, []byte(env.PartitionKey), r.Original
				if env.PartitionKey == "" {
					a.Key = []byte(event.DefaultPartitionKey(env.TenantID, env.SourceID))
				}
			}
		default: // aggregator
			n, err := pipeline.DecodeNormalized(r.Original)
			switch {
			case err != nil:
				a.Skip = SkipUndecodable
			case n.TenantID != r.TenantID || n.EventID != r.EventID:
				a.Skip = SkipTenant
			default:
				a.Target, a.Key, a.Value = topics.Normalized, n.PartitionKey(), r.Original
			}
		}
		out[i] = a
	}
	return out
}

// NewReplayID returns a fresh replay ID: time plus 8 random bytes.
func NewReplayID(now time.Time) string {
	b := make([]byte, 8)
	_, _ = rand.Read(b)
	return "rp-" + strings.ToLower(now.UTC().Format("20060102T150405Z")) + "-" + hex.EncodeToString(b)
}

// AuditRecord is the sf.audit.v1 format of a replay.
type AuditRecord struct {
	AuditVersion int       `json:"audit_version"`
	Action       string    `json:"action"` // dlq.replay
	Phase        string    `json:"phase"`  // intent | result
	ReplayID     string    `json:"replay_id"`
	Actor        string    `json:"actor"` // principal subject
	TenantID     string    `json:"tenant_id"`
	Reason       string    `json:"reason"`
	Filter       Filter    `json:"filter"`
	Planned      int       `json:"planned"`
	Skipped      int       `json:"skipped"`
	Replayed     int       `json:"replayed,omitempty"`
	Failed       int       `json:"failed,omitempty"`
	Error        string    `json:"error,omitempty"`
	At           time.Time `json:"at"`
}

// Request is an authorized replay execution.
type Request struct {
	ReplayID string
	Actor    string
	TenantID string
	Reason   string
	Filter   Filter
	Now      func() time.Time
}

// Result summarizes an execution.
type Result struct {
	Replayed, Failed, Skipped int
}

// MinReasonLen bounds the audit reason from below.
const MinReasonLen = 8

// Execute republishes the actions that have a target. The intent audit
// record must be acknowledged first; without it nothing is replayed. The
// result record follows. A failed produce may still have been written
// (ambiguous outcome); a later replay of the same dead letters is
// deduplicated downstream, so re-running is safe.
func Execute(ctx context.Context, p broker.Producer, req Request, actions []Action) (Result, error) {
	if len(req.Reason) < MinReasonLen || len(req.Reason) > 512 {
		return Result{}, fmt.Errorf("replay: a reason of %d..512 characters is required", MinReasonLen)
	}
	if !dlq.ValidReplayID(req.ReplayID) {
		return Result{}, errors.New("replay: invalid replay ID")
	}
	if req.Now == nil {
		req.Now = time.Now
	}
	var res Result
	var recs []*broker.Record
	for _, a := range actions {
		if a.Target == "" {
			res.Skipped++
			continue
		}
		if a.Record.TenantID != req.TenantID {
			return Result{}, fmt.Errorf("replay: action for tenant %q outside the authorized tenant", a.Record.TenantID)
		}
		lineage := append(slices.Clone(a.Record.ReplayLineage), a.Record.ReplayID)
		lineage = slices.DeleteFunc(lineage, func(s string) bool { return s == "" })
		if len(lineage) > dlq.MaxLineage {
			lineage = lineage[len(lineage)-dlq.MaxLineage:]
		}
		hdrs := []broker.Header{{Key: dlq.HeaderReplayID, Value: []byte(req.ReplayID)}}
		if len(lineage) > 0 {
			hdrs = append(hdrs, broker.Header{Key: dlq.HeaderReplayLineage, Value: []byte(strings.Join(lineage, ","))})
		}
		if a.Target == topics.Raw {
			hdrs = append(hdrs, broker.Header{Key: "sf-tenant", Value: []byte(a.Record.TenantID)})
		}
		recs = append(recs, &broker.Record{Topic: a.Target, Key: a.Key, Value: a.Value, Headers: hdrs})
	}
	audit := AuditRecord{AuditVersion: 1, Action: "dlq.replay", Phase: "intent", ReplayID: req.ReplayID, Actor: req.Actor, TenantID: req.TenantID,
		Reason: req.Reason, Filter: req.Filter, Planned: len(recs), Skipped: res.Skipped, At: req.Now().UTC()}
	if err := writeAudit(ctx, p, audit); err != nil {
		return Result{}, fmt.Errorf("replay: intent audit not written, nothing replayed: %w", err)
	}
	var firstErr error
	for i := 0; i < len(recs); i += 500 {
		for _, pr := range p.Produce(ctx, recs[i:min(i+500, len(recs))]...) {
			if pr.Err != nil {
				res.Failed++
				if firstErr == nil {
					firstErr = pr.Err
				}
			} else {
				res.Replayed++
			}
		}
	}
	audit.Phase, audit.Replayed, audit.Failed, audit.At = "result", res.Replayed, res.Failed, req.Now().UTC()
	if firstErr != nil {
		audit.Error = dlq.Truncate(firstErr.Error(), 256)
	}
	if err := writeAudit(context.WithoutCancel(ctx), p, audit); err != nil && firstErr == nil {
		firstErr = fmt.Errorf("result audit: %w", err)
	}
	if firstErr != nil {
		return res, fmt.Errorf("replay: %d of %d records failed or were not confirmed: %w", res.Failed, len(recs), firstErr)
	}
	return res, nil
}

func writeAudit(ctx context.Context, p broker.Producer, a AuditRecord) error {
	v, err := json.Marshal(a)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	return p.Produce(ctx, &broker.Record{Topic: topics.Audit, Key: []byte(a.ReplayID), Value: v})[0].Err
}

// ReplayableStages are the stages whose dead letters can be replayed.
var ReplayableStages = []string{processor.Stage, aggregator.Stage}
