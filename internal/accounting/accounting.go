// Package accounting builds the pipeline reconciliation report: what
// happened to every event ID of a finite fixture.
//
// Input is the client's record of its submissions (one line per attempt:
// event ID and outcome accepted, rejected or unknown). At an observation
// cutoff, after the pipeline was given a settle time to drain, every ID is
// looked up in the authoritative state (applied, conflicting) and in the
// dead-letter topic, and classified:
//
//	accepted by the gateway:  processed | dead_lettered | pending | unaccounted
//	rejected at admission:    rejected (and rejected_but_found, an anomaly)
//	unknown client outcome:   unknown_processed | unknown_dead_lettered | unknown_not_found
//
// pending and unaccounted both mean "accepted, not found": pending when the
// consumer groups still had lag at the cutoff (the event may be on its way),
// unaccounted when they had none. The report claims zero loss only if no
// accepted ID is pending or unaccounted. FILTERED events are not recorded by
// ID (the processor counts them), so with filters configured they appear as
// unaccounted; the default pipeline has no filters.
//
// The report is deterministic: the same fixture and the same stored state
// give the same report (IDs are sorted; examples are the first IDs of each
// class).
package accounting

import (
	"bufio"
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"time"
)

// Client outcomes.
const (
	Accepted = "accepted"
	Rejected = "rejected"
	Unknown  = "unknown"
)

// Classes.
const (
	ClassProcessed           = "processed"
	ClassDeadLettered        = "dead_lettered"
	ClassPending             = "pending"
	ClassUnaccounted         = "unaccounted"
	ClassRejected            = "rejected"
	ClassRejectedButFound    = "rejected_but_found"
	ClassUnknownProcessed    = "unknown_processed"
	ClassUnknownDeadLettered = "unknown_dead_lettered"
	ClassUnknownNotFound     = "unknown_not_found"
)

// Attempt is one line of the client's outcome file.
type Attempt struct {
	EventID string `json:"event_id"`
	Outcome string `json:"outcome"`
	Code    string `json:"code,omitempty"`
}

// MaxAttempts bounds a fixture.
const MaxAttempts = 1_000_000

// ReadAttempts parses JSON lines strictly.
func ReadAttempts(r io.Reader) ([]Attempt, error) {
	var out []Attempt
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 64<<10)
	for line := 1; sc.Scan(); line++ {
		if len(sc.Bytes()) == 0 {
			continue
		}
		var a Attempt
		dec := json.NewDecoder(bytes.NewReader(sc.Bytes()))
		dec.DisallowUnknownFields()
		if err := dec.Decode(&a); err != nil {
			return nil, fmt.Errorf("accounting: line %d: %w", line, err)
		}
		switch {
		case a.EventID == "" || len(a.EventID) > 128:
			return nil, fmt.Errorf("accounting: line %d: event_id must be 1..128 bytes", line)
		case a.Outcome != Accepted && a.Outcome != Rejected && a.Outcome != Unknown:
			return nil, fmt.Errorf("accounting: line %d: outcome must be accepted, rejected or unknown", line)
		}
		out = append(out, a)
		if len(out) > MaxAttempts {
			return nil, fmt.Errorf("accounting: more than %d attempts", MaxAttempts)
		}
	}
	return out, sc.Err()
}

// DeadLetter is the latest dead letter of an ID.
type DeadLetter struct {
	Stage, Reason string
}

// Observation is what the stores held at the cutoff.
type Observation struct {
	Applied     []string              // IDs the aggregation stage applied
	Conflicting []string              // IDs also seen with other content (never applied twice)
	DeadLetters map[string]DeadLetter // by event ID
	// Lag is the consumer groups' total lag at the cutoff; -1 if unknown
	// (treated like lag: nothing is called lost).
	Lag int64
	// Windows and FinalWindows describe the tenant's latest aggregate
	// revisions in the state.
	Windows, FinalWindows int
}

// Report is the reconciliation report.
type Report struct {
	TenantID string    `json:"tenant_id"`
	Stage    string    `json:"stage"`
	Cutoff   time.Time `json:"cutoff"`
	// Settled: the lag reached zero within the settle time (SettleWait).
	Settled    bool   `json:"settled"`
	SettleWait string `json:"settle_wait"`
	Lag        int64  `json:"lag_at_cutoff"`

	Attempts          int `json:"attempts"`           // lines in the client file
	IDs               int `json:"ids"`                // distinct event IDs
	DuplicateAttempts int `json:"duplicate_attempts"` // attempts beyond the first per ID
	ClientAccepted    int `json:"client_accepted"`
	ClientRejected    int `json:"client_rejected"`
	ClientUnknown     int `json:"client_unknown"`

	Classes     map[string]int      `json:"classes"`
	Examples    map[string][]string `json:"examples"` // first 10 IDs of each class
	Conflicting int                 `json:"conflicting"`
	Windows     int                 `json:"windows"`
	Final       int                 `json:"final_windows"`

	// DLQScanLimited: the tenant's dead letters exceeded the scan bound;
	// IDs beyond it count as not dead-lettered.
	DLQScanLimited bool `json:"dlq_scan_limited,omitempty"`

	ZeroLoss  bool   `json:"zero_loss"`
	Statement string `json:"statement"`
}

const maxExamples = 10

// finalOutcome merges an ID's attempts: accepted if any attempt was
// accepted, else unknown if any was unknown, else rejected. A retry of an
// unknown attempt that was then accepted is accepted.
func finalOutcome(prev, next string) string {
	switch {
	case prev == Accepted || next == Accepted:
		return Accepted
	case prev == Unknown || next == Unknown:
		return Unknown
	default:
		return Rejected
	}
}

// Build classifies every ID.
func Build(tenant, stage string, attempts []Attempt, obs Observation, cutoff time.Time, settled bool, wait time.Duration) (*Report, error) {
	if len(attempts) == 0 {
		return nil, errors.New("accounting: no attempts")
	}
	outcome := map[string]string{}
	r := &Report{TenantID: tenant, Stage: stage, Cutoff: cutoff.UTC(), Settled: settled, SettleWait: wait.String(), Lag: obs.Lag,
		Attempts: len(attempts), Classes: map[string]int{}, Examples: map[string][]string{}, Conflicting: len(obs.Conflicting),
		Windows: obs.Windows, Final: obs.FinalWindows}
	for _, a := range attempts {
		if prev, ok := outcome[a.EventID]; ok {
			r.DuplicateAttempts++
			outcome[a.EventID] = finalOutcome(prev, a.Outcome)
		} else {
			outcome[a.EventID] = a.Outcome
		}
	}
	ids := make([]string, 0, len(outcome))
	for id := range outcome {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	r.IDs = len(ids)
	applied := map[string]bool{}
	for _, id := range obs.Applied {
		applied[id] = true
	}
	for _, id := range ids {
		_, dead := obs.DeadLetters[id]
		var class string
		switch o := outcome[id]; o {
		case Accepted:
			r.ClientAccepted++
			switch {
			case applied[id]:
				class = ClassProcessed
			case dead:
				class = ClassDeadLettered
			case obs.Lag != 0:
				class = ClassPending
			default:
				class = ClassUnaccounted
			}
		case Rejected:
			r.ClientRejected++
			class = ClassRejected
			if applied[id] || dead {
				class = ClassRejectedButFound
			}
		default:
			r.ClientUnknown++
			switch {
			case applied[id]:
				class = ClassUnknownProcessed
			case dead:
				class = ClassUnknownDeadLettered
			default:
				class = ClassUnknownNotFound
			}
		}
		r.Classes[class]++
		if len(r.Examples[class]) < maxExamples {
			r.Examples[class] = append(r.Examples[class], id)
		}
	}
	lost, pending := r.Classes[ClassUnaccounted], r.Classes[ClassPending]
	r.ZeroLoss = lost == 0 && pending == 0 && r.Classes[ClassRejectedButFound] == 0
	switch {
	case lost > 0:
		r.Statement = fmt.Sprintf("NOT zero loss: %d accepted IDs are not in the state or the DLQ and the pipeline had no lag at the cutoff", lost)
	case pending > 0:
		r.Statement = fmt.Sprintf("no claim: %d accepted IDs are not found yet and the pipeline still had lag %d at the cutoff (settle longer)", pending, obs.Lag)
	case r.Classes[ClassRejectedButFound] > 0:
		r.Statement = fmt.Sprintf("anomaly: %d IDs rejected at admission were found downstream", r.Classes[ClassRejectedButFound])
	default:
		r.Statement = fmt.Sprintf("zero loss for this fixture: every accepted ID (%d) was processed (%d) or dead-lettered (%d) by the cutoff",
			r.ClientAccepted, r.Classes[ClassProcessed], r.Classes[ClassDeadLettered])
	}
	return r, nil
}
