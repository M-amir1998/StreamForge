package accounting

import (
	"fmt"
	"strings"
	"testing"
	"time"
)

var cutoff = time.Date(2026, 3, 1, 0, 0, 0, 0, time.UTC)

func TestReadAttemptsIsStrict(t *testing.T) {
	good := "{\"event_id\":\"a\",\"outcome\":\"accepted\"}\n\n{\"event_id\":\"b\",\"outcome\":\"unknown\",\"code\":\"outcome_unknown\"}\n"
	as, err := ReadAttempts(strings.NewReader(good))
	if err != nil || len(as) != 2 {
		t.Fatalf("%v %v", as, err)
	}
	for _, bad := range []string{`{"event_id":"a","outcome":"ok"}`, `{"event_id":"","outcome":"accepted"}`, `{"event_id":"a","outcome":"accepted","x":1}`, `not json`} {
		if _, err := ReadAttempts(strings.NewReader(bad)); err == nil {
			t.Fatalf("accepted %s", bad)
		}
	}
}

func TestBuildClassifiesEveryID(t *testing.T) {
	var as []Attempt
	add := func(id, o string) { as = append(as, Attempt{EventID: id, Outcome: o}) }
	for i := range 10 {
		add(fmt.Sprintf("ok-%d", i), Accepted)
	}
	add("ok-0", Accepted) // client retry of an accepted event
	add("retry", Unknown) // unknown, then accepted on retry
	add("retry", Accepted)
	add("dead", Accepted)
	add("rej", Rejected)
	add("unk-p", Unknown)
	add("unk-n", Unknown)
	add("missing", Accepted)
	obs := Observation{Applied: []string{"ok-0", "ok-1", "ok-2", "ok-3", "ok-4", "ok-5", "ok-6", "ok-7", "ok-8", "ok-9", "retry", "unk-p"},
		Conflicting: []string{"ok-3"}, DeadLetters: map[string]DeadLetter{"dead": {Stage: "processor", Reason: "invalid_payload"}}, Windows: 4, FinalWindows: 3}

	r, err := Build("t1", "agg.v2", as, obs, cutoff, true, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]int{ClassProcessed: 11, ClassDeadLettered: 1, ClassUnaccounted: 1, ClassRejected: 1, ClassUnknownProcessed: 1, ClassUnknownNotFound: 1}
	if fmt.Sprint(r.Classes) != fmt.Sprint(want) || r.IDs != 16 || r.Attempts != 18 || r.DuplicateAttempts != 2 || r.ClientAccepted != 13 ||
		r.ClientUnknown != 2 || r.ClientRejected != 1 || r.Conflicting != 1 {
		t.Fatalf("report %+v", r)
	}
	if r.ZeroLoss || !strings.HasPrefix(r.Statement, "NOT zero loss: 1") || fmt.Sprint(r.Examples[ClassUnaccounted]) != "[missing]" {
		t.Fatalf("loss not reported: %s", r.Statement)
	}
	// With lag at the cutoff nothing is called lost, and no claim is made.
	obs.Lag = 5
	r, _ = Build("t1", "agg.v2", as, obs, cutoff, false, time.Second)
	if r.Classes[ClassPending] != 1 || r.Classes[ClassUnaccounted] != 0 || r.ZeroLoss || !strings.HasPrefix(r.Statement, "no claim") {
		t.Fatalf("pending: %+v", r)
	}
	// Unknown lag (-1) is not proof of a drained pipeline: still pending.
	obs.Lag = -1
	if r, _ = Build("t1", "agg.v2", as, obs, cutoff, false, time.Second); r.Classes[ClassPending] != 1 || r.ZeroLoss {
		t.Fatalf("unknown lag: %+v", r)
	}
	// Once found, the claim holds.
	obs.Lag, obs.Applied = 0, append(obs.Applied, "missing")
	r, _ = Build("t1", "agg.v2", as, obs, cutoff, true, time.Second)
	if !r.ZeroLoss || !strings.HasPrefix(r.Statement, "zero loss for this fixture") {
		t.Fatalf("claim: %+v", r)
	}
	// A rejected ID found downstream is an anomaly, not zero loss.
	obs.Applied = append(obs.Applied, "rej")
	if r, _ = Build("t1", "agg.v2", as, obs, cutoff, true, time.Second); r.ZeroLoss || r.Classes[ClassRejectedButFound] != 1 {
		t.Fatalf("anomaly: %+v", r)
	}
	// Deterministic.
	a, _ := Build("t1", "s", as, obs, cutoff, true, 0)
	b, _ := Build("t1", "s", as, obs, cutoff, true, 0)
	if fmt.Sprint(a) != fmt.Sprint(b) {
		t.Fatal("not deterministic")
	}
}
