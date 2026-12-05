package workload

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/schema"
)

func TestDeterministic(t *testing.T) {
	spec := DefaultSpec()
	spec.DuplicateRate, spec.InvalidRate, spec.Disorder = 0.1, 0.1, time.Second
	a, _ := New(spec)
	b, _ := New(spec)
	for i := 0; i < 500; i++ {
		x, y := a.Next(), b.Next()
		if x.Kind != y.Kind || x.Tenant != y.Tenant || x.Sub.EventID != y.Sub.EventID || string(x.Sub.Payload) != string(y.Sub.Payload) || !x.Sub.EventTime.Equal(y.Sub.EventTime) {
			t.Fatalf("diverged at %d", i)
		}
	}
}

func TestKindsAreFaithful(t *testing.T) {
	spec := DefaultSpec()
	spec.DuplicateRate, spec.InvalidRate = 0.1, 0.1
	g, _ := New(spec)
	reg := schema.Builtin()
	seen := map[event.Key]string{}
	counts := map[Kind]int{}
	for i := 0; i < 2000; i++ {
		it := g.Next()
		counts[it.Kind]++
		a, err := reg.Admit(it.Sub, it.Tenant, "", it.Sub.EventTime, event.DefaultTimePolicy)
		switch it.Kind {
		case Invalid:
			if err == nil {
				t.Fatal("invalid item admitted")
			}
		case Normal:
			if err != nil {
				t.Fatalf("normal item rejected: %v", err)
			}
			if _, dup := seen[a.Envelope.Key()]; dup {
				t.Fatal("normal item reused an id")
			}
			seen[a.Envelope.Key()] = a.SemanticHash
		case Duplicate:
			if err != nil {
				t.Fatal(err)
			}
			if h, ok := seen[a.Envelope.Key()]; !ok || h != a.SemanticHash {
				t.Fatal("duplicate is not an exact resend")
			}
		}
	}
	if counts[Duplicate] < 100 || counts[Invalid] < 100 {
		t.Fatalf("rates not applied: %v", counts)
	}
}

func TestSpecValidation(t *testing.T) {
	s := DefaultSpec()
	s.DuplicateRate = 2
	if _, err := New(s); err == nil {
		t.Fatal("bad rate accepted")
	}
	s = DefaultSpec()
	s.Tenants = []string{"Bad Tenant"}
	if _, err := New(s); err == nil {
		t.Fatal("bad tenant accepted")
	}
	for _, bad := range []func(*Spec){
		func(s *Spec) { s.LateRate = 0.1 }, // no LateBy
		func(s *Spec) { s.LateRate, s.LateBy = 1.5, time.Minute },
		func(s *Spec) { s.LateRate, s.LateBy, s.LateAfter = 0.1, time.Minute, -1 },
	} {
		s = DefaultSpec()
		bad(&s)
		if _, err := New(s); err == nil {
			t.Fatalf("late spec %+v accepted", s)
		}
	}
}

// Late events start only after LateAfter new events, are LateBy behind the
// stream, stay valid, and are never resent as duplicates.
func TestLateEvents(t *testing.T) {
	s := DefaultSpec()
	s.LateRate, s.LateBy, s.LateAfter, s.DuplicateRate = 0.2, 5*time.Minute, 100, 0.1
	g, err := New(s)
	if err != nil {
		t.Fatal(err)
	}
	reg := schema.Builtin()
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	late, newEvents := 0, 0
	lateIDs := map[string]bool{}
	for i := range 5000 {
		now := at.Add(time.Duration(i) * time.Millisecond)
		it := g.NextAt(now)
		if it.Kind == Duplicate {
			if lateIDs[it.Sub.EventID] {
				t.Fatalf("late event %s resent as a duplicate", it.Sub.EventID)
			}
			continue
		}
		newEvents++
		switch it.Kind {
		case Late:
			late++
			lateIDs[it.Sub.EventID] = true
			if newEvents <= s.LateAfter {
				t.Fatalf("late event number %d before late_after", newEvents)
			}
			if !it.Sub.EventTime.Equal(now.Add(-s.LateBy)) {
				t.Fatalf("late event time %v at %v", it.Sub.EventTime, now)
			}
		case Normal:
			if !it.Sub.EventTime.Equal(now) {
				t.Fatalf("normal event time %v at %v", it.Sub.EventTime, now)
			}
		}
		// Received at the scheduled time: a late event is LateBy old, within the past-age policy.
		if _, err := reg.Admit(it.Sub, it.Tenant, "", now, event.DefaultTimePolicy); err != nil {
			t.Fatalf("%s: %v", it.Kind, err)
		}
	}
	if frac := float64(late) / float64(newEvents-s.LateAfter); frac < 0.17 || frac > 0.23 {
		t.Fatalf("late fraction %.3f, want about 0.2", frac)
	}
}

// Every pad size up to the bound yields valid events whose JSON grows by the
// pad, and IDs carry the run prefix.
func TestPaddingAndPrefixStayValid(t *testing.T) {
	reg := schema.Builtin()
	base := 0
	for _, pad := range []int{0, 1, 50, 128, 200, 300, MaxPadBytes} {
		spec := DefaultSpec()
		spec.IDPrefix, spec.PadBytes, spec.Types = "r20261205-ab12.", pad, []string{"http.request"}
		g, err := New(spec)
		if err != nil {
			t.Fatal(err)
		}
		size := 0
		for range 200 {
			it := g.Next()
			if !strings.HasPrefix(it.Sub.EventID, spec.IDPrefix+"e-") {
				t.Fatalf("id %q", it.Sub.EventID)
			}
			if _, err := reg.Admit(it.Sub, it.Tenant, "", it.Sub.EventTime, event.DefaultTimePolicy); err != nil {
				t.Fatalf("pad %d: %v", pad, err)
			}
			b, _ := json.Marshal(it.Sub)
			size += len(b)
		}
		size /= 200
		if pad == 0 {
			base = size
		}
		// Padding adds itself plus at most the correlation_id key (20 bytes).
		if d := size - base - pad; d < 0 || d > 20 {
			t.Fatalf("pad %d: mean size %d, base %d", pad, size, base)
		}
	}
	s := DefaultSpec()
	s.PadBytes = MaxPadBytes + 1
	if _, err := New(s); err == nil {
		t.Fatal("pad beyond the bound accepted")
	}
	s = DefaultSpec()
	s.IDPrefix = "bad prefix"
	if _, err := New(s); err == nil {
		t.Fatal("invalid prefix accepted")
	}
}

func TestNextAtUsesTheScheduleAndHotKeysShareAPartitionKey(t *testing.T) {
	spec := DefaultSpec()
	spec.HotKeyRate, spec.Sources = 1, 50
	g, _ := New(spec)
	at := time.Date(2026, 12, 5, 10, 0, 0, 0, time.UTC)
	keys := map[string]bool{}
	for i := range 100 {
		it := g.NextAt(at.Add(time.Duration(i) * time.Millisecond))
		if !it.Sub.EventTime.Equal(at.Add(time.Duration(i) * time.Millisecond)) {
			t.Fatalf("event time %v", it.Sub.EventTime)
		}
		keys[it.Tenant+"/"+it.Sub.SourceID] = true
	}
	if len(keys) != len(spec.Tenants) {
		t.Fatalf("hot events use %d partition keys", len(keys))
	}
}
