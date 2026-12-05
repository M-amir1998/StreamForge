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
