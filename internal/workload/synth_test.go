package workload

import (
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
