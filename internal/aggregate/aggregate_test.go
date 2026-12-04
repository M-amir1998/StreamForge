package aggregate

import (
	"errors"
	"math/big"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/state"
)

var t0 = time.Date(2026, 3, 1, 12, 0, 0, 0, time.UTC)

func win(count, rev int64, final bool) state.Window {
	w := state.Window{Key: state.WindowKey{TenantID: "t1", Stage: "agg.v2", AggregationKey: "infra.health|h1", Metric: "cpu_pct", Size: time.Minute, Start: t0},
		End: t0.Add(time.Minute), Partition: 2, EventType: "infra.health", Entity: "h1", Count: count,
		Sum: big.NewInt(count * 1_500_000), Min: big.NewInt(-250_000), Max: big.NewInt(3_000_000), Revision: rev}
	if final {
		w.FinalizedBy = state.FinalizedByWatermark
	}
	return w
}

func TestRoundTripAndDeterminism(t *testing.T) {
	r := FromWindow(win(4, 4, false))
	b1, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	b2, _ := FromWindow(win(4, 4, false)).Encode()
	if string(b1) != string(b2) {
		t.Fatal("encoding is not deterministic")
	}
	d, err := Decode(b1)
	if err != nil {
		t.Fatal(err)
	}
	if !same(d, r) || d.Sum != "6.000000" || d.Min != "-0.250000" || d.Status != StatusProvisional || string(d.Key()) != "t1|infra.health|h1" {
		t.Fatalf("decoded %+v", d)
	}
	f := FromWindow(win(4, 5, true))
	if f.Status != StatusFinal || f.OutputID == r.OutputID || f.WindowID() != r.WindowID() {
		t.Fatalf("final %+v", f)
	}
	// The output ID is a stable function of the window identity and revision.
	if got := OutputID("agg.v2", "t1", "k", "m", 60000, t0, 3); got != OutputID("agg.v2", "t1", "k", "m", 60000, t0.In(time.FixedZone("X", 3600)), 3) || len(got) != 32 {
		t.Fatalf("output id %q", got)
	}
}

func TestDecodeRejects(t *testing.T) {
	good, _ := FromWindow(win(2, 2, false)).Encode()
	cases := map[string]string{
		"unknown field": strings.Replace(string(good), `"count"`, `"extra":1,"count"`, 1),
		"revision":      strings.Replace(string(good), `"revision":2`, `"revision":3`, 1),
		"status":        strings.Replace(string(good), `"provisional"`, `"final"`, 1),
		"decimal":       strings.Replace(string(good), `"sum":"3.000000"`, `"sum":"3.0000001"`, 1),
		"trailing":      string(good) + `{}`,
		"version":       strings.Replace(string(good), `"aggregate_version":1`, `"aggregate_version":2`, 1),
	}
	for name, in := range cases {
		if in == string(good) {
			t.Fatalf("%s: mutation did not apply", name)
		}
		if _, err := Decode([]byte(in)); err == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}

func TestViewKeepsHighestRevision(t *testing.T) {
	v := NewView()
	r2, r3, r4 := FromWindow(win(2, 2, false)), FromWindow(win(3, 3, false)), FromWindow(win(3, 4, true))
	for _, step := range []struct {
		r       *Record
		changed bool
	}{{r3, true}, {r2, false}, {r3, false}, {r4, true}, {r3, false}} {
		if changed, err := v.Add(step.r); err != nil || changed != step.changed {
			t.Fatalf("add rev %d: %v %v", step.r.Revision, changed, err)
		}
	}
	got, ok := v.Latest("agg.v2", "t1", "infra.health|h1", "cpu_pct", time.Minute, t0)
	if !ok || got.Revision != 4 || got.Status != StatusFinal || v.Len() != 1 || v.Duplicates != 1 || v.Stale != 2 {
		t.Fatalf("view %+v dup %d stale %d", got, v.Duplicates, v.Stale)
	}
	bad := *r4
	bad.Sum = "1.000000"
	if _, err := v.Add(&bad); !errors.Is(err, ErrDivergent) {
		t.Fatalf("divergent duplicate: %v", err)
	}
}
