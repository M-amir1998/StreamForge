package event

import (
	"errors"
	"strings"
	"testing"
)

var scanCases = []string{
	``, ` `, `{}`, `[]`, `null`, `true`, `false`, `0`, `-0.5e+3`, `"x"`, `{} {}`, `{} x`, `[1,2,]`, `{"a":1,}`,
	`{"a":1,"a":2}`, `{"a":1,"A":2}`, `{"a":{"b":1,"B":2}}`, `{"a":[{"x":1},{"x":2}]}`, `{"a":[{"x":1,"x":2}]}`,
	`{"a":1,"a":2}`, `{"é":1,"É":2}`, `{"K":1,"k":2}`, "{\"K\":1,\"k\":2}", `{"a\"b":1}`, `{"a\\":1}`,
	`{"a":"\x01"}`, `{"a":"\q"}`, `{"a":"\u12"}`, `{"a":01}`, `{"a":1.}`, `{"a":.5}`, `{"a":1e}`, `{"a":-}`,
	`{"a":tru}`, `{"a" 1}`, `{"a":1 "b":2}`, `{1:2}`, `{"a":1]`, `[1}`, `{"a":"b`, "{\"a\":\"\xff\",\"b\":1}",
	"{\"\xff\":1,\"\xfe\":2}", `{"event_id":"x","Event_ID":"y"}`, `{"event_id":"x","unknown":1}`,
	`{"payload":{"x":1},"event_id":"e"}`, strings.Repeat("[", 16) + strings.Repeat("]", 16),
	strings.Repeat("[", 17) + strings.Repeat("]", 17), strings.Repeat(`{"a":`, 17) + "1" + strings.Repeat("}", 17),
	`{"a":1,"b":2,"c":3,"d":4,"e":5,"f":6,"g":7,"h":8,"i":9,"j":10,"k":11,"l":12,"m":13,"n":14,"o":15,"p":16,"q":17,"r":18,"a":19}`,
}

func sameError(a, b error) bool {
	if a == nil || b == nil {
		return a == nil && b == nil
	}
	var va, vb *ValidationError
	if errors.As(a, &va) != errors.As(b, &vb) {
		return false
	}
	return a.Error() == b.Error()
}

func TestCheckKeysMatchesTheTokenWalk(t *testing.T) {
	top := fieldNames(&Submission{})
	for _, in := range scanCases {
		for _, tl := range []map[string]bool{nil, top} {
			fast, ref := checkKeys([]byte(in), tl), checkKeysTokens([]byte(in), tl)
			if !sameError(fast, ref) {
				t.Errorf("%q (top-level check %v): fast %v, reference %v", in, tl != nil, fast, ref)
			}
		}
	}
}

// The fast scanner and encoding/json's token walk agree on every input.
func FuzzCheckKeysMatches(f *testing.F) {
	for _, c := range scanCases {
		f.Add([]byte(c), false)
	}
	f.Add([]byte(`{"event_id":"e","source_id":"s","event_type":"device.temperature","schema_version":1,"event_time":"2026-01-01T00:00:00Z","payload":{"device_id":"d","value":1,"unit":"C"}}`), true)
	top := fieldNames(&Submission{})
	f.Fuzz(func(t *testing.T, data []byte, withTop bool) {
		tl := map[string]bool(nil)
		if withTop {
			tl = top
		}
		fast, ref := checkKeys(data, tl), checkKeysTokens(data, tl)
		if !sameError(fast, ref) {
			t.Fatalf("%q: fast %v, reference %v", data, fast, ref)
		}
	})
}

func BenchmarkCheckKeys(b *testing.B) {
	data, _ := EncodeEnvelope(benchEnvelope())
	top := fieldNames(&Envelope{})
	for name, f := range map[string]func([]byte, map[string]bool) error{"scan": checkKeys, "tokens": checkKeysTokens} {
		b.Run(name, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if err := f(data, top); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}
