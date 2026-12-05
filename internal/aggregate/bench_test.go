package aggregate

import "testing"

// The sink's per-record work before the insert: strict decoding of an
// aggregate revision and its reduction into the latest-revision view.
func BenchmarkDecodeAndView(b *testing.B) {
	data, err := FromWindow(win(4, 4, false)).Encode()
	if err != nil {
		b.Fatal(err)
	}
	v := NewView()
	b.ReportAllocs()
	b.SetBytes(int64(len(data)))
	for b.Loop() {
		r, err := Decode(data)
		if err != nil {
			b.Fatal(err)
		}
		if _, err := v.Add(r); err != nil {
			b.Fatal(err)
		}
	}
}
