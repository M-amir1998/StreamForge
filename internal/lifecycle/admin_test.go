package lifecycle

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// pprof is served only by the admin mux and only when enabled.
func TestPprofOnlyWhenEnabled(t *testing.T) {
	get := func(h http.Handler, path string) int {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
		return w.Code
	}
	off := AdminMux(NewHealth(), nil, false)
	on := AdminMux(NewHealth(), nil, true)
	for _, p := range []string{"/debug/pprof/", "/debug/pprof/heap", "/debug/pprof/goroutine?debug=1"} {
		if c := get(off, p); c != http.StatusNotFound {
			t.Fatalf("disabled %s: %d", p, c)
		}
		if c := get(on, p); c != http.StatusOK {
			t.Fatalf("enabled %s: %d", p, c)
		}
	}
	if c := get(off, "/healthz"); c != http.StatusOK {
		t.Fatalf("healthz %d", c)
	}
}
