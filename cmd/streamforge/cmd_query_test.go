package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// The sample client sends the token as a bearer header, passes parameters
// through and follows cursors with -all.
func TestQueryClientFollowsCursors(t *testing.T) {
	var seen []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer secret-token" || r.URL.Path != "/v1/analytics/windows" || r.URL.Query().Get("metric") != "cpu_pct" {
			http.Error(w, `{"error":{"code":"unauthenticated"}}`, http.StatusUnauthorized)
			return
		}
		c := r.URL.Query().Get("cursor")
		seen = append(seen, c)
		next := map[string]string{"": "c1", "c1": "c2", "c2": ""}[c]
		fmt.Fprintf(w, `{"data":[],"next_cursor":%q,"meta":{}}`+"\n", next)
	}))
	defer srv.Close()
	t.Setenv("SF_TOKEN", "secret-token")
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"query", "-url", srv.URL, "-all", "windows", "metric=cpu_pct"}, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s", code, errb.String())
	}
	if strings.Join(seen, ",") != ",c1,c2" || strings.Count(out.String(), "\n") != 3 {
		t.Fatalf("cursors %v, output %s", seen, out.String())
	}
	if strings.Contains(out.String()+errb.String(), "secret-token") {
		t.Fatal("token printed")
	}
	t.Setenv("SF_TOKEN", "wrong")
	if code := run(context.Background(), []string{"query", "-url", srv.URL, "windows", "metric=cpu_pct"}, &out, &errb); code != 1 {
		t.Fatalf("unauthorized: exit %d", code)
	}
	if code := run(context.Background(), []string{"query", "-url", srv.URL, "drop-table"}, &out, &errb); code != 2 {
		t.Fatalf("unknown endpoint: exit %d", code)
	}
}
