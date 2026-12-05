package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestHealthExitsZeroOnlyOn200(t *testing.T) {
	status := http.StatusOK
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/readyz" {
			http.NotFound(w, r)
			return
		}
		w.WriteHeader(status)
	}))
	defer srv.Close()
	url := srv.URL + "/readyz" // httptest listens on 127.0.0.1
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"health", "-url", url}, &out, &errb); code != 0 {
		t.Fatalf("200: exit %d, stderr %s", code, errb.String())
	}
	if !strings.Contains(out.String(), "/readyz ok") {
		t.Errorf("out=%q", out.String())
	}
	status = http.StatusServiceUnavailable
	errb.Reset()
	if code := run(context.Background(), []string{"health", "-url", url}, &out, &errb); code != 1 || !strings.Contains(errb.String(), "HTTP 503") {
		t.Errorf("503: exit %d, stderr %q", code, errb.String())
	}
	srv.Close()
	if code := run(context.Background(), []string{"health", "-q", "-url", url}, &out, &errb); code != 1 {
		t.Errorf("closed: exit %d", code)
	}
}

func TestHealthRefusesNonLoopbackURLs(t *testing.T) {
	for _, u := range []string{"http://example.com/readyz", "https://127.0.0.1:9181/readyz", "file:///etc/passwd", "http://10.0.0.1:9181/"} {
		var out, errb bytes.Buffer
		if code := run(context.Background(), []string{"health", "-url", u}, &out, &errb); code != 2 {
			t.Errorf("%s: exit %d, want usage error", u, code)
		}
	}
}
