package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"log/slog"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/M-amir1998/StreamForge/internal/accounting"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/loadgen"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

func TestLoadWritesARunDirectory(t *testing.T) {
	b := memory.New(memory.Config{})
	_ = b.CreateTopic(topics.Raw, 4)
	svc, _ := ingress.New(ingress.Config{RawTopic: topics.Raw}, schema.Builtin(), b.Producer(), nil)
	const secret = "load-test-secret-token"
	sum := sha256.Sum256([]byte(secret))
	st, _ := auth.NewStaticTokens([]auth.TokenEntry{{TokenSHA256: hex.EncodeToString(sum[:]), Subject: "s", TenantID: "tenant-a", Scopes: []string{"ingest"}}})
	srv := httptest.NewServer(ingress.HTTPHandler(svc, st, ingress.HTTPConfig{}, slog.New(slog.DiscardHandler)))
	defer srv.Close()

	dir := t.TempDir()
	tokens := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tokens, []byte(`{"tenant-a":"`+secret+`"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	root := filepath.Join(dir, "results")
	var out, errb bytes.Buffer
	args := []string{"load", "-url", srv.URL, "-tokens-file", tokens, "-results", root, "-reserve-gib", "0", "-rate", "400",
		"-duration", "1s", "-warmup", "200ms", "-batch", "20", "-invalid-rate", "0.05", "-gateway-config", "../../configs/local/ingest.json", "-label", "study=test"}
	if code := run(context.Background(), args, &out, &errb); code != 0 {
		t.Fatalf("exit %d: %s %s", code, out.String(), errb.String())
	}
	runs, _ := os.ReadDir(root)
	if len(runs) != 1 || !loadgen.ValidRunID(runs[0].Name()) {
		t.Fatalf("%v", runs)
	}
	rd := filepath.Join(root, runs[0].Name())
	var m loadgen.Manifest
	readJSON(t, filepath.Join(rd, "manifest.json"), &m)
	if m.Status != "completed" || len(m.Files) != 7 {
		t.Fatalf("%+v", m)
	}
	for _, f := range m.Files {
		body, err := os.ReadFile(filepath.Join(rd, f))
		if err != nil {
			t.Fatal(err)
		}
		if bytes.Contains(body, []byte(secret)) || bytes.Contains(body, []byte(dir)) || bytes.Contains(body, []byte(filepath.ToSlash(dir))) {
			t.Fatalf("%s carries the token or a local path", f)
		}
	}
	var rep loadgen.Report
	readJSON(t, filepath.Join(rd, "metrics.json"), &rep)
	if rep.Total.Scheduled != 400 || rep.Total.Shed != 0 || rep.Total.Classes["accepted"]+rep.Total.Classes["rejected"] != 400 {
		t.Fatalf("%+v", rep.Total)
	}
	var cfg loadConfig
	readJSON(t, filepath.Join(rd, "config.json"), &cfg)
	if cfg.Gateway == nil || cfg.Gateway.TenantRate != 2000 || cfg.Labels["study"] != "test" || !strings.HasPrefix(cfg.Workload.IDPrefix, runs[0].Name()) {
		t.Fatalf("%+v", cfg)
	}
	// The outcome file is the accounting tool's input, one line per event.
	f, _ := os.Open(filepath.Join(rd, "outcomes.jsonl"))
	defer f.Close()
	att, err := accounting.ReadAttempts(f)
	if err != nil || len(att) != 400 || !strings.HasPrefix(att[0].EventID, runs[0].Name()+".e-") {
		t.Fatalf("%d attempts: %v", len(att), err)
	}
	if int64(len(b.AllRecords(topics.Raw))) != rep.Total.Classes["accepted"] {
		t.Fatal("raw topic and accepted count differ")
	}

	// Usage errors exit 2; a run never starts below the disk reserve.
	if code := run(context.Background(), []string{"load", "-tokens-file", tokens, "-mode", "x"}, &out, &errb); code != 2 {
		t.Fatalf("bad mode: exit %d", code)
	}
	errb.Reset()
	if code := run(context.Background(), []string{"load", "-tokens-file", tokens, "-results", root, "-reserve-gib", "1e9"}, &out, &errb); code != 1 ||
		!strings.Contains(errb.String(), "below") {
		t.Fatalf("reserve: exit %d %s", code, errb.String())
	}
}

func readJSON(t *testing.T, path string, v any) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if err := json.Unmarshal(b, v); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
}
