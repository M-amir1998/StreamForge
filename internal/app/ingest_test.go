package app

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/config"
)

func freeAddr(t *testing.T) string {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer l.Close()
	return l.Addr().String()
}

type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

func waitReady(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		resp, err := http.Get(url)
		if err == nil {
			resp.Body.Close()
			if resp.StatusCode == 200 {
				return
			}
		}
		time.Sleep(20 * time.Millisecond) // polling a readiness endpoint, not synchronizing on time
	}
	t.Fatal("service never became ready")
}

// Cancelling the context runs the ordered shutdown: readiness drops, the
// listeners close, and RunIngest returns nil within the shutdown timeout.
func TestRunIngestLifecycle(t *testing.T) {
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("tok"))
	tf := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tf, []byte(`[{"token_sha256":"`+hex.EncodeToString(sum[:])+`","subject":"t","tenant_id":"tenant-a","scopes":["ingest"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultIngest()
	cfg.Broker.Kind = "memory"
	cfg.TokensFile = tf
	cfg.HTTPAddr, cfg.GRPCAddr, cfg.AdminAddr = freeAddr(t), freeAddr(t), freeAddr(t)
	cfg.ShutdownTimeout = config.Duration{Duration: 5 * time.Second}
	logs := &syncBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunIngest(ctx, cfg, slog.New(slog.NewJSONHandler(logs, nil))) }()
	waitReady(t, "http://"+cfg.AdminAddr+"/readyz")

	body := fmt.Sprintf(`{"event_id":"lc-1","source_id":"s","event_type":"infra.health","schema_version":1,"event_time":%q,"payload":{"host":"h","cpu_pct":1,"mem_pct":1,"healthy":true}}`,
		time.Now().UTC().Add(-time.Second).Format(time.RFC3339Nano))
	req, _ := http.NewRequest(http.MethodPost, "http://"+cfg.HTTPAddr+"/v1/events", strings.NewReader(body))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("shutdown did not complete")
	}
	out := logs.String()
	if !strings.Contains(out, "shutdown complete") || !strings.Contains(out, `"accepted":1`) {
		t.Fatalf("logs: %s", out)
	}
	if _, err := http.Get("http://" + cfg.HTTPAddr + "/v1/events"); err == nil {
		t.Fatal("listener still open after shutdown")
	}
}

func TestRunIngestFailsFastOnBadConfig(t *testing.T) {
	cfg := config.DefaultIngest()
	cfg.Broker.Kind = "memory" // tokens file missing
	if err := RunIngest(context.Background(), cfg, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("started without auth configuration")
	}
}
