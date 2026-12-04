//go:build integration

package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker/kafka"
	"github.com/M-amir1998/StreamForge/internal/config"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// The ingest gateway against a real broker: topics are provisioned with their
// specs, an accepted event is durably in sf.raw.v1 when 202 is returned.
func TestRunIngestKafka(t *testing.T) {
	b := os.Getenv("SF_KAFKA_BROKERS")
	if b == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("tok"))
	tf := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tf, []byte(`[{"token_sha256":"`+hex.EncodeToString(sum[:])+`","subject":"t","tenant_id":"tenant-it","scopes":["ingest"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	cfg := config.DefaultIngest()
	cfg.Broker.Brokers = strings.Split(b, ",")
	cfg.TokensFile = tf
	cfg.HTTPAddr, cfg.GRPCAddr, cfg.AdminAddr = freeAddr(t), freeAddr(t), freeAddr(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunIngest(ctx, cfg, slog.New(slog.DiscardHandler)) }()
	defer func() {
		cancel()
		if err := <-done; err != nil {
			t.Error(err)
		}
	}()
	waitReady(t, "http://"+cfg.AdminAddr+"/readyz")

	eventID := fmt.Sprintf("it-%d", time.Now().UnixNano())
	body := fmt.Sprintf(`{"event_id":%q,"source_id":"s","event_type":"infra.health","schema_version":1,"event_time":%q,"payload":{"host":"h","cpu_pct":1,"mem_pct":1,"healthy":true}}`,
		eventID, time.Now().UTC().Add(-time.Second).Format(time.RFC3339Nano))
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

	kc := kafka.Config{Brokers: cfg.Broker.Brokers, FetchMaxWait: 200 * time.Millisecond}
	adm, err := kafka.NewAdmin(kc)
	if err != nil {
		t.Fatal(err)
	}
	defer adm.Close()
	actx, acancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer acancel()
	got, err := adm.DescribeConfigs(actx, topics.Raw)
	if err != nil {
		t.Fatal(err)
	}
	if got["segment.bytes"] != "8388608" || got["retention.bytes"] != "67108864" {
		t.Fatalf("raw topic configs %v", got)
	}

	c, err := kafka.NewConsumer(kc, fmt.Sprintf("it-reader-%d", time.Now().UnixNano()), []string{topics.Raw}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	deadline := time.Now().Add(30 * time.Second)
	for time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(context.Background(), time.Second)
		f, _ := c.Poll(pctx, 1000)
		pcancel()
		for _, r := range f.Records {
			if strings.Contains(string(r.Value), eventID) {
				if !strings.Contains(string(r.Value), `"tenant_id":"tenant-it"`) {
					t.Fatalf("tenant not taken from token: %s", r.Value)
				}
				return
			}
		}
	}
	t.Fatal("accepted event not found in raw topic")
}
