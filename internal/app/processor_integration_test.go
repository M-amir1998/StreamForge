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
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// Ingest → Kafka → processor → normalized topic, all through real services.
func TestIngestToProcessorKafka(t *testing.T) {
	b := os.Getenv("SF_KAFKA_BROKERS")
	if b == "" {
		t.Skip("SF_KAFKA_BROKERS not set; run scripts/test/integration.sh")
	}
	brokers := strings.Split(b, ",")
	dir := t.TempDir()
	sum := sha256.Sum256([]byte("tok"))
	tf := filepath.Join(dir, "tokens.json")
	if err := os.WriteFile(tf, []byte(`[{"token_sha256":"`+hex.EncodeToString(sum[:])+`","subject":"t","tenant_id":"tenant-e2e","scopes":["ingest"]}]`), 0o600); err != nil {
		t.Fatal(err)
	}
	icfg := config.DefaultIngest()
	icfg.Broker.Brokers, icfg.TokensFile = brokers, tf
	icfg.HTTPAddr, icfg.GRPCAddr, icfg.AdminAddr = freeAddr(t), "", freeAddr(t)
	pcfg := config.DefaultProcessor()
	pcfg.Broker.Brokers, pcfg.AdminAddr = brokers, freeAddr(t)
	pcfg.Consumer.Group = fmt.Sprintf("it-processor-%d", time.Now().UnixNano())
	pcfg.Consumer.CommitInterval = config.Duration{Duration: 100 * time.Millisecond}

	ctx, cancel := context.WithCancel(context.Background())
	idone, pdone := make(chan error, 1), make(chan error, 1)
	go func() { idone <- RunIngest(ctx, icfg, slog.New(slog.DiscardHandler)) }()
	waitReady(t, "http://"+icfg.AdminAddr+"/readyz")
	go func() { pdone <- RunProcessor(ctx, pcfg, slog.New(slog.DiscardHandler)) }()
	waitReady(t, "http://"+pcfg.AdminAddr+"/readyz")
	defer func() {
		cancel()
		for _, c := range []chan error{idone, pdone} {
			if err := <-c; err != nil {
				t.Error(err)
			}
		}
	}()

	run := time.Now().UnixNano()
	var events []string
	want := map[string]bool{}
	for i := range 20 {
		id := fmt.Sprintf("e2e-%d-%d", run, i)
		want[id] = true
		events = append(events, fmt.Sprintf(`{"event_id":%q,"source_id":"dev-%d","event_type":"infra.health","schema_version":1,"event_time":%q,"payload":{"host":"h%d","cpu_pct":%d,"mem_pct":1,"healthy":true}}`,
			id, i%3, time.Now().UTC().Add(-time.Second).Format(time.RFC3339Nano), i%3, i))
	}
	req, _ := http.NewRequest(http.MethodPost, "http://"+icfg.HTTPAddr+"/v1/events/batch", strings.NewReader(`{"events":[`+strings.Join(events, ",")+`]}`))
	req.Header.Set("Authorization", "Bearer tok")
	req.Header.Set("Content-Type", "application/json")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK && resp.StatusCode != http.StatusAccepted {
		t.Fatalf("batch status %d", resp.StatusCode)
	}

	c, err := kafka.NewConsumer(kafka.Config{Brokers: brokers, FetchMaxWait: 100 * time.Millisecond},
		fmt.Sprintf("it-normalized-reader-%d", run), []string{topics.Normalized}, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(context.Background())
	deadline := time.Now().Add(60 * time.Second)
	for len(want) > 0 && time.Now().Before(deadline) {
		pctx, pcancel := context.WithTimeout(context.Background(), time.Second)
		f, _ := c.Poll(pctx, 1000)
		pcancel()
		for _, r := range f.Records {
			n, err := pipeline.DecodeNormalized(r.Value)
			if err != nil || !want[n.EventID] {
				continue
			}
			if n.TenantID != "tenant-e2e" || string(r.Key) != n.TenantID+"|"+n.AggregationKey || n.Lineage.SourceTopic != topics.Raw {
				t.Fatalf("normalized record %s: key %q lineage %+v", n.EventID, r.Key, n.Lineage)
			}
			delete(want, n.EventID)
		}
	}
	if len(want) > 0 {
		t.Fatalf("%d events never reached %s", len(want), topics.Normalized)
	}
}
