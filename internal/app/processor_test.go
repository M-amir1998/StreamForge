package app

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/http"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/config"
)

func TestRunProcessorLifecycle(t *testing.T) {
	cfg := config.DefaultProcessor()
	cfg.Broker.Kind = "memory"
	cfg.AdminAddr = freeAddr(t)
	logs := &syncBuf{}
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() { done <- RunProcessor(ctx, cfg, slog.New(slog.NewJSONHandler(logs, nil))) }()
	waitReady(t, "http://"+cfg.AdminAddr+"/readyz")
	resp, err := http.Get("http://" + cfg.AdminAddr + "/status")
	if err != nil {
		t.Fatal(err)
	}
	var st struct {
		Group      string           `json:"group"`
		Partitions []map[string]any `json:"partitions"`
		Stats      map[string]int64 `json:"stats"`
	}
	err = json.NewDecoder(resp.Body).Decode(&st)
	resp.Body.Close()
	if err != nil || st.Group != "sf-processor" || st.Stats == nil {
		t.Fatalf("status %+v %v", st, err)
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(15 * time.Second):
		t.Fatal("processor did not stop")
	}
}

func TestRunProcessorRejectsDrainBeyondRebalance(t *testing.T) {
	cfg := config.DefaultProcessor()
	cfg.AdminAddr = "127.0.0.1:0"
	cfg.Consumer.DrainTimeout = config.Duration{Duration: 40 * time.Second} // + 10s commit > 45s rebalance
	if err := RunProcessor(context.Background(), cfg, slog.New(slog.DiscardHandler)); err == nil {
		t.Fatal("accepted a drain timeout that exceeds the rebalance timeout")
	}
	bad := config.DefaultProcessor()
	bad.Consumer.LowWatermark = bad.Consumer.HighWatermark
	if err := bad.Validate(); err == nil {
		t.Fatal("accepted low watermark == high watermark")
	}
}
