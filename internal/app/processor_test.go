package app

import (
	"context"
	"log/slog"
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
