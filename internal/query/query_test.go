package query

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

func openMemory(*testing.T) (Store, analytics.Projection) {
	return state.NewMemory(), analytics.NewMemory()
}

func TestMemorySuite(t *testing.T) { runSuite(t, openMemory) }

// slow blocks every read until its context ends or release is closed.
type slow struct {
	analytics.Projection
	entered chan struct{}
	release chan struct{}
}

func (s *slow) Latest(ctx context.Context, q analytics.Query) ([]*aggregate.Record, error) {
	s.entered <- struct{}{}
	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-s.release:
		return s.Projection.Latest(ctx, q)
	}
}

type broken struct{ analytics.Projection }

func (broken) Latest(context.Context, analytics.Query) ([]*aggregate.Record, error) {
	return nil, errors.New("dial tcp 127.0.0.1:5432: connection refused")
}

func service(t *testing.T, proj analytics.Projection, mut func(*Config)) (http.Handler, Store) {
	t.Helper()
	st := state.NewMemory()
	stage := statetest.Stage(t)
	fixture(t, st, analytics.NewMemory(), stage, window.Tumbling(time.Minute, 0, 0))
	cfg := testConfig(stage)
	if mut != nil {
		mut(&cfg)
	}
	s, err := New(cfg, proj, st, tokens(t), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	return s.Handler(), st
}

// The server's own deadline answers 504; backend failures 503 with
// Retry-After and no internal detail.
func TestTimeoutAndBackendFailure(t *testing.T) {
	sl := &slow{Projection: analytics.NewMemory(), entered: make(chan struct{}, 10), release: make(chan struct{})}
	h, _ := service(t, sl, func(c *Config) { c.Timeout = 50 * time.Millisecond })
	r := get(t, h, tokQueryT1, "/v1/analytics/windows", nil)
	if r.status != http.StatusGatewayTimeout || r.errCode(t) != "timeout" {
		t.Fatalf("timeout: %d %s", r.status, r.body)
	}
	h, _ = service(t, broken{analytics.NewMemory()}, nil)
	r = get(t, h, tokQueryT1, "/v1/analytics/windows", nil)
	if r.status != http.StatusServiceUnavailable || r.errCode(t) != "backend_unavailable" || r.header.Get("Retry-After") == "" {
		t.Fatalf("backend down: %d %s", r.status, r.body)
	}
	if strings.Contains(string(r.body), "5432") || strings.Contains(string(r.body), "refused") {
		t.Fatalf("error leaks detail: %s", r.body)
	}
	// The state backend does not depend on the projection.
	if r := get(t, h, tokQueryT1, "/v1/analytics/windows", vals("backend", "state")); r.status != 200 {
		t.Fatalf("state backend: %d %s", r.status, r.body)
	}
}

// Requests beyond max_concurrent are refused at once with 429 and
// Retry-After; they never queue.
func TestConcurrencyLimit(t *testing.T) {
	sl := &slow{Projection: analytics.NewMemory(), entered: make(chan struct{}, 10), release: make(chan struct{})}
	h, _ := service(t, sl, func(c *Config) { c.MaxConcurrent = 2 })
	var wg sync.WaitGroup
	for range 2 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			if r := get(t, h, tokQueryT1, "/v1/analytics/windows", nil); r.status != 200 {
				t.Errorf("held request: %d %s", r.status, r.body)
			}
		}()
	}
	<-sl.entered
	<-sl.entered
	r := get(t, h, tokQueryT1, "/v1/analytics/windows", nil)
	if r.status != http.StatusTooManyRequests || r.errCode(t) != "overloaded" || r.header.Get("Retry-After") != "1" {
		t.Fatalf("third request: %d %s", r.status, r.body)
	}
	close(sl.release)
	wg.Wait()
	if r := get(t, h, tokQueryT1, "/v1/analytics/windows", nil); r.status != 200 {
		t.Fatalf("after release: %d", r.status)
	}
}

// The size bound is checked before anything is written: a 422 with a
// complete JSON body, never a truncated 200.
func TestResponseSizeBound(t *testing.T) {
	st := state.NewMemory()
	proj := analytics.NewMemory()
	stage := statetest.Stage(t)
	fixture(t, st, proj, stage, window.Tumbling(time.Minute, 0, 0))
	cfg := testConfig(stage)
	cfg.MaxResponseBytes = 64 << 10
	s, err := New(cfg, proj, st, tokens(t), nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	h := s.Handler()
	if r := get(t, h, tokQueryT1, "/v1/analytics/windows", vals("limit", "1000")); r.status != 422 || r.errCode(t) != "result_too_large" {
		t.Fatalf("large page: %d %.200s", r.status, r.body)
	}
	if r := get(t, h, tokQueryT1, "/v1/analytics/windows", vals("limit", "50")); r.status != 200 {
		t.Fatalf("small page: %d", r.status)
	}
	if s.Stats.TooLarge.Load() != 1 {
		t.Fatalf("too large counter %d", s.Stats.TooLarge.Load())
	}
}

// Truncated state scans never look like the end of the data: the cursor
// continues after the last window read, and paging still returns every
// match exactly once.
func TestStateScanTruncationKeepsCursor(t *testing.T) {
	h, _ := service(t, analytics.NewMemory(), func(c *Config) { c.MaxScan, c.MaxRows, c.DefaultRows = 25, 25, 25 })
	q := vals("backend", "state", "key", "dev-09", "metric", "temperature_c")
	ws, pages := allWindows(t, h, tokQueryT1, q)
	if len(ws) != nMinutes || pages < 2 {
		t.Fatalf("%d windows over %d pages", len(ws), pages)
	}
	for i := 1; i < len(ws); i++ {
		if !ws[i-1].WindowStart.Before(ws[i].WindowStart) {
			t.Fatal("duplicate or out of order")
		}
	}
}

func TestConfigValidate(t *testing.T) {
	good := testConfig("s")
	if err := good.Validate(); err != nil {
		t.Fatal(err)
	}
	for name, mut := range map[string]func(*Config){
		"stage":      func(c *Config) { c.Stage = "" },
		"metrics":    func(c *Config) { c.Metrics = nil },
		"rows":       func(c *Config) { c.DefaultRows = c.MaxRows + 1 },
		"scan":       func(c *Config) { c.MaxScan = c.MaxRows - 1 },
		"bytes":      func(c *Config) { c.MaxResponseBytes = 1 },
		"resolution": func(c *Config) { c.Resolutions = []time.Duration{time.Microsecond} },
		"concurrent": func(c *Config) { c.MaxConcurrent = 0 },
	} {
		c := testConfig("s")
		mut(&c)
		if c.Validate() == nil {
			t.Fatalf("%s accepted", name)
		}
	}
}
