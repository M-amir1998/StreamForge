package loadgen

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestSummarizeReadsARunDirectory(t *testing.T) {
	dir := t.TempDir()
	write := func(name, body string) {
		p := filepath.Join(dir, name)
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(body), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	cfg, _ := json.Marshal(map[string]any{"run_id": "r1", "labels": map[string]string{"study": "A"},
		"load": Config{Mode: ModeOpen, Shape: ShapeSteady, Rate: 1000, Batch: 20, InFlight: 64, Warmup: 5 * time.Second}})
	write("config.json", string(cfg))
	t0 := time.Date(2026, 12, 5, 1, 0, 0, 0, time.UTC)
	rep := Report{Started: t0, Finished: t0.Add(30 * time.Second), MeasuredSeconds: 25, OfferedRate: 1000, AcceptedRate: 990,
		Measured: Counts{Requests: 1250, Shed: 0, LateStarts: 2, Classes: map[string]int64{ClassThrottled: 200, ClassUnknown: 50}},
		Latency:  Summary{P50MS: 5, P95MS: 9, P99MS: 20, MaxMS: 40}}
	m, _ := json.Marshal(rep)
	write("metrics.json", string(m))
	write("scrape-end/processor.prom", "# HELP x\nstreamforge_consumer_lag_records{group=\"g\",topic=\"t\"} 120\nstreamforge_consumer_lag_known{group=\"g\",topic=\"t\"} 1\n")
	write("scrape-end/aggregator.prom", "streamforge_consumer_lag_records{group=\"a\",topic=\"n\"} 30\nstreamforge_consumer_lag_known{group=\"a\",topic=\"n\"} 0\n"+
		"streamforge_probe_age_seconds{probe=\"lag_a\"} 2.1\nstreamforge_probe_age_seconds{probe=\"other\"} 99\n")
	write("scrape-before/processor.prom", "process_cpu_seconds_total 1.5\n")
	write("scrape-after/processor.prom", "process_cpu_seconds_total 4\n")
	write("reconciliation.json", `{"settled":true,"settle_wait":"10s","client_accepted":30000,"classes":{"processed":29990},"zero_loss":false}`)
	write("samples.txt", "2026-12-05T00:59:55Z container streamforge-bench-postgres-1 cpu=180% mem=1MiB\n"+ // before the load
		"2026-12-05T01:00:04Z container streamforge-bench-postgres-1 cpu=170% mem=1MiB\n"+ // warm-up
		"2026-12-05T01:00:05Z container streamforge-bench-postgres-1 cpu=55.5% mem=1MiB\n"+
		"2026-12-05T01:00:10Z container streamforge-bench-postgres-1 cpu=98.25% mem=1MiB\n"+
		"2026-12-05T01:00:20Z container streamforge-bench-postgres-1 cpu=90% mem=1MiB\n"+
		"2026-12-05T01:00:29Z container streamforge-bench-postgres-1 cpu=2% mem=1MiB\n"+ // within StatsSpan of load end
		"2026-12-05T01:00:45Z container streamforge-bench-postgres-1 cpu=1% mem=1MiB\n") // after the load
	s, err := Summarize(dir)
	if err != nil {
		t.Fatal(err)
	}
	if s.LagAtEnd["processor"] != 120 || s.LagAtEnd["aggregator"] != 30 || s.LagKnown || s.CPUSecs["processor"] != 2.5 ||
		s.DrainSeconds != 10 || s.Goodput != 29990.0/40 || s.NotAccepted != 250 || s.ContainerCPU["postgres"] != (CPUReadings{N: 3, Median: 90, Max: 98.25}) || s.Requests != 1250 {
		t.Fatalf("%+v", s)
	}
	md := Markdown([]*RunSummary{s})
	if !strings.Contains(md, "NOT ZERO-LOSS") || !strings.Contains(md, "unknown partitions") || !strings.Contains(md, "study=A") || !strings.Contains(md, "n/a / 90 (98, n=3)") ||
		!strings.Contains(md, "(probe age 2.1 s)") {
		t.Fatal(md)
	}
}
