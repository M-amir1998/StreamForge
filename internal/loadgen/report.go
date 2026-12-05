package loadgen

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"time"
)

// RunSummary is one row of a study table, read back from a run directory
// written by `streamforge load` and scripts/bench/system.sh.
type RunSummary struct {
	RunID    string            `json:"run_id"`
	Labels   map[string]string `json:"labels,omitempty"`
	Mode     string            `json:"mode"`
	Shape    string            `json:"shape"`
	Rate     float64           `json:"rate"`
	Batch    int               `json:"batch"`
	InFlight int               `json:"in_flight"`

	MeasuredSeconds float64 `json:"measured_seconds"`
	Requests        int64   `json:"requests"`
	OfferedRate     float64 `json:"offered_rate"`
	AcceptedRate    float64 `json:"accepted_rate"`
	Shed            int64   `json:"shed_events"`
	NotAccepted     int64   `json:"not_accepted_events"` // throttled, unavailable, unknown (measured)
	LateStarts      int64   `json:"late_starts"`
	P50MS           float64 `json:"p50_ms"`
	P95MS           float64 `json:"p95_ms"`
	P99MS           float64 `json:"p99_ms"`
	MaxMS           float64 `json:"max_ms"`

	// Pipeline, from the scrapes and the accounting report (zero when absent).
	LagAtEnd map[string]float64 `json:"lag_at_load_end,omitempty"`
	LagKnown bool               `json:"lag_known"`
	// LagAge is the oldest lag probe value in the load-end scrape: the lag
	// figures describe the pipeline up to this many seconds before load end.
	LagAge       float64 `json:"lag_probe_age_seconds"`
	HasAccount   bool    `json:"has_accounting"`
	Settled      bool    `json:"settled"`
	DrainSeconds float64 `json:"drain_seconds"`
	AcceptedIDs  int     `json:"accepted_ids"`
	ProcessedIDs int     `json:"processed_ids"`
	ZeroLoss     bool    `json:"zero_loss"`
	// Goodput: unique IDs processed / (load duration + time to drain).
	Goodput float64            `json:"goodput"`
	CPUSecs map[string]float64 `json:"cpu_seconds,omitempty"` // per service, scrape-after minus scrape-before
	// Container CPU from the sampler's readings inside the measured window
	// (percent of one core): median, maximum and number of readings. Readings
	// stamped during warm-up, or within StatsSpan of load end, are not used.
	ContainerCPU map[string]CPUReadings `json:"container_cpu_in_load,omitempty"`
}

// Summarize reads a run directory.
func Summarize(dir string) (*RunSummary, error) {
	var cfg struct {
		RunID  string            `json:"run_id"`
		Load   Config            `json:"load"`
		Labels map[string]string `json:"labels"`
	}
	if err := readJSON(filepath.Join(dir, "config.json"), &cfg); err != nil {
		return nil, err
	}
	var rep Report
	if err := readJSON(filepath.Join(dir, "metrics.json"), &rep); err != nil {
		return nil, err
	}
	m := rep.Measured
	s := &RunSummary{RunID: cfg.RunID, Labels: cfg.Labels, Mode: cfg.Load.Mode, Shape: cfg.Load.Shape, Rate: cfg.Load.Rate,
		Batch: cfg.Load.Batch, InFlight: cfg.Load.InFlight, MeasuredSeconds: rep.MeasuredSeconds, Requests: m.Requests,
		OfferedRate: rep.OfferedRate, AcceptedRate: rep.AcceptedRate, Shed: m.Shed, LateStarts: m.LateStarts,
		NotAccepted: m.Classes[ClassThrottled] + m.Classes[ClassUnavailable] + m.Classes[ClassUnknown],
		P50MS:       rep.Latency.P50MS, P95MS: rep.Latency.P95MS, P99MS: rep.Latency.P99MS, MaxMS: rep.Latency.MaxMS}

	if end, err := readProm(filepath.Join(dir, "scrape-end")); err == nil {
		s.LagAtEnd = map[string]float64{}
		s.LagKnown = true
		for svc, fam := range end {
			for series, v := range fam {
				if strings.HasPrefix(series, "streamforge_consumer_lag_records{") {
					s.LagAtEnd[svc] += v
				}
				if strings.HasPrefix(series, "streamforge_consumer_lag_known{") && v != 1 {
					s.LagKnown = false
				}
				if strings.HasPrefix(series, `streamforge_probe_age_seconds{probe="lag_`) {
					s.LagAge = max(s.LagAge, v)
				}
			}
		}
	}
	before, errB := readProm(filepath.Join(dir, "scrape-before"))
	after, errA := readProm(filepath.Join(dir, "scrape-after"))
	if errB == nil && errA == nil {
		s.CPUSecs = map[string]float64{}
		for svc := range after {
			s.CPUSecs[svc] = after[svc]["process_cpu_seconds_total"] - before[svc]["process_cpu_seconds_total"]
		}
	}
	var acc struct {
		Settled    bool           `json:"settled"`
		SettleWait string         `json:"settle_wait"`
		Accepted   int            `json:"client_accepted"`
		Classes    map[string]int `json:"classes"`
		ZeroLoss   bool           `json:"zero_loss"`
	}
	if err := readJSON(filepath.Join(dir, "reconciliation.json"), &acc); err == nil {
		s.HasAccount, s.Settled, s.ZeroLoss, s.AcceptedIDs, s.ProcessedIDs = true, acc.Settled, acc.ZeroLoss, acc.Accepted, acc.Classes["processed"]
		if d, err := time.ParseDuration(acc.SettleWait); err == nil {
			s.DrainSeconds = d.Seconds()
		}
		if total := rep.Finished.Sub(rep.Started).Seconds() + s.DrainSeconds; total > 0 {
			s.Goodput = float64(s.ProcessedIDs) / total
		}
	}
	// The measured window, less the last StatsSpan: a reading stamped at t
	// describes roughly [t, t+StatsSpan] (docker stats takes about that long).
	s.ContainerCPU = containerCPU(filepath.Join(dir, "samples.txt"), rep.Started.Add(cfg.Load.Warmup), rep.Finished.Add(-StatsSpan))
	return s, nil
}

func readJSON(path string, v any) error {
	b, err := os.ReadFile(path)
	if err != nil {
		return err
	}
	return json.Unmarshal(b, v)
}

// readProm reads <dir>/<svc>.prom files: service -> series -> value.
func readProm(dir string) (map[string]map[string]float64, error) {
	files, err := filepath.Glob(filepath.Join(dir, "*.prom"))
	if err != nil || len(files) == 0 {
		return nil, fmt.Errorf("no scrapes in %s", dir)
	}
	out := map[string]map[string]float64{}
	for _, f := range files {
		svc := strings.TrimSuffix(filepath.Base(f), ".prom")
		fh, err := os.Open(f)
		if err != nil {
			return nil, err
		}
		out[svc] = parseProm(fh)
		fh.Close()
	}
	return out, nil
}

func parseProm(r io.Reader) map[string]float64 {
	m := map[string]float64{}
	sc := bufio.NewScanner(r)
	sc.Buffer(make([]byte, 64<<10), 1<<20)
	for sc.Scan() {
		line := sc.Text()
		if line == "" || line[0] == '#' {
			continue
		}
		i := strings.LastIndexByte(line, ' ')
		if i < 0 {
			continue
		}
		if v, err := strconv.ParseFloat(line[i+1:], 64); err == nil {
			m[line[:i]] = v
		}
	}
	return m
}

// CPUReadings summarizes one container's CPU readings in the load window.
type CPUReadings struct {
	N      int     `json:"n"`
	Median float64 `json:"median_pct"`
	Max    float64 `json:"max_pct"`
}

func (c CPUReadings) String() string {
	if c.N == 0 {
		return "n/a"
	}
	return fmt.Sprintf("%.0f (%.0f, n=%d)", c.Median, c.Max, c.N)
}

// StatsSpan is how long after its timestamp a container CPU reading may
// extend. The sampler stamps a line, then runs docker stats.
const StatsSpan = 2 * time.Second

// containerCPU summarizes the CPU readings per container whose timestamp lies
// in [from, to]. Timestamps have second resolution, so a reading stamped in
// the second that from falls in is excluded.
func containerCPU(path string, from, to time.Time) map[string]CPUReadings {
	f, err := os.Open(path)
	if err != nil {
		return nil
	}
	defer f.Close()
	vals := map[string][]float64{}
	sc := bufio.NewScanner(f)
	for sc.Scan() {
		fields := strings.Fields(sc.Text())
		if len(fields) < 4 || fields[1] != "container" || !strings.HasPrefix(fields[3], "cpu=") {
			continue
		}
		at, err := time.Parse(time.RFC3339, fields[0])
		if err != nil || at.Before(from) || at.After(to) {
			continue
		}
		name := fields[2]
		if i := strings.LastIndex(name, "-"); i > 0 { // streamforge-bench-kafka-1 -> kafka
			name = strings.TrimPrefix(name[:i], "streamforge-bench-")
		}
		if v, err := strconv.ParseFloat(strings.TrimSuffix(strings.TrimPrefix(fields[3], "cpu="), "%"), 64); err == nil {
			vals[name] = append(vals[name], v)
		}
	}
	out := map[string]CPUReadings{}
	for name, v := range vals {
		sort.Float64s(v)
		med := v[len(v)/2]
		if len(v)%2 == 0 {
			med = (v[len(v)/2-1] + v[len(v)/2]) / 2
		}
		out[name] = CPUReadings{N: len(v), Median: med, Max: v[len(v)-1]}
	}
	return out
}

// Markdown renders summaries as a table, in the given order.
func Markdown(rows []*RunSummary) string {
	var b strings.Builder
	b.WriteString("| run | labels | mode | offered/s | accepted/s | requests (n) | p50 ms | p95 ms | p99 ms | shed | not accepted | late starts | lag at load end (proc/agg/sink) | drain s | processed / accepted IDs | goodput/s | CPU s (ingest/proc/agg/sink) | container CPU % in load, median (max, n) kafka / pg |\n")
	b.WriteString("|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|\n")
	for _, r := range rows {
		labels := make([]string, 0, len(r.Labels))
		for k, v := range r.Labels {
			labels = append(labels, k+"="+v)
		}
		sort.Strings(labels)
		lag := "n/a"
		if r.LagAtEnd != nil {
			lag = fmt.Sprintf("%.0f/%.0f/%.0f", r.LagAtEnd["processor"], r.LagAtEnd["aggregator"], r.LagAtEnd["sink"])
			if !r.LagKnown {
				lag += " (unknown partitions)"
			}
			lag += fmt.Sprintf(" (probe age %.1f s)", r.LagAge)
		}
		acct := "n/a"
		if r.HasAccount {
			acct = fmt.Sprintf("%d / %d", r.ProcessedIDs, r.AcceptedIDs)
			if !r.Settled {
				acct += " NOT SETTLED"
			}
			if !r.ZeroLoss {
				acct += " NOT ZERO-LOSS"
			}
		}
		fmt.Fprintf(&b, "| %s | %s | %s | %.0f | %.0f | %d | %.1f | %.1f | %.1f | %d | %d | %d | %s | %.1f | %s | %.0f | %.1f/%.1f/%.1f/%.1f | %s / %s |\n",
			r.RunID, strings.Join(labels, " "), r.Mode, r.OfferedRate, r.AcceptedRate, r.Requests, r.P50MS, r.P95MS, r.P99MS,
			r.Shed, r.NotAccepted, r.LateStarts, lag, r.DrainSeconds, acct, r.Goodput,
			r.CPUSecs["ingest"], r.CPUSecs["processor"], r.CPUSecs["aggregator"], r.CPUSecs["sink"],
			r.ContainerCPU["kafka"], r.ContainerCPU["postgres"])
	}
	return b.String()
}
