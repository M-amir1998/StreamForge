//go:build integration

package app

import (
	"net/http"
	"os"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/common/expfmt"
	"github.com/prometheus/common/model"
)

// scrape reads a service's /metrics into "name{k=v,...}" → value (labels
// sorted by name; histograms as name_count) and returns every label name
// and value it saw.
func scrape(t *testing.T, adminAddr string) (map[string]float64, map[string]bool, []string) {
	t.Helper()
	resp, err := http.Get("http://" + adminAddr + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("/metrics: %d", resp.StatusCode)
	}
	p := expfmt.NewTextParser(model.UTF8Validation)
	mfs, err := p.TextToMetricFamilies(resp.Body)
	if err != nil {
		t.Fatalf("/metrics does not parse: %v", err)
	}
	out, names := map[string]float64{}, map[string]bool{}
	var values []string
	for name, mf := range mfs {
		for _, m := range mf.GetMetric() {
			var ls []string
			for _, l := range m.GetLabel() {
				names[l.GetName()] = true
				values = append(values, l.GetValue())
				ls = append(ls, l.GetName()+"="+l.GetValue())
			}
			slices.Sort(ls)
			key := name
			if len(ls) > 0 {
				key += "{" + strings.Join(ls, ",") + "}"
			}
			switch {
			case m.Counter != nil:
				out[key] = m.Counter.GetValue()
			case m.Gauge != nil:
				out[key] = m.Gauge.GetValue()
			case m.Untyped != nil:
				out[key] = m.Untyped.GetValue()
			case m.Histogram != nil:
				out[key+"_count"] = float64(m.Histogram.GetSampleCount())
			}
		}
	}
	return out, names, values
}

// waitMetric scrapes until cond holds for the sample key, or fails.
func waitMetric(t *testing.T, adminAddr, key string, cond func(v float64, ok bool) bool) float64 {
	t.Helper()
	deadline := time.Now().Add(30 * time.Second)
	for {
		s, _, _ := scrape(t, adminAddr)
		v, ok := s[key]
		if cond(v, ok) {
			return v
		}
		if time.Now().After(deadline) {
			t.Fatalf("%s at %s: %v (present %v)", key, adminAddr, v, ok)
		}
		time.Sleep(200 * time.Millisecond) // waiting for another service's background probe
	}
}

// allowedLabels is every label name a StreamForge service may expose:
// closed sets only (no tenant, event, source or request IDs). The Go
// collector's own labels (version, quantile) are included.
var allowedLabels = map[string]bool{
	"service": true, "version": true, "quantile": true, "le": true,
	"outcome": true, "reason": true, "kind": true, "event": true, "state": true, "result": true,
	"group": true, "topic": true, "stage": true, "probe": true, "server": true, "route": true, "code": true, "method": true, "pool": true,
}

// checkLabels fails on a label name outside the allowlist, or on a label
// value containing any of the forbidden strings (tenant IDs, tokens).
func checkLabels(t *testing.T, service string, names map[string]bool, values []string, forbidden ...string) {
	t.Helper()
	for n := range names {
		if !allowedLabels[n] {
			t.Errorf("%s exposes label %q outside the allowlist", service, n)
		}
	}
	for _, v := range values {
		for _, f := range forbidden {
			if strings.Contains(v, f) {
				t.Errorf("%s exposes %q in a label value", service, v)
			}
		}
	}
}

// checkMetricsDocumented fails for a StreamForge metric family a service
// exposes that the observability document does not describe.
func checkMetricsDocumented(t *testing.T, families map[string]bool) {
	t.Helper()
	doc, err := os.ReadFile("../../docs/architecture/observability.md")
	if err != nil {
		t.Fatal(err)
	}
	var missing []string
	for f := range families {
		if strings.HasPrefix(f, "streamforge_") && !strings.Contains(string(doc), "`"+f+"`") {
			missing = append(missing, f)
		}
	}
	slices.Sort(missing)
	if len(missing) > 0 {
		t.Errorf("metric families not documented in docs/architecture/observability.md:\n%s", strings.Join(missing, "\n"))
	}
}
