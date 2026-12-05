package obsgen

import (
	"bytes"
	"encoding/json"
	"flag"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite the generated files")

const root = "../.."

func TestGeneratedFilesAreCurrent(t *testing.T) {
	for path, want := range Files() {
		full := filepath.Join(root, filepath.FromSlash(path))
		if *update {
			if err := os.MkdirAll(filepath.Dir(full), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(full, want, 0o644); err != nil {
				t.Fatal(err)
			}
			continue
		}
		got, err := os.ReadFile(full)
		if err != nil {
			t.Fatalf("%s: %v (run with -update)", path, err)
		}
		if !bytes.Equal(bytes.ReplaceAll(got, []byte("\r\n"), []byte("\n")), want) {
			t.Errorf("%s is not the current rendering (run go test ./internal/obsgen -run TestGeneratedFilesAreCurrent -update)", path)
		}
	}
	// No stale generated file is left behind.
	files := Files()
	for _, dir := range []string{"deploy/observability/grafana/dashboards", "deploy/observability/prometheus/targets", "deploy/observability/prometheus/targets-compose"} {
		es, _ := os.ReadDir(filepath.Join(root, dir))
		for _, e := range es {
			if _, ok := files[dir+"/"+e.Name()]; !ok {
				t.Errorf("%s/%s is not generated any more", dir, e.Name())
			}
		}
	}
}

func runbooks() []string {
	var out []string
	for _, d := range Dashboards() {
		for _, r := range d.Rows {
			for _, p := range r.Panels {
				if p.Runbook != "" {
					out = append(out, p.Runbook)
				}
			}
		}
	}
	for _, a := range Alerts() {
		out = append(out, a.Runbook)
	}
	return append(out, "README.md")
}

func TestRunbookLinksResolve(t *testing.T) {
	for _, rb := range runbooks() {
		if rb == "" {
			t.Fatal("alert without a runbook")
		}
		if _, err := os.Stat(filepath.Join(root, "docs", "runbooks", rb)); err != nil {
			t.Errorf("runbook %s: %v", rb, err)
		}
	}
	// Every runbook is listed in the index.
	idx, err := os.ReadFile(filepath.Join(root, "docs", "runbooks", "README.md"))
	if err != nil {
		t.Fatal(err)
	}
	es, _ := os.ReadDir(filepath.Join(root, "docs", "runbooks"))
	for _, e := range es {
		if e.Name() != "README.md" && !bytes.Contains(idx, []byte("("+e.Name()+")")) {
			t.Errorf("runbook %s is not in docs/runbooks/README.md", e.Name())
		}
	}
}

func balanced(s string) bool {
	var stack []rune
	pairs := map[rune]rune{')': '(', ']': '[', '}': '{'}
	inStr := false
	for i, c := range s {
		if c == '"' && (i == 0 || s[i-1] != '\\') {
			inStr = !inStr
		}
		if inStr {
			continue
		}
		switch c {
		case '(', '[', '{':
			stack = append(stack, c)
		case ')', ']', '}':
			if len(stack) == 0 || stack[len(stack)-1] != pairs[c] {
				return false
			}
			stack = stack[:len(stack)-1]
		}
	}
	return len(stack) == 0 && !inStr
}

// PromQL syntax is not checked by a parser here (no promtool or Prometheus
// module in this repository); this checks what can go wrong in generation.
func TestExpressionsAreWellFormed(t *testing.T) {
	records := map[string]bool{}
	for _, r := range Recordings() {
		records[r.Record] = true
	}
	for _, e := range Expressions() {
		if !balanced(e.Expr) || strings.Contains(e.Expr, sel) || strings.Contains(e.Expr, rng) || strings.Contains(e.Expr, "{,") || strings.Contains(e.Expr, ",}") {
			t.Errorf("%s: malformed %q", e.Where, e.Expr)
		}
		refs := References(e.Expr)
		if len(refs.Metrics) == 0 && len(refs.Records) == 0 {
			t.Errorf("%s: no metric in %q", e.Where, e.Expr)
		}
		for _, r := range refs.Records {
			if !records[r] {
				t.Errorf("%s: recording rule %s is not defined", e.Where, r)
			}
		}
	}
	for _, d := range Dashboards() {
		for _, r := range d.Rows {
			for _, p := range r.Panels {
				for _, tg := range p.Targets {
					de := DashboardExpr(tg.Expr)
					if strings.Contains(de, "SEL") || !strings.Contains(de, `traffic=~"$traffic"`) {
						t.Errorf("%s / %s: dashboard query does not filter by traffic: %s", d.Title, p.Title, de)
					}
				}
			}
		}
	}
	names := map[string]bool{}
	for _, a := range Alerts() {
		if names[a.Name] || (a.Severity != "page" && a.Severity != "ticket") {
			t.Errorf("alert %s: duplicate or bad severity %q", a.Name, a.Severity)
		}
		names[a.Name] = true
		if _, err := time.ParseDuration(a.For); err != nil {
			t.Errorf("alert %s: for %q", a.Name, a.For)
		}
	}
}

func TestDashboardsRenderValidJSON(t *testing.T) {
	uids := map[string]bool{}
	want := []string{"Pipeline Overview", "Stream Health", "Processing", "Event-Time Windows", "Storage", "Go Runtime", "Reliability"}
	var got []string
	for _, d := range Dashboards() {
		if uids[d.UID] {
			t.Fatalf("duplicate uid %s", d.UID)
		}
		uids[d.UID] = true
		got = append(got, strings.TrimPrefix(d.Title, "StreamForge / "))
		var v struct {
			UID    string `json:"uid"`
			Panels []struct {
				ID      int    `json:"id"`
				Type    string `json:"type"`
				GridPos struct{ X, Y, W, H int }
			} `json:"panels"`
		}
		if err := json.Unmarshal(dashboardJSON(d), &v); err != nil || v.UID != d.UID {
			t.Fatalf("%s: %v", d.UID, err)
		}
		ids := map[int]bool{}
		type cell struct{ x, y int }
		used := map[cell]bool{}
		for _, p := range v.Panels {
			if ids[p.ID] {
				t.Fatalf("%s: duplicate panel id %d", d.UID, p.ID)
			}
			ids[p.ID] = true
			if p.GridPos.X+p.GridPos.W > 24 {
				t.Fatalf("%s: panel %d overflows the grid", d.UID, p.ID)
			}
			for x := p.GridPos.X; x < p.GridPos.X+p.GridPos.W; x++ {
				for y := p.GridPos.Y; y < p.GridPos.Y+p.GridPos.H; y++ {
					if used[cell{x, y}] {
						t.Fatalf("%s: panel %d overlaps another", d.UID, p.ID)
					}
					used[cell{x, y}] = true
				}
			}
		}
	}
	if !slices.Equal(got, want) {
		t.Fatalf("dashboards %v", got)
	}
}

func TestReferences(t *testing.T) {
	r := References(`histogram_quantile(0.95, sum by (le, job) (rate(streamforge_x_seconds_bucket{server="a=b",traffic=~"x"}[5m]))) > 1 ` +
		`and on (job) streamforge:y:rate5m / up{job=~"streamforge-.*"} or go_goroutines`)
	if !slices.Equal(r.Metrics, []string{"go_goroutines", "streamforge_x_seconds_bucket", "up"}) ||
		!slices.Equal(r.Records, []string{"streamforge:y:rate5m"}) ||
		!slices.Equal(r.Labels, []string{"job", "le", "server", "traffic"}) {
		t.Fatalf("%+v", r)
	}
	if got := RuleExpr(`a{SEL} + b{x="1",SEL} + rate(c{SEL}[RANGE])`); got != `a + b{x="1"} + rate(c[5m])` {
		t.Fatalf("%q", got)
	}
}

// Every alert is documented with its threshold in the SLO page.
func TestAlertsAreDocumented(t *testing.T) {
	doc, err := os.ReadFile(filepath.Join(root, "docs", "architecture", "slo.md"))
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range Alerts() {
		if !bytes.Contains(doc, []byte("`"+a.Name+"`")) {
			t.Errorf("alert %s is not in docs/architecture/slo.md", a.Name)
		}
	}
}

// With SF_PROMQL_CHECK_FILE set, writes every expression (dashboards
// included, rendered with concrete windows) as a recording rule, so that
// promtool can parse them all (scripts/test/promtool.sh).
func TestWritePromQLCheckFile(t *testing.T) {
	out := os.Getenv("SF_PROMQL_CHECK_FILE")
	if out == "" {
		t.Skip("SF_PROMQL_CHECK_FILE not set")
	}
	var b strings.Builder
	b.WriteString("groups:\n  - name: \"promql-check\"\n    rules:\n")
	for i, e := range Expressions() {
		b.WriteString("      - record: " + str("promql_check:expr_"+strconv.Itoa(i)) + "\n        expr: " + str(e.Expr) + "\n")
	}
	if err := os.WriteFile(out, []byte(b.String()), 0o644); err != nil {
		t.Fatal(err)
	}
}
