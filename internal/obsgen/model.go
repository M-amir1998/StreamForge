// Package obsgen defines StreamForge's Grafana dashboards, Prometheus
// recording and alerting rules and scrape configuration as data, and
// renders them into deploy/observability. The definitions are the source of
// truth: tests check that the committed files equal the rendering, that
// every runbook link resolves, and (in the services integration test) that
// every metric and label an expression uses is exposed by a real service.
//
// Regenerate with:
//
//	go test ./internal/obsgen -run TestGeneratedFilesAreCurrent -update
package obsgen

import (
	"regexp"
	"slices"
	"strings"
)

// Services are the StreamForge services, in pipeline order.
var Services = []string{"ingest", "processor", "aggregator", "sink", "query"}

// Job is the Prometheus job name of a service: the scrape-config contract
// that dashboards and rules select on (only streamforge_build_info carries a
// service label).
func Job(service string) string { return "streamforge-" + service }

// LocalAdminPorts are the services' default admin listeners (loopback).
var LocalAdminPorts = map[string]int{"ingest": 9181, "processor": 9182, "aggregator": 9183, "sink": 9184, "query": 9185}

// TargetLabels are labels Prometheus adds to every scraped series (target
// labels from the scrape configuration), in addition to the services' own.
var TargetLabels = []string{"job", "instance", "traffic", "profile"}

// RunbookBase is where runbook links point (the repository's docs).
const RunbookBase = "https://github.com/M-amir1998/StreamForge/blob/main/docs/runbooks/"

// Expressions use two placeholders, rendered per destination:
//
//	SEL    inside a selector's braces: the dashboards' traffic filter
//	       (traffic=~"$traffic"); removed in rules.
//	RANGE  a rate window: $__rate_interval in dashboards, 5m in rules.
const (
	sel = "SEL"
	rng = "RANGE"
)

// Target is one query of a panel.
type Target struct{ Expr, Legend string }

// Panel is a dashboard panel.
type Panel struct {
	Title, Description string
	Unit               string // Grafana unit id
	Stat               bool   // stat panel instead of a time series
	Targets            []Target
	Runbook            string // file in docs/runbooks, "" for none
}

// Row groups panels.
type Row struct {
	Title  string
	Panels []Panel
}

// Dashboard is one Grafana dashboard.
type Dashboard struct {
	UID, Title, Description string
	Rows                    []Row
}

// Recording is a recording rule.
type Recording struct{ Record, Expr string }

// Alert is an alerting rule.
type Alert struct {
	Name, Expr, For      string
	Severity             string // page | ticket
	Summary, Description string
	Runbook              string // file in docs/runbooks
}

var (
	selRe   = regexp.MustCompile(`,?\s*` + sel + `\b`)
	emptyRe = regexp.MustCompile(`\{\s*\}`)
)

// RuleExpr renders an expression for a rule file.
func RuleExpr(e string) string {
	e = selRe.ReplaceAllString(e, "")
	e = strings.ReplaceAll(e, "{,", "{")
	e = emptyRe.ReplaceAllString(e, "")
	return strings.ReplaceAll(e, "["+rng+"]", "[5m]")
}

// DashboardExpr renders an expression for a dashboard.
func DashboardExpr(e string) string {
	e = strings.ReplaceAll(e, sel, `traffic=~"$traffic"`)
	return strings.ReplaceAll(e, "["+rng+"]", "[$__rate_interval]")
}

// Expr is one expression and where it is used.
type Expr struct{ Where, Expr string }

// Expressions returns every expression of the dashboards and rules,
// rendered for rules (concrete windows, no dashboard variables).
func Expressions() []Expr {
	var out []Expr
	for _, d := range Dashboards() {
		for _, r := range d.Rows {
			for _, p := range r.Panels {
				for _, t := range p.Targets {
					out = append(out, Expr{d.Title + " / " + p.Title, RuleExpr(t.Expr)})
				}
			}
		}
	}
	for _, r := range Recordings() {
		out = append(out, Expr{"record " + r.Record, r.Expr})
	}
	for _, a := range Alerts() {
		out = append(out, Expr{"alert " + a.Name, RuleExpr(a.Expr)})
	}
	return out
}

var (
	stringRe = regexp.MustCompile(`"(?:[^"\\]|\\.)*"`)
	braceRe  = regexp.MustCompile(`\{([^{}]*)\}`)
	matchRe  = regexp.MustCompile(`([A-Za-z_][A-Za-z0-9_]*)\s*(?:=~|!~|!=|=)`)
	groupRe  = regexp.MustCompile(`\b(?:by|without|on|ignoring|group_left|group_right)\s*\(([^)]*)\)`)
	metricRe = regexp.MustCompile(`\b(?:(?:streamforge|go|process)_[a-z0-9_]+|up)\b`)
	recordRe = regexp.MustCompile(`\bstreamforge:[a-z0-9_:]+`)
	labelRe  = regexp.MustCompile(`[A-Za-z_][A-Za-z0-9_]*`)
)

// Refs are the names an expression depends on.
type Refs struct {
	Metrics, Records, Labels []string
}

// References extracts the metric names (sample names, e.g. a histogram's
// _bucket), recording rule names and label names an expression uses.
func References(expr string) Refs {
	var r Refs
	e := stringRe.ReplaceAllString(expr, `""`)
	for _, m := range braceRe.FindAllStringSubmatch(e, -1) {
		for _, l := range matchRe.FindAllStringSubmatch(m[1], -1) {
			r.Labels = append(r.Labels, l[1])
		}
	}
	for _, m := range groupRe.FindAllStringSubmatch(e, -1) {
		r.Labels = append(r.Labels, labelRe.FindAllString(m[1], -1)...)
	}
	// label_values(metric, label) in template queries
	bare := groupRe.ReplaceAllString(braceRe.ReplaceAllString(e, ""), "")
	r.Records = recordRe.FindAllString(bare, -1)
	r.Metrics = metricRe.FindAllString(recordRe.ReplaceAllString(bare, ""), -1)
	for _, s := range []*[]string{&r.Metrics, &r.Records, &r.Labels} {
		slices.Sort(*s)
		*s = slices.Compact(*s)
	}
	return r
}
