//go:build integration

package app

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"testing"

	"github.com/M-amir1998/StreamForge/internal/config"
)

// randomToken is a bearer token long enough that finding it in any output
// cannot be a coincidence.
func randomToken(t *testing.T) string {
	t.Helper()
	b := make([]byte, 24)
	if _, err := rand.Read(b); err != nil {
		t.Fatal(err)
	}
	return "sf-it-" + hex.EncodeToString(b)
}

// logSink collects every service's JSON log records.
type logSink struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *logSink) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.Write(p)
}

func (s *logSink) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.b.String()
}

// traceToFiles makes each service write its spans to dir/<service>.jsonl.
func traceToFiles(dir string, cs map[string]*config.Common) {
	for name, c := range cs {
		c.TraceExporter, c.TraceFile, c.TraceMaxBytes, c.TraceSampleRatio = "file", filepath.Join(dir, name+".jsonl"), 16<<20, 1
	}
}

// checkLogs asserts every record is JSON from a known service and that no
// secret appears anywhere in the output.
func checkLogs(t *testing.T, out string, services []string, secrets ...string) {
	t.Helper()
	n := 0
	for l := range strings.SplitSeq(strings.TrimSpace(out), "\n") {
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("log line is not JSON: %q", l)
		}
		if !slices.Contains(services, fmt.Sprint(m["service"])) {
			t.Fatalf("log record without a known service: %v", m)
		}
		n++
	}
	for _, s := range secrets {
		if s != "" && strings.Contains(out, s) {
			t.Fatal("a secret appears in the service logs")
		}
	}
	if n == 0 {
		t.Fatal("no log records")
	}
	t.Logf("logs: %d JSON records from %d services; no token or database password in them", n, len(services))
}

type spanID struct{ TraceID, SpanID string }

type span struct {
	Name        string
	SpanContext spanID
	Parent      spanID
	SpanKind    int
	Links       []struct{ SpanContext spanID }
	Status      struct{ Code string }
	service     string
}

func readSpans(t *testing.T, dir string, services []string) []span {
	t.Helper()
	var out []span
	for _, svc := range services {
		f, err := os.Open(filepath.Join(dir, svc+".jsonl"))
		if err != nil {
			t.Fatal(err)
		}
		sc := bufio.NewScanner(f)
		sc.Buffer(make([]byte, 1<<20), 1<<20)
		for sc.Scan() {
			var s span
			if err := json.Unmarshal(sc.Bytes(), &s); err != nil {
				t.Fatalf("%s: %v", svc, err)
			}
			s.service = svc
			out = append(out, s)
		}
		f.Close()
		if err := sc.Err(); err != nil {
			t.Fatal(err)
		}
	}
	return out
}

// checkTraces asserts the pipeline's span structure: each stage's batch
// span is a new root linked to the spans that produced its records (ingest
// request → processor → aggregator; outbox publication → sink), statements
// run inside those spans, and no span carries a secret or the tenant.
// With SF_TRACE_SUMMARY set it writes a summary of what was recorded.
func checkTraces(t *testing.T, dir string, forbidden ...string) {
	t.Helper()
	services := []string{"ingest", "processor", "aggregator", "sink", "query"}
	spans := readSpans(t, dir, services)
	for _, svc := range services {
		raw, _ := os.ReadFile(filepath.Join(dir, svc+".jsonl"))
		for _, s := range forbidden {
			if s != "" && bytes.Contains(raw, []byte(s)) {
				t.Fatalf("%s spans contain a secret or tenant", svc)
			}
		}
	}
	byName := map[string][]span{}
	ids := map[spanID]span{}
	for _, s := range spans {
		byName[s.service+"|"+s.Name] = append(byName[s.service+"|"+s.Name], s)
		ids[s.SpanContext] = s
	}
	// Every link from stage that resolves to a span of this run resolves to
	// a span named want in service from; returns how many distinct upstream
	// spans of this run were linked. Links to no span of this run are
	// records from earlier runs (the topics are shared and the groups start
	// at the earliest offset), whose spans went to those runs' files.
	linked := func(stage, from, want string) int {
		t.Helper()
		got := byName[stage]
		if len(got) == 0 {
			t.Fatalf("no %q spans", stage)
		}
		up := map[spanID]bool{}
		for _, s := range got {
			if s.Parent.SpanID != "" && s.Parent.SpanID != "0000000000000000" {
				t.Fatalf("%s has a parent %v: not a new root", stage, s.Parent)
			}
			for _, l := range s.Links {
				u, ok := ids[l.SpanContext]
				if !ok {
					continue
				}
				if u.service != from || u.Name != want {
					t.Fatalf("%s links to %v (%s %s), want a %s span of %s", stage, l.SpanContext, u.service, u.Name, want, from)
				}
				up[l.SpanContext] = true
			}
		}
		if len(up) == 0 {
			t.Fatalf("%s spans link to no span of this run", stage)
		}
		return len(up)
	}
	children := func(stage string) int {
		n := 0
		for _, s := range spans {
			if p, ok := ids[s.Parent]; ok && s.Parent.SpanID != "" && p.service+"|"+p.Name == stage && strings.HasPrefix(s.Name, "db ") {
				n++
			}
		}
		if n == 0 {
			t.Fatalf("no statement spans inside %s", stage)
		}
		return n
	}
	submits := byName["ingest|POST /v1/events/batch"]
	if len(submits) != 2 {
		t.Fatalf("%d ingest request spans, want 2", len(submits))
	}
	if n := linked("processor|processor process", "ingest", "POST /v1/events/batch"); n != 2 {
		t.Fatalf("processor spans link %d of the 2 ingest requests", n)
	}
	linked("aggregator|aggregator process", "processor", "processor process")
	aggDB := children("aggregator|aggregator process")
	linked("sink|sink process", "aggregator", "outbox publish")
	sinkDB := children("sink|sink process")
	queryDB := children("query|GET /v1/analytics/windows")
	for _, s := range byName["aggregator|outbox publish"] {
		if s.Parent.SpanID != "" && s.Parent.SpanID != "0000000000000000" {
			t.Fatal("outbox publication is not a new root")
		}
	}
	names := make([]string, 0, len(byName))
	for k := range byName {
		names = append(names, k)
	}
	sort.Strings(names)
	var sum strings.Builder
	fmt.Fprintf(&sum, "spans recorded per service and name (%d in all):\n", len(spans))
	for _, k := range names {
		fmt.Fprintf(&sum, "  %-48s %d\n", k, len(byName[k]))
	}
	fmt.Fprintf(&sum, "statement spans inside aggregator batches %d, sink batches %d, query requests %d\n", aggDB, sinkDB, queryDB)
	sum.WriteString("links: processor -> both ingest requests; aggregator -> processor batches; sink -> outbox publications; every stage span is a new root\n")
	t.Log(sum.String())
	if out := os.Getenv("SF_TRACE_SUMMARY"); out != "" {
		head := "Generated by TestIngestProcessorAggregatorKafkaPostgres with\n" +
			"  SF_TRACE_SUMMARY=<path> scripts/test/integration.sh test -run TestIngestProcessorAggregatorKafkaPostgres ./internal/app/\n" +
			"(Kafka 4.4.0 and PostgreSQL 18.7 from the integration compose project). Counts vary between runs with batching.\n\n"
		if err := os.WriteFile(out, []byte(head+sum.String()), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}
