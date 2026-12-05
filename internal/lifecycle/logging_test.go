package lifecycle

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strings"
	"testing"
	"time"

	"go.opentelemetry.io/otel/trace"
)

func lines(t *testing.T, b *bytes.Buffer) []map[string]any {
	t.Helper()
	var out []map[string]any
	for l := range strings.SplitSeq(strings.TrimSpace(b.String()), "\n") {
		if l == "" {
			continue
		}
		var m map[string]any
		if err := json.Unmarshal([]byte(l), &m); err != nil {
			t.Fatalf("%q: %v", l, err)
		}
		out = append(out, m)
	}
	return out
}

func TestLogRecordsCarryTheSpanContext(t *testing.T) {
	var b bytes.Buffer
	log := NewLoggerTo(&b, "processor", "v1", "info", 0).With("stage", "x")
	sc := trace.NewSpanContext(trace.SpanContextConfig{TraceID: trace.TraceID{0xab, 1}, SpanID: trace.SpanID{0xcd, 2}, TraceFlags: trace.FlagsSampled})
	log.InfoContext(trace.ContextWithSpanContext(context.Background(), sc), "with span")
	log.Info("without span")
	log.Debug("below level")
	got := lines(t, &b)
	if len(got) != 2 {
		t.Fatalf("%v", got)
	}
	if got[0]["trace_id"] != sc.TraceID().String() || got[0]["span_id"] != sc.SpanID().String() ||
		got[0]["service"] != "processor" || got[0]["version"] != "v1" || got[0]["stage"] != "x" || !strings.HasSuffix(got[0]["time"].(string), "Z") {
		t.Fatalf("%v", got[0])
	}
	if _, ok := got[1]["trace_id"]; ok {
		t.Fatalf("trace_id without a span: %v", got[1])
	}
}

func TestRepeatLimiterBoundsWarningsPerMessage(t *testing.T) {
	var b bytes.Buffer
	now := time.Unix(1000, 0)
	h := newRepeatLimiter(traceHandler{slog.NewJSONHandler(&b, nil)}, 3, time.Minute, func() time.Time { return now })
	log := slog.New(h).With("service", "s") // WithAttrs shares the budget
	for range 10 {
		log.Warn("handler failed; retrying")
		log.Error("commit failed")
		log.Info("progress") // info is never limited
	}
	log.Warn("other message")
	count := func(recs []map[string]any, msg string) int {
		n := 0
		for _, r := range recs {
			if r["msg"] == msg {
				n++
			}
		}
		return n
	}
	got := lines(t, &b)
	if count(got, "handler failed; retrying") != 3 || count(got, "commit failed") != 3 || count(got, "progress") != 10 || count(got, "other message") != 1 {
		t.Fatalf("%v", got)
	}
	// Next window: the first record reports what the last window dropped.
	b.Reset()
	now = now.Add(time.Minute)
	log.Warn("handler failed; retrying")
	log.Warn("handler failed; retrying")
	got = lines(t, &b)
	if len(got) != 2 || got[0]["suppressed"] != float64(7) {
		t.Fatalf("%v", got)
	}
	if _, ok := got[1]["suppressed"]; ok {
		t.Fatal("suppressed reported twice")
	}
}

func TestRepeatLimiterKeysAreBounded(t *testing.T) {
	var b bytes.Buffer
	now := time.Unix(1000, 0)
	h := newRepeatLimiter(slog.NewJSONHandler(&b, nil), 2, time.Minute, func() time.Time { return now })
	log := slog.New(h)
	for i := range maxRepeatKeys + 50 {
		log.Warn("distinct " + strings.Repeat("x", i%7) + string(rune('a'+i%26)) + time.Duration(i).String())
	}
	h.st.mu.Lock()
	n := len(h.st.counts)
	h.st.mu.Unlock()
	if n > maxRepeatKeys+1 {
		t.Fatalf("%d keys tracked", n)
	}
	if got := len(lines(t, &b)); got != maxRepeatKeys+2 { // the overflow shares one budget of 2
		t.Fatalf("%d records", got)
	}
}
