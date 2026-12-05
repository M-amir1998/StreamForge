package lifecycle

import (
	"context"
	"io"
	"log/slog"
	"sync"
	"time"

	"go.opentelemetry.io/otel/trace"
)

// NewLoggerTo returns a JSON logger writing to w at level (times in UTC), with service and
// version on every record, trace_id and span_id on records logged with a
// context carrying a span, and warning/error records limited to
// repeatLimit per message per minute (0: unlimited).
func NewLoggerTo(w io.Writer, service, version, level string, repeatLimit int) *slog.Logger {
	var lv slog.Level
	_ = lv.UnmarshalText([]byte(level))
	var h slog.Handler = slog.NewJSONHandler(w, &slog.HandlerOptions{Level: lv, ReplaceAttr: utcTime})
	h = traceHandler{h}
	if repeatLimit > 0 {
		h = newRepeatLimiter(h, repeatLimit, time.Minute, time.Now)
	}
	return slog.New(h).With("service", service, "version", version)
}

// utcTime writes record times in UTC, whatever the host's time zone.
func utcTime(groups []string, a slog.Attr) slog.Attr {
	if len(groups) == 0 && a.Key == slog.TimeKey && a.Value.Kind() == slog.KindTime {
		a.Value = slog.TimeValue(a.Value.Time().UTC())
	}
	return a
}

// traceHandler adds the span context of the record's context.
type traceHandler struct{ next slog.Handler }

func (h traceHandler) Enabled(ctx context.Context, l slog.Level) bool { return h.next.Enabled(ctx, l) }

func (h traceHandler) Handle(ctx context.Context, r slog.Record) error {
	if sc := trace.SpanContextFromContext(ctx); sc.IsValid() {
		r.AddAttrs(slog.String("trace_id", sc.TraceID().String()), slog.String("span_id", sc.SpanID().String()))
	}
	return h.next.Handle(ctx, r)
}

func (h traceHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return traceHandler{h.next.WithAttrs(as)}
}
func (h traceHandler) WithGroup(n string) slog.Handler { return traceHandler{h.next.WithGroup(n)} }

// maxRepeatKeys bounds the messages tracked per window; further messages
// share one budget.
const maxRepeatKeys = 1024

// repeatLimiter passes at most limit warning-or-worse records per message
// per window. A message's first record in a later window carries
// "suppressed", the number dropped in the window where it was last
// limited. Info and debug records are never limited.
type repeatLimiter struct {
	next slog.Handler
	st   *repeatState
}

type repeatState struct {
	mu         sync.Mutex
	limit      int
	window     time.Duration
	now        func() time.Time
	start      time.Time
	counts     map[string]int
	suppressed map[string]int // dropped in an earlier window, not reported yet
}

func newRepeatLimiter(next slog.Handler, limit int, window time.Duration, now func() time.Time) *repeatLimiter {
	return &repeatLimiter{next: next, st: &repeatState{limit: limit, window: window, now: now, start: now(),
		counts: map[string]int{}, suppressed: map[string]int{}}}
}

func (h *repeatLimiter) Enabled(ctx context.Context, l slog.Level) bool {
	return h.next.Enabled(ctx, l)
}

func (h *repeatLimiter) Handle(ctx context.Context, r slog.Record) error {
	if r.Level < slog.LevelWarn {
		return h.next.Handle(ctx, r)
	}
	key := r.Level.String() + "|" + r.Message
	st := h.st
	st.mu.Lock()
	if now := st.now(); now.Sub(st.start) >= st.window {
		for k, n := range st.counts {
			if n > st.limit && len(st.suppressed) < maxRepeatKeys {
				st.suppressed[k] += n - st.limit
			}
		}
		st.start, st.counts = now, map[string]int{}
	}
	if _, ok := st.counts[key]; !ok && len(st.counts) >= maxRepeatKeys {
		key = "other"
	}
	st.counts[key]++
	if st.counts[key] > st.limit {
		st.mu.Unlock()
		return nil
	}
	n := st.suppressed[key]
	delete(st.suppressed, key)
	st.mu.Unlock()
	if n > 0 {
		r.AddAttrs(slog.Int("suppressed", n))
	}
	return h.next.Handle(ctx, r)
}

func (h *repeatLimiter) WithAttrs(as []slog.Attr) slog.Handler {
	return &repeatLimiter{next: h.next.WithAttrs(as), st: h.st}
}

func (h *repeatLimiter) WithGroup(n string) slog.Handler {
	return &repeatLimiter{next: h.next.WithGroup(n), st: h.st}
}
