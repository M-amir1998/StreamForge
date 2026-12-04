package query

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"math/big"
	"net/http"
	"slices"
	"sort"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/state"
)

// Backends.
const (
	BackendProjection = "projection"
	BackendState      = "state"
)

// Timeseries bucket statuses.
const (
	// StatusNoData: no window of the bucket exists. The pipeline either saw
	// no event in it or has not processed them yet; measures are null, never
	// zero.
	StatusNoData = "no_data"
	// StatusProvisional: at least one window present is not final.
	StatusProvisional = "provisional"
	// StatusFinal: every window present is final. A sub-window without any
	// event has no row, so a late event of another key or stream can still
	// add a window to the bucket until that stream's watermark passes.
	StatusFinal = "final"
)

const maxKeyLen = 512

// ---- parameters ----

func (q params) time(name string, required bool) (time.Time, *apiError) {
	v, ok := q[name]
	if !ok {
		if required {
			return time.Time{}, &apiError{status: http.StatusBadRequest, Code: "missing_parameter", Field: name, Message: name + " is required (RFC 3339)"}
		}
		return time.Time{}, nil
	}
	t, err := time.Parse(time.RFC3339Nano, v)
	if err != nil {
		return time.Time{}, badParam(name, "%s must be an RFC 3339 timestamp", name)
	}
	t = t.UTC()
	if t.Year() < 1970 || t.Year() > 9999 || t.Nanosecond()%1000 != 0 {
		return time.Time{}, badParam(name, "%s must be between 1970 and 9999 with at most microsecond precision", name)
	}
	return t, nil
}

func (s *Service) span(q params, required bool) (from, to time.Time, e *apiError) {
	if from, e = q.time("from", required); e != nil {
		return
	}
	if to, e = q.time("to", required); e != nil {
		return
	}
	if !from.IsZero() && !to.IsZero() {
		if !to.After(from) {
			return from, to, badParam("to", "to must be after from")
		}
		if to.Sub(from) > s.cfg.MaxRange {
			return from, to, &apiError{status: http.StatusBadRequest, Code: "range_too_large", Field: "to",
				Message: "to - from exceeds " + s.cfg.MaxRange.String()}
		}
	}
	return
}

func (s *Service) metric(q params, required bool) (string, *apiError) {
	v, ok := q["metric"]
	if !ok {
		if required {
			return "", &apiError{status: http.StatusBadRequest, Code: "missing_parameter", Field: "metric", Message: "metric is required"}
		}
		return "", nil
	}
	if !slices.Contains(s.cfg.Metrics, v) {
		return "", badParam("metric", "unknown metric; allowed: %v", s.cfg.Metrics)
	}
	return v, nil
}

func key(q params) (string, *apiError) {
	v, ok := q["key"]
	if !ok {
		return "", nil
	}
	if v == "" || len(v) > maxKeyLen || !utf8.ValidString(v) || strings.ContainsFunc(v, unicode.IsControl) {
		return "", badParam("key", "key must be 1..%d bytes of UTF-8 without control characters", maxKeyLen)
	}
	return v, nil
}

func (s *Service) limit(q params) (int, *apiError) {
	v, ok := q["limit"]
	if !ok {
		return s.cfg.DefaultRows, nil
	}
	n, err := strconv.Atoi(v)
	if err != nil || n < 1 || n > s.cfg.MaxRows {
		return 0, badParam("limit", "limit must be an integer in [1,%d]", s.cfg.MaxRows)
	}
	return n, nil
}

func backend(q params) (string, *apiError) {
	switch v, ok := q["backend"]; {
	case !ok || v == BackendProjection:
		return BackendProjection, nil
	case v == BackendState:
		return BackendState, nil
	default:
		return "", badParam("backend", "backend must be projection or state")
	}
}

func boolParam(q params, name string) (bool, *apiError) {
	v, ok := q[name]
	switch {
	case !ok || v == "false":
		return false, nil
	case v == "true":
		return true, nil
	default:
		return false, badParam(name, "%s must be true or false", name)
	}
}

// ---- cursors ----

// cursorWire is an opaque page position, bound to the query that produced
// it by a fingerprint of the tenant, stage, endpoint and filters. A cursor
// presented with other filters, or by another tenant, is rejected.
type cursorWire struct {
	F string            `json:"f"`
	W *analytics.Cursor `json:"w,omitempty"`
	E string            `json:"e,omitempty"`
}

const maxCursorLen = 2048

func fingerprint(parts ...string) string {
	h := sha256.New()
	for _, p := range parts {
		h.Write([]byte(p))
		h.Write([]byte{0})
	}
	return hex.EncodeToString(h.Sum(nil))[:24]
}

func encodeCursor(c cursorWire) string {
	b, _ := json.Marshal(c)
	return base64.RawURLEncoding.EncodeToString(b)
}

func decodeCursor(q params, fp string) (*cursorWire, *apiError) {
	v, ok := q["cursor"]
	if !ok {
		return nil, nil
	}
	bad := &apiError{status: http.StatusBadRequest, Code: "invalid_cursor", Field: "cursor",
		Message: "cursor is malformed or belongs to another query; repeat the query without it"}
	if len(v) > maxCursorLen {
		return nil, bad
	}
	b, err := base64.RawURLEncoding.DecodeString(v)
	if err != nil {
		return nil, bad
	}
	var c cursorWire
	dec := json.NewDecoder(strings.NewReader(string(b)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil || c.F != fp {
		return nil, bad
	}
	if c.W != nil && (c.W.SizeMS <= 0 || c.W.Start.IsZero()) {
		return nil, bad
	}
	return &c, nil
}

func ts(t time.Time) string {
	if t.IsZero() {
		return ""
	}
	return t.Format(time.RFC3339Nano)
}

// ---- reading windows ----

type filter struct {
	metric, key string
	from, to    time.Time
	final       bool
}

func (f filter) match(r *aggregate.Record) bool {
	return (f.metric == "" || r.Metric == f.metric) && (f.key == "" || r.AggregationKey == f.key) &&
		(f.from.IsZero() || !r.WindowStart.Before(f.from)) && (f.to.IsZero() || r.WindowStart.Before(f.to)) &&
		(!f.final || r.Status == aggregate.StatusFinal)
}

// stateBatch is the page size of state scans.
const stateBatch = 1000

// read returns up to limit matching windows after `after`, in key order
// (key, metric, size, start; byte order), with the latest revision of
// each. The state backend filters in the service and reads at most maxScan
// windows: truncated reports that it stopped there, and last is the
// position of the last window read.
func (s *Service) read(ctx context.Context, be, tenant string, f filter, after *analytics.Cursor, limit, maxScan int) (out []*aggregate.Record, last *analytics.Cursor, truncated bool, err error) {
	if be == BackendProjection {
		out, err = s.proj.Latest(ctx, analytics.Query{Stage: s.cfg.Stage, TenantID: tenant, Metric: f.metric, AggregationKey: f.key,
			From: f.from, To: f.to, FinalOnly: f.final, After: after, Limit: limit})
		if len(out) > 0 {
			last = analytics.CursorOf(out[len(out)-1])
		}
		return out, last, false, err
	}
	var pos *state.WindowKey
	if after != nil {
		pos = &state.WindowKey{AggregationKey: after.AggregationKey, Metric: after.Metric, Size: time.Duration(after.SizeMS) * time.Millisecond, Start: after.Start}
	}
	scanned := 0
	for {
		n := min(stateBatch, maxScan-scanned)
		ws, err := s.st.WindowsAfter(ctx, s.cfg.Stage, tenant, pos, n)
		if err != nil {
			return nil, nil, false, err
		}
		for i := range ws {
			r := aggregate.FromWindow(ws[i])
			scanned++
			last = analytics.CursorOf(r)
			if f.match(r) {
				out = append(out, r)
				if len(out) == limit {
					return out, last, false, nil
				}
			}
		}
		if len(ws) < n {
			return out, last, false, nil // end of the tenant's windows
		}
		if scanned >= maxScan {
			return out, last, true, nil
		}
		k := ws[len(ws)-1].Key
		pos = &k
	}
}

// collect reads every matching window or fails with scan_limit.
func (s *Service) collect(ctx context.Context, be, tenant string, f filter) ([]*aggregate.Record, error) {
	out, _, truncated, err := s.read(ctx, be, tenant, f, nil, s.cfg.MaxScan+1, s.cfg.MaxScan)
	if err != nil {
		return nil, err
	}
	if truncated || len(out) > s.cfg.MaxScan {
		return nil, unprocessable("scan_limit", "more than %d windows match; narrow the range or add key", s.cfg.MaxScan)
	}
	return out, nil
}

func (s *Service) meta(ctx context.Context, be, tenant string) (Meta, error) {
	m := Meta{Backend: be, AsOf: s.now().UTC()}
	if be == BackendProjection {
		t, err := s.proj.Freshness(ctx, s.cfg.Stage, tenant)
		if err != nil {
			return m, err
		}
		if !t.IsZero() {
			m.LastProjectedAt = &t
		}
	}
	return m, nil
}

// stageDef loads the stage definition once (definitions are immutable), so
// after the first success the projection backend no longer touches the
// state database for it.
func (s *Service) stageDef(ctx context.Context) (state.StageDef, error) {
	s.defMu.Lock()
	defer s.defMu.Unlock()
	if s.def != nil {
		return *s.def, nil
	}
	d, err := s.st.StageDef(ctx, s.cfg.Stage)
	if errors.Is(err, state.ErrNotRegistered) {
		return d, &apiError{status: http.StatusServiceUnavailable, Code: "stage_unknown", Retryable: true, retryAfter: 5,
			Message: "the aggregation stage has not been registered yet"}
	}
	if err != nil {
		return d, err
	}
	s.def = &d
	return d, nil
}

// tumbling returns the stage's window size, or fails for sliding stages:
// their windows overlap, and merging them would count events repeatedly.
func (s *Service) tumbling(ctx context.Context) (time.Duration, error) {
	d, err := s.stageDef(ctx)
	if err != nil {
		return 0, err
	}
	if d.Window.Slide != d.Window.Size {
		return 0, unprocessable("unsupported_stage", "stage %s has sliding windows (size %v, slide %v); merging overlapping windows would count events more than once; use /v1/analytics/windows",
			s.cfg.Stage, d.Window.Size, d.Window.Slide)
	}
	return d.Window.Size, nil
}

func aligned(t time.Time, d time.Duration) bool { return t.UnixMicro()%d.Microseconds() == 0 }

// ---- output ----

// Window is one window's latest revision.
type Window struct {
	AggregationKey string    `json:"aggregation_key"`
	EventType      string    `json:"event_type"`
	Entity         string    `json:"entity"`
	Metric         string    `json:"metric"`
	WindowStart    time.Time `json:"window_start"`
	WindowEnd      time.Time `json:"window_end"`
	WindowSizeMS   int64     `json:"window_size_ms"`
	Revision       int64     `json:"revision"`
	Status         string    `json:"status"`
	FinalizedBy    string    `json:"finalized_by,omitempty"`
	Count          int64     `json:"count"`
	Sum            string    `json:"sum"`
	Min            string    `json:"min"`
	Max            string    `json:"max"`
	Mean           string    `json:"mean"`
}

// acc merges windows exactly (micro-units); only the mean is rounded.
type acc struct {
	windows, final int
	count          int64
	sum, min, max  *big.Int
}

func (a *acc) add(r *aggregate.Record) error {
	sum, err := state.ParseDecimal(r.Sum)
	if err != nil {
		return err
	}
	mn, err := state.ParseDecimal(r.Min)
	if err != nil {
		return err
	}
	mx, err := state.ParseDecimal(r.Max)
	if err != nil {
		return err
	}
	a.windows++
	if r.Status == aggregate.StatusFinal {
		a.final++
	}
	a.count += r.Count
	if a.sum == nil {
		a.sum, a.min, a.max = sum, mn, mx
		return nil
	}
	a.sum.Add(a.sum, sum)
	if mn.Cmp(a.min) < 0 {
		a.min = mn
	}
	if mx.Cmp(a.max) > 0 {
		a.max = mx
	}
	return nil
}

func (a *acc) status() string {
	switch {
	case a.windows == 0:
		return StatusNoData
	case a.final == a.windows:
		return StatusFinal
	default:
		return StatusProvisional
	}
}

// meanMicro is sum / count rounded to 6 decimals (half away from zero).
func meanMicro(sumMicro *big.Int, count int64) string {
	r := new(big.Rat).SetFrac(sumMicro, new(big.Int).Mul(big.NewInt(count), big.NewInt(1_000_000)))
	return r.FloatString(6)
}

func meanOf(sum string, count int64) string {
	m, err := state.ParseDecimal(sum)
	if err != nil || count <= 0 {
		return ""
	}
	return meanMicro(m, count)
}

func windowOut(r *aggregate.Record) Window {
	return Window{AggregationKey: r.AggregationKey, EventType: r.EventType, Entity: r.Entity, Metric: r.Metric, WindowStart: r.WindowStart,
		WindowEnd: r.WindowEnd, WindowSizeMS: r.WindowSizeMS, Revision: r.Revision, Status: r.Status, FinalizedBy: r.FinalizedBy,
		Count: r.Count, Sum: r.Sum, Min: r.Min, Max: r.Max, Mean: meanOf(r.Sum, r.Count)}
}

// Measures are a merged aggregate; nil fields mean no data (not zero).
type Measures struct {
	Status       string  `json:"status"`
	Windows      int     `json:"windows"`
	FinalWindows int     `json:"final_windows"`
	Count        int64   `json:"count"`
	Sum          *string `json:"sum"`
	Min          *string `json:"min"`
	Max          *string `json:"max"`
	Mean         *string `json:"mean"`
}

func (a *acc) measures() Measures {
	m := Measures{Status: a.status(), Windows: a.windows, FinalWindows: a.final, Count: a.count}
	if a.windows > 0 {
		sum, mn, mx, mean := state.FormatMicro(a.sum), state.FormatMicro(a.min), state.FormatMicro(a.max), meanMicro(a.sum, a.count)
		m.Sum, m.Min, m.Max, m.Mean = &sum, &mn, &mx, &mean
	}
	return m
}

// Point is one timeseries bucket [start, end).
type Point struct {
	Start time.Time `json:"start"`
	End   time.Time `json:"end"`
	Measures
}

// MetricSummary is one metric's aggregate over a summary's range.
type MetricSummary struct {
	Metric string `json:"metric"`
	Keys   int    `json:"keys"`
	Measures
}

// Event is the metadata of one processed event (no payload).
type Event struct {
	EventID         string    `json:"event_id"`
	EventTime       time.Time `json:"event_time"`
	IngestedAt      time.Time `json:"ingested_at"`
	ProcessedAt     time.Time `json:"processed_at"`
	SourcePartition int32     `json:"source_partition"`
	SourceOffset    int64     `json:"source_offset"`
}

// ---- endpoints ----

func (s *Service) windows(ctx context.Context, p auth.Principal, q params) (*Response, error) {
	metric, e := s.metric(q, false)
	if e != nil {
		return nil, e
	}
	k, e := key(q)
	if e != nil {
		return nil, e
	}
	from, to, e := s.span(q, false)
	if e != nil {
		return nil, e
	}
	final, e := boolParam(q, "final")
	if e != nil {
		return nil, e
	}
	limit, e := s.limit(q)
	if e != nil {
		return nil, e
	}
	be, e := backend(q)
	if e != nil {
		return nil, e
	}
	fp := fingerprint("windows", p.TenantID, s.cfg.Stage, metric, k, ts(from), ts(to), strconv.FormatBool(final))
	cur, e := decodeCursor(q, fp)
	if e != nil {
		return nil, e
	}
	var after *analytics.Cursor
	if cur != nil {
		after = cur.W
	}
	m, err := s.meta(ctx, be, p.TenantID)
	if err != nil {
		return nil, err
	}
	recs, last, truncated, err := s.read(ctx, be, p.TenantID, filter{metric: metric, key: k, from: from, to: to, final: final}, after, limit+1, s.cfg.MaxScan)
	if err != nil {
		return nil, err
	}
	resp := &Response{}
	switch {
	case len(recs) > limit:
		recs = recs[:limit]
		resp.NextCursor = encodeCursor(cursorWire{F: fp, W: analytics.CursorOf(recs[limit-1])})
	case truncated:
		m.ScanTruncated = true
		resp.NextCursor = encodeCursor(cursorWire{F: fp, W: last})
	}
	out := make([]Window, len(recs))
	for i, r := range recs {
		out[i] = windowOut(r)
	}
	m.Rows = len(out)
	resp.Data, resp.Meta = out, m
	return resp, nil
}

func (s *Service) timeseries(ctx context.Context, p auth.Principal, q params) (*Response, error) {
	metric, e := s.metric(q, true)
	if e != nil {
		return nil, e
	}
	k, e := key(q)
	if e != nil {
		return nil, e
	}
	from, to, e := s.span(q, true)
	if e != nil {
		return nil, e
	}
	be, e := backend(q)
	if e != nil {
		return nil, e
	}
	size, err := s.tumbling(ctx)
	if err != nil {
		return nil, err
	}
	res := size
	if v, ok := q["resolution"]; ok {
		d, err := time.ParseDuration(v)
		if err != nil || (!slices.Contains(s.cfg.Resolutions, d) && d != size) {
			return nil, badParam("resolution", "resolution must be the stage window size (%v) or one of %v", size, s.cfg.Resolutions)
		}
		res = d
	}
	if res%size != 0 {
		return nil, badParam("resolution", "resolution must be a multiple of the stage window size %v", size)
	}
	if !aligned(from, res) || !aligned(to, res) {
		return nil, badParam("from", "from and to must be multiples of the resolution %v since the Unix epoch (UTC)", res)
	}
	n := int(to.Sub(from) / res)
	if n > s.cfg.MaxPoints {
		return nil, &apiError{status: http.StatusBadRequest, Code: "too_many_points", Field: "resolution",
			Message: "the range has " + strconv.Itoa(n) + " buckets; at most " + strconv.Itoa(s.cfg.MaxPoints)}
	}
	m, err := s.meta(ctx, be, p.TenantID)
	if err != nil {
		return nil, err
	}
	recs, err := s.collect(ctx, be, p.TenantID, filter{metric: metric, key: k, from: from, to: to})
	if err != nil {
		return nil, err
	}
	keys := map[string]bool{}
	accs := make([]acc, n)
	for _, r := range recs {
		keys[r.AggregationKey] = true
		if len(keys) > s.cfg.MaxKeys {
			return nil, unprocessable("too_many_keys", "more than %d aggregation keys would be merged; add key", s.cfg.MaxKeys)
		}
		if err := accs[int(r.WindowStart.Sub(from)/res)].add(r); err != nil {
			return nil, err
		}
	}
	pts := make([]Point, n)
	for i := range accs {
		st := from.Add(time.Duration(i) * res)
		pts[i] = Point{Start: st, End: st.Add(res), Measures: accs[i].measures()}
	}
	m.Rows, m.Resolution, m.Keys, m.Windows = n, res.String(), len(keys), len(recs)
	return &Response{Data: pts, Meta: m}, nil
}

func (s *Service) summary(ctx context.Context, p auth.Principal, q params) (*Response, error) {
	k, e := key(q)
	if e != nil {
		return nil, e
	}
	from, to, e := s.span(q, true)
	if e != nil {
		return nil, e
	}
	be, e := backend(q)
	if e != nil {
		return nil, e
	}
	size, err := s.tumbling(ctx)
	if err != nil {
		return nil, err
	}
	if !aligned(from, size) || !aligned(to, size) {
		return nil, badParam("from", "from and to must be multiples of the stage window size %v since the Unix epoch (UTC)", size)
	}
	m, err := s.meta(ctx, be, p.TenantID)
	if err != nil {
		return nil, err
	}
	recs, err := s.collect(ctx, be, p.TenantID, filter{key: k, from: from, to: to})
	if err != nil {
		return nil, err
	}
	accs := map[string]*acc{}
	keys := map[string]map[string]bool{}
	all := map[string]bool{}
	for _, r := range recs {
		if accs[r.Metric] == nil {
			accs[r.Metric], keys[r.Metric] = &acc{}, map[string]bool{}
		}
		keys[r.Metric][r.AggregationKey], all[r.AggregationKey] = true, true
		if len(all) > s.cfg.MaxKeys {
			return nil, unprocessable("too_many_keys", "more than %d aggregation keys would be merged; add key", s.cfg.MaxKeys)
		}
		if err := accs[r.Metric].add(r); err != nil {
			return nil, err
		}
	}
	out := make([]MetricSummary, 0, len(accs))
	for metric, a := range accs {
		out = append(out, MetricSummary{Metric: metric, Keys: len(keys[metric]), Measures: a.measures()})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Metric < out[j].Metric })
	m.Rows, m.Keys, m.Windows = len(out), len(all), len(recs)
	return &Response{Data: out, Meta: m}, nil
}

func (s *Service) events(ctx context.Context, p auth.Principal, q params) (*Response, error) {
	from, to, e := s.span(q, false)
	if e != nil {
		return nil, e
	}
	limit, e := s.limit(q)
	if e != nil {
		return nil, e
	}
	fp := fingerprint("events", p.TenantID, s.cfg.Stage, ts(from), ts(to))
	cur, e := decodeCursor(q, fp)
	if e != nil {
		return nil, e
	}
	after := ""
	if cur != nil {
		if cur.E == "" {
			return nil, &apiError{status: http.StatusBadRequest, Code: "invalid_cursor", Field: "cursor", Message: "cursor is malformed"}
		}
		after = cur.E
	}
	m := Meta{Backend: BackendState, AsOf: s.now().UTC()}
	var out []Event
	scanned, last, truncated := 0, "", false
	for len(out) <= limit {
		n := min(stateBatch, s.cfg.MaxScan-scanned)
		es, err := s.st.Events(ctx, s.cfg.Stage, p.TenantID, after, n)
		if err != nil {
			return nil, err
		}
		for _, ev := range es {
			scanned++
			last = ev.EventID
			if (from.IsZero() || !ev.EventTime.Before(from)) && (to.IsZero() || ev.EventTime.Before(to)) {
				out = append(out, Event{EventID: ev.EventID, EventTime: ev.EventTime, IngestedAt: ev.IngestedAt, ProcessedAt: ev.ProcessedAt,
					SourcePartition: ev.SourcePartition, SourceOffset: ev.SourceOffset})
				if len(out) > limit {
					break
				}
			}
		}
		if len(out) > limit || len(es) < n {
			break
		}
		if scanned >= s.cfg.MaxScan {
			truncated = true
			break
		}
		after = last
	}
	resp := &Response{}
	switch {
	case len(out) > limit:
		out = out[:limit]
		resp.NextCursor = encodeCursor(cursorWire{F: fp, E: out[limit-1].EventID})
	case truncated:
		m.ScanTruncated = true
		resp.NextCursor = encodeCursor(cursorWire{F: fp, E: last})
	}
	if out == nil {
		out = []Event{}
	}
	m.Rows = len(out)
	resp.Data, resp.Meta = out, m
	return resp, nil
}

// PipelineStatus is measured at request time; nothing is estimated.
type PipelineStatus struct {
	Outbox struct {
		Pending                 int64    `json:"pending"`
		Parked                  int64    `json:"parked"`
		OldestPendingAgeSeconds *float64 `json:"oldest_pending_age_seconds"`
	} `json:"outbox"`
	Projection struct {
		Windows      int64 `json:"windows"`
		FinalWindows int64 `json:"final_windows"`
		Revisions    int64 `json:"revisions"`
	} `json:"projection"`
}

func (s *Service) pipelineStatus(ctx context.Context, p auth.Principal, _ params) (*Response, error) {
	m, err := s.meta(ctx, BackendProjection, p.TenantID)
	if err != nil {
		return nil, err
	}
	m.Backend = "state+projection"
	var ps PipelineStatus
	ob, err := s.st.OutboxStats(ctx)
	if err != nil {
		return nil, err
	}
	ps.Outbox.Pending, ps.Outbox.Parked = ob.Pending, ob.Parked
	if !ob.OldestPending.IsZero() {
		age := m.AsOf.Sub(ob.OldestPending).Seconds()
		ps.Outbox.OldestPendingAgeSeconds = &age
	}
	c, err := s.proj.Counts(ctx, s.cfg.Stage)
	if err != nil {
		return nil, err
	}
	ps.Projection.Windows, ps.Projection.FinalWindows, ps.Projection.Revisions = c.Windows, c.Final, c.Revisions
	m.Rows = 1
	return &Response{Data: ps, Meta: m}, nil
}
