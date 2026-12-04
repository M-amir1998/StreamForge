package query

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/aggregate"
	"github.com/M-amir1998/StreamForge/internal/analytics"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/state"
	"github.com/M-amir1998/StreamForge/internal/state/statetest"
	"github.com/M-amir1998/StreamForge/internal/window"
)

// Store is what the suite needs from a state store.
type Store interface {
	state.Store
	state.Outbox
	StateReader
}

// Open returns a fresh state store and projection for one case.
type Open func(t *testing.T) (Store, analytics.Projection)

// base is aligned to every resolution in DefaultResolutions.
var base = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

const (
	nKeys    = 10
	nMinutes = 30
)

// cell is the oracle's value of one window (tenant, key, metric, minute),
// computed from the generated events, not from any store.
type cell struct {
	count         int64
	sum, min, max int64 // micro-units
}

type oracle map[string]*cell

func cellKey(tenant, key, metric string, minute int) string {
	return fmt.Sprintf("%s|%s|%s|%d", tenant, key, metric, minute)
}

func (o oracle) add(tenant, key, metric string, minute int, v int64) {
	k := cellKey(tenant, key, metric, minute)
	c := o[k]
	if c == nil {
		o[k] = &cell{count: 1, sum: v, min: v, max: v}
		return
	}
	c.count++
	c.sum += v
	c.min = min(c.min, v)
	c.max = max(c.max, v)
}

func value(tenant string, key, minute, second int) int64 {
	v := int64(key*1_000_000+minute*10_000+second)*1_000 + 333 // fractional micro-units
	if tenant == "t2" {
		v = -v
	}
	if key%3 == 0 {
		v = -v / 7
	}
	return v
}

// fixture registers a tumbling one-minute stage and applies, per tenant, two
// events per (key, minute): t1 with nKeys keys over nMinutes minutes, t2
// with two keys over five minutes. battery_pct exists for even keys only.
// Events arrive in event-time order in two batches; the watermark makes
// every window but the last minute's final. Every outbox revision goes to
// the projection, oldest last, so superseded revisions arrive late.
func fixture(t *testing.T, st Store, proj analytics.Projection, stage string, spec window.Spec) oracle {
	t.Helper()
	ctx := context.Background()
	statetest.Register(t, st, stage, spec)
	tp := broker.TopicPartition{Topic: statetest.Topic}
	ep, err := st.Acquire(ctx, stage, tp, "fixture")
	if err != nil {
		t.Fatal(err)
	}
	o := oracle{}
	var cs []state.Contribution
	off := int64(0)
	for minute := range nMinutes {
		for _, second := range []int{10, 40} {
			for tenant, keys := range map[string]int{"t1": nKeys, "t2": 2} {
				if tenant == "t2" && minute >= 5 {
					continue
				}
				for k := range keys {
					key := fmt.Sprintf("dev-%02d", k)
					at := base.Add(time.Duration(minute)*time.Minute + time.Duration(second)*time.Second)
					ms := []state.Metric{{Name: "temperature_c", Micro: value(tenant, k, minute, second)}}
					o.add(tenant, key, "temperature_c", minute, ms[0].Micro)
					if k%2 == 0 {
						ms = append(ms, state.Metric{Name: "battery_pct", Micro: int64(100-minute) * 1_000_000})
						o.add(tenant, key, "battery_pct", minute, ms[1].Micro)
					}
					cs = append(cs, statetest.C(tenant, fmt.Sprintf("e-%s-%02d-%02d-%02d", tenant, k, minute, second), key, at, off, ms...))
					off++
				}
			}
		}
	}
	half := len(cs) / 2
	for _, part := range [][]state.Contribution{cs[:half], cs[half:]} {
		if _, err := st.Apply(ctx, state.Batch{Stage: stage, Partition: tp, Epoch: ep, Window: spec, MaxOpenWindows: 100_000,
			MaxPendingOutbox: 10_000_000, Contributions: part, NextOffset: part[len(part)-1].Offset + 1}); err != nil {
			t.Fatal(err)
		}
	}
	var recs []*aggregate.Record
	for {
		rows, err := st.Claim(ctx, "fixture", 1000, time.Minute)
		if err != nil {
			t.Fatal(err)
		}
		if len(rows) == 0 {
			break
		}
		ids := make([]int64, len(rows))
		for i, r := range rows {
			ids[i] = r.ID
			recs = append(recs, aggregate.FromWindow(r.Window))
		}
		if err := st.MarkPublished(ctx, ids); err != nil {
			t.Fatal(err)
		}
	}
	slices.Reverse(recs) // newest revisions first: older ones arrive late
	for i := 0; i < len(recs); i += 500 {
		chunk := recs[i:min(i+500, len(recs))]
		rows := make([]analytics.Row, len(chunk))
		for j, r := range chunk {
			rows[j] = analytics.Row{Record: r, Topic: "sf.aggregate.v1", Offset: int64(i + j)}
		}
		if _, err := proj.Insert(ctx, rows); err != nil {
			t.Fatal(err)
		}
	}
	return o
}

const (
	tokQueryT1 = "tok-query-t1"
	tokQueryT2 = "tok-query-t2"
	tokIngest  = "tok-ingest-t1"
	tokAdmin   = "tok-admin-t1"
)

func tokens(t *testing.T) auth.Authenticator {
	t.Helper()
	h := func(s string) string { x := sha256.Sum256([]byte(s)); return hex.EncodeToString(x[:]) }
	a, err := auth.NewStaticTokens([]auth.TokenEntry{
		{TokenSHA256: h(tokQueryT1), Subject: "q1", TenantID: "t1", Scopes: []string{"query"}},
		{TokenSHA256: h(tokQueryT2), Subject: "q2", TenantID: "t2", Scopes: []string{"query"}},
		{TokenSHA256: h(tokIngest), Subject: "i1", TenantID: "t1", Scopes: []string{"ingest"}},
		{TokenSHA256: h(tokAdmin), Subject: "a1", TenantID: "t1", Scopes: []string{"query", "admin"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return a
}

func testConfig(stage string) Config {
	return Config{Stage: stage, Metrics: []string{"battery_pct", "cpu_pct", "temperature_c"}, Resolutions: DefaultResolutions,
		MaxRows: 1000, DefaultRows: 100, MaxRange: 31 * 24 * time.Hour, MaxPoints: 1500, MaxScan: 5000, MaxKeys: 100,
		MaxResponseBytes: 4 << 20, Timeout: 10 * time.Second, MaxConcurrent: 8}
}

type result struct {
	status int
	header http.Header
	body   []byte
}

func get(t *testing.T, h http.Handler, token, path string, q url.Values) result {
	t.Helper()
	u := path
	if len(q) > 0 {
		u += "?" + q.Encode()
	}
	r := httptest.NewRequest(http.MethodGet, u, nil)
	if token != "" {
		r.Header.Set("Authorization", "Bearer "+token)
	}
	w := httptest.NewRecorder()
	h.ServeHTTP(w, r)
	return result{status: w.Code, header: w.Header(), body: w.Body.Bytes()}
}

func (r result) errCode(t *testing.T) string {
	t.Helper()
	var b struct {
		Error struct{ Code string }
	}
	if err := json.Unmarshal(r.body, &b); err != nil {
		t.Fatalf("status %d body %s: %v", r.status, r.body, err)
	}
	return b.Error.Code
}

type page[T any] struct {
	Data       []T    `json:"data"`
	NextCursor string `json:"next_cursor"`
	Meta       Meta   `json:"meta"`
}

func decode[T any](t *testing.T, r result) page[T] {
	t.Helper()
	if r.status != http.StatusOK {
		t.Fatalf("status %d: %s", r.status, r.body)
	}
	var p page[T]
	dec := json.NewDecoder(strings.NewReader(string(r.body)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&p); err != nil {
		t.Fatalf("%v: %s", err, r.body)
	}
	return p
}

func vals(kv ...string) url.Values {
	v := url.Values{}
	for i := 0; i < len(kv); i += 2 {
		v.Add(kv[i], kv[i+1])
	}
	return v
}

func micro(s string) int64 {
	m, err := state.ParseDecimal(s)
	if err != nil {
		panic(err)
	}
	return m.Int64()
}

// allWindows pages through /windows and returns every window.
func allWindows(t *testing.T, h http.Handler, token string, q url.Values) ([]Window, int) {
	t.Helper()
	var out []Window
	pages := 0
	for {
		p := decode[Window](t, get(t, h, token, "/v1/analytics/windows", q))
		pages++
		out = append(out, p.Data...)
		if p.NextCursor == "" {
			return out, pages
		}
		q.Set("cursor", p.NextCursor)
		if pages > 10_000 {
			t.Fatal("pagination does not end")
		}
	}
}

func runSuite(t *testing.T, open Open) {
	tumbling := window.Tumbling(time.Minute, 0, 0)
	setup := func(t *testing.T, mut func(*Config)) (*Service, http.Handler, oracle, Store, analytics.Projection) {
		st, proj := open(t)
		stage := statetest.Stage(t)
		o := fixture(t, st, proj, stage, tumbling)
		cfg := testConfig(stage)
		if mut != nil {
			mut(&cfg)
		}
		s, err := New(cfg, proj, st, tokens(t), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		return s, s.Handler(), o, st, proj
	}

	t.Run("AuthenticationAndScopes", func(t *testing.T) {
		_, h, _, _, _ := setup(t, nil)
		for _, c := range []struct {
			token, path string
			status      int
			code        string
		}{
			{"", "/v1/analytics/windows", 401, "unauthenticated"},
			{"wrong", "/v1/analytics/windows", 401, "unauthenticated"},
			{tokIngest, "/v1/analytics/windows", 403, "forbidden"},
			{tokQueryT1, "/v1/analytics/pipeline-status", 403, "forbidden"},
			{tokQueryT1, "/v1/analytics/nope", 404, "not_found"},
		} {
			r := get(t, h, c.token, c.path, nil)
			if r.status != c.status || r.errCode(t) != c.code {
				t.Fatalf("%s with %q: %d %s", c.path, c.token, r.status, r.body)
			}
			if c.status == 401 && r.header.Get("WWW-Authenticate") == "" {
				t.Fatal("401 without WWW-Authenticate")
			}
		}
		if r := get(t, h, tokAdmin, "/v1/analytics/pipeline-status", nil); r.status != 200 {
			t.Fatalf("admin: %d %s", r.status, r.body)
		}
	})

	t.Run("StrictParameters", func(t *testing.T) {
		_, h, _, _, _ := setup(t, nil)
		for _, c := range []struct {
			q    string
			code string
		}{
			{"tenant_id=t2", "unknown_parameter"},
			{"order=metric", "unknown_parameter"},
			{"metric=temperature_c&metric=battery_pct", "repeated_parameter"},
			{"metric=temperature_c%3BDROP%20TABLE%20sf_inbox", "invalid_parameter"},
			{"metric=temperature_c;DROP", "invalid_parameter"},
			{"metric=pg_sleep(10)", "invalid_parameter"},
			{"limit=0", "invalid_parameter"},
			{"limit=1001", "invalid_parameter"},
			{"limit=1e3", "invalid_parameter"},
			{"final=yes", "invalid_parameter"},
			{"backend=clickhouse", "invalid_parameter"},
			{"from=yesterday", "invalid_parameter"},
			{"from=2026-01-01T00:00:00.0000001Z", "invalid_parameter"},
			{"from=2026-01-02T00:00:00Z&to=2026-01-01T00:00:00Z", "invalid_parameter"},
			{"from=2026-01-01T00:00:00Z&to=2026-03-01T00:00:00Z", "range_too_large"},
			{"key=" + url.QueryEscape("a\x00b"), "invalid_parameter"},
			{"key=" + strings.Repeat("k", maxKeyLen+1), "invalid_parameter"},
			{"cursor=not-a-cursor", "invalid_cursor"},
		} {
			r := httptest.NewRequest(http.MethodGet, "/v1/analytics/windows?"+c.q, nil)
			r.Header.Set("Authorization", "Bearer "+tokQueryT1)
			w := httptest.NewRecorder()
			h.ServeHTTP(w, r)
			res := result{status: w.Code, body: w.Body.Bytes()}
			if res.status != 400 || res.errCode(t) != c.code {
				t.Fatalf("%q: %d %s", c.q, res.status, res.body)
			}
		}
		// Injection attempts in free-text values are plain values: no match,
		// no error, no other tenant's rows.
		for _, k := range []string{"dev-01' OR '1'='1", `dev-01" OR tenant_id <> 't1`, "%", "dev-0%", "*", "' UNION SELECT * FROM sf_inbox --"} {
			for _, be := range []string{BackendProjection, BackendState} {
				p := decode[Window](t, get(t, h, tokQueryT1, "/v1/analytics/windows", vals("key", k, "backend", be)))
				if len(p.Data) != 0 {
					t.Fatalf("key %q on %s matched %d windows", k, be, len(p.Data))
				}
			}
		}
	})

	t.Run("WindowsPaginateStablyOnBothBackends", func(t *testing.T) {
		_, h, o, _, _ := setup(t, nil)
		want := 0
		for k := range o {
			if strings.HasPrefix(k, "t1|") {
				want++
			}
		}
		var sets [][]Window
		for _, be := range []string{BackendProjection, BackendState} {
			ws, pages := allWindows(t, h, tokQueryT1, vals("backend", be, "limit", "7"))
			if len(ws) != want || pages != (want+6)/7 {
				t.Fatalf("%s: %d windows in %d pages, want %d", be, len(ws), pages, want)
			}
			for i, w := range ws {
				c := o[cellKey("t1", w.AggregationKey, w.Metric, int(w.WindowStart.Sub(base)/time.Minute))]
				if c == nil || c.count != w.Count || c.sum != micro(w.Sum) || c.min != micro(w.Min) || c.max != micro(w.Max) {
					t.Fatalf("%s window %+v differs from the oracle %+v", be, w, c)
				}
				wantFinal := w.WindowStart.Before(base.Add((nMinutes - 1) * time.Minute))
				if (w.Status == "final") != wantFinal || w.Revision != w.Count+map[bool]int64{true: 1}[wantFinal] {
					t.Fatalf("%s window %+v: status/revision", be, w)
				}
				if i > 0 && !less(ws[i-1], w) {
					t.Fatalf("%s: order broken at %d", be, i)
				}
			}
			sets = append(sets, ws)
		}
		if fmt.Sprint(sets[0]) != fmt.Sprint(sets[1]) {
			t.Fatal("projection and state backends differ after the pipeline drained")
		}
		// Filters.
		p := decode[Window](t, get(t, h, tokQueryT1, "/v1/analytics/windows", vals("metric", "battery_pct", "key", "dev-02",
			"from", "2026-01-01T00:10:00Z", "to", "2026-01-01T00:20:00Z", "final", "true")))
		if len(p.Data) != 10 || p.Meta.Backend != BackendProjection || p.Meta.LastProjectedAt == nil || p.Meta.Rows != 10 {
			t.Fatalf("filtered: %d rows, meta %+v", len(p.Data), p.Meta)
		}
	})

	t.Run("CursorIsBoundToQueryAndTenant", func(t *testing.T) {
		_, h, _, _, _ := setup(t, nil)
		p := decode[Window](t, get(t, h, tokQueryT1, "/v1/analytics/windows", vals("limit", "2", "metric", "temperature_c")))
		if p.NextCursor == "" {
			t.Fatal("no cursor")
		}
		for _, c := range []struct {
			token string
			q     url.Values
		}{
			{tokQueryT2, vals("limit", "2", "metric", "temperature_c", "cursor", p.NextCursor)}, // other tenant
			{tokQueryT1, vals("limit", "2", "metric", "battery_pct", "cursor", p.NextCursor)},   // other filter
			{tokQueryT1, vals("limit", "2", "cursor", p.NextCursor)},                            // filter dropped
			{tokQueryT1, vals("cursor", p.NextCursor+"x")},
		} {
			if r := get(t, h, c.token, "/v1/analytics/windows", c.q); r.status != 400 || r.errCode(t) != "invalid_cursor" {
				t.Fatalf("%v: %d %s", c.q, r.status, r.body)
			}
		}
		// Another limit or backend keeps the position (same order).
		if r := get(t, h, tokQueryT1, "/v1/analytics/windows", vals("limit", "5", "metric", "temperature_c", "backend", "state", "cursor", p.NextCursor)); r.status != 200 {
			t.Fatalf("%d %s", r.status, r.body)
		}
	})

	t.Run("TenantIsolation", func(t *testing.T) {
		_, h, o, _, _ := setup(t, nil)
		for _, be := range []string{BackendProjection, BackendState} {
			ws, _ := allWindows(t, h, tokQueryT2, vals("backend", be))
			for _, w := range ws {
				if o[cellKey("t2", w.AggregationKey, w.Metric, int(w.WindowStart.Sub(base)/time.Minute))] == nil || micro(w.Sum) >= 0 && w.Metric == "temperature_c" && w.AggregationKey != "dev-00" {
					t.Fatalf("%s: t2 sees %+v", be, w)
				}
			}
			if len(ws) != 2*5+5 {
				t.Fatalf("%s: t2 has %d windows", be, len(ws))
			}
		}
		ev := decode[Event](t, get(t, h, tokQueryT2, "/v1/analytics/events", vals("limit", "1000")))
		for _, e := range ev.Data {
			if !strings.HasPrefix(e.EventID, "e-t2-") {
				t.Fatalf("t2 sees event %s", e.EventID)
			}
		}
		if len(ev.Data) != 2*5*2 {
			t.Fatalf("t2 events %d", len(ev.Data))
		}
	})

	t.Run("TimeseriesMergesExactlyAndMarksMissingData", func(t *testing.T) {
		_, h, o, _, _ := setup(t, nil)
		var series [][]Point
		for _, be := range []string{BackendProjection, BackendState} {
			p := decode[Point](t, get(t, h, tokQueryT1, "/v1/analytics/timeseries", vals("metric", "temperature_c", "resolution", "5m",
				"from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:35:00Z", "backend", be)))
			if len(p.Data) != 7 || p.Meta.Resolution != "5m0s" || p.Meta.Keys != nKeys || p.Meta.Windows != nKeys*nMinutes {
				t.Fatalf("%s: %d points, meta %+v", be, len(p.Data), p.Meta)
			}
			for i, pt := range p.Data {
				var count, sum int64
				mn, mx := int64(1<<62), int64(-1<<62)
				for m := i * 5; m < i*5+5; m++ {
					for k := range nKeys {
						if c := o[cellKey("t1", fmt.Sprintf("dev-%02d", k), "temperature_c", m)]; c != nil {
							count, sum, mn, mx = count+c.count, sum+c.sum, min(mn, c.min), max(mx, c.max)
						}
					}
				}
				switch {
				case i == 6:
					if pt.Status != StatusNoData || pt.Count != 0 || pt.Sum != nil || pt.Mean != nil || pt.Min != nil || pt.Windows != 0 {
						t.Fatalf("%s: empty bucket %+v", be, pt)
					}
				default:
					wantStatus := StatusFinal
					if i == 5 {
						wantStatus = StatusProvisional // contains the last, provisional minute
					}
					wantMean := new(big.Rat).SetFrac64(sum, count*1_000_000).FloatString(6)
					if pt.Status != wantStatus || pt.Count != count || micro(*pt.Sum) != sum || micro(*pt.Min) != mn || micro(*pt.Max) != mx ||
						*pt.Mean != wantMean || pt.Windows != 5*nKeys || !pt.Start.Equal(base.Add(time.Duration(i)*5*time.Minute)) {
						t.Fatalf("%s bucket %d: %+v (want count %d sum %d mean %s)", be, i, pt, count, sum, wantMean)
					}
				}
			}
			series = append(series, p.Data)
		}
		a, _ := json.Marshal(series[0])
		b, _ := json.Marshal(series[1])
		if string(a) != string(b) {
			t.Fatalf("backends disagree: %s vs %s", a, b)
		}
		// The JSON says null, not 0, for missing measures.
		r := get(t, h, tokQueryT1, "/v1/analytics/timeseries", vals("metric", "temperature_c", "from", "2026-01-01T01:00:00Z", "to", "2026-01-01T01:01:00Z"))
		if !strings.Contains(string(r.body), `"sum":null`) || !strings.Contains(string(r.body), `"status":"no_data"`) {
			t.Fatalf("empty bucket JSON: %s", r.body)
		}
		// One key; resolution equal to the window size.
		p := decode[Point](t, get(t, h, tokQueryT1, "/v1/analytics/timeseries", vals("metric", "battery_pct", "key", "dev-04",
			"from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:30:00Z")))
		for i, pt := range p.Data {
			if pt.Count != 2 || *pt.Mean != fmt.Sprintf("%d.000000", 100-i) {
				t.Fatalf("battery bucket %d: %+v", i, pt)
			}
		}
	})

	t.Run("TimeseriesBounds", func(t *testing.T) {
		_, h, _, _, _ := setup(t, func(c *Config) { c.MaxPoints = 100 })
		for _, c := range []struct {
			q      url.Values
			status int
			code   string
		}{
			{vals("from", "2026-01-01T00:00:00Z", "to", "2026-01-01T01:00:00Z"), 400, "missing_parameter"},
			{vals("metric", "temperature_c", "to", "2026-01-01T01:00:00Z"), 400, "missing_parameter"},
			{vals("metric", "temperature_c", "from", "2026-01-01T00:00:30Z", "to", "2026-01-01T01:00:00Z"), 400, "invalid_parameter"},
			{vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T01:00:00Z", "resolution", "7m"), 400, "invalid_parameter"},
			{vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T01:00:00Z", "resolution", "30s"), 400, "invalid_parameter"},
			{vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T02:00:00Z"), 400, "too_many_points"},
			{vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-02-15T00:00:00Z", "resolution", "24h"), 400, "range_too_large"},
		} {
			r := get(t, h, tokQueryT1, "/v1/analytics/timeseries", c.q)
			if r.status != c.status || r.errCode(t) != c.code {
				t.Fatalf("%v: %d %s", c.q, r.status, r.body)
			}
		}
		_, h, _, _, _ = setup(t, func(c *Config) { c.MaxScan, c.MaxRows, c.DefaultRows = 50, 50, 50 })
		q := vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:30:00Z")
		for _, be := range []string{BackendProjection, BackendState} {
			q.Set("backend", be)
			if r := get(t, h, tokQueryT1, "/v1/analytics/timeseries", q); r.status != 422 || r.errCode(t) != "scan_limit" {
				t.Fatalf("%s scan limit: %d %s", be, r.status, r.body)
			}
		}
		_, h, _, _, _ = setup(t, func(c *Config) { c.MaxKeys = 3 })
		if r := get(t, h, tokQueryT1, "/v1/analytics/timeseries", vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:30:00Z")); r.status != 422 || r.errCode(t) != "too_many_keys" {
			t.Fatalf("keys: %d %s", r.status, r.body)
		}
		if r := get(t, h, tokQueryT1, "/v1/analytics/timeseries", vals("metric", "temperature_c", "key", "dev-03", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:30:00Z")); r.status != 200 {
			t.Fatalf("one key: %d %s", r.status, r.body)
		}
	})

	t.Run("SlidingStageRefusesMerging", func(t *testing.T) {
		st, proj := open(t)
		stage := statetest.Stage(t)
		fixture(t, st, proj, stage, window.Spec{Size: 2 * time.Minute, Slide: time.Minute})
		s, err := New(testConfig(stage), proj, st, tokens(t), nil, nil)
		if err != nil {
			t.Fatal(err)
		}
		h := s.Handler()
		for _, path := range []string{"/v1/analytics/timeseries", "/v1/analytics/summary"} {
			r := get(t, h, tokQueryT1, path, vals("metric", "temperature_c", "from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:30:00Z"))
			if path == "/v1/analytics/summary" {
				r = get(t, h, tokQueryT1, path, vals("from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:30:00Z"))
			}
			if r.status != 422 || r.errCode(t) != "unsupported_stage" {
				t.Fatalf("%s: %d %s", path, r.status, r.body)
			}
		}
		if ws, _ := allWindows(t, h, tokQueryT1, vals()); len(ws) == 0 {
			t.Fatal("windows of a sliding stage are still listed")
		}
	})

	t.Run("Summary", func(t *testing.T) {
		_, h, o, _, _ := setup(t, nil)
		for _, be := range []string{BackendProjection, BackendState} {
			p := decode[MetricSummary](t, get(t, h, tokQueryT1, "/v1/analytics/summary", vals("from", "2026-01-01T00:00:00Z", "to", "2026-01-01T00:20:00Z", "backend", be)))
			if len(p.Data) != 2 || p.Data[0].Metric != "battery_pct" || p.Data[1].Metric != "temperature_c" || p.Meta.Keys != nKeys {
				t.Fatalf("%s: %+v", be, p)
			}
			for _, ms := range p.Data {
				var count, sum int64
				keys := 0
				for k := range nKeys {
					found := false
					for m := range 20 {
						if c := o[cellKey("t1", fmt.Sprintf("dev-%02d", k), ms.Metric, m)]; c != nil {
							count, sum, found = count+c.count, sum+c.sum, true
						}
					}
					if found {
						keys++
					}
				}
				if ms.Count != count || micro(*ms.Sum) != sum || ms.Keys != keys || ms.Status != StatusFinal {
					t.Fatalf("%s %s: %+v want count %d sum %d keys %d", be, ms.Metric, ms, count, sum, keys)
				}
			}
		}
		p := decode[MetricSummary](t, get(t, h, tokQueryT1, "/v1/analytics/summary", vals("from", "2026-01-02T00:00:00Z", "to", "2026-01-02T01:00:00Z")))
		if len(p.Data) != 0 {
			t.Fatalf("summary without data: %+v", p.Data)
		}
	})

	t.Run("EventsPageWithBoundedScan", func(t *testing.T) {
		_, h, _, _, _ := setup(t, func(c *Config) { c.MaxScan, c.MaxRows, c.DefaultRows = 40, 40, 40 })
		// A narrow time filter matches few events per scan of 40: pages come
		// back short or empty with scan_truncated, and the cursor goes on.
		q := vals("from", "2026-01-01T00:29:00Z", "to", "2026-01-01T00:30:00Z", "limit", "15")
		var got []string
		truncated := 0
		for range 1000 {
			p := decode[Event](t, get(t, h, tokQueryT1, "/v1/analytics/events", q))
			if p.Meta.ScanTruncated {
				truncated++
			}
			for _, e := range p.Data {
				if e.EventTime.Before(base.Add(29*time.Minute)) || !e.EventTime.Before(base.Add(30*time.Minute)) || e.IngestedAt.Sub(e.EventTime) != time.Second {
					t.Fatalf("event %+v", e)
				}
				got = append(got, e.EventID)
			}
			if p.NextCursor == "" {
				break
			}
			q.Set("cursor", p.NextCursor)
		}
		if len(got) != nKeys*2 || truncated == 0 || !slices.IsSorted(got) {
			t.Fatalf("%d events, %d truncated pages, sorted %v", len(got), truncated, slices.IsSorted(got))
		}
	})

	t.Run("PipelineStatusIsMeasured", func(t *testing.T) {
		_, h, o, _, proj := setup(t, nil)
		r := get(t, h, tokAdmin, "/v1/analytics/pipeline-status", nil)
		var p struct {
			Data PipelineStatus
			Meta Meta
		}
		if err := json.Unmarshal(r.body, &p); err != nil || r.status != 200 {
			t.Fatalf("%d %s %v", r.status, r.body, err)
		}
		ps := p.Data
		c, err := proj.Counts(context.Background(), p.Meta.Stage)
		if err != nil {
			t.Fatal(err)
		}
		if ps.Outbox.Pending != 0 || ps.Outbox.OldestPendingAgeSeconds != nil || ps.Projection.Windows != int64(len(o)) || ps.Projection.Revisions != c.Revisions {
			t.Fatalf("status %+v (oracle windows %d)", ps, len(o))
		}
	})
}

func less(a, b Window) bool {
	if a.AggregationKey != b.AggregationKey {
		return a.AggregationKey < b.AggregationKey
	}
	if a.Metric != b.Metric {
		return a.Metric < b.Metric
	}
	return a.WindowStart.Before(b.WindowStart)
}
