package ingress

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/types/known/timestamppb"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ratelimit"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

var now = time.Date(2026, 1, 15, 10, 0, 0, 0, time.UTC)

const (
	tokA     = "token-tenant-a"
	tokB     = "token-tenant-b"
	tokQuery = "token-query-only"
)

func tokens(t testing.TB) *auth.StaticTokens {
	t.Helper()
	h := func(s string) string { return fmt.Sprintf("%x", sha256sum(s)) }
	st, err := auth.NewStaticTokens([]auth.TokenEntry{
		{TokenSHA256: h(tokA), Subject: "svc-a", TenantID: "tenant-a", Scopes: []string{"ingest"}},
		{TokenSHA256: h(tokB), Subject: "svc-b", TenantID: "tenant-b", Scopes: []string{"ingest", "query"}},
		{TokenSHA256: h(tokQuery), Subject: "dash", TenantID: "tenant-a", Scopes: []string{"query"}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return st
}

type fixture struct {
	b   *memory.Broker
	svc *Service
	srv *httptest.Server
}

func newFixture(t *testing.T, lim *ratelimit.Limiter, cfg Config) *fixture {
	t.Helper()
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topics.Raw, 4); err != nil {
		t.Fatal(err)
	}
	cfg.RawTopic = topics.Raw
	cfg.Now = func() time.Time { return now }
	svc, err := New(cfg, schema.Builtin(), b.Producer(), lim)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(HTTPHandler(svc, tokens(t), HTTPConfig{MaxBatchBytes: 64 << 10}, slog.New(slog.DiscardHandler)))
	t.Cleanup(srv.Close)
	return &fixture{b: b, svc: svc, srv: srv}
}

func evJSON(id string) string {
	return fmt.Sprintf(`{"event_id":%q,"source_id":"src-1","event_type":"infra.health","schema_version":1,"event_time":"2026-01-15T09:59:00Z","payload":{"host":"h1","cpu_pct":12.5,"mem_pct":40,"healthy":true}}`, id)
}

func post(t *testing.T, url, token, ctype, body string, hdr ...string) (*http.Response, []byte) {
	t.Helper()
	req, _ := http.NewRequest(http.MethodPost, url, strings.NewReader(body))
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if ctype != "" {
		req.Header.Set("Content-Type", ctype)
	}
	for i := 0; i+1 < len(hdr); i += 2 {
		req.Header.Set(hdr[i], hdr[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	b, _ := io.ReadAll(resp.Body)
	return resp, b
}

func TestSingleEventAccepted(t *testing.T) {
	f := newFixture(t, nil, Config{})
	tp := "00-4bf92f3577b34da6a3ce929d0e0e4736-00f067aa0ba902b7-01"
	resp, body := post(t, f.srv.URL+"/v1/events", tokA, "application/json; charset=utf-8", evJSON("e1"), "traceparent", tp)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d: %s", resp.StatusCode, body)
	}
	var sr SingleResponse
	if err := json.Unmarshal(body, &sr); err != nil || sr.Result.Outcome != OutcomeAccepted || sr.Result.EventID != "e1" {
		t.Fatalf("body %s", body)
	}
	recs := f.b.AllRecords(topics.Raw)
	if len(recs) != 1 {
		t.Fatalf("raw=%d", len(recs))
	}
	env, err := event.DecodeEnvelope(recs[0].Value)
	if err != nil {
		t.Fatal(err)
	}
	if env.TenantID != "tenant-a" || !env.ReceivedAt.Equal(now) || env.TraceParent != tp || env.PartitionKey != "tenant-a/src-1" {
		t.Fatalf("envelope %+v", env)
	}
	if _, err := schema.Builtin().ValidateEnvelope(env); err != nil {
		t.Fatalf("stored envelope not canonical: %v", err)
	}
}

func TestRequestErrors(t *testing.T) {
	f := newFixture(t, nil, Config{})
	u := f.srv.URL + "/v1/events"
	cases := []struct {
		name, token, ctype, body string
		hdr                      []string
		status                   int
		code                     string
	}{
		{"no token", "", "application/json", evJSON("e"), nil, 401, CodeUnauthenticated},
		{"bad token", "nope", "application/json", evJSON("e"), nil, 401, CodeUnauthenticated},
		{"wrong scope", tokQuery, "application/json", evJSON("e"), nil, 403, CodeForbidden},
		{"content type", tokA, "text/plain", evJSON("e"), nil, 415, CodeUnsupportedMedia},
		{"gzip refused", tokA, "application/json", evJSON("e"), []string{"Content-Encoding", "gzip"}, 415, CodeUnsupportedMedia},
		{"malformed", tokA, "application/json", `{"event_id":`, nil, 400, string(event.CodeMalformed)},
		{"unknown field", tokA, "application/json", strings.Replace(evJSON("e"), `"source_id"`, `"evil":1,"source_id"`, 1), nil, 400, string(event.CodeMalformed)},
		{"too large", tokA, "application/json", `{"event_id":"` + strings.Repeat("a", event.MaxEnvelopeBytes) + `"}`, nil, 413, CodeBodyTooLarge},
		{"invalid payload", tokA, "application/json", strings.Replace(evJSON("e"), `"cpu_pct":12.5`, `"cpu_pct":120`, 1), nil, 422, string(event.CodeInvalidPayload)},
		{"tenant spoof", tokA, "application/json", strings.Replace(evJSON("e"), `"source_id"`, `"tenant_id":"tenant-b","source_id"`, 1), nil, 422, string(event.CodeTenantMismatch)},
		{"future", tokA, "application/json", strings.Replace(evJSON("e"), "2026-01-15T09:59:00Z", "2026-01-15T11:00:00Z", 1), nil, 422, string(event.CodeFutureTimestamp)},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			resp, body := post(t, u, tc.token, tc.ctype, tc.body, tc.hdr...)
			var eb ErrorBody
			_ = json.Unmarshal(body, &eb)
			if resp.StatusCode != tc.status || eb.Error.Code != tc.code {
				t.Fatalf("status %d code %q, want %d %q: %s", resp.StatusCode, eb.Error.Code, tc.status, tc.code, body)
			}
		})
	}
	if n := len(f.b.AllRecords(topics.Raw)); n != 0 {
		t.Fatalf("rejected requests published %d records", n)
	}
}

func TestBatchPartialResults(t *testing.T) {
	f := newFixture(t, nil, Config{MaxBatchEvents: 5})
	body := `{"events":[` + evJSON("b1") + `,` + strings.Replace(evJSON("b2"), `"healthy":true`, `"healthy":"yes"`, 1) + `,{"bad":1},` + evJSON("b4") + `]}`
	resp, raw := post(t, f.srv.URL+"/v1/events/batch", tokB, "application/json", body)
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("status %d %s", resp.StatusCode, raw)
	}
	var br BatchResponse
	_ = json.Unmarshal(raw, &br)
	if br.Accepted != 2 || br.Rejected != 2 || len(br.Results) != 4 || br.Results[0].Outcome != OutcomeAccepted ||
		br.Results[1].Code != string(event.CodeInvalidPayload) || br.Results[2].Code != string(event.CodeMalformed) || br.Results[3].EventID != "b4" {
		t.Fatalf("results %s", raw)
	}
	// All accepted → 202.
	resp, _ = post(t, f.srv.URL+"/v1/events/batch", tokB, "application/json", `{"events":[`+evJSON("c1")+`,`+evJSON("c2")+`]}`)
	if resp.StatusCode != http.StatusAccepted {
		t.Fatalf("status %d", resp.StatusCode)
	}
	// Oversized batch (count).
	many := strings.Repeat(evJSON("x")+",", 5) + evJSON("x")
	resp, raw = post(t, f.srv.URL+"/v1/events/batch", tokB, "application/json", `{"events":[`+many+`]}`)
	if resp.StatusCode != http.StatusRequestEntityTooLarge || !bytes.Contains(raw, []byte(CodeBatchTooLarge)) {
		t.Fatalf("oversized batch: %d %s", resp.StatusCode, raw)
	}
}

func TestTenantIsolationSameIDs(t *testing.T) {
	f := newFixture(t, nil, Config{})
	post(t, f.srv.URL+"/v1/events", tokA, "application/json", evJSON("same"))
	post(t, f.srv.URL+"/v1/events", tokB, "application/json", evJSON("same"))
	keys := map[event.Key]bool{}
	for _, r := range f.b.AllRecords(topics.Raw) {
		env, _ := event.DecodeEnvelope(r.Value)
		keys[env.Key()] = true
		if string(r.Key) != env.TenantID+"/src-1" {
			t.Fatalf("partition key not tenant-scoped: %s", r.Key)
		}
	}
	if len(keys) != 2 {
		t.Fatalf("identities %v", keys)
	}
}

func TestRateLimitAndOverload(t *testing.T) {
	clock := now
	lim, _ := ratelimit.New(ratelimit.Config{TenantRate: 1, TenantBurst: 2, Now: func() time.Time { return clock }})
	f := newFixture(t, lim, Config{})
	u := f.srv.URL + "/v1/events"
	for i := 0; i < 2; i++ {
		if resp, _ := post(t, u, tokA, "application/json", evJSON(fmt.Sprintf("r%d", i))); resp.StatusCode != 202 {
			t.Fatalf("request %d: %d", i, resp.StatusCode)
		}
	}
	resp, body := post(t, u, tokA, "application/json", evJSON("r3"))
	if resp.StatusCode != 429 || resp.Header.Get("Retry-After") == "" || !bytes.Contains(body, []byte(CodeRateLimited)) {
		t.Fatalf("limit: %d %s", resp.StatusCode, body)
	}
	// Another tenant is unaffected by tenant-a's limit.
	if resp, _ := post(t, u, tokB, "application/json", evJSON("other")); resp.StatusCode != 202 {
		t.Fatalf("tenant-b limited by tenant-a: %d", resp.StatusCode)
	}
	if got := f.svc.Stats.RateLimited.Load(); got != 1 {
		t.Fatalf("rate limited count %d", got)
	}
}

type blockingProducer struct {
	release chan struct{}
	inner   broker.Producer
	started chan struct{}
	once    sync.Once
}

func (p *blockingProducer) Produce(ctx context.Context, recs ...*broker.Record) []broker.ProduceResult {
	p.once.Do(func() { close(p.started) })
	select {
	case <-p.release:
	case <-ctx.Done():
	}
	return p.inner.Produce(ctx, recs...)
}
func (p *blockingProducer) Close() {}

func TestInFlightBoundRejects(t *testing.T) {
	b := memory.New(memory.Config{})
	_ = b.CreateTopic(topics.Raw, 1)
	bp := &blockingProducer{release: make(chan struct{}), inner: b.Producer(), started: make(chan struct{})}
	svc, _ := New(Config{RawTopic: topics.Raw, MaxInFlight: 1, PublishTimeout: 5 * time.Second}, schema.Builtin(), bp, nil)
	p := auth.Principal{TenantID: "tenant-a", Scopes: []auth.Scope{auth.ScopeIngest}}
	mk := func(id string) []*event.Submission {
		var s event.Submission
		_ = json.Unmarshal([]byte(evJSON(id)), &s)
		s.EventTime = time.Now().Add(-time.Minute)
		return []*event.Submission{&s}
	}
	done := make(chan []Result)
	go func() {
		r, _ := svc.Submit(context.Background(), p, mk("slow"), "")
		done <- r
	}()
	<-bp.started
	_, err := svc.Submit(context.Background(), p, mk("second"), "")
	var re *RequestError
	if !errors.As(err, &re) || re.Code != CodeOverloaded {
		t.Fatalf("expected overload rejection, got %v", err)
	}
	close(bp.release)
	if r := <-done; r[0].Outcome != OutcomeAccepted {
		t.Fatalf("slow request %+v", r)
	}
}

// A client that disconnects while its event is being published must not
// cancel the publish: the broker write completes and is counted as accepted.
func TestClientDisconnectDoesNotCancelPublish(t *testing.T) {
	b := memory.New(memory.Config{})
	_ = b.CreateTopic(topics.Raw, 1)
	bp := &blockingProducer{release: make(chan struct{}), inner: b.Producer(), started: make(chan struct{})}
	svc, _ := New(Config{RawTopic: topics.Raw, PublishTimeout: 5 * time.Second}, schema.Builtin(), bp, nil)
	p := auth.Principal{TenantID: "tenant-a", Scopes: []auth.Scope{auth.ScopeIngest}}
	var s event.Submission
	_ = json.Unmarshal([]byte(evJSON("dc")), &s)
	s.EventTime = time.Now().Add(-time.Minute)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan []Result)
	go func() {
		r, _ := svc.Submit(ctx, p, []*event.Submission{&s}, "")
		done <- r
	}()
	<-bp.started
	cancel() // client goes away mid-publish
	close(bp.release)
	r := <-done
	if r[0].Outcome != OutcomeAccepted || len(b.AllRecords(topics.Raw)) != 1 {
		t.Fatalf("publish was cancelled by client disconnect: %+v", r)
	}
}

func TestAmbiguousAndUnavailableOutcomes(t *testing.T) {
	f := newFixture(t, nil, Config{})
	f.b.SetFaults(memory.Faults{AckLost: func(*broker.Record) bool { return true }})
	resp, body := post(t, f.srv.URL+"/v1/events", tokA, "application/json", evJSON("amb"))
	if resp.StatusCode != http.StatusGatewayTimeout || !bytes.Contains(body, []byte(CodeOutcomeUnknown)) {
		t.Fatalf("ambiguous: %d %s", resp.StatusCode, body)
	}
	f.b.SetFaults(memory.Faults{ProduceError: func(*broker.Record) error { return broker.ErrUnavailable }})
	resp, body = post(t, f.srv.URL+"/v1/events", tokA, "application/json", evJSON("down"))
	if resp.StatusCode != http.StatusServiceUnavailable || resp.Header.Get("Retry-After") == "" || !bytes.Contains(body, []byte(CodeBrokerUnavailable)) {
		t.Fatalf("unavailable: %d %s", resp.StatusCode, body)
	}
	if f.svc.Stats.Unknown.Load() != 1 || f.svc.Stats.Unavailable.Load() != 1 || f.svc.Stats.Rejected.Load() != 0 {
		t.Fatal("unknown and unavailable outcomes not counted separately from invalid events")
	}
}

func TestDrainRejectsNewWork(t *testing.T) {
	f := newFixture(t, nil, Config{})
	f.svc.StartDrain()
	resp, _ := post(t, f.srv.URL+"/v1/events", tokA, "application/json", evJSON("late"))
	if resp.StatusCode != http.StatusServiceUnavailable {
		t.Fatalf("status %d", resp.StatusCode)
	}
}

func TestGRPC(t *testing.T) {
	b := memory.New(memory.Config{})
	_ = b.CreateTopic(topics.Raw, 2)
	svc, _ := New(Config{RawTopic: topics.Raw, MaxBatchEvents: 3, Now: func() time.Time { return now }}, schema.Builtin(), b.Producer(), nil)
	lis := bufconn.Listen(1 << 20)
	srv := NewGRPCServer(svc, tokens(t))
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	c := sfv1.NewIngestServiceClient(conn)
	sub := func(id string, cpu float64) *sfv1.EventSubmission {
		return &sfv1.EventSubmission{EventId: id, SourceId: "src-1", EventType: "infra.health", SchemaVersion: 1,
			EventTime: timestamppb.New(now.Add(-time.Minute)), PayloadJson: []byte(fmt.Sprintf(`{"host":"h","cpu_pct":%g,"mem_pct":1,"healthy":true}`, cpu))}
	}
	ctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+tokA)
	r, err := c.SubmitEvent(ctx, &sfv1.SubmitEventRequest{Event: sub("g1", 5)})
	if err != nil || r.GetResult().GetOutcome() != sfv1.Outcome_OUTCOME_ACCEPTED {
		t.Fatalf("submit: %v %v", r, err)
	}
	br, err := c.SubmitBatch(ctx, &sfv1.SubmitBatchRequest{Events: []*sfv1.EventSubmission{sub("g2", 5), sub("g3", 500)}})
	if err != nil || br.GetAccepted() != 1 || br.GetRejected() != 1 || br.GetResults()[1].GetCode() != string(event.CodeInvalidPayload) {
		t.Fatalf("batch: %v %v", br, err)
	}
	_, err = c.SubmitBatch(ctx, &sfv1.SubmitBatchRequest{Events: []*sfv1.EventSubmission{sub("a", 1), sub("b", 1), sub("c", 1), sub("d", 1)}})
	if status.Code(err) != codes.InvalidArgument {
		t.Fatalf("oversized batch: %v", err)
	}
	if _, err := c.SubmitEvent(context.Background(), &sfv1.SubmitEventRequest{Event: sub("x", 1)}); status.Code(err) != codes.Unauthenticated {
		t.Fatalf("no auth: %v", err)
	}
	qctx := metadata.AppendToOutgoingContext(context.Background(), "authorization", "Bearer "+tokQuery)
	if _, err := c.SubmitEvent(qctx, &sfv1.SubmitEventRequest{Event: sub("x", 1)}); status.Code(err) != codes.PermissionDenied {
		t.Fatalf("scope: %v", err)
	}
	if n := len(b.AllRecords(topics.Raw)); n != 2 {
		t.Fatalf("raw=%d", n)
	}
}

// The public API never serves pprof, even though the binary imports it for
// the admin listener (whose handlers registered on http.DefaultServeMux are
// never served).
func TestPublicAPIDoesNotServePprof(t *testing.T) {
	f := newFixture(t, nil, Config{})
	for _, p := range []string{"/debug/pprof/", "/debug/pprof/heap"} {
		resp, err := http.Get(f.srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		resp.Body.Close()
		if resp.StatusCode != http.StatusNotFound {
			t.Fatalf("%s: %d", p, resp.StatusCode)
		}
	}
}
