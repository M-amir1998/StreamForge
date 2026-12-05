package loadgen

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"log/slog"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/client"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/ratelimit"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

func gateway(t *testing.T, rl *ratelimit.Limiter) (*memory.Broker, *ingress.Service, auth.Authenticator, map[string]string) {
	t.Helper()
	b := memory.New(memory.Config{})
	if err := b.CreateTopic(topics.Raw, 4); err != nil {
		t.Fatal(err)
	}
	svc, err := ingress.New(ingress.Config{RawTopic: topics.Raw}, schema.Builtin(), b.Producer(), rl)
	if err != nil {
		t.Fatal(err)
	}
	tokens := map[string]string{"tenant-a": "tok-a", "tenant-b": "tok-b"}
	var entries []auth.TokenEntry
	for tenant, tok := range tokens {
		sum := sha256.Sum256([]byte(tok))
		entries = append(entries, auth.TokenEntry{TokenSHA256: hex.EncodeToString(sum[:]), Subject: "load", TenantID: tenant, Scopes: []string{"ingest"}})
	}
	st, err := auth.NewStaticTokens(entries)
	if err != nil {
		t.Fatal(err)
	}
	return b, svc, st, tokens
}

// The driver against the real gateway handler: every accepted event is on
// the raw topic, invalid events are rejected, and nothing else happens.
func TestHTTPTargetAgainstTheGateway(t *testing.T) {
	b, svc, st, tokens := gateway(t, nil)
	srv := httptest.NewServer(ingress.HTTPHandler(svc, st, ingress.HTTPConfig{}, slog.New(slog.DiscardHandler)))
	defer srv.Close()
	cfg := baseConfig()
	cfg.Rate, cfg.Duration = 1000, 500*time.Millisecond
	s := spec()
	s.InvalidRate = 0.1
	d, err := New(cfg, s, NewHTTPTarget(srv.URL, tokens, cfg.InFlight), nil)
	if err != nil {
		t.Fatal(err)
	}
	rep, err := d.Run(context.Background())
	if err != nil {
		t.Fatal(err)
	}
	checkInvariants(t, rep.Total)
	c := rep.Total.Classes
	if c[ClassAccepted] == 0 || c[ClassRejected] != rep.Total.Kinds["invalid"] || c[ClassAccepted]+c[ClassRejected] != rep.Total.Attempted {
		t.Fatalf("%+v", rep.Total)
	}
	if n := int64(len(b.AllRecords(topics.Raw))); n != c[ClassAccepted] {
		t.Fatalf("%d raw records, %d accepted", n, c[ClassAccepted])
	}
}

func TestGRPCTargetAndThrottling(t *testing.T) {
	rl, _ := ratelimit.New(ratelimit.Config{TenantRate: 50, TenantBurst: 50})
	_, svc, st, tokens := gateway(t, rl)
	lis := bufconn.Listen(1 << 20)
	srv := ingress.NewGRPCServer(svc, st)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	conn, err := grpc.NewClient("passthrough:///bufnet",
		grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) { return lis.Dial() }),
		grpc.WithTransportCredentials(insecure.NewCredentials()))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close()
	delete(tokens, "tenant-b") // tenant-b has no token: refused locally
	cfg := baseConfig()
	cfg.Rate, cfg.Duration = 1000, 500*time.Millisecond
	d, _ := New(cfg, spec(), NewGRPCTarget(conn, tokens), nil)
	rep, _ := d.Run(context.Background())
	checkInvariants(t, rep.Total)
	c := rep.Total.Classes
	if c[ClassAccepted] == 0 || c[ClassThrottled] == 0 || c[ClassRejected] == 0 || c[ClassUnknown] != 0 {
		t.Fatalf("%v", c)
	}
	if c[ClassAccepted] > 100 { // burst 50 + 50/s for 0.5s
		t.Fatalf("rate limit not applied: %v", c)
	}
}

func TestRequestFailuresMapToClasses(t *testing.T) {
	cases := []struct {
		err  error
		want string
	}{
		{&client.HTTPError{Status: http.StatusTooManyRequests}, ClassThrottled},
		{&client.HTTPError{Status: http.StatusServiceUnavailable, Body: ingress.ErrorDetail{Code: ingress.CodeOverloaded}}, ClassThrottled},
		{&client.HTTPError{Status: http.StatusServiceUnavailable}, ClassUnavailable},
		{&client.HTTPError{Status: http.StatusGatewayTimeout}, ClassUnknown},
		{&client.HTTPError{Status: http.StatusUnauthorized, Body: ingress.ErrorDetail{Code: ingress.CodeUnauthenticated}}, ClassRejected},
		{&client.HTTPError{Status: http.StatusRequestEntityTooLarge}, ClassRejected},
		{errors.New("connection reset"), ClassUnknown},
	}
	for _, c := range cases {
		if got := Classify(httpFailure(1, c.err)[0]); got != c.want {
			t.Errorf("%v: %s, want %s", c.err, got, c.want)
		}
	}
	for code, want := range map[codes.Code]string{codes.ResourceExhausted: ClassThrottled, codes.Unauthenticated: ClassRejected,
		codes.Unavailable: ClassUnknown, codes.DeadlineExceeded: ClassUnknown, codes.InvalidArgument: ClassRejected} {
		if got := Classify(grpcFailure(1, status.Error(code, "x"))[0]); got != want {
			t.Errorf("%v: %s, want %s", code, got, want)
		}
	}
}
