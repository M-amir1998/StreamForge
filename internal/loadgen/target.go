package loadgen

import (
	"context"
	"errors"
	"fmt"
	"net/http"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/client"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/retry"
)

// single makes one attempt per request: the driver measures attempts, so
// the client never retries on its own.
var single = retry.Policy{MaxAttempts: 1}

func all(n int, outcome ingress.Outcome, code string) []Result {
	out := make([]Result, n)
	for i := range out {
		out[i] = Result{Outcome: string(outcome), Code: code}
	}
	return out
}

func noToken(n int) []Result { return all(n, ingress.OutcomeRejected, "no_token_for_tenant") }

// HTTPTarget posts batches to the REST gateway, one bearer token per tenant.
type HTTPTarget struct {
	clients map[string]*client.HTTP
}

// NewHTTPTarget shares one connection pool sized for inFlight requests.
func NewHTTPTarget(baseURL string, tokens map[string]string, inFlight int) *HTTPTarget {
	tr := http.DefaultTransport.(*http.Transport).Clone()
	tr.MaxIdleConns, tr.MaxIdleConnsPerHost, tr.MaxConnsPerHost = inFlight, inFlight, inFlight
	hc := &http.Client{Transport: tr} // the driver's per-request context bounds each call
	t := &HTTPTarget{clients: map[string]*client.HTTP{}}
	for tenant, tok := range tokens {
		t.clients[tenant] = &client.HTTP{BaseURL: baseURL, Token: tok, Client: hc, Retry: single}
	}
	return t
}

// Submit implements Target.
func (t *HTTPTarget) Submit(ctx context.Context, tenant string, subs []*event.Submission) []Result {
	c := t.clients[tenant]
	if c == nil {
		return noToken(len(subs))
	}
	res, err := c.SendBatch(ctx, subs)
	if err != nil {
		return httpFailure(len(subs), err)
	}
	out := make([]Result, len(subs))
	for i, r := range res {
		out[i] = Result{Outcome: string(r.Outcome), Code: r.Code}
		if r.Outcome == "" {
			out[i] = Result{Outcome: string(ingress.OutcomeUnknown), Code: "missing_result"}
		}
	}
	return out
}

// httpFailure is the per-event result of a request that failed as a whole.
func httpFailure(n int, err error) []Result {
	var he *client.HTTPError
	if !errors.As(err, &he) {
		return all(n, ingress.OutcomeUnknown, "client_error") // network error or timeout: maybe published
	}
	code := he.Body.Code
	switch {
	case he.Status == http.StatusGatewayTimeout:
		return all(n, ingress.OutcomeUnknown, ingress.CodeOutcomeUnknown)
	case code != "":
	case he.Status == http.StatusTooManyRequests:
		code = ingress.CodeRateLimited
	case he.Status == http.StatusServiceUnavailable:
		code = ingress.CodeBrokerUnavailable
	default:
		code = fmt.Sprintf("http_%d", he.Status)
	}
	return all(n, ingress.OutcomeRejected, code)
}

// GRPCTarget submits batches over a gRPC connection.
type GRPCTarget struct {
	clients map[string]*client.GRPC
}

// NewGRPCTarget uses conn for every tenant.
func NewGRPCTarget(conn grpc.ClientConnInterface, tokens map[string]string) *GRPCTarget {
	t := &GRPCTarget{clients: map[string]*client.GRPC{}}
	for tenant, tok := range tokens {
		t.clients[tenant] = &client.GRPC{Client: sfv1.NewIngestServiceClient(conn), Token: tok, Retry: single}
	}
	return t
}

// Submit implements Target.
func (t *GRPCTarget) Submit(ctx context.Context, tenant string, subs []*event.Submission) []Result {
	c := t.clients[tenant]
	if c == nil {
		return noToken(len(subs))
	}
	res, err := c.SendBatch(ctx, subs)
	if err != nil {
		return grpcFailure(len(subs), err)
	}
	out := make([]Result, len(subs))
	for i, r := range res {
		switch r.GetOutcome() {
		case sfv1.Outcome_OUTCOME_ACCEPTED:
			out[i] = Result{Outcome: string(ingress.OutcomeAccepted)}
		case sfv1.Outcome_OUTCOME_REJECTED:
			out[i] = Result{Outcome: string(ingress.OutcomeRejected), Code: r.GetCode()}
		default:
			out[i] = Result{Outcome: string(ingress.OutcomeUnknown), Code: r.GetCode()}
		}
	}
	return out
}

func grpcFailure(n int, err error) []Result {
	switch status.Code(err) {
	case codes.ResourceExhausted: // rate limited or overloaded; gRPC does not say which
		return all(n, ingress.OutcomeRejected, ingress.CodeRateLimited)
	case codes.Unauthenticated:
		return all(n, ingress.OutcomeRejected, ingress.CodeUnauthenticated)
	case codes.PermissionDenied:
		return all(n, ingress.OutcomeRejected, ingress.CodeForbidden)
	case codes.InvalidArgument:
		return all(n, ingress.OutcomeRejected, "invalid_argument")
	}
	// Unavailable, DeadlineExceeded, Canceled, ...: the request may or may not have been processed.
	return all(n, ingress.OutcomeUnknown, "client_error")
}
