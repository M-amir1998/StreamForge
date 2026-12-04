// Package client is a sample StreamForge producer client (HTTP and gRPC).
//
// It demonstrates the client side of the delivery contract:
//   - event IDs are assigned once, before the first attempt, and reused on
//     every retry (never regenerate an ID on retry);
//   - retries use bounded exponential backoff with full jitter, honour
//     Retry-After and the caller's context deadline;
//   - only transient failures are retried (429, 503, 504/unknown outcome,
//     network errors); validation and auth failures are returned immediately;
//   - for batches, only events whose outcome was unknown or retryable are resent.
package client

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"time"

	"google.golang.org/grpc/metadata"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/wire"
)

// HTTPError is a non-2xx response.
type HTTPError struct {
	Status     int
	Body       ingress.ErrorDetail
	retryAfter time.Duration
}

func (e *HTTPError) Error() string {
	return fmt.Sprintf("http %d: %s: %s", e.Status, e.Body.Code, e.Body.Message)
}

// RetryAfter implements retry.Delay.
func (e *HTTPError) RetryAfter() time.Duration { return e.retryAfter }

// Transient reports whether err is worth retrying with the same event IDs.
// The retry loop separately stops when the caller's context is done.
func Transient(err error) bool {
	var he *HTTPError
	if errors.As(err, &he) {
		return he.Status == http.StatusTooManyRequests || he.Status == http.StatusServiceUnavailable || he.Status == http.StatusGatewayTimeout
	}
	return errors.Is(err, errNetwork)
}

var errNetwork = errors.New("network error")

// HTTP posts events to the REST gateway.
type HTTP struct {
	BaseURL string
	Token   string
	Client  *http.Client
	Retry   retry.Policy
}

func (c *HTTP) post(ctx context.Context, path string, body []byte, out any) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.BaseURL+path, bytes.NewReader(body))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.Token)
	hc := c.Client
	if hc == nil {
		hc = &http.Client{Timeout: 30 * time.Second}
	}
	resp, err := hc.Do(req)
	if err != nil {
		return fmt.Errorf("%w: %w", errNetwork, err)
	}
	defer resp.Body.Close()
	b, err := io.ReadAll(io.LimitReader(resp.Body, 8<<20))
	if err != nil {
		return fmt.Errorf("%w: %w", errNetwork, err)
	}
	if resp.StatusCode == http.StatusOK || resp.StatusCode == http.StatusAccepted {
		return json.Unmarshal(b, out)
	}
	he := &HTTPError{Status: resp.StatusCode}
	var eb ingress.ErrorBody
	_ = json.Unmarshal(b, &eb)
	he.Body = eb.Error
	if s, err := strconv.Atoi(resp.Header.Get("Retry-After")); err == nil && s > 0 && s < 3600 {
		he.retryAfter = time.Duration(s) * time.Second
	}
	return he
}

// Send submits one event, retrying transient failures with the same ID.
func (c *HTTP) Send(ctx context.Context, sub *event.Submission) (ingress.Result, error) {
	body, err := json.Marshal(sub)
	if err != nil {
		return ingress.Result{}, err
	}
	var out ingress.SingleResponse
	err = retry.Do(ctx, c.Retry, Transient, nil, func(int) error { return c.post(ctx, "/v1/events", body, &out) })
	return out.Result, err
}

// SendBatch submits events and resends only those with unknown/retryable
// outcomes. The returned results are final per event.
func (c *HTTP) SendBatch(ctx context.Context, subs []*event.Submission) ([]ingress.Result, error) {
	final := make([]ingress.Result, len(subs))
	pending := make([]int, len(subs))
	for i := range pending {
		pending[i] = i
	}
	err := retry.Do(ctx, c.Retry, func(err error) bool { return Transient(err) || errors.Is(err, errPartial) }, nil, func(int) error {
		req := ingress.BatchRequest{}
		for _, i := range pending {
			b, err := json.Marshal(subs[i])
			if err != nil {
				return err
			}
			req.Events = append(req.Events, b)
		}
		body, _ := json.Marshal(req)
		var out ingress.BatchResponse
		if err := c.post(ctx, "/v1/events/batch", body, &out); err != nil {
			return err
		}
		var still []int
		for j, r := range out.Results {
			i := pending[j]
			final[i] = r
			if r.Outcome == ingress.OutcomeUnknown || r.Outcome == ingress.OutcomeRejected && r.Retryable {
				still = append(still, i)
			}
		}
		pending = still
		if len(pending) > 0 {
			return errPartial
		}
		return nil
	})
	if errors.Is(err, errPartial) {
		err = nil // per-event results carry the remaining unknown/retryable outcomes
	}
	return final, err
}

var errPartial = errors.New("client: some events need retry")

// GRPC submits events over gRPC.
type GRPC struct {
	Client sfv1.IngestServiceClient
	Token  string
	Retry  retry.Policy
}

// SendBatch submits a batch over gRPC, resending unknown outcomes with the same IDs.
func (c *GRPC) SendBatch(ctx context.Context, subs []*event.Submission) ([]*sfv1.EventResult, error) {
	ctx = metadata.AppendToOutgoingContext(ctx, "authorization", "Bearer "+c.Token)
	final := make([]*sfv1.EventResult, len(subs))
	pending := make([]int, len(subs))
	for i := range pending {
		pending[i] = i
	}
	err := retry.Do(ctx, c.Retry, func(err error) bool { return errors.Is(err, errPartial) || grpcTransient(err) }, nil, func(int) error {
		req := &sfv1.SubmitBatchRequest{}
		for _, i := range pending {
			req.Events = append(req.Events, wire.SubmissionToProto(subs[i]))
		}
		resp, err := c.Client.SubmitBatch(ctx, req)
		if err != nil {
			return err
		}
		var still []int
		for j, r := range resp.GetResults() {
			i := pending[j]
			final[i] = r
			if r.GetOutcome() == sfv1.Outcome_OUTCOME_UNKNOWN || r.GetCode() == ingress.CodeBrokerUnavailable {
				still = append(still, i)
			}
		}
		pending = still
		if len(pending) > 0 {
			return errPartial
		}
		return nil
	})
	if errors.Is(err, errPartial) {
		err = nil
	}
	return final, err
}
