package ingress

import (
	"context"
	"errors"
	"strings"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	sfv1 "github.com/M-amir1998/StreamForge/api/proto/streamforge/v1"
	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/wire"
)

// GRPCMaxRecvBytes bounds a single gRPC request message.
const GRPCMaxRecvBytes = 4 << 20

// NewGRPCServer returns a gRPC server exposing IngestService.
//
// Per-event outcomes (accepted/rejected/unknown) are returned in the response
// with status OK; request-level failures map to gRPC status codes:
// Unauthenticated, PermissionDenied, ResourceExhausted (rate/overload),
// Unavailable (shutting down), InvalidArgument (batch bounds).
func NewGRPCServer(s *Service, authn auth.Authenticator, opts ...grpc.ServerOption) *grpc.Server {
	opts = append([]grpc.ServerOption{
		grpc.MaxRecvMsgSize(GRPCMaxRecvBytes),
		// Chained, so a caller's grpc.UnaryInterceptor (metrics) runs outside it.
		grpc.ChainUnaryInterceptor(authInterceptor(authn)),
	}, opts...)
	srv := grpc.NewServer(opts...)
	sfv1.RegisterIngestServiceServer(srv, &grpcIngest{s: s})
	return srv
}

func authInterceptor(authn auth.Authenticator) grpc.UnaryServerInterceptor {
	return func(ctx context.Context, req any, _ *grpc.UnaryServerInfo, h grpc.UnaryHandler) (any, error) {
		md, _ := metadata.FromIncomingContext(ctx)
		vals := md.Get("authorization")
		if len(vals) != 1 {
			return nil, status.Error(codes.Unauthenticated, "bearer token required")
		}
		tok, ok := auth.BearerToken(vals[0])
		if !ok {
			return nil, status.Error(codes.Unauthenticated, "bearer token required")
		}
		p, err := authn.Authenticate(ctx, tok)
		if err != nil {
			return nil, status.Error(codes.Unauthenticated, "invalid token")
		}
		return h(auth.WithPrincipal(ctx, p), req)
	}
}

type grpcIngest struct {
	sfv1.UnimplementedIngestServiceServer
	s *Service
}

func traceFromMD(ctx context.Context) string {
	md, _ := metadata.FromIncomingContext(ctx)
	if v := md.Get("traceparent"); len(v) == 1 && traceparentRe.MatchString(v[0]) {
		return v[0]
	}
	return ""
}

func (g *grpcIngest) submit(ctx context.Context, in []*sfv1.EventSubmission) ([]*sfv1.EventResult, error) {
	p, ok := auth.FromContext(ctx)
	if !ok {
		return nil, status.Error(codes.Unauthenticated, "unauthenticated")
	}
	out := make([]*sfv1.EventResult, len(in))
	subs := make([]*event.Submission, 0, len(in))
	pos := make([]int, 0, len(in))
	for i, ps := range in {
		sub, err := wire.SubmissionFromProto(ps)
		if err != nil {
			out[i] = &sfv1.EventResult{EventId: ps.GetEventId(), Outcome: sfv1.Outcome_OUTCOME_REJECTED, Code: string(event.CodeOf(err)), Detail: err.Error()}
			continue
		}
		subs = append(subs, sub)
		pos = append(pos, i)
	}
	if len(subs) > 0 {
		res, err := g.s.Submit(ctx, p, subs, traceFromMD(ctx))
		if err != nil {
			var re *RequestError
			if errors.As(err, &re) {
				return nil, status.Error(grpcCode(re.Code), re.Detail)
			}
			return nil, status.Error(codes.Internal, "internal error")
		}
		for j, r := range res {
			out[pos[j]] = toProtoResult(r)
		}
	}
	return out, nil
}

func grpcCode(code string) codes.Code {
	switch code {
	case CodeForbidden:
		return codes.PermissionDenied
	case CodeRateLimited, CodeOverloaded:
		return codes.ResourceExhausted
	case CodeShuttingDown:
		return codes.Unavailable
	default:
		return codes.InvalidArgument
	}
}

func toProtoResult(r Result) *sfv1.EventResult {
	o := sfv1.Outcome_OUTCOME_REJECTED
	switch r.Outcome {
	case OutcomeAccepted:
		o = sfv1.Outcome_OUTCOME_ACCEPTED
	case OutcomeUnknown:
		o = sfv1.Outcome_OUTCOME_UNKNOWN
	}
	detail := r.Detail
	if r.Field != "" {
		detail = strings.TrimSpace(r.Field + ": " + detail)
	}
	return &sfv1.EventResult{EventId: r.EventID, Outcome: o, Code: r.Code, Detail: detail, Partition: r.Partition, Offset: r.Offset}
}

func (g *grpcIngest) SubmitEvent(ctx context.Context, req *sfv1.SubmitEventRequest) (*sfv1.SubmitEventResponse, error) {
	if req.GetEvent() == nil {
		return nil, status.Error(codes.InvalidArgument, "event required")
	}
	res, err := g.submit(ctx, []*sfv1.EventSubmission{req.GetEvent()})
	if err != nil {
		return nil, err
	}
	return &sfv1.SubmitEventResponse{Result: res[0]}, nil
}

func (g *grpcIngest) SubmitBatch(ctx context.Context, req *sfv1.SubmitBatchRequest) (*sfv1.SubmitBatchResponse, error) {
	if n := len(req.GetEvents()); n == 0 || n > g.s.MaxBatchEvents() {
		return nil, status.Errorf(codes.InvalidArgument, "batch must contain 1..%d events", g.s.MaxBatchEvents())
	}
	res, err := g.submit(ctx, req.GetEvents())
	if err != nil {
		return nil, err
	}
	resp := &sfv1.SubmitBatchResponse{Results: res}
	for _, r := range res {
		switch r.GetOutcome() {
		case sfv1.Outcome_OUTCOME_ACCEPTED:
			resp.Accepted++
		case sfv1.Outcome_OUTCOME_UNKNOWN:
			resp.Unknown++
		default:
			resp.Rejected++
		}
	}
	return resp, nil
}
