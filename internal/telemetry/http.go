package telemetry

import (
	"context"
	"io"
	"net/http"
	"strconv"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
)

// HTTP instruments an API server's handler (a *http.ServeMux or a handler
// wrapping one). Labels: server (the caller's constant), route (the matched
// ServeMux pattern, "unmatched" otherwise: never the raw path), and code
// (the status code, a closed set in practice).
type HTTP struct {
	tracer   trace.Tracer // nil: no spans
	requests *prometheus.CounterVec
	duration *prometheus.HistogramVec
	reqSize  *prometheus.HistogramVec
	respSize *prometheus.HistogramVec
	inflight *prometheus.GaugeVec
}

// NewHTTP registers the HTTP server metrics.
func (m *Metrics) NewHTTP() *HTTP {
	h := &HTTP{
		requests: m.Counter("http_requests_total", "HTTP API requests by server, route pattern and status code.", "server", "route", "code"),
		duration: m.Histogram("http_request_duration_seconds", "HTTP API request duration.", DurationBuckets, "server", "route"),
		reqSize:  m.Histogram("http_request_size_bytes", "HTTP API request body bytes read.", SizeBuckets, "server", "route"),
		respSize: m.Histogram("http_response_size_bytes", "HTTP API response body bytes written.", SizeBuckets, "server", "route"),
		inflight: prometheus.NewGaugeVec(prometheus.GaugeOpts{Namespace: Namespace, Name: "http_requests_in_flight", Help: "HTTP API requests being served."}, []string{"server"}),
	}
	m.reg.MustRegister(h.inflight)
	return h
}

// WithTracer makes Wrap start a server span per request. A client's
// traceparent header becomes a link, never the parent: the request starts a
// new trace whose sampling the client does not control.
func (h *HTTP) WithTracer(t trace.Tracer) *HTTP {
	h.tracer = t
	return h
}

// Wrap instruments next. The route label is read after next ran: a
// ServeMux records the matched pattern on the request.
func (h *HTTP) Wrap(server string, next http.Handler) http.Handler {
	if h == nil {
		return next
	}
	inflight := h.inflight.WithLabelValues(server)
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		inflight.Inc()
		defer inflight.Dec()
		var span trace.Span
		if h.tracer != nil {
			opts := []trace.SpanStartOption{trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(attribute.String("http.request.method", r.Method))}
			if l, ok := ClientLink(r.Header.Get(TraceHeader)); ok {
				opts = append(opts, trace.WithLinks(l))
			}
			var ctx context.Context
			ctx, span = h.tracer.Start(r.Context(), server+" request", opts...)
			r = r.WithContext(ctx) // the mux records its pattern on this request
		}
		body := &countingBody{ReadCloser: r.Body}
		if r.Body != nil {
			r.Body = body
		}
		rw := &statusWriter{ResponseWriter: w, code: http.StatusOK}
		next.ServeHTTP(rw, r)
		route := r.Pattern
		if route == "" {
			route = "unmatched"
		}
		if span != nil {
			span.SetName(route)
			span.SetAttributes(attribute.String("http.route", route), attribute.Int("http.response.status_code", rw.code))
			if rw.code >= 500 {
				span.SetStatus(codes.Error, http.StatusText(rw.code))
			}
			span.End()
		}
		h.requests.WithLabelValues(server, route, strconv.Itoa(rw.code)).Inc()
		h.duration.WithLabelValues(server, route).Observe(time.Since(start).Seconds())
		h.reqSize.WithLabelValues(server, route).Observe(float64(body.n))
		h.respSize.WithLabelValues(server, route).Observe(float64(rw.n))
	})
}

type countingBody struct {
	io.ReadCloser
	n int64
}

func (b *countingBody) Read(p []byte) (int, error) {
	n, err := b.ReadCloser.Read(p)
	b.n += int64(n)
	return n, err
}

type statusWriter struct {
	http.ResponseWriter
	code  int
	wrote bool
	n     int64
}

func (w *statusWriter) WriteHeader(code int) {
	if !w.wrote {
		w.code, w.wrote = code, true
	}
	w.ResponseWriter.WriteHeader(code)
}

func (w *statusWriter) Write(p []byte) (int, error) {
	w.wrote = true
	n, err := w.ResponseWriter.Write(p)
	w.n += int64(n)
	return n, err
}

// Unwrap lets http.ResponseController reach the underlying writer.
func (w *statusWriter) Unwrap() http.ResponseWriter { return w.ResponseWriter }

// GRPC returns a unary server interceptor recording requests by full method
// (a closed set: the registered service's methods) and status code, with a
// server span per request when tracer is not nil (a client traceparent in
// the metadata becomes a link).
func (m *Metrics) GRPC(tracer trace.Tracer) grpc.UnaryServerInterceptor {
	requests := m.Counter("grpc_requests_total", "gRPC requests by method and status code.", "method", "code")
	duration := m.Histogram("grpc_request_duration_seconds", "gRPC request duration.", DurationBuckets, "method")
	return func(ctx context.Context, req any, info *grpc.UnaryServerInfo, next grpc.UnaryHandler) (any, error) {
		start := time.Now()
		var span trace.Span
		if tracer != nil {
			opts := []trace.SpanStartOption{trace.WithNewRoot(), trace.WithSpanKind(trace.SpanKindServer),
				trace.WithAttributes(attribute.String("rpc.system", "grpc"), attribute.String("rpc.method", info.FullMethod))}
			if md, ok := metadata.FromIncomingContext(ctx); ok {
				if v := md.Get(TraceHeader); len(v) == 1 {
					if l, ok := ClientLink(v[0]); ok {
						opts = append(opts, trace.WithLinks(l))
					}
				}
			}
			ctx, span = tracer.Start(ctx, info.FullMethod, opts...)
		}
		resp, err := next(ctx, req)
		if span != nil {
			if err != nil {
				span.SetStatus(codes.Error, status.Code(err).String())
			}
			span.End()
		}
		requests.WithLabelValues(info.FullMethod, status.Code(err).String()).Inc()
		duration.WithLabelValues(info.FullMethod).Observe(time.Since(start).Seconds())
		return resp, err
	}
}
