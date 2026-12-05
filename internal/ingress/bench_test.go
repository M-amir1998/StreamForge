package ingress

import (
	"context"
	"fmt"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

// ackProducer acknowledges every record without storing it, so the benchmark
// measures the gateway and not a growing in-memory topic.
type ackProducer struct{ off int64 }

func (p *ackProducer) Produce(_ context.Context, rs ...*broker.Record) []broker.ProduceResult {
	out := make([]broker.ProduceResult, len(rs))
	for i, r := range rs {
		p.off++
		out[i] = broker.ProduceResult{Partition: broker.PartitionForKey(r.Key, 4), Offset: p.off}
	}
	return out
}

func (p *ackProducer) Close() {}

// One 50-event batch through the REST handler: authentication, body
// decoding, admission, envelope encoding and record building.
func BenchmarkHTTPBatch50(b *testing.B) {
	svc, err := New(Config{RawTopic: topics.Raw, Now: func() time.Time { return now }}, schema.Builtin(), &ackProducer{}, nil)
	if err != nil {
		b.Fatal(err)
	}
	h := HTTPHandler(svc, tokens(b), HTTPConfig{}, slog.New(slog.DiscardHandler))
	evs := make([]string, 50)
	for i := range evs {
		evs[i] = evJSON(fmt.Sprintf("e-%d", i))
	}
	body := `{"events":[` + strings.Join(evs, ",") + `]}`
	b.ReportAllocs()
	b.SetBytes(int64(len(body)))
	for b.Loop() {
		req := httptest.NewRequest(http.MethodPost, "/v1/events/batch", strings.NewReader(body))
		req.Header.Set("Authorization", "Bearer "+tokA)
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		if w.Code != http.StatusAccepted {
			b.Fatalf("%d %s", w.Code, w.Body.String())
		}
	}
}
