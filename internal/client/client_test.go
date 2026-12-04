package client

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"log/slog"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/M-amir1998/StreamForge/internal/auth"
	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/ingress"
	"github.com/M-amir1998/StreamForge/internal/retry"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

// An ambiguous first attempt is retried with the same event IDs; the raw topic
// then holds duplicates with identical identity and semantic hash, which
// downstream deduplication collapses.
func TestRetryKeepsStableIDs(t *testing.T) {
	b := memory.New(memory.Config{})
	_ = b.CreateTopic(topics.Raw, 2)
	var calls atomic.Int32
	b.SetFaults(memory.Faults{AckLost: func(*broker.Record) bool { return calls.Add(1) <= 3 }})
	svc, _ := ingress.New(ingress.Config{RawTopic: topics.Raw}, schema.Builtin(), b.Producer(), nil)
	sum := sha256.Sum256([]byte("tok"))
	st, _ := auth.NewStaticTokens([]auth.TokenEntry{{TokenSHA256: hex.EncodeToString(sum[:]), Subject: "c", TenantID: "tenant-a", Scopes: []string{"ingest"}}})
	srv := httptest.NewServer(ingress.HTTPHandler(svc, st, ingress.HTTPConfig{}, slog.New(slog.DiscardHandler)))
	defer srv.Close()

	spec := workload.DefaultSpec()
	spec.Start = time.Now().UTC().Add(-time.Minute)
	gen, _ := workload.New(spec)
	subs := []*event.Submission{gen.Next().Sub, gen.Next().Sub, gen.Next().Sub, gen.Next().Sub}
	c := &HTTP{BaseURL: srv.URL, Token: "tok", Retry: retry.Policy{Initial: time.Millisecond, Max: 5 * time.Millisecond, MaxAttempts: 5}}
	res, err := c.SendBatch(context.Background(), subs)
	if err != nil {
		t.Fatal(err)
	}
	for i, r := range res {
		if r.Outcome != ingress.OutcomeAccepted || r.EventID != subs[i].EventID {
			t.Fatalf("result %d: %+v", i, r)
		}
	}
	hashes := map[string]map[string]bool{}
	for _, r := range b.AllRecords(topics.Raw) {
		env, _ := event.DecodeEnvelope(r.Value)
		if hashes[env.EventID] == nil {
			hashes[env.EventID] = map[string]bool{}
		}
		hashes[env.EventID][event.SemanticHash(env)] = true
	}
	if len(hashes) != 4 {
		t.Fatalf("identities %d", len(hashes))
	}
	for id, h := range hashes {
		if len(h) != 1 {
			t.Fatalf("%s: retries changed content", id)
		}
	}
	if n := len(b.AllRecords(topics.Raw)); n != 7 {
		t.Fatalf("raw records %d, want 4 + 3 ambiguous duplicates", n)
	}

	// Single send: validation errors are not retried.
	bad := *subs[0]
	bad.Payload = []byte(`{"nope":1}`)
	before := len(b.AllRecords(topics.Raw))
	if _, err := c.Send(context.Background(), &bad); err == nil || Transient(err) {
		t.Fatalf("validation error: %v", err)
	}
	if len(b.AllRecords(topics.Raw)) != before {
		t.Fatal("invalid event published")
	}
}
