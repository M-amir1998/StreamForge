package dlq

import (
	"strings"
	"testing"
	"time"
)

func TestRoundTripAndBounds(t *testing.T) {
	now := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	r := &Record{Kind: KindDeadLetter, TenantID: "t", EventID: "e", SourceTopic: "sf.raw.v1", SourceOffset: 5, Stage: "processor",
		ReasonCode: "invalid_payload", ErrorDetail: strings.Repeat("é", 400), Attempts: 2, FirstFailureAt: now, LastFailureAt: now}
	r.SetOriginal([]byte(`{"a":1}`))
	b, err := r.Encode()
	if err != nil {
		t.Fatal(err)
	}
	got, err := Decode(b)
	if err != nil {
		t.Fatal(err)
	}
	if len(got.ErrorDetail) > MaxDetailBytes || !strings.HasPrefix(got.ErrorDetail, "é") || string(got.Original) != `{"a":1}` {
		t.Fatalf("%+v", got)
	}
	if string(got.Key()) != "t/e" {
		t.Fatal(string(got.Key()))
	}
	q := &Record{Kind: KindQuarantine, SourceTopic: "sf.raw.v1", SourcePartition: 1, SourceOffset: 9}
	q.SetOriginal(make([]byte, MaxOriginalBytes+10))
	if !q.OriginalTruncated || len(q.OriginalBase64) != MaxOriginalBytes || string(q.Key()) != "quarantine/sf.raw.v1/1/9" {
		t.Fatalf("quarantine %v %d %s", q.OriginalTruncated, len(q.OriginalBase64), q.Key())
	}
	if _, err := Decode([]byte(`{"dlq_version":99}`)); err == nil {
		t.Fatal("unknown version accepted")
	}
}
