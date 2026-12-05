package kafka

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// closedAddr returns a loopback address on which nothing listens.
func closedAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	ln.Close()
	return addr
}

// Failure study F: with the broker down, the gateway's requests outlived their
// publish deadline because Produce waited for franz-go's callbacks, which do
// not come while the records sit in the buffer. Produce must return when its
// context ends, with every unfinished record ambiguous (it may still be
// written later).
func TestProduceReturnsAtTheDeadlineWhenTheBrokerIsUnreachable(t *testing.T) {
	p, err := NewProducer(Config{Brokers: []string{closedAddr(t)}, ProduceTimeout: 5 * time.Second, MaxBufferedRecords: 100})
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	recs := []*broker.Record{
		{Topic: "sf.raw.v1", Key: []byte("a"), Value: []byte("1")},
		{Topic: "sf.raw.v1", Key: []byte("b"), Value: []byte("2")},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
	defer cancel()
	start := time.Now()
	res := p.Produce(ctx, recs...)
	if took := time.Since(start); took > 2*time.Second {
		t.Fatalf("Produce took %v with a 300ms deadline", took)
	}
	if len(res) != len(recs) {
		t.Fatalf("%d results for %d records", len(res), len(recs))
	}
	for i, r := range res {
		if r.Err == nil || !broker.IsAmbiguous(r.Err) {
			t.Errorf("record %d: err %v, want ambiguous", i, r.Err)
		}
	}
	// Late callbacks (when the client gives up or is closed) must not touch
	// the returned results or the caller's records; the race detector checks
	// the writes.
	p.Close()
	for i, r := range recs {
		if r.Offset != 0 || r.Partition != 0 {
			t.Errorf("record %d modified after Produce returned: %d/%d", i, r.Partition, r.Offset)
		}
	}
}

// A record sent to a broker that then disappears gets no callback until the
// client gives up. Produce must not wait for it past its deadline, and the
// late callback must not change what Produce returned.
func TestProduceStopsWaitingForInFlightRecordsAtTheDeadline(t *testing.T) {
	var held []func(*kgo.Record, error)
	p := &Producer{produce: func(_ context.Context, kr *kgo.Record, cb func(*kgo.Record, error)) {
		if string(kr.Key) == "acked" {
			kr.Partition, kr.Offset = 2, 41
			cb(kr, nil)
			return
		}
		held = append(held, cb) // in flight: no answer yet
	}}
	recs := []*broker.Record{
		{Topic: "t", Key: []byte("acked")},
		{Topic: "t", Key: []byte("in-flight")},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	res := p.Produce(ctx, recs...)
	if took := time.Since(start); took > time.Second {
		t.Fatalf("Produce took %v with a 100ms deadline", took)
	}
	if res[0].Err != nil || res[0].Partition != 2 || res[0].Offset != 41 || recs[0].Offset != 41 {
		t.Errorf("acknowledged record: %+v", res[0])
	}
	if res[1].Err == nil || !broker.IsAmbiguous(res[1].Err) {
		t.Errorf("in-flight record: err %v, want ambiguous", res[1].Err)
	}
	got := res[1]
	done := make(chan struct{})
	go func() { // the broker answers after all (or the client gives up)
		defer close(done)
		for _, cb := range held {
			cb(&kgo.Record{Partition: 3, Offset: 99}, nil)
		}
	}()
	<-done
	if res[1] != got || recs[1].Offset != 0 {
		t.Errorf("late callback changed the result: %+v, record offset %d", res[1], recs[1].Offset)
	}
}

func TestProduceWaitsForEveryAcknowledgement(t *testing.T) {
	p := &Producer{produce: func(_ context.Context, kr *kgo.Record, cb func(*kgo.Record, error)) {
		go func() {
			time.Sleep(20 * time.Millisecond)
			if string(kr.Key) == "big" {
				cb(kr, kerr.MessageTooLarge)
				return
			}
			kr.Offset = 7
			cb(kr, nil)
		}()
	}}
	res := p.Produce(context.Background(), &broker.Record{Key: []byte("a")}, &broker.Record{Key: []byte("big")}, &broker.Record{Key: []byte("c")})
	if res[0].Err != nil || res[0].Offset != 7 || res[2].Err != nil || res[2].Offset != 7 {
		t.Errorf("acknowledged: %+v %+v", res[0], res[2])
	}
	if !errors.Is(res[1].Err, broker.ErrRecordTooLarge) {
		t.Errorf("refused: %v", res[1].Err)
	}
	if len(p.Produce(context.Background())) != 0 {
		t.Error("no records, no results")
	}
}
