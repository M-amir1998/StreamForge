package kafka

import (
	"context"
	"errors"
	"fmt"
	"testing"

	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/topics"
)

func TestClassifyProduce(t *testing.T) {
	cases := []struct {
		err       error
		want      error
		ambiguous bool
	}{
		{kerr.MessageTooLarge, broker.ErrRecordTooLarge, false},
		{fmt.Errorf("wrapped: %w", kerr.RecordListTooLarge), broker.ErrRecordTooLarge, false},
		{kerr.UnknownTopicOrPartition, broker.ErrUnknownTopic, false},
		{kerr.TopicAuthorizationFailed, broker.ErrUnavailable, false},
		{kgo.ErrRecordTimeout, broker.ErrAmbiguous, true},
		{kgo.ErrRecordRetries, broker.ErrAmbiguous, true},
		{kgo.ErrClientClosed, broker.ErrAmbiguous, true},
		{context.DeadlineExceeded, broker.ErrAmbiguous, true},
		{kerr.NotEnoughReplicas, broker.ErrAmbiguous, true},
		{errors.New("something new"), broker.ErrAmbiguous, true},
	}
	for _, c := range cases {
		got := classifyProduce(c.err)
		if !errors.Is(got, c.want) || broker.IsAmbiguous(got) != c.ambiguous || !errors.Is(got, c.err) {
			t.Errorf("%v -> %v (ambiguous %v)", c.err, got, broker.IsAmbiguous(got))
		}
	}
}

func TestClassifyCommit(t *testing.T) {
	for _, e := range []error{kerr.IllegalGeneration, kerr.UnknownMemberID, kerr.FencedInstanceID, kerr.RebalanceInProgress} {
		if !errors.Is(classifyCommit(e), broker.ErrStaleGeneration) {
			t.Errorf("%v not stale generation", e)
		}
	}
	if !errors.Is(classifyCommit(kgo.ErrClientClosed), broker.ErrClosed) {
		t.Error("closed")
	}
	if err := classifyCommit(kerr.CoordinatorNotAvailable); errors.Is(err, broker.ErrStaleGeneration) {
		t.Error("transient coordinator error misclassified as fencing")
	}
}

func TestTopicConfigsFromSpec(t *testing.T) {
	for _, s := range topics.Local(4) {
		c := TopicConfigs(s)
		if *c["segment.bytes"] != fmt.Sprint(s.SegmentBytes) || *c["retention.bytes"] != fmt.Sprint(s.RetentionBytes) ||
			*c["cleanup.policy"] != "delete" || len(c) != 6 {
			t.Fatalf("%s: %v", s.Name, c)
		}
	}
}

func TestConstructorsRequireBrokers(t *testing.T) {
	if _, err := NewProducer(Config{}); err == nil {
		t.Error("producer without brokers")
	}
	if _, err := NewAdmin(Config{}); err == nil {
		t.Error("admin without brokers")
	}
	if _, err := NewConsumer(Config{Brokers: []string{"127.0.0.1:1"}}, "", nil, nil); err == nil {
		t.Error("consumer without group")
	}
}
