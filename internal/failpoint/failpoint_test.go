package failpoint

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"strings"
	"testing"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

func TestParse(t *testing.T) {
	if p, err := Parse("", nil); p != nil || err != nil {
		t.Fatal("empty spec must disarm")
	}
	for _, bad := range []string{"after_handle", "after_handle:0", "after_handle:-1", "after_handle:x", "before_handle:3", "after_handle:3:4"} {
		if _, err := Parse(bad, nil); err == nil {
			t.Errorf("%q accepted", bad)
		}
	}
	if p, err := Parse("after_handle:3", nil); err != nil || p.String() != "after_handle:3" {
		t.Fatal(p, err)
	}
}

func TestFiresOnceAtTheNthSuccessfulAttemptAfterInnerEnd(t *testing.T) {
	var logs bytes.Buffer
	p, _ := Parse("after_handle:2", slog.New(slog.NewJSONHandler(&logs, nil)))
	var exits []int
	var order []string
	p.exit = func(code int) { exits = append(exits, code); order = append(order, "exit") }
	inner := func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (context.Context, func(int, error)) {
		return ctx, func(int, error) { order = append(order, "inner") }
	}
	around := p.Wrap(inner)
	tp := broker.TopicPartition{Topic: "t", Partition: 1}
	recs := []*broker.Record{{Offset: 10}, {Offset: 11}, {Offset: 12}}
	attempt := func(handled int, err error) {
		_, end := around(context.Background(), tp, recs)
		end(handled, err)
	}
	attempt(0, errors.New("db down")) // failed attempts do not count
	attempt(3, nil)                   // 1st success
	attempt(1, errors.New("partial")) // a short attempt with an error does not count
	if len(exits) != 0 {
		t.Fatal("fired early")
	}
	attempt(2, nil) // 2nd success: fires
	attempt(3, nil)
	if len(exits) != 1 || exits[0] != ExitCode {
		t.Fatalf("exits %v", exits)
	}
	if strings.Join(order, ",") != "inner,inner,inner,inner,exit,inner" {
		t.Fatalf("inner end must run before the exit: %v", order)
	}
	if !strings.Contains(logs.String(), `"first_offset":10`) || !strings.Contains(logs.String(), `"last_offset":11`) ||
		!strings.Contains(logs.String(), `"partition":"t[1]"`) {
		t.Fatal(logs.String())
	}
}

func TestWrapWithoutInner(t *testing.T) {
	p, _ := Parse("after_handle:1", nil)
	fired := false
	p.exit = func(int) { fired = true }
	_, end := p.Wrap(nil)(context.Background(), broker.TopicPartition{}, []*broker.Record{{Offset: 0}})
	end(1, nil)
	if !fired {
		t.Fatal("did not fire")
	}
}
