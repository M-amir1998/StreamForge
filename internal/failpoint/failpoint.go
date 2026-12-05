// Package failpoint is a controlled crash for failure studies: a consumer
// service armed with SF_FAILPOINT exits at a precise point of the processing
// protocol, so a recovery test knows exactly what was durable and what was
// not.
//
// The one point is "after_handle:N": the process exits right after its Nth
// successful handler attempt has returned. At that moment the handler's
// effects are durable (the processor's records are acknowledged by Kafka, the
// aggregator's state transaction has committed), but the runtime has not yet
// marked the batch's offsets complete, so they cannot have been committed.
// After a restart the group replays the batch, and only deduplication keeps
// the result exact.
//
// The exit is os.Exit: no deferred cleanup, no offset commit, no graceful
// group leave, as close to a hard kill at that line as a process can get
// while still logging which offsets were in flight.
package failpoint

import (
	"context"
	"fmt"
	"log/slog"
	"os"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// ExitCode is the process exit status when a failpoint fires.
const ExitCode = 86

// Around has the shape of consumer.Config.Around.
type Around = func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (context.Context, func(handled int, err error))

// Point is an armed failpoint.
type Point struct {
	after int64
	n     atomic.Int64
	fired atomic.Bool
	log   *slog.Logger
	exit  func(int)
}

// Parse reads a failpoint specification; "" means none (nil, nil).
func Parse(spec string, log *slog.Logger) (*Point, error) {
	if spec == "" {
		return nil, nil
	}
	name, arg, ok := strings.Cut(spec, ":")
	n, err := strconv.ParseInt(arg, 10, 64)
	if !ok || name != "after_handle" || err != nil || n < 1 {
		return nil, fmt.Errorf("failpoint %q: want after_handle:N with N >= 1", spec)
	}
	if log == nil {
		log = slog.Default()
	}
	return &Point{after: n, log: log, exit: os.Exit}, nil
}

// String describes the point.
func (p *Point) String() string { return fmt.Sprintf("after_handle:%d", p.after) }

// Wrap returns an Around hook that counts successful handler attempts and
// exits the process at the Nth, after calling inner's end (inner may be nil).
func (p *Point) Wrap(inner Around) Around {
	return func(ctx context.Context, tp broker.TopicPartition, recs []*broker.Record) (context.Context, func(int, error)) {
		end := func(int, error) {}
		if inner != nil {
			ctx, end = inner(ctx, tp, recs)
		}
		return ctx, func(handled int, err error) {
			end(handled, err)
			if err != nil || handled <= 0 || p.n.Add(1) != p.after || !p.fired.CompareAndSwap(false, true) {
				return
			}
			p.log.Error("failpoint fired: exiting after a successful handler attempt, before its offsets are marked complete",
				"failpoint", p.String(), "partition", tp.String(), "first_offset", recs[0].Offset,
				"last_offset", recs[handled-1].Offset, "records", handled, "exit_code", ExitCode)
			p.exit(ExitCode)
		}
	}
}
