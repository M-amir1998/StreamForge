package processor

import (
	"context"
	"errors"
	"sort"

	"github.com/M-amir1998/StreamForge/internal/broker"
)

// RunSequential is the simplest correct consumption loop: poll, split the
// fetch by partition, handle each partition's records in order, and commit
// the next offset after the acknowledged prefix. On a handling error it
// commits the safe prefix and returns the error; unhandled records stay
// uncommitted. Fetch positions are not rewound, so after an error the caller
// must close the consumer; the next member resumes from the committed offset.
//
// stop is consulted after every poll; when it returns true the loop ends.
// The partition-aware concurrent runtime (internal/consumer) supersedes this
// loop for services; it remains for the native demo and as a reference.
func RunSequential(ctx context.Context, c broker.GroupConsumer, p *Processor, maxPoll int, stop func() bool) error {
	for {
		if stop != nil && stop() {
			return nil
		}
		f, err := c.Poll(ctx, maxPoll)
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) && stop != nil && stop() {
				return nil
			}
			return err
		}
		byPart := map[broker.TopicPartition][]*broker.Record{}
		for _, r := range f.Records {
			tp := broker.TopicPartition{Topic: r.Topic, Partition: r.Partition}
			byPart[tp] = append(byPart[tp], r)
		}
		tps := make([]broker.TopicPartition, 0, len(byPart))
		for tp := range byPart {
			tps = append(tps, tp)
		}
		sort.Slice(tps, func(i, j int) bool { return tps[i].Partition < tps[j].Partition })
		for _, tp := range tps {
			recs := byPart[tp]
			res, herr := p.HandleBatch(ctx, recs)
			if res.Handled > 0 {
				next := recs[res.Handled-1].Offset + 1
				if err := c.Commit(ctx, map[broker.TopicPartition]int64{tp: next}); err != nil {
					return err
				}
			}
			if herr != nil {
				return herr
			}
		}
	}
}
