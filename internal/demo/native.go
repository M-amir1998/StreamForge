// Package demo runs self-contained demonstrations.
package demo

import (
	"context"
	"fmt"
	"time"

	"github.com/M-amir1998/StreamForge/internal/broker"
	"github.com/M-amir1998/StreamForge/internal/broker/memory"
	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/pipeline"
	"github.com/M-amir1998/StreamForge/internal/processor"
	"github.com/M-amir1998/StreamForge/internal/schema"
	"github.com/M-amir1998/StreamForge/internal/topics"
	"github.com/M-amir1998/StreamForge/internal/workload"
)

// NativeOptions configure the in-process demo.
type NativeOptions struct {
	Events        int
	Seed          uint64
	Partitions    int32
	DuplicateRate float64
	InvalidRate   float64
	// InjectCorrupt writes this many undecodable records directly to the raw
	// topic (bypassing ingress) to demonstrate quarantine handling.
	InjectCorrupt int
	// InjectUnknownVersion writes envelopes with an unregistered schema
	// version directly to the raw topic to demonstrate processor-side DLQ.
	InjectUnknownVersion int
}

// NativeReport summarizes a demo run. All counts are exact for the run.
type NativeReport struct {
	Label                string           `json:"label"`
	Generated            map[string]int   `json:"generated"`
	AdmissionAccepted    int              `json:"admission_accepted"`
	AdmissionRejected    map[string]int   `json:"admission_rejected"`
	RawRecords           int              `json:"raw_records"`
	Dispositions         map[string]int64 `json:"dispositions"`
	TopicRecords         map[string]int   `json:"topic_records"`
	UniqueNormalizedIDs  int              `json:"unique_normalized_ids"`
	UniqueAcceptedEvents int              `json:"unique_accepted_events"`
	TotalLag             int64            `json:"total_lag"`
	TransformVersion     string           `json:"transform_version"`
}

// RunNative executes ingest → raw topic → processor → normalized/DLQ/quarantine
// against the in-memory broker and returns exact counts.
func RunNative(ctx context.Context, opt NativeOptions) (*NativeReport, error) {
	if opt.Events <= 0 || opt.Events > 1_000_000 {
		return nil, fmt.Errorf("demo: events must be in [1, 1e6]")
	}
	if opt.Partitions <= 0 {
		opt.Partitions = 4
	}
	b := memory.New(memory.Config{MaxRecordsPerPartition: opt.Events + 1000})
	for _, s := range topics.Local(opt.Partitions) {
		if err := b.CreateTopic(s.Name, s.Partitions); err != nil {
			return nil, err
		}
	}
	reg := schema.Builtin()
	spec := workload.DefaultSpec()
	spec.Seed, spec.DuplicateRate, spec.InvalidRate = opt.Seed, opt.DuplicateRate, opt.InvalidRate
	gen, err := workload.New(spec)
	if err != nil {
		return nil, err
	}
	rep := &NativeReport{
		Label:     "synthetic in-process run (memory broker); not a performance or real-broker result",
		Generated: map[string]int{}, AdmissionRejected: map[string]int{}, TopicRecords: map[string]int{},
	}
	prod := b.Producer()
	received := spec.Start.Add(time.Minute) // fixed ingress clock: deterministic output
	uniqueAccepted := map[event.Key]bool{}
	for i := 0; i < opt.Events; i++ {
		it := gen.Next()
		rep.Generated[it.Kind.String()]++
		a, err := reg.Admit(it.Sub, it.Tenant, "", received.Add(time.Duration(i)*spec.Step), event.DefaultTimePolicy)
		if err != nil {
			rep.AdmissionRejected[string(event.CodeOf(err))]++
			continue
		}
		v, err := event.EncodeEnvelope(a.Envelope)
		if err != nil {
			return nil, err
		}
		if r := prod.Produce(ctx, &broker.Record{Topic: topics.Raw, Key: []byte(a.Envelope.PartitionKey), Value: v}); r[0].Err != nil {
			return nil, r[0].Err
		}
		rep.AdmissionAccepted++
		uniqueAccepted[a.Envelope.Key()] = true
	}
	// Fault injection: records that bypass ingress.
	for i := 0; i < opt.InjectCorrupt; i++ {
		prod.Produce(ctx, &broker.Record{Topic: topics.Raw, Key: []byte(fmt.Sprintf("corrupt-%d", i)), Value: []byte(`{"event_id":"x",` + "\x00")})
	}
	for i := 0; i < opt.InjectUnknownVersion; i++ {
		env := &event.Envelope{
			EventID: fmt.Sprintf("future-%d", i), TenantID: "tenant-a", SourceID: "src-x", EventType: "infra.health", SchemaVersion: 9,
			EventTime: spec.Start, ReceivedAt: received, PartitionKey: "tenant-a/src-x",
			Payload: []byte(`{"host":"h","cpu_pct":1,"mem_pct":1,"healthy":true}`),
		}
		v, _ := event.EncodeEnvelope(env)
		prod.Produce(ctx, &broker.Record{Topic: topics.Raw, Key: []byte(env.PartitionKey), Value: v})
	}
	rep.RawRecords = len(b.AllRecords(topics.Raw))

	pipe, err := pipeline.New(pipeline.Config{Version: "v1"}, reg, event.TimePolicy{MaxFutureSkew: 5 * time.Minute})
	if err != nil {
		return nil, err
	}
	rep.TransformVersion = pipe.TransformVersion()
	proc := processor.New(pipe, prod, func() time.Time { return received })
	c, err := b.NewConsumer("sf-processor", []string{topics.Raw}, nil, memory.ResetEarliest)
	if err != nil {
		return nil, err
	}
	drained := func() bool {
		lag, _ := b.Lag(ctx, "sf-processor", topics.Raw)
		var total int64
		for _, l := range lag {
			total += l.Lag
		}
		rep.TotalLag = total
		return total == 0
	}
	runCtx, cancel := context.WithTimeout(ctx, 60*time.Second)
	defer cancel()
	if err := processor.RunSequential(runCtx, c, proc, 500, drained); err != nil {
		return nil, err
	}
	_ = c.Close(ctx)
	rep.Dispositions = map[string]int64{
		string(pipeline.Accepted):      proc.Stats.Accepted.Load(),
		string(pipeline.Filtered):      proc.Stats.Filtered.Load(),
		string(pipeline.Rejected):      proc.Stats.Rejected.Load(),
		string(pipeline.TerminalError): proc.Stats.Terminal.Load() + proc.Stats.Quarantined.Load(),
	}
	norm := b.AllRecords(topics.Normalized)
	ids := map[string]bool{}
	for _, r := range norm {
		n, err := pipeline.DecodeNormalized(r.Value)
		if err != nil {
			return nil, err
		}
		ids[n.NormalizedID] = true
	}
	for _, t := range []string{topics.Raw, topics.Normalized, topics.DLQ, topics.Quarantine} {
		rep.TopicRecords[t] = len(b.AllRecords(t))
	}
	rep.UniqueNormalizedIDs = len(ids)
	rep.UniqueAcceptedEvents = len(uniqueAccepted)
	return rep, nil
}
