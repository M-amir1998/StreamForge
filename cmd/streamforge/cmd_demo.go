package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"sort"

	"github.com/M-amir1998/StreamForge/internal/demo"
)

func runDemo(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 || args[0] != "native" {
		return fmt.Errorf("%w: expected 'demo native' (other demos need running services)", errUsage)
	}
	fs := newFlags("demo native", stderr)
	opt := demo.NativeOptions{}
	fs.IntVar(&opt.Events, "events", 2000, "events to generate (max 1e6)")
	fs.Uint64Var(&opt.Seed, "seed", 1, "workload seed")
	p := fs.Int("partitions", 4, "raw/normalized topic partitions")
	fs.Float64Var(&opt.DuplicateRate, "duplicates", 0.05, "fraction of exact resends (stable IDs)")
	fs.Float64Var(&opt.InvalidRate, "invalid", 0.03, "fraction of schema-invalid submissions")
	fs.IntVar(&opt.InjectCorrupt, "inject-corrupt", 2, "undecodable records written directly to the raw topic")
	fs.IntVar(&opt.InjectUnknownVersion, "inject-unknown-version", 2, "envelopes with unregistered schema version written directly to the raw topic")
	asJSON := fs.Bool("json", false, "print JSON report")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	opt.Partitions = int32(*p) //nolint:gosec // validated by the demo
	rep, err := demo.RunNative(ctx, opt)
	if err != nil {
		return err
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(rep)
	}
	fmt.Fprintf(stdout, "%s\n\n", rep.Label)
	fmt.Fprintf(stdout, "generated:            %s\n", kv(rep.Generated))
	fmt.Fprintf(stdout, "admission accepted:   %d (unique identities %d)\n", rep.AdmissionAccepted, rep.UniqueAcceptedEvents)
	fmt.Fprintf(stdout, "admission rejected:   %s\n", kv(rep.AdmissionRejected))
	fmt.Fprintf(stdout, "raw topic records:    %d (includes injected faults)\n", rep.RawRecords)
	fmt.Fprintf(stdout, "processor outcomes:   %s\n", kv(rep.Dispositions))
	fmt.Fprintf(stdout, "topic records:        %s\n", kv(rep.TopicRecords))
	fmt.Fprintf(stdout, "unique normalized ids %d (duplicates share a derived id; aggregation dedups them)\n", rep.UniqueNormalizedIDs)
	fmt.Fprintf(stdout, "remaining lag:        %d\n", rep.TotalLag)
	fmt.Fprintf(stdout, "transform version:    %s\n", rep.TransformVersion)
	return nil
}

func kv[V int | int64](m map[string]V) string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	s := ""
	for _, k := range keys {
		if s != "" {
			s += " "
		}
		s += fmt.Sprintf("%s=%d", k, m[k])
	}
	if s == "" {
		return "-"
	}
	return s
}
