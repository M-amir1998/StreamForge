package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"time"

	"github.com/M-amir1998/StreamForge/internal/event"
	"github.com/M-amir1998/StreamForge/internal/schema"
)

// runSchema implements `streamforge schema list` and
// `streamforge schema validate -tenant t file.json...` (offline validation of submissions).
func runSchema(_ context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: expected 'list' or 'validate'", errUsage)
	}
	reg := schema.Builtin()
	switch args[0] {
	case "list":
		for _, s := range reg.List() {
			fmt.Fprintf(stdout, "%-22s v%d  %s\n", s.Ref.Type, s.Ref.Version, s.Description)
		}
		return nil
	case "validate":
		fs := newFlags("schema validate", stderr)
		tenant := fs.String("tenant", "tenant-demo", "tenant to admit the submission as")
		if err := fs.Parse(args[1:]); err != nil {
			return err
		}
		if fs.NArg() == 0 {
			return fmt.Errorf("%w: no files", errUsage)
		}
		failed := 0
		for _, f := range fs.Args() {
			b, err := readBounded(f, event.MaxEnvelopeBytes)
			if err != nil {
				return err
			}
			var sub event.Submission
			if err := event.DecodeStrict(b, &sub); err != nil {
				failed++
				fmt.Fprintf(stdout, "INVALID %s: %v\n", f, err)
				continue
			}
			// Validation of fixtures uses the event time as the ingress clock so
			// that historical fixtures are not rejected by the time policy.
			a, err := reg.Admit(&sub, *tenant, "", sub.EventTime, event.DefaultTimePolicy)
			if err != nil {
				failed++
				fmt.Fprintf(stdout, "INVALID %s: %v\n", f, err)
				continue
			}
			out, _ := json.Marshal(map[string]any{"key": a.Envelope.Key(), "semantic_hash": a.SemanticHash, "event_time": a.Envelope.EventTime.Format(time.RFC3339Nano)})
			fmt.Fprintf(stdout, "OK      %s %s\n", f, out)
		}
		if failed > 0 {
			return fmt.Errorf("%d of %d files invalid", failed, fs.NArg())
		}
		return nil
	default:
		return fmt.Errorf("%w: unknown schema subcommand %q", errUsage, args[0])
	}
}

func readBounded(path string, limit int) ([]byte, error) {
	f, err := os.Open(path) //nolint:gosec // operator-supplied path for a read-only check
	if err != nil {
		return nil, err
	}
	defer f.Close()
	b, err := io.ReadAll(io.LimitReader(f, int64(limit)+1))
	if err != nil {
		return nil, err
	}
	if len(b) > limit {
		return nil, fmt.Errorf("%s exceeds %d bytes", path, limit)
	}
	return b, nil
}
