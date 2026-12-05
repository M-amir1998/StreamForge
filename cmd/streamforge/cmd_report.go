package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/M-amir1998/StreamForge/internal/loadgen"
)

// runReport summarizes run directories as a Markdown table or JSON.
func runReport(_ context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("report", stderr)
	asJSON := fs.Bool("json", false, "print JSON instead of a Markdown table")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() == 0 {
		return fmt.Errorf("%w: give one or more run directories (results/<run-id>)", errUsage)
	}
	var rows []*loadgen.RunSummary
	for _, dir := range fs.Args() {
		s, err := loadgen.Summarize(dir)
		if err != nil {
			return fmt.Errorf("%s: %w", dir, err)
		}
		rows = append(rows, s)
	}
	if *asJSON {
		enc := json.NewEncoder(stdout)
		enc.SetIndent("", "  ")
		return enc.Encode(rows)
	}
	_, err := io.WriteString(stdout, loadgen.Markdown(rows))
	return err
}
