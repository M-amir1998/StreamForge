// Command streamforge is the single entry point for StreamForge services and tooling.
//
// Usage:
//
//	streamforge <command> [flags]
//
// Run `streamforge help` for the list of implemented commands.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"sort"
	"syscall"
)

// command is one CLI subcommand.
type command struct {
	summary string
	run     func(ctx context.Context, args []string, stdout, stderr io.Writer) error
}

// errUsage marks a usage error (exit code 2).
var errUsage = errors.New("usage error")

func commands() map[string]command {
	return map[string]command{
		"version":    {"print build metadata", runVersion},
		"doctor":     {"run read-only environment checks", runDoctor},
		"health":     {"health [-url http://127.0.0.1:<port>/readyz] (probe an admin endpoint; for container health checks)", runHealth},
		"storage":    {"storage status | clean [--dry-run|--yes]", runStorage},
		"schema":     {"schema list | validate [-tenant t] file.json...", runSchema},
		"demo":       {"demo native [-events n -seed s ...] (in-process pipeline demo)", runDemo},
		"serve":      {"serve ingest|processor|aggregator|sink|query [-config file] (run a service)", runServe},
		"auth":       {"auth gen-token -tenant t -scopes ingest,query,admin", runAuth},
		"send":       {"send synthetic events with the sample client (SF_TOKEN)", runSend},
		"report":     {"report [-json] results/<run-id>... (summarize load runs as a table)", runReport},
		"load":       {"load [-mode open|closed -rate r -duration d ...] (workload run; writes results/<run-id>/)", runLoad},
		"state":      {"state watermarks | end-of-input [-stage s] [-yes] | outbox (aggregation state and outbox backlog)", runState},
		"analytics":  {"analytics reconcile [-strict] | latest -tenant t | counts (analytics projection)", runAnalytics},
		"dlq":        {"dlq list | replay [-execute -reason r] (dead letters; admin token)", runDLQ},
		"accounting": {"accounting -outcomes file [-settle d] [-strict] (what happened to every event ID; admin token)", runAccounting},
		"query":      {"query windows|timeseries|summary|events|pipeline-status [k=v...] [-all] (sample analytics API client; SF_TOKEN)", runQueryClient},
	}
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, os.Args[1:], os.Stdout, os.Stderr)
	stop()
	os.Exit(code)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	cmds := commands()
	if len(args) == 0 || args[0] == "help" || args[0] == "-h" || args[0] == "--help" {
		usage(stdout, cmds)
		return 0
	}
	c, ok := cmds[args[0]]
	if !ok {
		fmt.Fprintf(stderr, "streamforge: unknown command %q\n", args[0])
		usage(stderr, cmds)
		return 2
	}
	if err := c.run(ctx, args[1:], stdout, stderr); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		fmt.Fprintf(stderr, "streamforge %s: %v\n", args[0], err)
		if errors.Is(err, errUsage) {
			return 2
		}
		return 1
	}
	return 0
}

func usage(w io.Writer, cmds map[string]command) {
	fmt.Fprintln(w, "usage: streamforge <command> [flags]")
	fmt.Fprintln(w, "\ncommands:")
	names := make([]string, 0, len(cmds))
	for n := range cmds {
		names = append(names, n)
	}
	sort.Strings(names)
	for _, n := range names {
		fmt.Fprintf(w, "  %-10s %s\n", n, cmds[n].summary)
	}
}

func newFlags(name string, stderr io.Writer) *flag.FlagSet {
	fs := flag.NewFlagSet("streamforge "+name, flag.ContinueOnError)
	fs.SetOutput(stderr)
	return fs
}
