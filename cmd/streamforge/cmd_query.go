package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

// runQueryClient implements `streamforge query`: a sample client of the
// analytics API. The token comes from SF_TOKEN or SF_TOKEN_FILE, never a
// flag. With -all it follows next_cursor and prints one page per line.
func runQueryClient(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("query", stderr)
	base := fs.String("url", "http://127.0.0.1:8081", "query API base URL")
	all := fs.Bool("all", false, "follow next_cursor until the last page")
	maxPages := fs.Int("max-pages", 100, "bound on pages followed with -all")
	timeout := fs.Duration("timeout", 30*time.Second, "overall deadline")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() < 1 {
		return fmt.Errorf("%w: expected an endpoint (windows | timeseries | summary | events | pipeline-status) and key=value parameters", errUsage)
	}
	endpoint := fs.Arg(0)
	switch endpoint {
	case "windows", "timeseries", "summary", "events", "pipeline-status":
	default:
		return fmt.Errorf("%w: unknown endpoint %q", errUsage, endpoint)
	}
	q := url.Values{}
	for _, kv := range fs.Args()[1:] {
		k, v, ok := strings.Cut(kv, "=")
		if !ok {
			return fmt.Errorf("%w: parameter %q is not key=value", errUsage, kv)
		}
		q.Set(k, v)
	}
	token := os.Getenv("SF_TOKEN")
	if p := os.Getenv("SF_TOKEN_FILE"); token == "" && p != "" {
		b, err := os.ReadFile(p) //nolint:gosec // operator-provided secret path
		if err != nil {
			return err
		}
		token = strings.TrimSpace(string(b))
	}
	if token == "" {
		return fmt.Errorf("%w: set SF_TOKEN or SF_TOKEN_FILE (tokens are never accepted as flags)", errUsage)
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	for page := 1; ; page++ {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, strings.TrimRight(*base, "/")+"/v1/analytics/"+endpoint+"?"+q.Encode(), nil)
		if err != nil {
			return err
		}
		req.Header.Set("Authorization", "Bearer "+token)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			return err
		}
		body, err := io.ReadAll(io.LimitReader(resp.Body, 64<<20))
		resp.Body.Close()
		if err != nil {
			return err
		}
		if resp.StatusCode != http.StatusOK {
			return fmt.Errorf("%s: %s", resp.Status, strings.TrimSpace(string(body)))
		}
		if _, err := stdout.Write(body); err != nil {
			return err
		}
		var p struct {
			NextCursor string `json:"next_cursor"`
		}
		if err := json.Unmarshal(body, &p); err != nil {
			return err
		}
		if !*all || p.NextCursor == "" {
			return nil
		}
		if page >= *maxPages {
			return fmt.Errorf("stopped after %d pages; more remain (raise -max-pages)", page)
		}
		q.Set("cursor", p.NextCursor)
	}
}
