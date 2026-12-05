package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"time"
)

// runHealth probes an admin endpoint and exits 0 only on HTTP 200. It exists
// for container health checks: the runtime image has no shell or curl.
// Only loopback and plain-HTTP admin URLs are accepted, so a health check can
// never be pointed at another host.
func runHealth(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("health", stderr)
	target := fs.String("url", "http://127.0.0.1:9181/readyz", "admin URL to probe (loopback only)")
	timeout := fs.Duration("timeout", 2*time.Second, "request deadline")
	quiet := fs.Bool("q", false, "print nothing on success")
	if err := fs.Parse(args); err != nil {
		return fmt.Errorf("%w: %v", errUsage, err)
	}
	if fs.NArg() != 0 || *timeout <= 0 {
		return fmt.Errorf("%w: health [-url http://127.0.0.1:<port>/readyz] [-timeout d] [-q]", errUsage)
	}
	u, err := url.Parse(*target)
	if err != nil || u.Scheme != "http" || (u.Hostname() != "127.0.0.1" && u.Hostname() != "localhost" && u.Hostname() != "::1") {
		return fmt.Errorf("%w: -url must be http://127.0.0.1:<port>/<path>", errUsage)
	}
	ctx, cancel := context.WithTimeout(ctx, *timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, u.String(), nil)
	if err != nil {
		return err
	}
	client := &http.Client{CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	resp, err := client.Do(req)
	if err != nil {
		return fmt.Errorf("%s: %w", u.Path, err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("%s: HTTP %d", u.Path, resp.StatusCode)
	}
	if !*quiet {
		fmt.Fprintf(stdout, "%s ok\n", u.Path)
	}
	return nil
}
