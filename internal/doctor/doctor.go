// Package doctor runs read-only environment checks for local development.
// It never installs, starts or modifies anything.
package doctor

import (
	"context"
	"fmt"
	"net"
	"os/exec"
	"runtime"
	"strings"
	"time"

	"github.com/M-amir1998/StreamForge/internal/storageguard"
)

// Severity of a check result.
type Severity string

// Check severities.
const (
	OK   Severity = "ok"
	Warn Severity = "warn"
	Fail Severity = "fail"
)

// Result is one check outcome.
type Result struct {
	Name     string   `json:"name"`
	Severity Severity `json:"severity"`
	Detail   string   `json:"detail"`
}

// Options configure Run.
type Options struct {
	Root         string
	ReserveBytes int64 // free-disk reserve; default storageguard.DefaultReserveBytes
	Ports        []int // local ports the integration profile expects to bind
}

// Run executes all checks with bounded timeouts.
func Run(ctx context.Context, opt Options) []Result {
	var out []Result
	out = append(out, Result{Name: "go-runtime", Severity: OK,
		Detail: fmt.Sprintf("%s %s/%s GOMAXPROCS=%d NumCPU=%d", runtime.Version(), runtime.GOOS, runtime.GOARCH, runtime.GOMAXPROCS(0), runtime.NumCPU())})
	if opt.ReserveBytes <= 0 {
		opt.ReserveBytes = storageguard.DefaultReserveBytes
	}
	out = append(out, storage(opt.Root, opt.ReserveBytes))
	out = append(out, command(ctx, "docker-engine", Warn, "docker", "info", "--format", "{{.ServerVersion}} mem={{.MemTotal}} cpus={{.NCPU}}"))
	out = append(out, command(ctx, "docker-compose", Warn, "docker", "compose", "version", "--short"))
	out = append(out, command(ctx, "git", Warn, "git", "--version"))
	for _, p := range opt.Ports {
		out = append(out, port(p))
	}
	return out
}

func storage(root string, reserve int64) Result {
	g, err := storageguard.New(root, storageguard.DefaultAreas(), reserve)
	if err != nil {
		return Result{Name: "disk", Severity: Fail, Detail: err.Error()}
	}
	st, err := g.Status()
	if err != nil {
		return Result{Name: "disk", Severity: Fail, Detail: err.Error()}
	}
	sev := OK
	if st.HeadroomBytes < 2<<30 {
		sev = Warn
	}
	if st.HeadroomBytes < 0 {
		sev = Fail
	}
	return Result{Name: "disk", Severity: sev, Detail: fmt.Sprintf("free=%.1fGiB reserve=%.1fGiB headroom=%.1fGiB",
		gib(int64(st.FreeBytes)), gib(st.ReserveBytes), gib(st.HeadroomBytes))} //nolint:gosec // fits
}

func gib(n int64) float64 { return float64(n) / float64(1<<30) }

func command(ctx context.Context, name string, missing Severity, bin string, args ...string) Result {
	ctx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	b, err := exec.CommandContext(ctx, bin, args...).CombinedOutput()
	if err != nil {
		msg := strings.TrimSpace(string(b))
		if len(msg) > 160 {
			msg = msg[:160]
		}
		return Result{Name: name, Severity: missing, Detail: fmt.Sprintf("unavailable: %v %s", err, msg)}
	}
	return Result{Name: name, Severity: OK, Detail: strings.TrimSpace(string(b))}
}

func port(p int) Result {
	name := fmt.Sprintf("port-%d", p)
	l, err := net.Listen("tcp", fmt.Sprintf("127.0.0.1:%d", p))
	if err != nil {
		return Result{Name: name, Severity: Warn, Detail: "in use (a StreamForge service may already be running)"}
	}
	_ = l.Close()
	return Result{Name: name, Severity: OK, Detail: "free"}
}
