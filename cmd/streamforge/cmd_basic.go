package main

import (
	"context"
	"encoding/json"
	"fmt"
	"io"

	"github.com/M-amir1998/StreamForge/internal/buildinfo"
	"github.com/M-amir1998/StreamForge/internal/doctor"
	"github.com/M-amir1998/StreamForge/internal/storageguard"
)

func runVersion(_ context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("version", stderr)
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	bi := buildinfo.Get()
	if *asJSON {
		return json.NewEncoder(stdout).Encode(bi)
	}
	_, err := fmt.Fprintf(stdout, "streamforge %s (rev %s dirty=%t) %s %s/%s\n", bi.Version, bi.Revision, bi.Dirty, bi.GoVersion, bi.OS, bi.Arch)
	return err
}

func runDoctor(ctx context.Context, args []string, stdout, stderr io.Writer) error {
	fs := newFlags("doctor", stderr)
	root := fs.String("root", ".", "project root")
	asJSON := fs.Bool("json", false, "print JSON")
	reserve := fs.Int64("reserve-gib", storageguard.DefaultReserveBytes>>30, "free-disk reserve in GiB (an explicit, recorded override of the default)")
	if err := fs.Parse(args); err != nil {
		return err
	}
	res := doctor.Run(ctx, doctor.Options{Root: *root, ReserveBytes: *reserve << 30, Ports: []int{8080, 8090, 9181, 9182, 9183, 9092, 5432}})
	failed := false
	if *asJSON {
		if err := json.NewEncoder(stdout).Encode(res); err != nil {
			return err
		}
	}
	for _, r := range res {
		if !*asJSON {
			fmt.Fprintf(stdout, "%-5s %-16s %s\n", r.Severity, r.Name, r.Detail)
		}
		failed = failed || r.Severity == doctor.Fail
	}
	if failed {
		return fmt.Errorf("one or more checks failed")
	}
	return nil
}

func runStorage(_ context.Context, args []string, stdout, stderr io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("%w: expected 'status' or 'clean'", errUsage)
	}
	sub := args[0]
	fs := newFlags("storage "+sub, stderr)
	root := fs.String("root", ".", "project root")
	reserve := fs.Int64("reserve-gib", storageguard.DefaultReserveBytes>>30, "free-disk reserve in GiB")
	_ = fs.Bool("dry-run", true, "only print what would be removed (default; --yes overrides)")
	yes := fs.Bool("yes", false, "actually remove cleanable project-owned data (implies --dry-run=false)")
	asJSON := fs.Bool("json", false, "print JSON")
	if err := fs.Parse(args[1:]); err != nil {
		return err
	}
	g, err := storageguard.New(*root, storageguard.DefaultAreas(), *reserve<<30)
	if err != nil {
		return err
	}
	switch sub {
	case "status":
		st, err := g.Status()
		if err != nil {
			return err
		}
		if *asJSON {
			return json.NewEncoder(stdout).Encode(st)
		}
		fmt.Fprintf(stdout, "disk free %s / total %s, reserve %s, headroom %s\n", human(int64(st.FreeBytes)), human(int64(st.TotalBytes)), human(st.ReserveBytes), human(st.HeadroomBytes)) //nolint:gosec // fits
		for _, a := range st.Areas {
			flag := ""
			if a.OverBudget {
				flag = "  OVER BUDGET"
			}
			if a.Missing {
				flag = "  (absent)"
			}
			fmt.Fprintf(stdout, "  %-20s %-18s %10s / %-10s%s\n", a.Name, a.RelPath, human(a.UsedBytes), human(a.Budget), flag)
		}
		return nil
	case "clean":
		plan, err := g.PlanClean()
		if err != nil {
			return err
		}
		var total int64
		for _, c := range plan {
			total += c.Bytes
			fmt.Fprintf(stdout, "  %-12s %-40s %s\n", c.Area, c.Path, human(c.Bytes))
		}
		if !*yes {
			fmt.Fprintf(stdout, "dry run: %d entries, %s would be removed (pass --yes to remove)\n", len(plan), human(total))
			return nil
		}
		removed, err := g.Clean(plan)
		fmt.Fprintf(stdout, "removed %s\n", human(removed))
		return err
	default:
		return fmt.Errorf("%w: unknown storage subcommand %q", errUsage, sub)
	}
}

func human(n int64) string {
	const unit = 1024
	neg := n < 0
	if neg {
		n = -n
	}
	s := ""
	if n < unit {
		s = fmt.Sprintf("%dB", n)
	} else {
		div, exp := int64(unit), 0
		for m := n / unit; m >= unit; m /= unit {
			div *= unit
			exp++
		}
		s = fmt.Sprintf("%.1f%ciB", float64(n)/float64(div), "KMGTPE"[exp])
	}
	if neg {
		return "-" + s
	}
	return s
}
