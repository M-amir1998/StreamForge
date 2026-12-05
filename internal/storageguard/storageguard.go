// Package storageguard enforces disk budgets for project-owned data.
//
// StreamForge writes caches, local service data and benchmark results only
// beneath a single project root. This package measures those directories,
// compares them with configured budgets and a free-disk reserve, and plans
// cleanup as a dry run. Cleanup never follows symbolic links and refuses any
// path that is not strictly inside the project root.
package storageguard

import (
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"
)

// Area is a project-owned directory with a byte budget.
type Area struct {
	Name      string `json:"name"`
	RelPath   string `json:"path"`
	Budget    int64  `json:"budget_bytes"`
	Cleanable bool   `json:"cleanable"`
}

// DefaultAreas returns conservative budgets sized for a laptop with a small
// amount of free disk. They are configuration, not measurements.
func DefaultAreas() []Area {
	const gib = int64(1) << 30
	const mib = int64(1) << 20
	return []Area{
		{Name: "go-build-cache", RelPath: ".cache/go-build", Budget: 2 * gib, Cleanable: true},
		{Name: "go-module-cache", RelPath: ".cache/gomod", Budget: 2 * gib, Cleanable: false},
		{Name: "local-service-data", RelPath: ".data", Budget: 3 * gib, Cleanable: false},
		{Name: "results", RelPath: "results", Budget: 1 * gib, Cleanable: true},
		{Name: "tmp", RelPath: "tmp", Budget: 256 * mib, Cleanable: true},
	}
}

// DiskFree reports the bytes available to this process and the total bytes
// of the filesystem holding path.
func DiskFree(path string) (free, total uint64, err error) { return diskFree(path) }

// DefaultReserveBytes is the free-disk reserve that StreamForge tooling refuses to consume.
const DefaultReserveBytes = int64(30) << 30

// AreaStatus reports measured usage of an Area.
type AreaStatus struct {
	Area
	UsedBytes  int64 `json:"used_bytes"`
	Files      int64 `json:"files"`
	OverBudget bool  `json:"over_budget"`
	Missing    bool  `json:"missing"`
}

// Status is the full storage report.
type Status struct {
	Root          string       `json:"-"`
	FreeBytes     uint64       `json:"free_bytes"`
	TotalBytes    uint64       `json:"total_bytes"`
	ReserveBytes  int64        `json:"reserve_bytes"`
	HeadroomBytes int64        `json:"headroom_bytes"` // free minus reserve; negative means reserve breached
	Areas         []AreaStatus `json:"areas"`
}

// Guard measures and plans cleanup for areas under a project root.
type Guard struct {
	root    string
	areas   []Area
	reserve int64
}

// New returns a Guard rooted at root. root must be an existing directory.
func New(root string, areas []Area, reserveBytes int64) (*Guard, error) {
	abs, err := filepath.Abs(root)
	if err != nil {
		return nil, fmt.Errorf("storageguard: resolve root: %w", err)
	}
	fi, err := os.Stat(abs)
	if err != nil {
		return nil, fmt.Errorf("storageguard: stat root: %w", err)
	}
	if !fi.IsDir() {
		return nil, fmt.Errorf("storageguard: root %q is not a directory", abs)
	}
	if reserveBytes < 0 {
		return nil, errors.New("storageguard: negative reserve")
	}
	for _, a := range areas {
		if a.Budget < 0 {
			return nil, fmt.Errorf("storageguard: area %s has negative budget", a.Name)
		}
		if _, err := within(abs, filepath.Join(abs, a.RelPath)); err != nil {
			return nil, fmt.Errorf("storageguard: area %s: %w", a.Name, err)
		}
	}
	return &Guard{root: abs, areas: areas, reserve: reserveBytes}, nil
}

// within verifies that target is strictly inside root (lexically, after cleaning).
func within(root, target string) (string, error) {
	rel, err := filepath.Rel(root, filepath.Clean(target))
	if err != nil {
		return "", err
	}
	if rel == "." || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) || filepath.IsAbs(rel) {
		return "", fmt.Errorf("path %q escapes project root", target)
	}
	return rel, nil
}

// Status measures every area. Symbolic links are counted as entries but never followed.
func (g *Guard) Status() (Status, error) {
	free, total, err := diskFree(g.root)
	if err != nil {
		return Status{}, fmt.Errorf("storageguard: disk free: %w", err)
	}
	st := Status{Root: g.root, FreeBytes: free, TotalBytes: total, ReserveBytes: g.reserve}
	st.HeadroomBytes = int64(free) - g.reserve //nolint:gosec // disk sizes fit in int64
	for _, a := range g.areas {
		as := AreaStatus{Area: a}
		used, files, err := dirSize(filepath.Join(g.root, a.RelPath))
		switch {
		case errors.Is(err, fs.ErrNotExist):
			as.Missing = true
		case err != nil:
			return Status{}, fmt.Errorf("storageguard: measure %s: %w", a.Name, err)
		}
		as.UsedBytes, as.Files = used, files
		as.OverBudget = a.Budget > 0 && used > a.Budget
		st.Areas = append(st.Areas, as)
	}
	return st, nil
}

// CheckWrite reports an error if writing n more bytes would breach the reserve.
func (g *Guard) CheckWrite(n int64) error {
	free, _, err := diskFree(g.root)
	if err != nil {
		return err
	}
	if int64(free)-n < g.reserve { //nolint:gosec // disk sizes fit in int64
		return fmt.Errorf("storageguard: writing %d bytes would breach the %d byte free-disk reserve (free %d)", n, g.reserve, free)
	}
	return nil
}

func dirSize(path string) (bytes, files int64, err error) {
	if _, err := os.Lstat(path); err != nil {
		return 0, 0, err
	}
	err = filepath.WalkDir(path, func(_ string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.Type()&fs.ModeSymlink != 0 || d.IsDir() {
			return nil // WalkDir does not follow symlinks; count only regular files
		}
		info, err := d.Info()
		if err != nil {
			return err
		}
		bytes += info.Size()
		files++
		return nil
	})
	return bytes, files, err
}

// CleanCandidate is a top-level entry that a cleanup would remove.
type CleanCandidate struct {
	Area  string `json:"area"`
	Path  string `json:"path"` // relative to project root
	Bytes int64  `json:"bytes"`
}

// PlanClean lists the entries that Clean would remove from cleanable areas.
// It never includes symbolic links or paths outside the project root.
func (g *Guard) PlanClean() ([]CleanCandidate, error) {
	var out []CleanCandidate
	for _, a := range g.areas {
		if !a.Cleanable {
			continue
		}
		dir := filepath.Join(g.root, a.RelPath)
		fi, err := os.Lstat(dir)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return nil, err
		}
		if fi.Mode()&fs.ModeSymlink != 0 || !fi.IsDir() {
			return nil, fmt.Errorf("storageguard: area %s is not a plain directory; refusing", a.Name)
		}
		entries, err := os.ReadDir(dir)
		if err != nil {
			return nil, err
		}
		for _, e := range entries {
			p := filepath.Join(dir, e.Name())
			if e.Type()&fs.ModeSymlink != 0 {
				continue
			}
			rel, err := within(g.root, p)
			if err != nil {
				return nil, err
			}
			n, _, err := dirSize(p)
			if err != nil {
				return nil, err
			}
			out = append(out, CleanCandidate{Area: a.Name, Path: filepath.ToSlash(rel), Bytes: n})
		}
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Path < out[j].Path })
	return out, nil
}

// Clean removes the planned candidates. Callers must obtain explicit user
// confirmation; the CLI only calls this with --yes.
func (g *Guard) Clean(plan []CleanCandidate) (removed int64, err error) {
	for _, c := range plan {
		p := filepath.Join(g.root, filepath.FromSlash(c.Path))
		if _, err := within(g.root, p); err != nil {
			return removed, err
		}
		fi, err := os.Lstat(p)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return removed, err
		}
		if fi.Mode()&fs.ModeSymlink != 0 {
			continue
		}
		if err := os.RemoveAll(p); err != nil {
			return removed, fmt.Errorf("storageguard: remove %s: %w", c.Path, err)
		}
		removed += c.Bytes
	}
	return removed, nil
}
