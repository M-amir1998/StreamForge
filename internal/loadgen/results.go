package loadgen

import (
	"crypto/rand"
	"encoding/csv"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"strconv"
	"time"

	"github.com/M-amir1998/StreamForge/internal/buildinfo"
)

// NewRunID returns a sortable, unique run ID such as 20261205T101500Z-3fa2c1.
// It is made of identifier characters, so it can prefix event IDs.
func NewRunID(now time.Time) string {
	var b [3]byte
	_, _ = rand.Read(b[:])
	return now.UTC().Format("20060102T150405Z") + "-" + hex.EncodeToString(b[:])
}

var runIDPattern = regexp.MustCompile(`^[0-9]{8}T[0-9]{6}Z-[0-9a-f]{6}$`)

// ValidRunID reports whether id has the NewRunID form (it names a directory).
func ValidRunID(id string) bool { return runIDPattern.MatchString(id) }

// System is non-sensitive host information: no host name, user name, paths
// or addresses.
type System struct {
	OS         string         `json:"os"`
	Arch       string         `json:"arch"`
	NumCPU     int            `json:"num_cpu"`
	GOMAXPROCS int            `json:"gomaxprocs"`
	Build      buildinfo.Info `json:"build"`
	Note       string         `json:"note"`
}

// HostSystem describes the running process's host.
func HostSystem() System {
	return System{OS: runtime.GOOS, Arch: runtime.GOARCH, NumCPU: runtime.NumCPU(), GOMAXPROCS: runtime.GOMAXPROCS(0),
		Build: buildinfo.Get(), Note: "the generator and the system under test share this host unless the run config says otherwise"}
}

// Manifest describes a run directory.
type Manifest struct {
	RunID    string    `json:"run_id"`
	Kind     string    `json:"kind"` // e.g. "load"
	Status   string    `json:"status"`
	Started  time.Time `json:"started"`
	Finished time.Time `json:"finished"`
	Files    []string  `json:"files"`
	Notes    []string  `json:"notes,omitempty"`
}

// Run is a results directory being written: results/<run-id>/.
type Run struct {
	Dir   string
	files []string
}

// CreateRun makes root/<id> (it must not exist).
func CreateRun(root, id string) (*Run, error) {
	if !ValidRunID(id) {
		return nil, fmt.Errorf("loadgen: invalid run id %q", id)
	}
	dir := filepath.Join(root, id)
	if err := os.MkdirAll(root, 0o755); err != nil {
		return nil, err
	}
	if err := os.Mkdir(dir, 0o755); err != nil {
		return nil, err
	}
	return &Run{Dir: dir}, nil
}

// Path returns the path of a file in the run and records it in the manifest.
func (r *Run) Path(name string) string {
	r.files = append(r.files, name)
	return filepath.Join(r.Dir, name)
}

// WriteJSON writes v as indented JSON.
func (r *Run) WriteJSON(name string, v any) error {
	b, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return err
	}
	return os.WriteFile(r.Path(name), append(b, '\n'), 0o644)
}

// WriteTimeline writes the per-second counts as CSV.
func (r *Run) WriteTimeline(name string, tl []Second) error {
	f, err := os.Create(r.Path(name))
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"second", "scheduled", "attempted", "shed", "accepted", "rejected", "throttled", "unavailable", "unknown"})
	for _, s := range tl {
		row := []int64{int64(s.Second), s.Scheduled, s.Attempted, s.Shed, s.Accepted, s.Rejected, s.Throttled, s.Unavailable, s.Unknown}
		rec := make([]string, len(row))
		for i, v := range row {
			rec[i] = strconv.FormatInt(v, 10)
		}
		_ = w.Write(rec)
	}
	w.Flush()
	if err := w.Error(); err != nil {
		f.Close()
		return err
	}
	return f.Close()
}

// Finish writes manifest.json listing the files written.
func (r *Run) Finish(m Manifest) error {
	m.Files = append(append([]string{}, r.files...), "manifest.json")
	return r.WriteJSON("manifest.json", m)
}
