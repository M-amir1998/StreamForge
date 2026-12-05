package loadgen

import (
	"encoding/json"
	"os"
	"os/user"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestRunIDsAreValidAndUnique(t *testing.T) {
	now := time.Date(2026, 12, 5, 10, 15, 0, 0, time.FixedZone("x", 3600))
	a, b := NewRunID(now), NewRunID(now)
	if a == b || !ValidRunID(a) || !strings.HasPrefix(a, "20261205T091500Z-") {
		t.Fatalf("%q %q", a, b)
	}
	for _, bad := range []string{"", "../x", "20261205T091500Z-3FA2C1", "20261205T091500Z-3fa2c1/.."} {
		if ValidRunID(bad) {
			t.Fatalf("%q accepted", bad)
		}
	}
}

// Nothing identifying the machine or its user goes into run files.
func TestSystemInfoCarriesNoPrivateData(t *testing.T) {
	b, err := json.Marshal(HostSystem())
	if err != nil {
		t.Fatal(err)
	}
	s := strings.ToLower(string(b))
	var private []string
	if h, err := os.Hostname(); err == nil {
		private = append(private, h)
	}
	if u, err := user.Current(); err == nil {
		private = append(private, u.Username, filepath.Base(u.Username), u.HomeDir)
	}
	if wd, err := os.Getwd(); err == nil {
		private = append(private, wd)
	}
	for _, p := range private {
		if p = strings.ToLower(p); len(p) >= 3 && strings.Contains(s, p) {
			t.Fatalf("system info contains %q: %s", p, b)
		}
	}
}

func TestRunDirectoryAndManifest(t *testing.T) {
	root := t.TempDir()
	id := NewRunID(time.Now())
	r, err := CreateRun(root, id)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := CreateRun(root, id); err == nil {
		t.Fatal("an existing run directory was reused")
	}
	if _, err := CreateRun(root, "../escape"); err == nil {
		t.Fatal("invalid id accepted")
	}
	if err := r.WriteJSON("metrics.json", map[string]int{"a": 1}); err != nil {
		t.Fatal(err)
	}
	if err := r.WriteTimeline("metrics.csv", []Second{{Second: 0, Scheduled: 5, Attempted: 4, Shed: 1, Accepted: 4}}); err != nil {
		t.Fatal(err)
	}
	if err := r.Finish(Manifest{RunID: id, Kind: "load", Status: "completed"}); err != nil {
		t.Fatal(err)
	}
	var m Manifest
	b, _ := os.ReadFile(filepath.Join(root, id, "manifest.json"))
	if err := json.Unmarshal(b, &m); err != nil || strings.Join(m.Files, ",") != "metrics.json,metrics.csv,manifest.json" {
		t.Fatalf("%s %v", b, err)
	}
	csv, _ := os.ReadFile(filepath.Join(root, id, "metrics.csv"))
	if !strings.HasPrefix(string(csv), "second,scheduled") || !strings.Contains(string(csv), "0,5,4,1,4,0,0,0,0") {
		t.Fatalf("%s", csv)
	}
}
