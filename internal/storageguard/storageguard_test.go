package storageguard

import (
	"os"
	"path/filepath"
	"testing"
)

func write(t *testing.T, p string, n int) {
	t.Helper()
	if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, make([]byte, n), 0o600); err != nil {
		t.Fatal(err)
	}
}

func TestStatusAndPlanClean(t *testing.T) {
	root := t.TempDir()
	write(t, filepath.Join(root, "results", "run1", "a.json"), 100)
	write(t, filepath.Join(root, "results", "run2", "b.json"), 50)
	write(t, filepath.Join(root, ".data", "pg", "x"), 10)
	areas := []Area{
		{Name: "results", RelPath: "results", Budget: 120, Cleanable: true},
		{Name: "data", RelPath: ".data", Budget: 1000},
		{Name: "absent", RelPath: "tmp", Budget: 1, Cleanable: true},
	}
	g, err := New(root, areas, 0)
	if err != nil {
		t.Fatal(err)
	}
	st, err := g.Status()
	if err != nil {
		t.Fatal(err)
	}
	if st.Areas[0].UsedBytes != 150 || !st.Areas[0].OverBudget || st.Areas[0].Files != 2 {
		t.Fatalf("results area = %+v", st.Areas[0])
	}
	if st.Areas[1].OverBudget || st.Areas[1].UsedBytes != 10 {
		t.Fatalf("data area = %+v", st.Areas[1])
	}
	if !st.Areas[2].Missing {
		t.Fatalf("expected missing tmp area")
	}
	plan, err := g.PlanClean()
	if err != nil {
		t.Fatal(err)
	}
	if len(plan) != 2 || plan[0].Path != "results/run1" || plan[0].Bytes != 100 {
		t.Fatalf("plan = %+v", plan)
	}
	// Planning is a dry run: nothing was removed.
	if _, err := os.Stat(filepath.Join(root, "results", "run1", "a.json")); err != nil {
		t.Fatal("dry run removed data")
	}
	removed, err := g.Clean(plan)
	if err != nil || removed != 150 {
		t.Fatalf("clean removed=%d err=%v", removed, err)
	}
	if _, err := os.Stat(filepath.Join(root, ".data", "pg", "x")); err != nil {
		t.Fatal("non-cleanable area touched")
	}
}

func TestRejectsEscapingAreas(t *testing.T) {
	root := t.TempDir()
	for _, rel := range []string{"..", "../x", ".", ""} {
		if _, err := New(root, []Area{{Name: "bad", RelPath: rel}}, 0); err == nil {
			t.Errorf("area %q accepted", rel)
		}
	}
	if _, err := New(root, []Area{{Name: "neg", RelPath: "a", Budget: -1}}, 0); err == nil {
		t.Error("negative budget accepted")
	}
}

func TestCleanRejectsEscapingPlan(t *testing.T) {
	root := t.TempDir()
	g, err := New(root, nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := g.Clean([]CleanCandidate{{Path: "../outside"}}); err == nil {
		t.Fatal("escaping clean path accepted")
	}
}

func TestPlanSkipsSymlinks(t *testing.T) {
	root := t.TempDir()
	outside := t.TempDir()
	write(t, filepath.Join(outside, "precious"), 10)
	write(t, filepath.Join(root, "results", "keep"), 1)
	if err := os.Symlink(outside, filepath.Join(root, "results", "link")); err != nil {
		t.Skipf("symlinks unavailable: %v", err)
	}
	g, err := New(root, []Area{{Name: "results", RelPath: "results", Cleanable: true}}, 0)
	if err != nil {
		t.Fatal(err)
	}
	plan, err := g.PlanClean()
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range plan {
		if c.Path == "results/link" {
			t.Fatal("symlink planned for removal")
		}
	}
}
