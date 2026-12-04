package main

import (
	"bytes"
	"context"
	"strings"
	"testing"
)

func TestRunUnknownCommand(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"nope"}, &out, &errb); code != 2 {
		t.Fatalf("exit=%d", code)
	}
	if !strings.Contains(errb.String(), "unknown command") {
		t.Fatalf("stderr=%q", errb.String())
	}
}

func TestRunVersionJSON(t *testing.T) {
	var out, errb bytes.Buffer
	if code := run(context.Background(), []string{"version", "-json"}, &out, &errb); code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, errb.String())
	}
	if !strings.Contains(out.String(), `"go_version"`) {
		t.Fatalf("out=%q", out.String())
	}
}

func TestStorageCleanDefaultsToDryRun(t *testing.T) {
	var out, errb bytes.Buffer
	dir := t.TempDir()
	if code := run(context.Background(), []string{"storage", "clean", "-root", dir, "-reserve-gib", "0"}, &out, &errb); code != 0 {
		t.Fatalf("exit=%d stderr=%s", code, errb.String())
	}
	if !strings.Contains(out.String(), "dry run") {
		t.Fatalf("out=%q", out.String())
	}
}

func TestHuman(t *testing.T) {
	cases := map[int64]string{0: "0B", 1023: "1023B", 1024: "1.0KiB", 3 << 30: "3.0GiB", -2048: "-2.0KiB"}
	for in, want := range cases {
		if got := human(in); got != want {
			t.Errorf("human(%d)=%q want %q", in, got, want)
		}
	}
}
