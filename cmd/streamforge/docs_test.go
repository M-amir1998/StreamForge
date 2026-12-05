package main

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The runbooks and the SLO page cite only commands this CLI implements.
func TestOperatorDocsCiteExistingCommands(t *testing.T) {
	files, _ := filepath.Glob(filepath.Join("..", "..", "docs", "runbooks", "*.md"))
	files = append(files, filepath.Join("..", "..", "docs", "architecture", "slo.md"))
	cite := regexp.MustCompile("`streamforge ([a-z-]+)(?: ([a-z][a-z-]*))?")
	word := regexp.MustCompile(`[a-z][a-z-]*`)
	cmds := commands()
	n := 0
	for _, f := range files {
		b, err := os.ReadFile(f)
		if err != nil {
			t.Fatal(err)
		}
		for _, m := range cite.FindAllStringSubmatch(string(b), -1) {
			n++
			c, ok := cmds[m[1]]
			if !ok {
				t.Errorf("%s cites streamforge %s, which does not exist", filepath.Base(f), m[1])
				continue
			}
			if m[2] != "" && !strings.Contains(" "+strings.Join(word.FindAllString(c.summary, -1), " ")+" ", " "+m[2]+" ") {
				t.Errorf("%s cites streamforge %s %s; usage: %s", filepath.Base(f), m[1], m[2], c.summary)
			}
		}
	}
	if n < 10 {
		t.Fatalf("only %d citations found", n)
	}
}
