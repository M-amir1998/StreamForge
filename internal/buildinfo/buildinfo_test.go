package buildinfo

import (
	"runtime/debug"
	"testing"
)

func TestRevisionSources(t *testing.T) {
	vcs := []debug.BuildSetting{{Key: "vcs.revision", Value: "abc"}, {Key: "vcs.modified", Value: "true"}}
	for _, tc := range []struct {
		name      string
		settings  []debug.BuildSetting
		linked    string
		wantRev   string
		wantDirty bool
	}{
		{"VCS information wins", vcs, "linked", "abc", true},
		{"linked revision", nil, "def", "def", false},
		{"linked revision of a modified tree", nil, "def-dirty", "def", true},
		{"nothing known", nil, "", "unknown", false},
	} {
		got := get(Info{}, tc.settings, tc.linked)
		if got.Revision != tc.wantRev || got.Dirty != tc.wantDirty {
			t.Errorf("%s: revision %q dirty %v, want %q %v", tc.name, got.Revision, got.Dirty, tc.wantRev, tc.wantDirty)
		}
	}
}
