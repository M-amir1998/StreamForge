// Package buildinfo exposes version metadata embedded by the Go toolchain.
//
// Version can be overridden at link time:
//
//	go build -ldflags "-X github.com/M-amir1998/StreamForge/internal/buildinfo.Version=v0.1.0"
//
// Otherwise the VCS revision recorded by `go build` is used.
package buildinfo

import (
	"runtime"
	"runtime/debug"
	"strings"
)

// Version is the release version; "dev" for untagged builds.
var Version = "dev"

// Revision is used when the binary carries no VCS information, as in a
// container build whose context has no .git directory:
//
//	go build -ldflags "-X github.com/M-amir1998/StreamForge/internal/buildinfo.Revision=$(git rev-parse HEAD)"
//
// A "-dirty" suffix marks a build from a modified working tree.
var Revision = ""

// Info is a snapshot of build metadata safe to print and record in run manifests.
type Info struct {
	Version   string `json:"version"`
	Revision  string `json:"revision"`
	Dirty     bool   `json:"dirty"`
	GoVersion string `json:"go_version"`
	OS        string `json:"os"`
	Arch      string `json:"arch"`
}

// Get returns build metadata for the running binary.
func Get() Info {
	info := Info{Version: Version, GoVersion: runtime.Version(), OS: runtime.GOOS, Arch: runtime.GOARCH}
	var settings []debug.BuildSetting
	if bi, ok := debug.ReadBuildInfo(); ok {
		settings = bi.Settings
	}
	return get(info, settings, Revision)
}

func get(info Info, settings []debug.BuildSetting, linked string) Info {
	for _, s := range settings {
		switch s.Key {
		case "vcs.revision":
			info.Revision = s.Value
		case "vcs.modified":
			info.Dirty = s.Value == "true"
		}
	}
	if info.Revision == "" {
		info.Revision, info.Dirty = strings.CutSuffix(linked, "-dirty")
	}
	if info.Revision == "" {
		info.Revision = "unknown"
	}
	return info
}
