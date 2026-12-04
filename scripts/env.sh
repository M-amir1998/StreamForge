# shellcheck shell=bash
# Source this file to get a project-local Go environment:
#   source scripts/env.sh
# SF_GOROOT may point at any Go 1.27.x installation; by default the
# user-local SDK directory is used, then whatever `go` is on PATH.
_sf_root="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
if [ -n "${SF_GOROOT:-}" ]; then
  export PATH="$SF_GOROOT/bin:$PATH"
elif [ -x "$HOME/sdk/go1.27.4/go/bin/go" ] || [ -x "$HOME/sdk/go1.27.4/go/bin/go.exe" ]; then
  export PATH="$HOME/sdk/go1.27.4/go/bin:$PATH"
fi
export GOTOOLCHAIN=local
export GOCACHE="$_sf_root/.cache/go-build"
export GOMODCACHE="$_sf_root/.cache/gomod"
export GOFLAGS="${GOFLAGS:--mod=readonly}"
unset _sf_root
