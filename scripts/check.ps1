# PowerShell equivalent of scripts/check.sh for hosts without bash.
# Usage: powershell -File scripts/check.ps1 [-Quick]
param([switch]$Quick)
$ErrorActionPreference = 'Stop'
Set-Location (Join-Path $PSScriptRoot '..')
$root = (Get-Location).Path
if ($env:SF_GOROOT) { $env:PATH = "$env:SF_GOROOT\bin;$env:PATH" }
elseif (Test-Path "$HOME\sdk\go1.27.4\go\bin\go.exe") { $env:PATH = "$HOME\sdk\go1.27.4\go\bin;$env:PATH" }
$env:GOTOOLCHAIN = 'local'
$env:GOCACHE = "$root\.cache\go-build"
$env:GOMODCACHE = "$root\.cache\gomod"
function Step($m) { Write-Host "`n==> $m" }
function Exec([scriptblock]$b) { & $b; if ($LASTEXITCODE -ne 0) { throw "failed: $b" } }
Step 'gofmt'; $u = gofmt -l (git ls-files '*.go'); if ($u) { $u; throw 'unformatted files' }
Step 'go mod tidy -diff'; Exec { go mod tidy -diff }
Step 'go vet'; Exec { go vet ./... }
Step 'staticcheck'; Exec { go tool -modfile=tools/go.mod staticcheck ./... }
Step 'build'; Exec { go build ./... }
Step 'unit tests'; Exec { go test -count=1 ./... }
if (-not $Quick) {
  Step 'govulncheck'; Exec { go tool -modfile=tools/go.mod govulncheck ./... }
  Step 'gitleaks'; Exec { go tool -modfile=tools/go.mod gitleaks dir . --no-banner --redact --config .gitleaks.toml }
}
Step 'all required local checks passed'
