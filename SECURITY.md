# Security policy

StreamForge is a portfolio / reference project and has not been audited for production use.

## Reporting

Please report suspected vulnerabilities privately via GitHub's "Report a vulnerability"
(security advisories) on this repository rather than opening a public issue.

## Practices

- No secrets in the repository. Example configuration uses placeholders only; real values are
  injected via environment variables or mounted files.
- Secret scanning (gitleaks) and Go vulnerability scanning (govulncheck) run in the local gate
  (`scripts/check.sh`) and in the Jenkins pipeline.
- Local services bind to loopback; debug/pprof endpoints are disabled by default and admin-only.
- All test data is synthetic.

The threat model is in [docs/security/threat-model.md](docs/security/threat-model.md).
