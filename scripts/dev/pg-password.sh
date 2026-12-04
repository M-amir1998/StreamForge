#!/usr/bin/env bash
# Generates the local PostgreSQL password file used as a compose secret and by
# StreamForge (SF_POSTGRES_PASSWORD_FILE). The file lives under tmp/, which is
# gitignored. An existing file is kept. The password is never printed.
set -euo pipefail
cd "$(dirname "$0")/../.."
f="${SF_POSTGRES_PASSWORD_FILE:-tmp/pg-password}"
if [[ -s "$f" ]]; then
  exit 0
fi
mkdir -p "$(dirname "$f")"
umask 077
# 32 random bytes, hex-encoded (no characters that need quoting).
od -An -tx1 -N32 /dev/urandom | tr -d ' \n' >"$f"
echo "wrote $f"
