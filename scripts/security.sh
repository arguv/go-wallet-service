#!/usr/bin/env bash
# Security stage scans (project-local tools from scripts/tools.sh).
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$ROOT"
rc=0
echo "==> govulncheck";  govulncheck ./... || rc=1
echo "==> gosec";        gosec -exclude-dir=.cache -exclude-dir=.tmp -exclude-generated ./... || rc=1
echo "==> gitleaks";     gitleaks dir . --redact --config .gitleaks.toml || rc=1
exit $rc
