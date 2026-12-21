#!/usr/bin/env bash
# End-to-end acceptance suite against a running `wallet serve` (QA Automation).
# Builds bin/wallet and the dev launcher, then runs test/e2e (build tag e2e):
# devenv provides a disposable embedded PostgreSQL 16; the suite runs
# `wallet migrate`, `seed`, `serve` (loopback, random ports), `prune` and
# `reconcile` as real processes and drives REST over HTTP and gRPC with grpc-go.
# Usage: scripts/e2e.sh [extra go test flags, e.g. -count=2 -run TestE2E/Health]
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$ROOT"

mkdir -p .tmp/e2e/logs
rm -f .tmp/e2e/logs/*.log
go build -o bin/wallet ./cmd/wallet
go build -o .tmp/e2e/devenv ./cmd/devenv

status=0
E2E_WALLET_BIN="$ROOT/bin/wallet" E2E_DEVENV_BIN="$ROOT/.tmp/e2e/devenv" E2E_LOG_DIR="$ROOT/.tmp/e2e/logs" \
  go test -tags e2e -count=1 -timeout 10m -v ./test/e2e/ "$@" || status=$?

# Leak check: no embedded PostgreSQL or wallet process from this tree may survive.
if pgrep -f "$ROOT/.tmp/postgres" >/dev/null || pgrep -f "$ROOT/bin/wallet serve" >/dev/null; then
  echo "e2e: FAIL: leftover processes:"; pgrep -fl "$ROOT/.tmp/postgres|$ROOT/bin/wallet" || true
  status=1
else
  echo "e2e: no leftover postgres/wallet processes"
fi
exit "$status"
