#!/usr/bin/env bash
# Download the PostgreSQL 16.15.1 bundle and the embedded-postgres supervisor
# into .cache/postgres, then start and stop one instance (smoke check).
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$ROOT"
go run ./cmd/devenv warm "$@"
