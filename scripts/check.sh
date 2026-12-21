#!/usr/bin/env bash
# Full local gate set (architecture §17); the future CI runs the same steps.
# Usage: scripts/check.sh [--fast]   (--fast skips fuzzing)
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$ROOT"

FAST=0
[ "${1:-}" = "--fast" ] && FAST=1
FAILED=()

step() { # step <name> <command...>
  local name="$1"; shift
  echo "==> $name"
  if "$@"; then echo "PASS: $name"; else echo "FAIL: $name"; FAILED+=("$name"); fi
}

gofmt_clean() {
  local out
  out="$(gofmt -l cmd internal migrations test 2>&1)"
  [ -z "$out" ] || { echo "$out"; return 1; }
}

gen_current() {
  local tmp="$ROOT/.tmp/gencheck"
  rm -rf "$tmp" && mkdir -p "$tmp"
  buf generate --template buf.gen.yaml -o "$tmp" || return 1
  diff -r gen "$tmp/gen" || return 1
  if compgen -G "internal/store/postgres/queries/*.sql" >/dev/null && compgen -G "migrations/*.sql" >/dev/null; then
    sqlc diff || return 1
  else
    echo "sqlc diff skipped: no queries/migrations yet"
  fi
}

fuzz_all() {
  local rc=0 spec pkg name
  for spec in internal/domain:FuzzParseAmount internal/transport/rest:FuzzDecodeTransfer \
              internal/transport/rest:FuzzDecodeDeposit internal/app:FuzzFingerprint; do
    pkg="${spec%%:*}"; name="${spec##*:}"
    if ! grep -rqs "func ${name}(" "$pkg"; then echo "missing fuzz target $name in $pkg"; rc=1; continue; fi
    go test -run='^$' -fuzz="^${name}\$" -fuzztime=10s "./$pkg" || rc=1
  done
  return $rc
}

prod_deps_clean() {
  local bad
  bad="$(go list -deps ./cmd/wallet | grep -E 'embedded-postgres|miniredis|gopher-lua|kin-openapi|internal/testsupport')"
  [ -z "$bad" ] || { echo "$bad"; return 1; }
}

step "go mod verify"          go mod verify
step "gofmt"                  gofmt_clean
step "go build"               go build ./...
step "go vet"                 go vet ./...
step "golangci-lint"          golangci-lint run ./...
step "buf lint"               buf lint
step "generated code current" gen_current
step "go test -race"          go test -race -count=1 ./...
if [ "$FAST" = 0 ]; then step "fuzz (10s each)" fuzz_all; fi
step "production deps clean"  prod_deps_clean
step "build bin/wallet"       go build -o bin/wallet ./cmd/wallet

if [ "${#FAILED[@]}" -ne 0 ]; then
  echo "CHECK FAILED: ${FAILED[*]}"
  exit 1
fi
echo "CHECK PASSED"
