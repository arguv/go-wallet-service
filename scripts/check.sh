#!/usr/bin/env bash
# Full local gate set (architecture §17). CI (.github/workflows/ci.yml) runs
# the same gates by id, so this file is the single definition of each gate.
# Usage: scripts/check.sh [--fast] [gate-id...]
#   no ids   run every gate (--fast skips fuzz)
#   ids      run only those gates, in the fixed order below
# Gate ids: mod-verify gofmt build vet lint buf-lint generated test fuzz prod-deps binary
set -uo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$ROOT"

ALL_IDS=" mod-verify gofmt build vet lint buf-lint generated test fuzz prod-deps binary "
FAST=0
ONLY=""
for arg in "$@"; do
  case "$arg" in
    --fast) FAST=1 ;;
    -*) echo "check.sh: unknown flag $arg" >&2; exit 2 ;;
    *)
      case "$ALL_IDS" in
        *" $arg "*) ONLY="$ONLY $arg " ;;
        *) echo "check.sh: unknown gate '$arg' (known:$ALL_IDS)" >&2; exit 2 ;;
      esac ;;
  esac
done
FAILED=()

step() { # step <name> <command...>
  local name="$1"; shift
  echo "==> $name"
  if "$@"; then echo "PASS: $name"; else echo "FAIL: $name"; FAILED+=("$name"); fi
}

# gate <id> <name> <command...>: run the step if selected. With no ids every
# gate runs, except fuzz under --fast; a listed id always runs.
gate() {
  local id="$1"; shift
  if [ -n "$ONLY" ]; then
    case "$ONLY" in *" $id "*) ;; *) return 0 ;; esac
  elif [ "$id" = fuzz ] && [ "$FAST" = 1 ]; then
    return 0
  fi
  step "$@"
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

gate mod-verify "go mod verify"          go mod verify
gate gofmt      "gofmt"                  gofmt_clean
gate build      "go build"               go build ./...
gate vet        "go vet"                 go vet ./...
gate lint       "golangci-lint"          golangci-lint run ./...
gate buf-lint   "buf lint"               buf lint
gate generated  "generated code current" gen_current
gate test       "go test -race"          go test -race -count=1 ./...
gate fuzz       "fuzz (10s each)"        fuzz_all
gate prod-deps  "production deps clean"  prod_deps_clean
gate binary     "build bin/wallet"       go build -o bin/wallet ./cmd/wallet

if [ "${#FAILED[@]}" -ne 0 ]; then
  echo "CHECK FAILED: ${FAILED[*]}"
  exit 1
fi
echo "CHECK PASSED"
