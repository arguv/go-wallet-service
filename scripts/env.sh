#!/usr/bin/env bash
# Project-local Go environment. Source from any shell or script:
#   source scripts/env.sh
# Nothing is installed or cached outside the repository (.cache/, .tmp/).
if [ -n "${BASH_SOURCE[0]:-}" ]; then
  _wallet_env_src="${BASH_SOURCE[0]}"
else
  _wallet_env_src="${(%):-%x}" # zsh
fi
ROOT="$(cd "$(dirname "$_wallet_env_src")/.." && pwd)"
unset _wallet_env_src
export ROOT
export GOPATH="$ROOT/.cache/go" GOMODCACHE="$ROOT/.cache/go/mod" GOBIN="$ROOT/.cache/bin"
export GOCACHE="$ROOT/.cache/go-build" GOLANGCI_LINT_CACHE="$ROOT/.cache/golangci-lint" BUF_CACHE_DIR="$ROOT/.cache/buf"
export GOTOOLCHAIN=local GOFLAGS=-modcacherw CGO_ENABLED=1
export GOTMPDIR="$ROOT/.tmp/go"
case ":$PATH:" in
  *":$GOBIN:"*) ;;
  *) export PATH="$GOBIN:$PATH" ;;
esac
mkdir -p "$ROOT/.cache/bin" "$ROOT/.cache/postgres" "$ROOT/.tmp/postgres" "$ROOT/.tmp/go"
