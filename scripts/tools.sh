#!/usr/bin/env bash
# Install pinned developer tools into work/.cache/bin (never globally).
# Versions are pinned by architecture §2; record changes in description/04_environment.md.
set -euo pipefail
source "$(dirname "${BASH_SOURCE[0]}")/env.sh"
cd "$ROOT"

TOOLS=(
  "github.com/sqlc-dev/sqlc/cmd/sqlc@v1.31.1"
  "github.com/bufbuild/buf/cmd/buf@v1.76.0"
  "google.golang.org/protobuf/cmd/protoc-gen-go@v1.36.12"
  "google.golang.org/grpc/cmd/protoc-gen-go-grpc@v1.6.2"
  "github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0"
  "golang.org/x/vuln/cmd/govulncheck@v1.11.0"
  "github.com/securego/gosec/v2/cmd/gosec@v2.30.0"
  "github.com/zricethezav/gitleaks/v8@v8.30.1"
)

only="${1:-}"
for t in "${TOOLS[@]}"; do
  if [ -n "$only" ] && [[ "$t" != *"$only"* ]]; then continue; fi
  echo "==> go install $t"
  # Each tool resolves its own dependency graph (module mode, outside our go.mod).
  (cd "$ROOT/.tmp" && GOFLAGS=-modcacherw go install "$t")
done

echo "==> installed versions"
"$GOBIN/sqlc" version || true
"$GOBIN/buf" --version || true
"$GOBIN/protoc-gen-go" --version || true
"$GOBIN/protoc-gen-go-grpc" --version || true
"$GOBIN/golangci-lint" version || true
"$GOBIN/govulncheck" -version || true
"$GOBIN/gosec" -version || true
"$GOBIN/gitleaks" version || true
