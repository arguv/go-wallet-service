// Command devenv starts a local development environment (embedded PostgreSQL 16
// + miniredis on loopback). Dev-only; not part of the ./cmd/wallet build graph.
//
//	go run ./cmd/devenv warm
//	go run ./cmd/devenv up [-seed] [-persist]
//	go run ./cmd/devenv run [-seed] -- go run ./cmd/wallet serve
package main

import (
	"context"
	"log/slog"
	"os"

	"github.com/arguv/go-wallet-service/internal/logx"
	"github.com/arguv/go-wallet-service/internal/seed"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/testsupport/devenv"
)

func main() {
	log := logx.New(os.Stderr, slog.LevelInfo)
	devenv.Migrate = func(ctx context.Context, ownerDSN string) error { return postgres.Migrate(ctx, ownerDSN, log) }
	devenv.Seed = func(ctx context.Context, appDSN string) error { return seed.Run(ctx, appDSN, log) }
	os.Exit(devenv.Main(os.Args[1:], os.Stdout, os.Stderr))
}
