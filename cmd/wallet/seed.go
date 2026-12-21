package main

import (
	"context"
	"flag"
	"fmt"

	"github.com/arguv/go-wallet-service/internal/seed"
)

// cmdSeed creates and funds the demo wallets (idempotent).
func cmdSeed(ctx context.Context, e env, args []string) int {
	fs := flag.NewFlagSet("seed", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	if err := fs.Parse(args); err != nil {
		return exitUsageCfg
	}
	if err := e.cfg.RequireDatabase(); err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet seed:", err)
		return exitUsageCfg
	}
	if err := seed.Run(ctx, e.cfg.DatabaseURL, e.log); err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet seed:", err)
		return exitFailure
	}
	return exitOK
}
