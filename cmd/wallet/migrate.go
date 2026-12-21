package main

import (
	"context"
	"flag"
	"fmt"

	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

// cmdMigrate runs goose Up (or -status) as the owner role (WALLET_MIGRATE_DATABASE_URL).
func cmdMigrate(ctx context.Context, e env, args []string) int {
	fs := flag.NewFlagSet("migrate", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	status := fs.Bool("status", false, "print migration status instead of migrating")
	if err := fs.Parse(args); err != nil {
		return exitUsageCfg
	}
	if err := e.cfg.RequireMigrateDatabase(); err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet migrate:", err)
		return exitUsageCfg
	}
	if *status {
		st, err := postgres.Status(ctx, e.cfg.MigrateDatabaseURL)
		if err != nil {
			_, _ = fmt.Fprintln(e.stderr, "wallet migrate:", err)
			return exitFailure
		}
		for _, s := range st {
			state := "pending"
			if s.Applied {
				state = "applied"
			}
			_, _ = fmt.Fprintf(e.stdout, "%05d %-8s %s\n", s.Version, state, s.File)
		}
		return exitOK
	}
	if err := postgres.Migrate(ctx, e.cfg.MigrateDatabaseURL, e.log); err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet migrate:", err)
		return exitFailure
	}
	return exitOK
}
