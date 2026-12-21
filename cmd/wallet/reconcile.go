package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"slices"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

func openAppPool(ctx context.Context, e env, name string) (*pgxpool.Pool, int) {
	if err := e.cfg.RequireDatabase(); err != nil {
		_, _ = fmt.Fprintf(e.stderr, "wallet %s: %v\n", name, err)
		return nil, exitUsageCfg
	}
	pool, err := postgres.NewPool(ctx, e.cfg.DatabaseURL, postgres.PoolOptions{MaxConns: 4, MinConns: 0})
	if err != nil {
		_, _ = fmt.Fprintf(e.stderr, "wallet %s: %v\n", name, err)
		return nil, exitUsageCfg
	}
	if err := postgres.CheckRestrictedRole(ctx, pool); err != nil {
		pool.Close()
		_, _ = fmt.Fprintf(e.stderr, "wallet %s: %v\n", name, err)
		return nil, exitUsageCfg
	}
	return pool, exitOK
}

// cmdReconcile runs every ledger check in one REPEATABLE READ snapshot.
// Exit 0 clean, 1 mismatch, 2 error.
func cmdReconcile(ctx context.Context, e env, args []string) int {
	fs := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	asJSON := fs.Bool("json", false, "print the report as JSON")
	if err := fs.Parse(args); err != nil {
		return exitUsageCfg
	}
	pool, code := openAppPool(ctx, e, "reconcile")
	if pool == nil {
		return code
	}
	defer pool.Close()
	rep, err := postgres.Reconcile(ctx, pool)
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet reconcile:", err)
		return exitUsageCfg
	}
	if *asJSON {
		b, _ := json.MarshalIndent(rep, "", "  ")
		_, _ = fmt.Fprintln(e.stdout, string(b))
	} else {
		for _, f := range rep.Findings {
			_, _ = fmt.Fprintf(e.stdout, "MISMATCH %s %s\n", f.Check, f.ID)
		}
		for _, cur := range slices.Sorted(maps.Keys(rep.SystemBalances)) { // stable order across runs
			_, _ = fmt.Fprintf(e.stdout, "system %s balance_minor=%d customers_minor=%d\n", cur, rep.SystemBalances[cur], rep.CustomerBalances[cur])
		}
		if rep.OK() {
			_, _ = fmt.Fprintln(e.stdout, "reconcile: OK")
		}
	}
	if !rep.OK() {
		return exitFailure
	}
	return exitOK
}
