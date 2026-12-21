package main

import (
	"context"
	"flag"
	"fmt"
	"time"

	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

// cmdPrune compacts idempotency records older than the retention into
// tombstones (never deletes). Intended for an external hourly scheduler.
func cmdPrune(ctx context.Context, e env, args []string) int {
	fs := flag.NewFlagSet("prune", flag.ContinueOnError)
	fs.SetOutput(e.stderr)
	older := fs.Duration("older-than", e.cfg.IdempotencyRetention, "compact records completed before now minus this")
	batch := fs.Int("batch", 1000, "rows per compaction batch")
	dry := fs.Bool("dry-run", false, "only count eligible records")
	if err := fs.Parse(args); err != nil {
		return exitUsageCfg
	}
	if *older < time.Hour || *batch < 1 || *batch > 100000 {
		_, _ = fmt.Fprintln(e.stderr, "wallet prune: -older-than must be ≥ 1h and -batch in [1, 100000]")
		return exitUsageCfg
	}
	pool, code := openAppPool(ctx, e, "prune")
	if pool == nil {
		return code
	}
	defer pool.Close()
	n, err := postgres.Prune(ctx, pool, postgres.PruneOptions{OlderThan: *older, Batch: *batch, DryRun: *dry})
	if err != nil {
		_, _ = fmt.Fprintln(e.stderr, "wallet prune:", err)
		return exitFailure // runtime failure, like migrate and seed; 2 is for usage/config only
	}
	e.log.InfoContext(ctx, "prune finished", "compacted", n, "dry_run", *dry, "older_than", older.String())
	return exitOK
}
