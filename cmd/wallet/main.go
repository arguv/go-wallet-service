// Command wallet is the Wallet Service v2 binary: serve, migrate, reconcile,
// prune and seed (architecture §14). It must never import embedded-postgres,
// miniredis, kin-openapi or internal/testsupport (ENV-PG-8).
package main

import (
	"context"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"syscall"

	"github.com/arguv/go-wallet-service/internal/config"
	"github.com/arguv/go-wallet-service/internal/logx"
)

const usage = "usage: wallet <serve|migrate|reconcile|prune|seed> [flags]"

// Exit codes.
const (
	exitOK       = 0
	exitFailure  = 1 // runtime failure / reconcile mismatch
	exitUsageCfg = 2 // usage or configuration error
)

func main() {
	args := os.Args[1:]
	if len(args) > 0 && args[0] == "serve" {
		// serve handles SIGINT/SIGTERM itself (drain sequence; a second signal
		// skips the drain delay), so its context is never cancelled by signals.
		os.Exit(run(context.Background(), args, os.Stdout, os.Stderr, os.Getenv))
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	code := run(ctx, args, os.Stdout, os.Stderr, os.Getenv)
	stop()
	os.Exit(code)
}

type env struct {
	cfg    config.Config
	log    *slog.Logger
	stdout io.Writer
	stderr io.Writer
	// serve only (tests inject them; nil ⇒ real SIGINT/SIGTERM, no observer)
	signals <-chan os.Signal
	onEvent func(string)
}

// hooks are test-only overrides for `serve`.
type hooks struct {
	signals <-chan os.Signal
	onEvent func(string)
}

func run(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string) int {
	return runWith(ctx, args, stdout, stderr, getenv, hooks{})
}

func runWith(ctx context.Context, args []string, stdout, stderr io.Writer, getenv func(string) string, hk hooks) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, usage)
		return exitUsageCfg
	}
	cmd, rest := args[0], args[1:]
	switch cmd {
	case "serve", "migrate", "reconcile", "prune", "seed":
	default:
		_, _ = fmt.Fprintln(stderr, usage)
		return exitUsageCfg
	}
	cfg, err := config.Load(getenv)
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "wallet %s: invalid configuration:\n%v\n", cmd, err)
		return exitUsageCfg
	}
	level, _ := logx.ParseLevel(cfg.LogLevel)
	e := env{cfg: cfg, log: logx.New(stdout, level), stdout: stdout, stderr: stderr, signals: hk.signals, onEvent: hk.onEvent}
	switch cmd {
	case "migrate":
		return cmdMigrate(ctx, e, rest)
	case "reconcile":
		return cmdReconcile(ctx, e, rest)
	case "prune":
		return cmdPrune(ctx, e, rest)
	case "seed":
		return cmdSeed(ctx, e, rest)
	default:
		return cmdServe(ctx, e, rest)
	}
}
