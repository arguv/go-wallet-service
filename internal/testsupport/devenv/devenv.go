// Package devenv runs a local development environment: embedded PostgreSQL 16
// and miniredis on loopback (architecture §17.1). It is dev tooling, outside
// the production dependency graph; `wallet` connects to it only through its
// normal WALLET_* configuration.
package devenv

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"syscall"
	"time"

	"github.com/alicebob/miniredis/v2"

	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/workroot"
)

// DevDB is the development database name (not *_test: never used by tests).
const DevDB = "wallet_dev"

// Migrate and Seed are wired by the Engineer (store/postgres.Migrate and the
// seed use case). Nil means the step is skipped with a notice.
var (
	Migrate func(ctx context.Context, ownerDSN string) error
	Seed    func(ctx context.Context, appDSN string) error
)

// Main implements `go run ./cmd/devenv [warm|up|run -- cmd...]`.
func Main(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		_, _ = fmt.Fprintln(stderr, "usage: devenv <warm|up|run -- cmd...> [-seed] [-persist] [-redis-addr 127.0.0.1:0]")
		return 2
	}
	sub, rest := args[0], args[1:]
	fs := flag.NewFlagSet("devenv "+sub, flag.ContinueOnError)
	fs.SetOutput(stderr)
	seed := fs.Bool("seed", false, "seed demo wallets after migrating")
	persist := fs.Bool("persist", false, "keep data in .tmp/postgres-dev-data")
	redisAddr := fs.String("redis-addr", "127.0.0.1:0", "miniredis listen address (loopback)")
	verbose := fs.Bool("v", false, "stream PostgreSQL server log to stderr")
	if err := fs.Parse(rest); err != nil {
		return 2
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	var logw io.Writer
	if *verbose {
		logw = stderr
	}
	var err error
	switch sub {
	case "warm":
		err = warm(ctx, stdout, logw)
	case "up", "run":
		err = up(ctx, sub, fs.Args(), *seed, *persist, *redisAddr, stdout, stderr, logw)
	default:
		err = fmt.Errorf("unknown subcommand %q", sub)
	}
	if err != nil {
		_, _ = fmt.Fprintln(stderr, "devenv:", err)
		var ee *exec.ExitError
		if errors.As(err, &ee) {
			return ee.ExitCode()
		}
		return 1
	}
	return 0
}

// warm downloads the PostgreSQL bundle and supervisor into .cache/postgres,
// starts an instance once, checks it answers, and stops it.
func warm(ctx context.Context, stdout, logw io.Writer) error {
	start := time.Now()
	inst, err := pgtest.Start(context.WithoutCancel(ctx), pgtest.Options{Logger: logw})
	if err != nil {
		return err
	}
	defer func() { _ = inst.Close() }()
	if err := inst.Bootstrap(ctx); err != nil {
		return err
	}
	_, _ = fmt.Fprintf(stdout, "devenv warm: PostgreSQL %s ready on %s:%d in %s (binaries %s)\n",
		pgtest.Version, inst.Host, inst.Port, time.Since(start).Round(time.Millisecond), inst.Info.BinariesDir)
	return nil
}

func up(ctx context.Context, sub string, child []string, seed, persist bool, redisAddr string, stdout, stderr, logw io.Writer) error {
	root, err := workroot.Find()
	if err != nil {
		return err
	}
	if sub == "run" && len(child) == 0 {
		return errors.New("run needs a command after --")
	}
	opts := pgtest.Options{Logger: logw}
	if persist {
		dir, err := workroot.TmpDir(root, "postgres-dev-data")
		if err != nil {
			return err
		}
		opts.DataDir = dir
	}
	// Lifetime detached from the signal context: on Ctrl-C the child (e.g.
	// wallet serve) must drain against a live database before PG is closed.
	inst, err := pgtest.Start(context.WithoutCancel(ctx), opts)
	if err != nil {
		return err
	}
	defer func() { _ = inst.Close() }()
	if err := inst.Bootstrap(ctx); err != nil {
		return err
	}
	if err := inst.CreateDatabase(ctx, DevDB, ""); err != nil && !persist {
		return err
	}
	if Migrate != nil {
		if err := Migrate(ctx, inst.OwnerDSN(DevDB)); err != nil {
			return fmt.Errorf("migrate: %w", err)
		}
	} else {
		_, _ = fmt.Fprintln(stderr, "devenv: migrations not wired yet; run `wallet migrate` with WALLET_MIGRATE_DATABASE_URL")
	}
	if seed {
		if Seed == nil {
			_, _ = fmt.Fprintln(stderr, "devenv: seed not wired yet; run `wallet seed`")
		} else if err := Seed(ctx, inst.AppDSN(DevDB)); err != nil {
			return fmt.Errorf("seed: %w", err)
		}
	}
	mr := miniredis.NewMiniRedis()
	if err := mr.StartAddr(redisAddr); err != nil {
		return fmt.Errorf("miniredis: %w", err)
	}
	defer mr.Close()

	env := []string{
		"WALLET_DATABASE_URL=" + inst.AppDSN(DevDB),
		"WALLET_MIGRATE_DATABASE_URL=" + inst.OwnerDSN(DevDB),
		"WALLET_REDIS_URL=redis://" + mr.Addr() + "/0",
	}
	envFile := filepath.Join(root, ".tmp", "devenv.env")
	content := ""
	for _, e := range env {
		content += "export " + e + "\n"
	}
	if err := os.WriteFile(envFile, []byte(content), 0o600); err != nil {
		return err
	}
	defer func() { _ = os.Remove(envFile) }()
	_, _ = fmt.Fprintf(stdout, "devenv: PostgreSQL %s on %s:%d, miniredis on %s; environment in %s\n",
		pgtest.Version, inst.Host, inst.Port, mr.Addr(), envFile)

	if sub == "up" {
		_, _ = fmt.Fprintln(stdout, "devenv: press Ctrl-C to stop")
		<-ctx.Done()
		return nil
	}
	cmd := exec.CommandContext(ctx, child[0], child[1:]...) // #nosec G204 -- developer-supplied dev command
	cmd.Env = append(os.Environ(), env...)
	cmd.Stdin, cmd.Stdout, cmd.Stderr = os.Stdin, stdout, stderr
	cmd.Cancel = func() error { return cmd.Process.Signal(syscall.SIGTERM) }
	cmd.WaitDelay = 30 * time.Second
	return cmd.Run()
}
