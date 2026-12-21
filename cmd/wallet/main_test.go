package main

import (
	"bytes"
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
)

// The test binary may use test infrastructure; the production graph may not
// (deps_test.go checks `go list -deps .` without tests).
func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

func runCmd(t *testing.T, env map[string]string, args ...string) (int, string, string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	var out, errb bytes.Buffer
	code := run(ctx, args, &out, &errb, func(k string) string { return env[k] })
	return code, out.String(), errb.String()
}

// R-OPS-1: migrate / seed / reconcile / prune subcommands, exit codes and
// role checks, against a disposable database.
func TestSubcommands(t *testing.T) {
	db := pgtest.NewDB(t)
	env := map[string]string{"WALLET_DATABASE_URL": db.AppDSN, "WALLET_MIGRATE_DATABASE_URL": db.OwnerDSN, "WALLET_LOG_LEVEL": "error"}
	steps := []struct {
		args []string
		code int
		out  string
	}{
		{[]string{"migrate"}, 0, ""},
		{[]string{"migrate", "-status"}, 0, "00007 applied"},
		{[]string{"seed"}, 0, ""},
		{[]string{"seed"}, 0, ""},
		{[]string{"reconcile"}, 0, "reconcile: OK"},
		{[]string{"reconcile", "-json"}, 0, `"findings": []`},
		{[]string{"prune", "-dry-run"}, 0, ""},
		{[]string{"prune"}, 0, ""},
		{[]string{"prune", "-older-than", "30m"}, 2, ""},
		{[]string{"prune", "-batch", "0"}, 2, ""},
		{[]string{"reconcile", "-bogus"}, 2, ""},
	}
	for _, s := range steps {
		code, out, errOut := runCmd(t, env, s.args...)
		if code != s.code || !strings.Contains(out, s.out) {
			t.Fatalf("wallet %v: code=%d out=%q err=%q", s.args, code, out, errOut)
		}
	}
	// role separation
	if code, _, errOut := runCmd(t, map[string]string{"WALLET_MIGRATE_DATABASE_URL": db.AppDSN}, "migrate"); code != 1 || !strings.Contains(errOut, "restricted application role") {
		t.Fatalf("migrate as app: %d %s", code, errOut)
	}
	for _, sub := range []string{"reconcile", "prune", "seed"} {
		if code, _, errOut := runCmd(t, map[string]string{"WALLET_DATABASE_URL": db.OwnerDSN}, sub); code == 0 || !strings.Contains(errOut, "table owner") {
			t.Fatalf("%s as owner: %d %s", sub, code, errOut)
		}
		if code, _, errOut := runCmd(t, map[string]string{"WALLET_DATABASE_URL": db.SuperDSN}, sub); code == 0 || !strings.Contains(errOut, "superuser") {
			t.Fatalf("%s as superuser: %d %s", sub, code, errOut)
		}
	}
	// reconcile mismatch ⇒ exit 1
	db.SkipReconcile = true
	su := db.SuperConn(t)
	if _, err := su.Exec(context.Background(), "UPDATE wallets SET balance_minor = balance_minor + 1 WHERE id = '01J0SEEDB00000000000000840'"); err != nil {
		t.Fatal(err)
	}
	if code, out, _ := runCmd(t, env, "reconcile"); code != 1 || !strings.Contains(out, "MISMATCH wallet_balance_mismatch 01J0SEEDB00000000000000840") {
		t.Fatalf("reconcile mismatch: %d %s", code, out)
	}
	// reconcile prints the system balances in a stable (sorted) order
	_, out1, _ := runCmd(t, env, "reconcile")
	if i, j := strings.Index(out1, "system AMD"), strings.Index(out1, "system USD"); i < 0 || j < 0 || i > j {
		t.Fatalf("system balances not sorted: %s", out1)
	}
	// a runtime database failure in prune is exit 1, not the usage/config code 2
	if _, err := su.Exec(context.Background(), "REVOKE SELECT ON idempotency_records FROM wallet_app"); err != nil {
		t.Fatal(err)
	}
	if code, _, errOut := runCmd(t, env, "prune", "-dry-run"); code != exitFailure {
		t.Fatalf("prune with a failing query: code %d, want %d: %s", code, exitFailure, errOut)
	}
}

func TestUsageAndConfigErrors(t *testing.T) {
	cases := []struct {
		env  map[string]string
		args []string
		want string
	}{
		{nil, nil, "usage"},
		{nil, []string{"bogus"}, "usage"},
		{map[string]string{"WALLET_ENV": "staging", "WALLET_DB_MAX_CONNS": "0"}, []string{"migrate"}, "WALLET_DB_MAX_CONNS"},
		{nil, []string{"migrate"}, "WALLET_MIGRATE_DATABASE_URL: required"},
		{nil, []string{"reconcile"}, "WALLET_DATABASE_URL: required"},
		{nil, []string{"seed"}, "WALLET_DATABASE_URL: required"},
		{nil, []string{"prune"}, "WALLET_DATABASE_URL: required"},
		// R-ID-5: serve refuses non-loopback listeners before touching any dependency
		{map[string]string{"WALLET_REST_ADDR": "0.0.0.0:8080"}, []string{"serve"}, "refusing to start"},
		{map[string]string{"WALLET_GRPC_ADDR": ":9090"}, []string{"serve"}, "refusing to start"},
		{map[string]string{"WALLET_REST_ADDR": "[::]:0"}, []string{"serve"}, "refusing to start"},
		{map[string]string{"WALLET_REST_ADDR": "10.0.0.1:0"}, []string{"serve"}, "refusing to start"},
		{map[string]string{"WALLET_GRPC_ADDR": "example.com:80"}, []string{"serve"}, "refusing to start"},
		// the refusal happens before the database is even looked at
		{map[string]string{"WALLET_REST_ADDR": "0.0.0.0:0", "WALLET_DATABASE_URL": "postgres://u@203.0.113.1:1/x"}, []string{"serve"}, "refusing to start"},
		{nil, []string{"serve"}, "WALLET_DATABASE_URL: required"},
		{map[string]string{"WALLET_IDENTITY_MODE": "jwt"}, []string{"serve"}, "phase 8"},
	}
	for _, c := range cases {
		code, _, errOut := runCmd(t, c.env, c.args...)
		if code != 2 || !strings.Contains(errOut, c.want) {
			t.Errorf("%v %v: code=%d err=%q", c.env, c.args, code, errOut)
		}
	}
}
