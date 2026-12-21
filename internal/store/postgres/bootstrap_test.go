package postgres_test

import (
	"context"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/workroot"
)

// TestBootstrapScript runs deploy/postgres/bootstrap.sql with the bundled psql
// on a fresh PostgreSQL that has only the superuser, then migrates and checks
// that the roles and the database end up as docs/database.md describes.
func TestBootstrapScript(t *testing.T) {
	life, stop := context.WithCancel(context.Background())
	t.Cleanup(stop)
	inst, err := pgtest.Start(life, pgtest.Options{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = inst.Close() })

	root, err := workroot.Find()
	if err != nil {
		t.Fatal(err)
	}
	script := filepath.Join(root, "deploy", "postgres", "bootstrap.sql")
	psql := filepath.Join(inst.Info.BinariesDir, "bin", "psql")
	if _, err := os.Stat(psql); err != nil {
		t.Fatalf("psql not in the PostgreSQL bundle: %v", err)
	}
	const db = "wallet_bootstrap_test"
	run := func(vars ...string) (string, error) {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		args := []string{inst.SuperDSNFor("postgres"), "-X", "-q", "-f", script}
		for _, v := range vars {
			args = append(args, "-v", v)
		}
		out, err := exec.CommandContext(ctx, psql, args...).CombinedOutput() // #nosec G204 -- bundled psql, fixed script
		return string(out), err
	}
	ctx := ctxT(t)

	// Missing passwords are refused before anything is created.
	if out, err := run("db=" + db); err == nil || !strings.Contains(out, "owner_password") {
		t.Fatalf("bootstrap without passwords: err=%v out=%s", err, out)
	}
	super := connect(t, inst.SuperDSNFor("postgres"))
	if n := count(t, super, "SELECT count(*) FROM pg_roles WHERE rolname IN ('wallet_owner', 'wallet_app')"); n != 0 {
		t.Fatalf("roles created by a refused run: %d", n)
	}

	// First run: roles, database, lock-down.
	if out, err := run("db="+db, "owner_password=owner-1", "app_password=app-1"); err != nil {
		t.Fatalf("bootstrap: %v\n%s", err, out)
	}
	for _, r := range []string{"wallet_owner", "wallet_app"} {
		var isSuper, createdb, createrole, repl, bypass, login bool
		if err := super.QueryRow(ctx, "SELECT rolsuper, rolcreatedb, rolcreaterole, rolreplication, rolbypassrls, rolcanlogin FROM pg_roles WHERE rolname = $1", r).
			Scan(&isSuper, &createdb, &createrole, &repl, &bypass, &login); err != nil {
			t.Fatal(err)
		}
		if isSuper || createdb || createrole || repl || bypass || !login {
			t.Fatalf("%s attributes: super=%v createdb=%v createrole=%v replication=%v bypassrls=%v login=%v",
				r, isSuper, createdb, createrole, repl, bypass, login)
		}
	}
	if n := count(t, super, "SELECT count(*) FROM pg_database d JOIN pg_roles r ON r.oid = d.datdba WHERE d.datname = $1 AND r.rolname = 'wallet_owner'", db); n != 1 {
		t.Fatal("database missing or not owned by wallet_owner")
	}

	// migrate as the owner, then the app role passes the restricted-role check.
	ownerDSN := inst.DSN("wallet_owner", "owner-1", db)
	if err := postgres.Migrate(ctx, ownerDSN, nil); err != nil {
		t.Fatal(err)
	}
	app, err := postgres.NewPool(ctx, inst.DSN("wallet_app", "app-1", db), postgres.PoolOptions{MaxConns: 2})
	if err != nil {
		t.Fatal(err)
	}
	defer app.Close()
	if err := postgres.CheckRestrictedRole(ctx, app); err != nil {
		t.Fatalf("app role after bootstrap + migrate: %v", err)
	}
	if _, err := app.Exec(ctx, "CREATE TABLE intruder (i int)"); err == nil {
		t.Fatal("wallet_app could create a table in public")
	}
	if _, err := app.Exec(ctx, "INSERT INTO currencies (code, scale) VALUES ('GBP', 2)"); err == nil {
		t.Fatal("wallet_app could insert into currencies")
	}

	// Nobody else may connect to the database.
	if _, err := super.Exec(ctx, "CREATE ROLE outsider LOGIN PASSWORD 'x'"); err != nil {
		t.Fatal(err)
	}
	if c, err := pgx.Connect(ctx, inst.DSN("outsider", "x", db)); err == nil {
		_ = c.Close(ctx)
		t.Fatal("a role without CONNECT reached the database")
	}

	// Re-run: rotates passwords, strips a membership that would leak the
	// owner's rights to wallet_app, and keeps the migrated data.
	if _, err := super.Exec(ctx, "GRANT wallet_owner TO wallet_app"); err != nil {
		t.Fatal(err)
	}
	if out, err := run("db="+db, "owner_password=owner-2", "app_password=app-2"); err != nil {
		t.Fatalf("bootstrap re-run: %v\n%s", err, out)
	}
	if n := count(t, super, "SELECT count(*) FROM pg_auth_members m JOIN pg_roles u ON u.oid = m.member WHERE u.rolname = 'wallet_app'"); n != 0 {
		t.Fatalf("wallet_app still holds %d role memberships", n)
	}
	app2 := connect(t, inst.DSN("wallet_app", "app-2", db))
	if n := count(t, app2, "SELECT count(*) FROM currencies"); n != 4 {
		t.Fatalf("currencies after re-run = %d, want 4", n)
	}
	if err := postgres.Migrate(ctx, inst.DSN("wallet_owner", "owner-2", db), nil); err != nil {
		t.Fatalf("migrate after re-run: %v", err)
	}
}

func connect(t *testing.T, dsn string) *pgx.Conn {
	t.Helper()
	c, err := pgx.Connect(ctxT(t), dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

func count(t *testing.T, c *pgx.Conn, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := c.QueryRow(ctxT(t), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
