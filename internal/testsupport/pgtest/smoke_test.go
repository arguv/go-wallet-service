package pgtest_test

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/workroot"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// TestSmokeEmbeddedPostgres proves the project-local PostgreSQL environment:
// PG 16.15 on an automatic loopback port, cache in .cache/postgres, runtime in
// .tmp/postgres, bootstrap roles, *_test clone, restricted app role.
func TestSmokeEmbeddedPostgres(t *testing.T) {
	ctx := context.Background()
	inst := pgtest.Current(t)
	root := workroot.MustFind()

	if inst.Port == 0 || inst.Port == 5432 {
		t.Fatalf("expected an automatically allocated port, got %d", inst.Port)
	}
	if inst.Host != "127.0.0.1" {
		t.Fatalf("expected loopback host, got %q", inst.Host)
	}
	if !strings.HasPrefix(inst.Info.WorkDir, filepath.Join(root, ".tmp", "postgres")+string(os.PathSeparator)) {
		t.Fatalf("work dir %q not under .tmp/postgres", inst.Info.WorkDir)
	}
	if !strings.HasPrefix(inst.Info.BinariesDir, filepath.Join(root, ".cache", "postgres")) {
		t.Fatalf("binaries dir %q not under .cache/postgres", inst.Info.BinariesDir)
	}
	if !strings.HasPrefix(inst.Info.DataDir, inst.Info.WorkDir) {
		t.Fatalf("data dir %q is not disposable (not under work dir %q)", inst.Info.DataDir, inst.Info.WorkDir)
	}

	db := pgtest.NewDB(t)
	var version, user, dbname string
	if err := db.App.QueryRow(ctx, "SELECT version(), current_user, current_database()").Scan(&version, &user, &dbname); err != nil {
		t.Fatal(err)
	}
	t.Logf("version(): %s", version)
	t.Logf("port=%d workdir=%s binaries=%s datadir=%s", inst.Port, inst.Info.WorkDir, inst.Info.BinariesDir, inst.Info.DataDir)
	if !strings.HasPrefix(version, "PostgreSQL 16.15") {
		t.Fatalf("unexpected server version %q", version)
	}
	if user != pgtest.AppRole || !strings.HasSuffix(dbname, "_test") {
		t.Fatalf("connected as %s to %s", user, dbname)
	}

	var super, createdb, createrole bool
	if err := db.Owner.QueryRow(ctx, "SELECT rolsuper, rolcreatedb, rolcreaterole FROM pg_roles WHERE rolname = $1", pgtest.AppRole).Scan(&super, &createdb, &createrole); err != nil {
		t.Fatal(err)
	}
	if super || createdb || createrole {
		t.Fatalf("app role too privileged: super=%v createdb=%v createrole=%v", super, createdb, createrole)
	}
	var owner, collate string
	if err := db.Owner.QueryRow(ctx, "SELECT pg_get_userbyid(datdba), datcollate FROM pg_database WHERE datname = current_database()").Scan(&owner, &collate); err != nil {
		t.Fatal(err)
	}
	if owner != pgtest.OwnerRole || collate != "C" {
		t.Fatalf("database owner=%s collate=%s", owner, collate)
	}
	// The app role must not be able to create objects in the public schema.
	if _, err := db.App.Exec(ctx, "CREATE TABLE smoke_should_fail (id int)"); err == nil {
		t.Fatal("app role could CREATE TABLE in public schema")
	}
}

func TestGuardTestName(t *testing.T) {
	cases := []struct {
		name string
		ok   bool
	}{
		{"wallet_abcd_test", true},
		{"wallet_dev", false},
		{"postgres", false},
		{"wallet_test_x", false},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			if err := pgtest.GuardTestName(tc.name); (err == nil) != tc.ok {
				t.Fatalf("GuardTestName(%q) err=%v want ok=%v", tc.name, err, tc.ok)
			}
		})
	}
}

// KillBackend terminates exactly the given server process (fault injection).
func TestKillBackend(t *testing.T) {
	d := pgtest.NewDB(t)
	ctx := context.Background()
	conn, err := d.App.Acquire(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Release()
	pid := conn.Conn().PgConn().PID()
	d.KillBackend(t, pid)
	if _, err := conn.Exec(ctx, "SELECT 1"); err == nil {
		t.Fatal("killed backend still answers")
	}
	var one int
	if err := d.App.QueryRow(ctx, "SELECT 1").Scan(&one); err != nil || one != 1 {
		t.Fatalf("pool did not recover: %v", err)
	}
}
