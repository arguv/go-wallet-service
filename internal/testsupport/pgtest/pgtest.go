package pgtest

import (
	"context"
	"fmt"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

// MigrateTemplate migrates the template database as the owner role. The
// Engineer wires it to store/postgres.Migrate (architecture §16.2 step 5).
// Nil leaves the template empty (environment smoke tests only).
var MigrateTemplate func(ctx context.Context, ownerDSN string) error

// AfterTest runs before each test database is dropped; the Engineer wires it
// to postgres.Reconcile (R-T-7). Nil skips it.
var AfterTest func(t testing.TB, d *DB)

var (
	mu       sync.Mutex
	instance *Instance
)

// Main starts one disposable instance for the package, bootstraps roles and
// the template database, runs the tests and stops the instance. Call it from
// TestMain: func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }.
func Main(m *testing.M) int {
	// StartContext binds the server lifetime to its context, so the instance
	// gets context.Background() (closed explicitly below); only bootstrap
	// steps run under the setup deadline.
	inst, err := setup(context.Background(), 10*time.Minute)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pgtest:", err)
		if inst != nil {
			_ = inst.Close()
		}
		return 1
	}
	mu.Lock()
	instance = inst
	mu.Unlock()
	code := m.Run()
	if err := inst.Close(); err != nil {
		fmt.Fprintln(os.Stderr, "pgtest: close:", err)
		if code == 0 {
			code = 1
		}
	}
	return code
}

func setup(lifetime context.Context, timeout time.Duration) (*Instance, error) {
	opts := Options{}
	if os.Getenv("PGTEST_LOG") != "" {
		opts.Logger = os.Stderr // stream server log when debugging
	}
	inst, err := Start(lifetime, opts)
	if err != nil {
		return nil, err
	}
	ctx, cancel := context.WithTimeout(lifetime, timeout)
	defer cancel()
	if err := inst.Bootstrap(ctx); err != nil {
		return inst, err
	}
	if err := inst.CreateDatabase(ctx, TemplateDB, ""); err != nil {
		return inst, err
	}
	if MigrateTemplate != nil {
		if err := MigrateTemplate(ctx, inst.OwnerDSN(TemplateDB)); err != nil {
			return inst, fmt.Errorf("migrate template: %w", err)
		}
	}
	conn, err := pgx.Connect(ctx, inst.SuperDSN)
	if err != nil {
		return inst, err
	}
	defer func() { _ = conn.Close(context.WithoutCancel(ctx)) }()
	if _, err := conn.Exec(ctx, "ALTER DATABASE "+pgx.Identifier{TemplateDB}.Sanitize()+" WITH IS_TEMPLATE true ALLOW_CONNECTIONS false"); err != nil {
		return inst, fmt.Errorf("mark template: %w", err)
	}
	return inst, nil
}

// Current returns the package instance started by Main.
func Current(t testing.TB) *Instance {
	t.Helper()
	mu.Lock()
	defer mu.Unlock()
	if instance == nil {
		t.Fatal("pgtest: no instance; call pgtest.Main from TestMain")
	}
	return instance
}

// DB is one disposable clone of the template database.
type DB struct {
	Name     string
	AppDSN   string
	OwnerDSN string
	SuperDSN string
	App      *pgxpool.Pool
	Owner    *pgxpool.Pool
	// SkipReconcile disables the after-test reconcile for tests that corrupt
	// the ledger on purpose (reconcile detection tests).
	SkipReconcile bool
}

func (d *DB) superConn(t testing.TB) *pgx.Conn {
	t.Helper()
	conn, err := pgx.Connect(context.Background(), d.SuperDSN)
	if err != nil {
		t.Fatal(err)
	}
	var db string
	if err := conn.QueryRow(context.Background(), "SELECT current_database()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	if err := GuardTestName(db); err != nil {
		_ = conn.Close(context.Background())
		t.Fatal(err)
	}
	return conn
}

// SuperConn opens a superuser connection to the clone (fault injection).
func (d *DB) SuperConn(t testing.TB) *pgx.Conn {
	t.Helper()
	c := d.superConn(t)
	t.Cleanup(func() { _ = c.Close(context.Background()) })
	return c
}

// NewDB clones the template into a fresh *_test database, opens app and owner
// pools (MaxConns 10) and registers cleanup: AfterTest, close pools, drop.
func NewDB(t testing.TB) *DB {
	t.Helper()
	inst := Current(t)
	name := "wallet_" + RandomHex(4) + "_test"
	if err := GuardTestName(name); err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	if err := inst.CreateDatabase(ctx, name, TemplateDB); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := inst.DropDatabase(context.Background(), name, false); err != nil {
			t.Errorf("pgtest: %v", err)
		}
	})
	d := &DB{Name: name, AppDSN: inst.AppDSN(name), OwnerDSN: inst.OwnerDSN(name), SuperDSN: inst.SuperDSNFor(name)}
	d.App = openPool(t, d.AppDSN)
	d.Owner = openPool(t, d.OwnerDSN)
	if AfterTest != nil {
		t.Cleanup(func() { AfterTest(t, d) })
	}
	return d
}

func openPool(t testing.TB, dsn string) *pgxpool.Pool {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil {
		t.Fatal(err)
	}
	cfg.MaxConns = 10
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	var db string
	if err := p.QueryRow(context.Background(), "SELECT current_database()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	if err := GuardTestName(db); err != nil {
		t.Fatal(err)
	}
	return p
}
