package pgtest

import (
	"context"
	"testing"

	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

// Default wiring (architecture §16.2): the template is migrated with the real
// migrations and every NewDB clone is reconciled before it is dropped (R-T-7).
// A TestMain may override either hook before calling Main.
func init() {
	MigrateTemplate = func(ctx context.Context, ownerDSN string) error {
		return postgres.Migrate(ctx, ownerDSN, nil)
	}
	AfterTest = func(t testing.TB, d *DB) {
		if d.SkipReconcile {
			return
		}
		rep, err := postgres.Reconcile(context.Background(), d.App)
		if err != nil {
			t.Errorf("pgtest: reconcile %s: %v", d.Name, err)
			return
		}
		for _, f := range rep.Findings {
			t.Errorf("pgtest: reconcile finding in %s: %s %s", d.Name, f.Check, f.ID)
		}
	}
}

// KillBackend terminates a server process (fault injection) as superuser.
func (d *DB) KillBackend(t testing.TB, pid uint32) {
	t.Helper()
	conn := d.superConn(t)
	defer func() { _ = conn.Close(context.Background()) }()
	var ok bool
	if err := conn.QueryRow(context.Background(), "SELECT pg_terminate_backend($1)", int64(pid)).Scan(&ok); err != nil {
		t.Fatalf("pgtest: kill backend %d: %v", pid, err)
	}
}

// ExpireLease moves a processing record's lease into the past (owner role).
func (d *DB) ExpireLease(t testing.TB, scope, key string) {
	t.Helper()
	d.guard(t)
	tag, err := d.Owner.Exec(context.Background(),
		"UPDATE idempotency_records SET lease_expires_at = now() - interval '1 second' WHERE scope = $1 AND idempotency_key = $2 AND status = 'processing'",
		scope, key)
	if err != nil {
		t.Fatalf("pgtest: expire lease: %v", err)
	}
	if tag.RowsAffected() != 1 {
		t.Fatalf("pgtest: expire lease: %d rows", tag.RowsAffected())
	}
}

func (d *DB) guard(t testing.TB) {
	t.Helper()
	var db string
	if err := d.Owner.QueryRow(context.Background(), "SELECT current_database()").Scan(&db); err != nil {
		t.Fatal(err)
	}
	if err := GuardTestName(db); err != nil {
		t.Fatal(err)
	}
}
