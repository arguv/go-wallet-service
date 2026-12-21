package postgres_test

import (
	"context"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

// ENV-PG-1: the embedded server is PostgreSQL 16.
func TestServerIsPostgres16(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	var v string
	if err := e.db.App.QueryRow(ctxT(t), "SHOW server_version").Scan(&v); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(v, "16.") {
		t.Fatalf("server_version = %s", v)
	}
}

// R-M-1 / architecture §5.1: the Go registry equals the currencies table.
func TestCurrencyRegistryMatchesTable(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	rows, err := e.db.App.Query(ctxT(t), "SELECT code, scale FROM currencies ORDER BY code")
	if err != nil {
		t.Fatal(err)
	}
	type cs struct {
		Code  string
		Scale int16
	}
	got, err := pgx.CollectRows(rows, pgx.RowToStructByPos[cs])
	if err != nil {
		t.Fatal(err)
	}
	want := domain.Currencies()
	if len(got) != len(want) {
		t.Fatalf("table %v registry %v", got, want)
	}
	for i, c := range want {
		if got[i].Code != string(c) || int(got[i].Scale) != c.Scale() {
			t.Errorf("row %d: table %v, registry %s/%d", i, got[i], c, c.Scale())
		}
	}
}

// R-F-3: migrations are idempotent, serialised by the advisory lock, and
// refused for the restricted application role.
func TestMigrateIdempotentConcurrentAndOwnerOnly(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	var wg sync.WaitGroup
	errs := make([]error, 3)
	for i := range errs {
		wg.Add(1)
		go func() { defer wg.Done(); errs[i] = postgres.Migrate(ctx, e.db.OwnerDSN, nil) }()
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("concurrent migrate %d: %v", i, err)
		}
	}
	st, err := postgres.Status(ctx, e.db.OwnerDSN)
	if err != nil {
		t.Fatal(err)
	}
	if len(st) != 7 {
		t.Fatalf("migrations = %d, want 7", len(st))
	}
	for _, s := range st {
		if !s.Applied {
			t.Errorf("migration %d not applied", s.Version)
		}
	}
	if err := postgres.Migrate(ctx, e.db.AppDSN, nil); err == nil || !strings.Contains(err.Error(), "restricted application role") {
		t.Fatalf("migrate as app role: %v", err)
	}
	if err := postgres.Migrate(ctx, "::not a url", nil); err == nil {
		t.Fatal("invalid DSN accepted")
	}
}

// R-DB-2: the app role cannot mutate ledger tables, read audit logs, touch the
// goose table or run DDL; it is not the table owner.
func TestAppRolePrivileges(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	e.deposit(t, w, domain.USD, 100)
	if err := postgres.CheckRestrictedRole(ctxT(t), e.db.App); err != nil {
		t.Fatalf("app role must pass the restricted-role check: %v", err)
	}
	if err := postgres.CheckRestrictedRole(ctxT(t), e.db.Owner); err == nil || !strings.Contains(err.Error(), "table owner") {
		t.Fatalf("owner role must fail the restricted-role check: %v", err)
	}
	// A superuser does not own the tables but bypasses every grant.
	super, err := postgres.NewPool(ctxT(t), e.db.SuperDSN, postgres.PoolOptions{MaxConns: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer super.Close()
	if err := postgres.CheckRestrictedRole(ctxT(t), super); err == nil || !strings.Contains(err.Error(), "superuser") {
		t.Fatalf("superuser must fail the restricted-role check: %v", err)
	}
	denied := []string{
		"UPDATE transactions SET reference = 'x'",
		"DELETE FROM transactions",
		"TRUNCATE transactions",
		"UPDATE ledger_entries SET amount_minor = 1",
		"DELETE FROM ledger_entries",
		"TRUNCATE ledger_entries",
		"UPDATE audit_logs SET operation = 'x'",
		"DELETE FROM audit_logs",
		"TRUNCATE audit_logs",
		"SELECT count(*) FROM audit_logs",
		"SELECT count(*) FROM goose_db_version",
		"UPDATE wallets SET status = 'frozen'",
		"UPDATE wallets SET owner_id = 'mallory'",
		"DELETE FROM wallets",
		"UPDATE currencies SET scale = 3",
		"CREATE TABLE evil (id int)",
		"CREATE INDEX evil_idx ON wallets (status)",
		"ALTER TABLE wallets DROP CONSTRAINT wallets_balance_ck",
	}
	for _, sql := range denied {
		_, err := e.db.App.Exec(ctxT(t), sql)
		if code := pgCode(err); code != "42501" {
			t.Errorf("%s as app role: err=%v code=%s, want 42501 permission denied", sql, err, code)
		}
	}
}

// R-DB-1: as the owner (who bypasses grants), append-only triggers still
// reject UPDATE/DELETE/TRUNCATE.
func TestAppendOnlyTriggersForOwner(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	e.deposit(t, w, domain.USD, 100)
	if _, err := e.db.Owner.Exec(ctxT(t), `INSERT INTO audit_logs (id, request_id, channel, operation, outcome) VALUES ($1, 'r', 'cli', 'x', 'succeeded')`, newID()); err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"UPDATE transactions SET reference = 'x'", "DELETE FROM transactions", "TRUNCATE transactions CASCADE",
		"UPDATE ledger_entries SET created_at = now()", "DELETE FROM ledger_entries", "TRUNCATE ledger_entries",
		"UPDATE audit_logs SET operation = 'y'", "DELETE FROM audit_logs", "TRUNCATE audit_logs",
		"DELETE FROM wallets WHERE owner_id = 'alice'", "TRUNCATE wallets CASCADE",
		"DELETE FROM currencies WHERE code = 'JPY'", "TRUNCATE currencies CASCADE", "TRUNCATE idempotency_records",
	} {
		_, err := e.db.Owner.Exec(ctxT(t), sql)
		if pgCode(err) != "42501" || !strings.Contains(err.Error(), "not allowed") {
			t.Errorf("%s as owner: %v", sql, err)
		}
	}
}

// R-DB-1: the deferred constraint trigger rejects an unbalanced transaction at
// COMMIT; through the unit of work this is ErrCommitRejected.
func TestDeferredBalanceTriggerAtCommit(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	owner := postgres.New(e.db.Owner, postgres.Options{})
	cases := map[string]func(ctx context.Context, tx ports.Tx, id domain.TransactionID, now time.Time) error{
		"single entry": func(ctx context.Context, tx ports.Tx, id domain.TransactionID, now time.Time) error {
			b := int64(5)
			return tx.Ledger().InsertEntries(ctx, []domain.Entry{{TransactionID: id, WalletID: w, Currency: domain.USD, AmountMinor: 5, BalanceAfterMinor: &b, CreatedAt: now}})
		},
		"sum not zero": func(ctx context.Context, tx ports.Tx, id domain.TransactionID, now time.Time) error {
			b := int64(5)
			return tx.Ledger().InsertEntries(ctx, []domain.Entry{
				{TransactionID: id, WalletID: domain.SystemWalletID(domain.USD), Currency: domain.USD, AmountMinor: -4, CreatedAt: now},
				{TransactionID: id, WalletID: w, Currency: domain.USD, AmountMinor: 5, BalanceAfterMinor: &b, CreatedAt: now}})
		},
		"credit sum differs from amount": func(ctx context.Context, tx ports.Tx, id domain.TransactionID, now time.Time) error {
			return tx.Ledger().InsertEntries(ctx, domain.Postings(id, domain.USD, 6, domain.SystemWalletID(domain.USD), nil, w, 6, now))
		},
		"no entries": func(context.Context, ports.Tx, domain.TransactionID, time.Time) error { return nil },
	}
	for name, entries := range cases {
		t.Run(name, func(t *testing.T) {
			id := domain.TransactionID(newID())
			err := owner.Do(ctxT(t), ports.TxOptions{Name: "unbalanced"}, func(ctx context.Context, tx ports.Tx) error {
				now := time.Now().UTC()
				if err := tx.Ledger().InsertTransaction(ctx, domain.Transaction{ID: id, Type: domain.TxDeposit, Currency: domain.USD, AmountMinor: 5,
					FromWalletID: domain.SystemWalletID(domain.USD), ToWalletID: w, InitiatedBy: "user:t", CreatedAt: now}); err != nil {
					return err
				}
				return entries(ctx, tx, id, now)
			})
			if !errorsIs(err, ports.ErrCommitRejected) || pgCode(err) != "23514" {
				t.Fatalf("got %v (code %s), want ErrCommitRejected 23514", err, pgCode(err))
			}
		})
	}
	if n := e.count(t, "SELECT count(*) FROM transactions"); n != 0 {
		t.Fatalf("unbalanced transactions committed: %d", n)
	}
}

// R-F-4 / R-DB-1: id checks, Option A and non-negative balances in the schema.
func TestSchemaConstraints(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	e.deposit(t, w, domain.USD, 10)
	ctx := ctxT(t)
	sys := string(domain.SystemWalletID(domain.USD))
	checks := []struct {
		name, sql string
		args      []any
	}{
		{"lowercase wallet id", "INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES ($1, 'bob', 'USD', 0)", []any{strings.ToLower(newID())}},
		{"wallet id with I", "INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES ('01J0000000000000000000000I', 'bob', 'USD', 0)", nil},
		{"short wallet id", "INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES ('01J000', 'bob', 'USD', 0)", nil},
		{"negative customer balance", "INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES ($1, 'bob', 'EUR', -1)", []any{newID()}},
		{"customer without balance", "INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES ($1, 'bob', 'EUR', NULL)", []any{newID()}},
		{"system with balance", "UPDATE wallets SET balance_minor = 0 WHERE id = $1", []any{sys}},
		{"bad owner id", "INSERT INTO wallets (id, owner_id, currency, balance_minor) VALUES ($1, 'a b', 'EUR', 0)", []any{newID()}},
		{"bad status", "UPDATE wallets SET status = 'weird' WHERE id = $1", []any{string(w)}},
		{"lowercase reference column", "INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at) VALUES ($1, 'deposit', 'USD', 1, lower($2), $3, 'user:x', now())", []any{newID(), sys, string(w)}},
		{"zero amount", "INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at) VALUES ($1, 'deposit', 'USD', 0, $2, $3, 'user:x', now())", []any{newID(), sys, string(w)}},
		{"same wallets", "INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at) VALUES ($1, 'transfer', 'USD', 1, $2, $2, 'user:x', now())", []any{newID(), string(w)}},
		{"bad idempotency scope", "INSERT INTO idempotency_records (scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at) VALUES ('admin:x', 'k', 'deposit', repeat('a', 64), 'processing', $1, now())", []any{newID()}},
		{"bad idempotency key", "INSERT INTO idempotency_records (scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at) VALUES ('user:x', 'a b', 'deposit', repeat('a', 64), 'processing', $1, now())", []any{newID()}},
		{"lowercase owner token", "INSERT INTO idempotency_records (scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at) VALUES ('user:x', 'k', 'deposit', repeat('a', 64), 'processing', lower($1), now())", []any{newID()}},
	}
	for _, c := range checks {
		_, err := e.db.Owner.Exec(ctx, c.sql, c.args...)
		if code := pgCode(err); code != "23514" && code != "23502" {
			t.Errorf("%s: err=%v code=%s, want check violation", c.name, err, code)
		}
	}
	// entry-level trigger: negative balance_after, system entry with balance_after, currency mismatch
	txID := newID()
	for name, sql := range map[string]string{
		"negative balance_after":             "INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at) VALUES ($1, $2, 'USD', -20, -10, now())",
		"customer entry without balance":     "INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at) VALUES ($1, $2, 'USD', 5, NULL, now())",
		"entry currency differs from wallet": "INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at) VALUES ($1, $2, 'EUR', 5, 15, now())",
	} {
		t.Run(name, func(t *testing.T) {
			conn, err := e.db.Owner.Acquire(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Release()
			tx, err := conn.Begin(ctx)
			if err != nil {
				t.Fatal(err)
			}
			defer func() { _ = tx.Rollback(ctx) }()
			if _, err := tx.Exec(ctx, "INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at) VALUES ($1, 'deposit', 'USD', 5, $2, $3, 'user:x', now())", txID, sys, string(w)); err != nil {
				t.Fatal(err)
			}
			_, err = tx.Exec(ctx, sql, txID, string(w))
			if pgCode(err) != "23514" {
				t.Fatalf("got %v", err)
			}
		})
	}
	sysEntry := func() error {
		tx, err := e.db.Owner.Begin(ctx)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback(ctx) }()
		if _, err := tx.Exec(ctx, "INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at) VALUES ($1, 'deposit', 'USD', 5, $2, $3, 'user:x', now())", txID, sys, string(w)); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, "INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at) VALUES ($1, $2, 'USD', -5, -5, now())", txID, sys)
		return err
	}
	if err := sysEntry(); pgCode(err) != "23514" {
		t.Fatalf("system entry with balance_after: %v", err)
	}
}

// R-DB-1 / R-ID-4: a terminal idempotency record is immutable except for
// compaction; it cannot be deleted; processing records can be released.
func TestIdempotencyGuardTriggers(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	idem := e.st.Idempotency()
	hash := strings.Repeat("ab", 32)
	tok := newID()
	if res, err := idem.Claim(ctx, ports.ClaimRequest{Scope: "user:alice", Key: "k1", Operation: "deposit", RequestHash: hash, OwnerToken: tok, Lease: time.Minute}); err != nil || !res.Won {
		t.Fatalf("claim: %+v %v", res, err)
	}
	err := e.st.Do(ctx, ports.TxOptions{Name: "complete"}, func(ctx context.Context, tx ports.Tx) error {
		return tx.Idempotency().Complete(ctx, "user:alice", "k1", tok, ports.StoredOutcome{Version: 1, Type: ports.OutcomeDepositRejected,
			Status: ports.StatusRejected, CommandID: newID(), ErrorCode: domain.CodeWalletNotFound, CompletedAt: time.Now().UTC()})
	})
	if err != nil {
		t.Fatal(err)
	}
	for _, sql := range []string{
		"UPDATE idempotency_records SET status = 'processing', completed_at = NULL, outcome_type = NULL, command_id = NULL",
		"UPDATE idempotency_records SET error_code = 'INSUFFICIENT_FUNDS'",
		"UPDATE idempotency_records SET owner_token = '" + newID() + "'",
		"UPDATE idempotency_records SET request_hash = repeat('cd', 32)",
		"UPDATE idempotency_records SET outcome_data = NULL, compacted_at = now(), error_code = 'INSUFFICIENT_FUNDS'",
		"DELETE FROM idempotency_records",
	} {
		_, err := e.db.App.Exec(ctx, sql)
		if pgCode(err) != "42501" {
			t.Errorf("%s: %v", sql, err)
		}
	}
	// the only allowed change: compaction
	tag, err := e.db.App.Exec(ctx, "UPDATE idempotency_records SET outcome_data = NULL, compacted_at = now()")
	if err != nil || tag.RowsAffected() != 1 {
		t.Fatalf("compaction: %v %v", tag, err)
	}
	if _, err := e.db.App.Exec(ctx, "UPDATE idempotency_records SET compacted_at = now()"); pgCode(err) != "42501" {
		t.Fatalf("second compaction must be refused: %v", err)
	}
	// release deletes only a processing record with the matching token
	tok2 := newID()
	if _, err := idem.Claim(ctx, ports.ClaimRequest{Scope: "user:alice", Key: "k2", Operation: "deposit", RequestHash: hash, OwnerToken: tok2, Lease: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if err := idem.Release(ctx, "user:alice", "k2", newID()); err != nil {
		t.Fatal(err)
	}
	if _, err := idem.Get(ctx, "user:alice", "k2"); err != nil {
		t.Fatal("release with a foreign token deleted the record")
	}
	if err := idem.Release(ctx, "user:alice", "k1", tok); err != nil {
		t.Fatal("releasing a terminal record must be a silent no-op:", err)
	}
	if err := idem.Release(ctx, "user:alice", "k2", tok2); err != nil {
		t.Fatal(err)
	}
	if _, err := idem.Get(ctx, "user:alice", "k2"); !errorsIs(err, ports.ErrNotFound) {
		t.Fatalf("released record still present: %v", err)
	}
}
