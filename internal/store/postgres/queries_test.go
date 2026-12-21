package postgres_test

import (
	"context"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
)

func TestWalletReposAndReads(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	usd := e.createWallet(t, "alice", domain.USD)
	amd := e.createWallet(t, "alice", domain.AMD)
	bob := e.createWallet(t, "bob", domain.USD)
	// one wallet per owner and currency
	err := e.st.Do(ctx, ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
		now := time.Now()
		return tx.Wallets().Create(ctx, domain.Wallet{ID: domain.WalletID(newID()), OwnerID: "alice", Currency: domain.USD, Status: domain.WalletActive, CreatedAt: now})
	})
	if !errors.Is(err, ports.ErrWalletExists) {
		t.Fatalf("duplicate wallet: %v", err)
	}
	// Ensure (seed): fixed id, idempotent
	fixed := domain.WalletID("01J0SEEDA00000000000000978")
	for i, want := range []bool{true, false} {
		var created bool
		err := e.st.Do(ctx, ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
			var err error
			created, err = tx.Wallets().Ensure(ctx, domain.Wallet{ID: fixed, OwnerID: "carol", Currency: domain.EUR, CreatedAt: time.Now()})
			return err
		})
		if err != nil || created != want {
			t.Fatalf("ensure #%d: created=%v err=%v", i, created, err)
		}
	}
	ws, err := e.st.ListWalletsByOwner(ctx, "alice")
	if err != nil || len(ws) != 2 || ws[0].ID != amd || ws[1].ID != usd || ws[0].Status != domain.WalletActive {
		t.Fatalf("list ordered by currency: %+v %v", ws, err)
	}
	sys, err := e.st.GetWallet(ctx, domain.SystemWalletID(domain.EUR))
	if err != nil || !sys.IsSystem || sys.BalanceMinor != 0 {
		t.Fatalf("system wallet: %+v %v", sys, err)
	}
	if _, err := e.st.GetWallet(ctx, domain.WalletID(newID())); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing wallet: %v", err)
	}
	// history: deposit 1000, transfer 300 to bob, deposit 5
	d1 := e.deposit(t, usd, domain.USD, 1000)
	tr := e.transfer(t, usd, bob, domain.USD, 300)
	d2 := e.deposit(t, usd, domain.USD, 5)
	e.deposit(t, amd, domain.AMD, 7)
	if got := e.balance(t, usd); got != 705 {
		t.Fatalf("balance %d", got)
	}
	page, err := e.st.WalletHistory(ctx, usd, 0, 2)
	if err != nil || len(page) != 2 || page[0].TransactionID != d2 || page[1].TransactionID != tr {
		t.Fatalf("page 1: %+v %v", page, err)
	}
	if page[1].AmountMinor != -300 || *page[1].BalanceAfterMinor != 700 || page[1].ToWalletID != bob || page[1].Reference != "ref" || page[1].Type != domain.TxTransfer {
		t.Fatalf("transfer row %+v", page[1])
	}
	rest, err := e.st.WalletHistory(ctx, usd, page[1].EntryID, 10)
	if err != nil || len(rest) != 1 || rest[0].TransactionID != d1 || *rest[0].BalanceAfterMinor != 1000 {
		t.Fatalf("page 2: %+v %v", rest, err)
	}
	// dashboard batch query across wallets, newest first, limited
	recent, err := e.st.RecentEntries(ctx, []domain.WalletID{usd, amd}, 3)
	if err != nil || len(recent) != 3 || recent[0].WalletID != amd || recent[1].TransactionID != d2 || recent[2].TransactionID != tr {
		t.Fatalf("recent: %+v %v", recent, err)
	}
	if !slices.IsSortedFunc(recent, func(a, b ports.HistoryRow) int { return int(b.EntryID - a.EntryID) }) {
		t.Fatal("recent not newest first")
	}
	got, err := e.st.GetTransaction(ctx, d1)
	if err != nil || got.Type != domain.TxDeposit || got.FromWalletID != domain.SystemWalletID(domain.USD) || got.Metadata["k"] != "v" ||
		got.InitiatedBy != "user:test" || got.RequestID != "req" || got.CreatedAt.Location() != time.UTC {
		t.Fatalf("transaction: %+v %v", got, err)
	}
	if _, err := e.st.GetTransaction(ctx, domain.TransactionID(newID())); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("missing transaction: %v", err)
	}
	if err := e.st.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

// Audit rows: written by the app role (INSERT only), NULL actor scope allowed.
func TestAuditAppend(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	rec := ports.AuditRecord{ID: newID(), RequestID: "req-1", Channel: "rest", Operation: "transfer", Outcome: "refused",
		ErrorCode: domain.CodeUnauthenticated, Details: map[string]any{"retry_after_ms": 1500}, OccurredAt: time.Now()}
	if err := e.st.AuditLog().Append(ctx, rec); err != nil {
		t.Fatal(err)
	}
	rec.ID, rec.ActorScope, rec.Outcome, rec.ErrorCode = newID(), "user:alice", "succeeded", ""
	err := e.st.Do(ctx, ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error { return tx.Audit().Append(ctx, rec) })
	if err != nil {
		t.Fatal(err)
	}
	if n := e.count(t, "SELECT count(*) FROM audit_logs WHERE actor_scope IS NULL AND error_code = 'UNAUTHENTICATED' AND details->>'retry_after_ms' = '1500'"); n != 1 {
		t.Fatalf("refusal row: %d", n)
	}
	if n := e.count(t, "SELECT count(*) FROM audit_logs WHERE actor_scope = 'user:alice' AND error_code IS NULL"); n != 1 {
		t.Fatalf("success row: %d", n)
	}
	rec.Outcome = "bogus"
	if err := e.st.AuditLog().Append(ctx, rec); err == nil {
		t.Fatal("invalid outcome accepted")
	}
}

// R-OPS-1 reconcile: clean ledger passes; every class of injected corruption
// (written as superuser with triggers bypassed) is detected.
func TestReconcileDetectsCorruption(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	ctx := ctxT(t)
	a := e.createWallet(t, "alice", domain.USD)
	b := e.createWallet(t, "bob", domain.USD)
	e.deposit(t, a, domain.USD, 1000)
	e.transfer(t, a, b, domain.USD, 400)
	rep, err := postgres.Reconcile(ctx, e.db.App)
	if err != nil || !rep.OK() {
		t.Fatalf("clean ledger: %+v %v", rep, err)
	}
	if rep.SystemBalances["USD"] != -1000 || rep.CustomerBalances["USD"] != 1000 {
		t.Fatalf("derived balances %+v", rep)
	}
	e.db.SkipReconcile = true
	su := e.db.SuperConn(t)
	exec := func(sql string, args ...any) {
		t.Helper()
		if _, err := su.Exec(ctx, sql, args...); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	exec("SET session_replication_role = replica") // bypass triggers and FK checks
	exec("UPDATE wallets SET balance_minor = balance_minor + 1 WHERE id = $1", string(b))
	lonely := newID()
	exec(`INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at)
		VALUES ($1, 'transfer', 'USD', 6, $2, $3, 'user:x', now())`, lonely, string(a), string(b))
	exec(`INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at)
		VALUES ($1, $2, 'USD', 5, 405, now())`, lonely, string(b))
	exec(`INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, balance_after_minor, created_at)
		VALUES ($1, $2, 'EUR', -5, 3, now())`, lonely, string(domain.SystemWalletID(domain.USD)))
	// (a system wallet with a cached balance is already impossible: wallets_option_a_ck)
	exec(`INSERT INTO idempotency_records (scope, idempotency_key, operation, request_hash, status, owner_token, lease_expires_at,
		outcome_version, outcome_type, outcome_data, command_id, completed_at)
		VALUES ('user:alice', 'ghost', 'transfer', $1, 'completed', $2, now(), 1, 'transfer.succeeded', '{}', $2, now())`, hashA, newID())
	rep, err = postgres.Reconcile(ctx, e.db.App)
	if err != nil {
		t.Fatal(err)
	}
	found := map[string]bool{}
	for _, f := range rep.Findings {
		found[f.Check] = true
	}
	for _, want := range []string{"wallet_balance_mismatch", "credit_sum_mismatch", "currency_mismatch", "balance_after_chain",
		"system_wallet_option_a", "idempotency_outcome_mismatch", "system_balance_mismatch"} {
		if !found[want] {
			t.Errorf("check %s did not fire; findings %+v", want, rep.Findings)
		}
	}
	// a transaction with < 2 entries and a non-zero sum
	half := newID()
	exec(`INSERT INTO transactions (id, type, currency, amount_minor, from_wallet_id, to_wallet_id, initiated_by, created_at)
		VALUES ($1, 'deposit', 'USD', 9, $2, $3, 'user:x', now())`, half, string(domain.SystemWalletID(domain.USD)), string(a))
	exec(`INSERT INTO ledger_entries (transaction_id, wallet_id, currency, amount_minor, created_at)
		VALUES ($1, $2, 'USD', -9, now())`, half, string(domain.SystemWalletID(domain.USD)))
	rep, _ = postgres.Reconcile(ctx, e.db.App)
	found = map[string]bool{}
	for _, f := range rep.Findings {
		found[f.Check] = true
	}
	if !found["transaction_too_few_entries"] || !found["transaction_unbalanced"] {
		t.Fatalf("findings %+v", rep.Findings)
	}
}
