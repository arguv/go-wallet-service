package integration

// Phase-7 boundary cases on the real database (R-L-1..3, R-M-3, R-ID-1):
// inactive wallets, the per-command maximum, JPY (scale 0) and the stored
// rejection of a business rule that changes later.

import (
	"testing"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
)

// Frozen and closed wallets (status changed by an operator as the owner
// role): transfers from/to and deposits into them are stored
// WALLET_NOT_ACTIVE rejections that keep replaying after reactivation; a new
// key then succeeds.
func TestInactiveWalletsRejectedAndStored(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	ctx := ctxT(t)
	setStatus := func(id domain.WalletID, st string) {
		t.Helper()
		if _, err := s.db.Owner.Exec(ctx, "UPDATE wallets SET status = $2 WHERE id = $1", string(id), st); err != nil {
			t.Fatal(err)
		}
	}
	setStatus(b, "frozen")
	if _, err := s.svc.Transfer(ctx, call(t, "alice"), app.TransferCommand{IdempotencyKey: "to-frozen", From: a, To: b, Amount: usd(1)}); code(err) != domain.CodeWalletNotActive {
		t.Fatalf("to frozen: %v", err)
	}
	if _, err := s.svc.Deposit(ctx, call(t, "bob"), app.DepositCommand{IdempotencyKey: "dep-frozen", WalletID: b, Amount: usd(1)}); code(err) != domain.CodeWalletNotActive {
		t.Fatalf("deposit to frozen: %v", err)
	}
	setStatus(a, "closed")
	setStatus(b, "active")
	if _, err := s.svc.Transfer(ctx, call(t, "alice"), app.TransferCommand{IdempotencyKey: "from-closed", From: a, To: b, Amount: usd(1)}); code(err) != domain.CodeWalletNotActive {
		t.Fatalf("from closed: %v", err)
	}
	setStatus(a, "active")
	res, err := s.svc.Transfer(ctx, call(t, "alice"), app.TransferCommand{IdempotencyKey: "to-frozen", From: a, To: b, Amount: usd(1)})
	if code(err) != domain.CodeWalletNotActive || !res.Replayed {
		t.Fatalf("stored rejection must replay after reactivation: %+v %v", res, err)
	}
	if _, err := s.svc.Transfer(ctx, call(t, "alice"), app.TransferCommand{IdempotencyKey: "fresh", From: a, To: b, Amount: usd(1)}); err != nil {
		t.Fatal(err)
	}
	if s.balance(t, a) != 999 || s.balance(t, b) != 1 {
		t.Fatalf("balances %d/%d", s.balance(t, a), s.balance(t, b))
	}
}

// R-M-3 boundary on the full path: exactly the maximum per command
// (1,000,000.00 USD; 1,000,000 JPY) is accepted for deposits and transfers,
// one minor unit more is refused before a claim is made (nothing stored).
func TestMaximumAmountBoundaryEndToEnd(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	ctx := ctxT(t)
	for _, c := range []domain.Currency{domain.USD, domain.JPY} {
		maxM, err := domain.ParseAmount("1000000", c)
		if err != nil {
			t.Fatal(err)
		}
		a := s.wallet(t, "alice", c, 0)
		b := s.wallet(t, "bob", c, 0)
		if _, err := s.svc.Deposit(ctx, call(t, "alice"), app.DepositCommand{IdempotencyKey: "max-" + string(c), WalletID: a, Amount: maxM}); err != nil {
			t.Fatalf("%s max deposit: %v", c, err)
		}
		over := maxM
		over.AmountMinor++
		if _, err := s.svc.Deposit(ctx, call(t, "alice"), app.DepositCommand{IdempotencyKey: "over-" + string(c), WalletID: a, Amount: over}); code(err) != domain.CodeAmountLimitExceeded {
			t.Fatalf("%s over max deposit: %v", c, err)
		}
		if _, err := s.svc.Transfer(ctx, call(t, "alice"), app.TransferCommand{IdempotencyKey: "tmax-" + string(c), From: a, To: b, Amount: maxM}); err != nil {
			t.Fatalf("%s max transfer: %v", c, err)
		}
		if _, err := s.svc.Transfer(ctx, call(t, "alice"), app.TransferCommand{IdempotencyKey: "tover-" + string(c), From: a, To: b, Amount: over}); code(err) != domain.CodeAmountLimitExceeded {
			t.Fatalf("%s over max transfer: %v", c, err)
		}
		if s.balance(t, b) != maxM.AmountMinor || s.balance(t, a) != 0 {
			t.Fatalf("%s balances %d/%d", c, s.balance(t, a), s.balance(t, b))
		}
	}
	if n := s.count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key LIKE '%over-%'"); n != 0 {
		t.Fatalf("validation refusals claimed keys: %d", n)
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE error_code = 'AMOUNT_LIMIT_EXCEEDED' AND outcome = 'refused'"); n != 4 {
		t.Fatalf("refusal audit rows %d", n)
	}
}

// R-API-1 keyset pagination under concurrent writes: while a client pages
// through a wallet's history (limit 7), new movements keep arriving. The
// pages never repeat or skip an older entry: their union is exactly the 30
// entries that existed when paging started, newest first.
func TestHistoryPaginationStableUnderConcurrentWrites(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	w := s.wallet(t, "alice", domain.USD, 0)
	ctx := ctxT(t)
	alice := call(t, "alice")
	for i := range 30 {
		if _, err := s.setup.Deposit(ctx, alice, app.DepositCommand{IdempotencyKey: "h-" + string(rune('A'+i)), WalletID: w, Amount: usd(int64(i + 1))}); err != nil {
			t.Fatal(err)
		}
	}
	limit := 7
	var got []domain.TransactionID
	cursor := ""
	extra := 0
	for {
		page, err := s.svc.History(ctx, alice, string(w), cursor, &limit)
		if err != nil {
			t.Fatal(err)
		}
		for _, it := range page.Items {
			got = append(got, it.TransactionID)
		}
		// a concurrent writer adds two newer movements between pages
		for range 2 {
			extra++
			if _, err := s.setup.Deposit(ctx, alice, app.DepositCommand{IdempotencyKey: "x-" + string(rune('a'+extra)), WalletID: w, Amount: usd(1_000)}); err != nil {
				t.Fatal(err)
			}
		}
		if page.NextCursor == "" {
			break
		}
		cursor = page.NextCursor
	}
	if len(got) != 30 {
		t.Fatalf("paged %d entries, want 30", len(got))
	}
	seen := map[domain.TransactionID]bool{}
	for i, id := range got {
		if seen[id] {
			t.Fatalf("entry %s repeated", id)
		}
		seen[id] = true
		var amt int64
		if err := s.db.Owner.QueryRow(ctx, "SELECT amount_minor FROM transactions WHERE id = $1", string(id)).Scan(&amt); err != nil {
			t.Fatal(err)
		}
		if amt != int64(30-i) { // newest first: deposits of 30, 29, …, 1 minor units
			t.Fatalf("position %d: amount %d, want %d", i, amt, 30-i)
		}
	}
}
