package app_test

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

func user(t *testing.T, id string) app.Call {
	t.Helper()
	a, err := app.NewUserActor(id)
	if err != nil {
		t.Fatal(err)
	}
	return app.Call{Actor: a, RequestID: "req-" + id, Channel: app.ChannelREST}
}

func service(t *testing.T, name string) app.Call {
	t.Helper()
	a, err := app.NewServiceActor(name)
	if err != nil {
		t.Fatal(err)
	}
	return app.Call{Actor: a, RequestID: "req-" + name, Channel: app.ChannelGRPC}
}

func usd(minor int64) domain.Money { return domain.Money{AmountMinor: minor, Currency: domain.USD} }

func code(err error) domain.ErrorCode {
	if err == nil {
		return ""
	}
	return app.CodeOf(err)
}

func TestActor(t *testing.T) {
	for _, bad := range []string{"", "system", "SYSTEM", "-a", "a b", "é", string(make([]byte, 65))} {
		if _, err := app.NewUserActor(bad); err == nil {
			t.Errorf("NewUserActor(%q) accepted", bad)
		}
	}
	a, _ := app.NewUserActor("alice.1")
	s, _ := app.NewServiceActor("billing")
	if a.Scope() != "user:alice.1" || s.Scope() != "service:billing" || !a.IsUser() || s.IsUser() {
		t.Fatal(a.Scope(), s.Scope())
	}
	for _, bad := range []string{"Billing", "1x", "", "a_b"} {
		if _, err := app.NewServiceActor(bad); err == nil {
			t.Errorf("NewServiceActor(%q) accepted", bad)
		}
	}
	if (app.Actor{}).Valid() || (app.Actor{}).Scope() != "" {
		t.Fatal("zero actor must be invalid")
	}
}

func TestFingerprintGoldenAndCanonical(t *testing.T) {
	tr := app.FingerprintInput{Operation: "transfer", FromWalletID: "01J0SEEDA00000000000000840", ToWalletID: "01J0SEEDB00000000000000840",
		AmountMinor: 1050, Currency: "USD", Reference: "rent", Metadata: map[string]string{"b": "2", "a": "1"}}
	dep := app.FingerprintInput{Operation: "deposit", ToWalletID: "01J0SEEDA00000000000000840", AmountMinor: 150000, Currency: "USD"}
	const goldenTransfer = "af450e105db5caa40d63d97b624a7dc69c8670a72bfb2887c719a0e7c8a43444" // independently computed (Python hashlib)
	const goldenDeposit = "33e8e17593ac771eb374f1d9b169cb72011a90783fc24afdb7fe7bad7299daf1"
	if got := app.Fingerprint(tr); got != goldenTransfer {
		t.Errorf("transfer fingerprint = %s", got)
	}
	if got := app.Fingerprint(dep); got != goldenDeposit {
		t.Errorf("deposit fingerprint = %s", got)
	}
	tr2 := tr
	tr2.Metadata = map[string]string{"a": "1", "b": "2"}
	if app.Fingerprint(tr) != app.Fingerprint(tr2) {
		t.Error("metadata order changed the fingerprint")
	}
	dep2 := dep
	dep2.Metadata = map[string]string{}
	if app.Fingerprint(dep) != app.Fingerprint(dep2) {
		t.Error("nil and empty metadata differ")
	}
	tr3 := tr
	tr3.AmountMinor++
	if app.Fingerprint(tr) == app.Fingerprint(tr3) {
		t.Error("amount not covered")
	}
	// length prefixes prevent concatenation ambiguity
	a := app.FingerprintInput{Operation: "transfer", Reference: "ab", Metadata: map[string]string{"c": ""}}
	b := app.FingerprintInput{Operation: "transfer", Reference: "a", Metadata: map[string]string{"bc": ""}}
	if app.Fingerprint(a) == app.Fingerprint(b) {
		t.Error("ambiguous encoding")
	}
}

func FuzzFingerprint(f *testing.F) {
	f.Add("transfer", "A", "B", int64(1), "USD", "ref", "k", "v")
	f.Fuzz(func(t *testing.T, op, from, to string, amt int64, cur, ref, k, v string) {
		in := app.FingerprintInput{Operation: op, FromWalletID: from, ToWalletID: to, AmountMinor: amt, Currency: cur, Reference: ref,
			Metadata: map[string]string{k: v, k + "x": v}}
		h := app.Fingerprint(in)
		if len(h) != 64 || h != app.Fingerprint(in) {
			t.Fatalf("bad fingerprint %q", h)
		}
		in2 := in
		in2.AmountMinor = amt ^ 1
		if app.Fingerprint(in2) == h {
			t.Fatal("amount change not detected")
		}
	})
}

func TestValidation(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 1000)
	b := f.addWallet("bob", domain.USD, 0)
	call := user(t, "alice")
	cases := []struct {
		name string
		cmd  app.TransferCommand
		want domain.ErrorCode
	}{
		{"missing key", app.TransferCommand{From: a, To: b, Amount: usd(1)}, domain.CodeIdempotencyKeyMissing},
		{"bad key", app.TransferCommand{IdempotencyKey: "a b", From: a, To: b, Amount: usd(1)}, domain.CodeIdempotencyKeyInvalid},
		{"long key", app.TransferCommand{IdempotencyKey: string(make([]byte, 65)), From: a, To: b, Amount: usd(1)}, domain.CodeIdempotencyKeyInvalid},
		{"bad from", app.TransferCommand{IdempotencyKey: "k", From: "x", To: b, Amount: usd(1)}, domain.CodeValidationFailed},
		{"same", app.TransferCommand{IdempotencyKey: "k", From: a, To: a, Amount: usd(1)}, domain.CodeSameWalletTransfer},
		{"zero", app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(0)}, domain.CodeInvalidAmount},
		{"limit", app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(100_000_001)}, domain.CodeAmountLimitExceeded},
		{"currency", app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: domain.Money{AmountMinor: 1, Currency: "GBP"}}, domain.CodeUnsupportedCurrency},
		{"reference", app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(1), Reference: "a\nb"}, domain.CodeValidationFailed},
		{"metadata key", app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(1), Metadata: map[string]string{"a b": "x"}}, domain.CodeValidationFailed},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, err := f.svc.Transfer(context.Background(), call, tc.cmd)
			if code(err) != tc.want {
				t.Fatalf("got %v want %s", err, tc.want)
			}
		})
	}
	if f.lim.calls.Load() != 0 || len(f.m.idem) != 0 {
		t.Fatal("validation failures must not claim or call the limiter")
	}
	if n := len(f.auditOutcomes()); n != len(cases) {
		t.Fatalf("want one audit row per refusal, got %d", n)
	}
}

func TestDepositAndTransferHappyPath(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 0)
	b := f.addWallet("bob", domain.USD, 0)
	ctx := context.Background()
	res, err := f.svc.Deposit(ctx, user(t, "alice"), app.DepositCommand{IdempotencyKey: "d1", WalletID: a, Amount: usd(10000)})
	if err != nil || res.Replayed || res.Outcome.Status != ports.StatusCompleted || res.Outcome.Result.FromWalletID != domain.SystemWalletID(domain.USD) {
		t.Fatalf("%+v %v", res, err)
	}
	res, err = f.svc.Transfer(ctx, user(t, "alice"), app.TransferCommand{IdempotencyKey: "t1", From: a, To: b, Amount: usd(2550), Reference: "r"})
	if err != nil || res.Outcome.Result.AmountMinor != 2550 {
		t.Fatalf("%+v %v", res, err)
	}
	if f.m.wallets[a].BalanceMinor != 7450 || f.m.wallets[b].BalanceMinor != 2550 {
		t.Fatal("balances", f.m.wallets[a].BalanceMinor, f.m.wallets[b].BalanceMinor)
	}
	if len(f.m.entries) != 4 || f.m.entries[0].BalanceAfterMinor != nil || *f.m.entries[3].BalanceAfterMinor != 2550 {
		t.Fatalf("entries %+v", f.m.entries)
	}
	if got := f.auditOutcomes(); !slices.Equal(got, []string{"succeeded:", "succeeded:"}) {
		t.Fatal(got)
	}
	if f.lim.inTxSeen.Load() {
		t.Fatal("limiter was called while a unit of work was open (R-RL-4)")
	}
}

func TestReplayConsumesNoAllowance(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 1000)
	b := f.addWallet("bob", domain.USD, 0)
	ctx := context.Background()
	cmd := app.TransferCommand{IdempotencyKey: "k1", From: a, To: b, Amount: usd(100), Metadata: map[string]string{"x": "1"}}
	first, err := f.svc.Transfer(ctx, user(t, "alice"), cmd)
	if err != nil {
		t.Fatal(err)
	}
	f.lim.deny.Store(true) // a replay must not even ask the limiter
	again, err := f.svc.Transfer(ctx, app.Call{Actor: user(t, "alice").Actor, RequestID: "r2", Channel: app.ChannelGRPC}, cmd)
	if err != nil || !again.Replayed || again.Outcome.CommandID != first.Outcome.CommandID {
		t.Fatalf("%+v %v", again, err)
	}
	if f.lim.calls.Load() != 1 {
		t.Fatalf("limiter calls = %d, want 1", f.lim.calls.Load())
	}
	cmd.Amount = usd(101)
	_, err = f.svc.Transfer(ctx, user(t, "alice"), cmd)
	if code(err) != domain.CodeIdempotencyKeyReused || f.lim.calls.Load() != 1 {
		t.Fatalf("reuse: %v calls=%d", err, f.lim.calls.Load())
	}
	if f.m.wallets[a].BalanceMinor != 900 {
		t.Fatal("money moved twice")
	}
	if got := f.auditOutcomes(); !slices.Equal(got, []string{"succeeded:", "replayed:", "refused:IDEMPOTENCY_KEY_REUSED"}) {
		t.Fatal(got)
	}
}

func TestStoredRejectionReplayedNotRetried(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 50)
	b := f.addWallet("bob", domain.USD, 0)
	ctx := context.Background()
	cmd := app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(100)}
	res, err := f.svc.Transfer(ctx, user(t, "alice"), cmd)
	if code(err) != domain.CodeInsufficientFunds || res.Outcome.Status != ports.StatusRejected || res.Replayed {
		t.Fatalf("%+v %v", res, err)
	}
	f.m.wallets[a] = domain.Wallet{ID: a, OwnerID: "alice", Currency: domain.USD, Status: domain.WalletActive, BalanceMinor: 1000}
	res, err = f.svc.Transfer(ctx, user(t, "alice"), cmd)
	if code(err) != domain.CodeInsufficientFunds || !res.Replayed {
		t.Fatalf("rejection must replay even after funds arrive: %+v %v", res, err)
	}
	if len(f.m.entries) != 0 {
		t.Fatal("rejection moved money")
	}
}

func TestRateLimitedReleasesClaim(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 1000)
	b := f.addWallet("bob", domain.USD, 0)
	ctx := context.Background()
	cmd := app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(100)}
	f.lim.deny.Store(true)
	_, err := f.svc.Transfer(ctx, user(t, "alice"), cmd)
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeRateLimited || ae.RetryAfter != 1500*time.Millisecond {
		t.Fatalf("%v", err)
	}
	if len(f.m.idem) != 0 {
		t.Fatal("claim not released after 429")
	}
	f.lim.deny.Store(false)
	if _, err := f.svc.Transfer(ctx, user(t, "alice"), cmd); err != nil {
		t.Fatal("same key must succeed after the refusal:", err)
	}
	if f.m.audits[0].Details["retry_after_ms"] != int64(1500) {
		t.Fatalf("audit details %v", f.m.audits[0].Details)
	}
}

func TestLimiterDownFailsClosed(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 1000)
	f.lim.err = ports.ErrLimiterDown
	_, err := f.svc.Deposit(context.Background(), user(t, "alice"), app.DepositCommand{IdempotencyKey: "k", WalletID: a, Amount: usd(1)})
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeRateLimiterUnavailable || ae.RetryAfter != time.Second {
		t.Fatalf("%v", err)
	}
	if len(f.m.idem) != 0 || len(f.m.entries) != 0 {
		t.Fatal("claim kept or money moved while the limiter was down")
	}
	if got := f.auditOutcomes(); !slices.Equal(got, []string{"refused:RATE_LIMITER_UNAVAILABLE"}) {
		t.Fatal(got)
	}
	// MQA-2: the failure is also a structured log entry, not only an audit row.
	logs := f.logs.String()
	if !strings.Contains(logs, `"level":"WARN"`) || !strings.Contains(logs, "rate limiter unavailable") ||
		!strings.Contains(logs, `"operation":"deposit"`) {
		t.Fatalf("no structured limiter-failure log: %s", logs)
	}
}

func TestInProgressAndLocked(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 1000)
	ctx := context.Background()
	cmd := app.DepositCommand{IdempotencyKey: "k", WalletID: a, Amount: usd(1)}
	call := user(t, "alice")
	// a live processing record owned by someone else
	if _, err := (memIdem{f.m}).Claim(ctx, ports.ClaimRequest{Scope: call.Actor.Scope(), Key: "k", Operation: "deposit",
		RequestHash: "x", OwnerToken: "01J00000000000000000000099", Lease: time.Minute}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Deposit(ctx, call, cmd); code(err) != domain.CodeIdempotencyKeyReused {
		t.Fatalf("different hash must be REUSED: %v", err)
	}
	f.m.locked[ik(call.Actor.Scope(), "k2")] = true
	cmd.IdempotencyKey = "k2"
	if _, err := f.svc.Deposit(ctx, call, cmd); code(err) != domain.CodeIdempotencyKeyInProgress {
		t.Fatalf("locked must be IN_PROGRESS: %v", err)
	}
	if f.lim.calls.Load() != 0 {
		t.Fatal("limiter called for 409/422")
	}
}

func TestTakeoverAfterLeaseExpiry(t *testing.T) {
	stop := make(chan struct{})
	var blocked atomic.Bool
	hooks := hookFunc(func(ctx context.Context, s app.Step) error {
		if s == app.StepAfterClaim && blocked.CompareAndSwap(false, true) {
			<-stop
			return errors.New("worker stopped")
		}
		return nil
	})
	f := newFixture(t, hooks)
	a := f.addWallet("alice", domain.USD, 0)
	cmd := app.DepositCommand{IdempotencyKey: "k", WalletID: a, Amount: usd(5)}
	call := user(t, "alice")
	done := make(chan error, 1)
	go func() { _, err := f.svc.Deposit(context.Background(), call, cmd); done <- err }()
	for !blocked.Load() {
		time.Sleep(time.Millisecond)
	}
	if _, err := f.svc.Deposit(context.Background(), call, cmd); code(err) != domain.CodeIdempotencyKeyInProgress {
		t.Fatalf("live lease: %v", err)
	}
	f.m.clock.Advance(31 * time.Second)
	res, err := f.svc.Deposit(context.Background(), call, cmd)
	if err != nil || res.Replayed {
		t.Fatalf("takeover: %+v %v", res, err)
	}
	close(stop)
	if err := <-done; code(err) != domain.CodeServiceUnavailable {
		t.Fatalf("stopped worker: %v", err)
	}
	if f.m.wallets[a].BalanceMinor != 5 || len(f.m.idem) != 1 {
		t.Fatal("must execute exactly once and keep the completed record")
	}
}

func TestCommitUnknown(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 0)
	ctx := context.Background()
	call := user(t, "alice")
	// committed but unanswered: our token is terminal ⇒ original outcome
	f.m.doErr = func(bool) error { return ports.ErrCommitUnknown }
	res, err := f.svc.Deposit(ctx, call, app.DepositCommand{IdempotencyKey: "k1", WalletID: a, Amount: usd(5)})
	if err != nil || res.Replayed || res.Outcome.Status != ports.StatusCompleted {
		t.Fatalf("%+v %v", res, err)
	}
	// not committed: claim kept, OUTCOME_UNKNOWN
	f2 := newFixture(t, nil)
	b := f2.addWallet("alice", domain.USD, 0)
	f2.m.doErr = func(bool) error { return ports.ErrCommitUnknown }
	f2.m.restoreOnUnknown = true
	_, err = f2.svc.Deposit(ctx, call, app.DepositCommand{IdempotencyKey: "k2", WalletID: b, Amount: usd(5)})
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeOutcomeUnknown || ae.RetryAfter != time.Second {
		t.Fatalf("%v", err)
	}
	rec, gerr := (memIdem{f2.m}).Get(ctx, call.Actor.Scope(), "k2")
	if gerr != nil || rec.Status != ports.StatusProcessing {
		t.Fatalf("claim must be kept: %+v %v", rec, gerr)
	}
}

func TestInfrastructureErrorsReleaseClaim(t *testing.T) {
	for _, tc := range []struct {
		err  error
		want domain.ErrorCode
	}{
		{ports.ErrLockTimeout, domain.CodeLockTimeout},
		{ports.ErrUnavailable, domain.CodeServiceUnavailable},
		{ports.ErrRetriesExhausted, domain.CodeServiceUnavailable},
		{ports.ErrCommitRejected, domain.CodeInternal},
		{errors.New("boom"), domain.CodeInternal},
	} {
		f := newFixture(t, nil)
		a := f.addWallet("alice", domain.USD, 0)
		f.m.doErr = func(bool) error { return tc.err }
		f.m.restoreOnUnknown = true
		_, err := f.svc.Deposit(context.Background(), user(t, "alice"), app.DepositCommand{IdempotencyKey: "k", WalletID: a, Amount: usd(5)})
		if code(err) != tc.want {
			t.Errorf("%v: got %v want %s", tc.err, err, tc.want)
		}
		if len(f.m.idem) != 0 {
			t.Errorf("%v: claim not released", tc.err)
		}
	}
}

func TestClientCancelAfterRateLimit(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	f := newFixture(t, hookFunc(func(c context.Context, s app.Step) error {
		if s == app.StepAfterRateLimit {
			cancel()
			<-c.Done()
			return c.Err()
		}
		return nil
	}))
	a := f.addWallet("alice", domain.USD, 0)
	_, err := f.svc.Deposit(ctx, user(t, "alice"), app.DepositCommand{IdempotencyKey: "k", WalletID: a, Amount: usd(5)})
	if code(err) != domain.CodeRequestCancelled || len(f.m.idem) != 0 || len(f.m.audits) != 1 {
		t.Fatalf("%v idem=%d audits=%d", err, len(f.m.idem), len(f.m.audits))
	}
}

func TestAuthorization(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 1000)
	b := f.addWallet("bob", domain.USD, 1000)
	ctx := context.Background()
	// bob cannot debit alice
	if _, err := f.svc.Transfer(ctx, user(t, "bob"), app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(1)}); code(err) != domain.CodeWalletNotFound {
		t.Fatal(err)
	}
	// nobody can deposit into someone else's wallet, nor use system wallets
	if _, err := f.svc.Deposit(ctx, user(t, "bob"), app.DepositCommand{IdempotencyKey: "k-dep", WalletID: a, Amount: usd(1)}); code(err) != domain.CodeWalletNotFound {
		t.Fatal(err)
	}
	sys := domain.SystemWalletID(domain.USD)
	if _, err := f.svc.Transfer(ctx, user(t, "alice"), app.TransferCommand{IdempotencyKey: "k2", From: a, To: sys, Amount: usd(1)}); code(err) != domain.CodeWalletNotFound {
		t.Fatal(err)
	}
	if _, err := f.svc.GetWallet(ctx, user(t, "bob"), string(a)); code(err) != domain.CodeWalletNotFound {
		t.Fatal(err)
	}
	if _, err := f.svc.GetWallet(ctx, user(t, "alice"), string(sys)); code(err) != domain.CodeWalletNotFound {
		t.Fatal(err)
	}
	if w, err := f.svc.GetBalance(ctx, service(t, "billing"), string(a)); err != nil || w.BalanceMinor != 1000 {
		t.Fatal(w, err)
	}
	// services may transfer between any customer wallets
	res, err := f.svc.Transfer(ctx, service(t, "billing"), app.TransferCommand{IdempotencyKey: "s1", From: a, To: b, Amount: usd(10)})
	if err != nil {
		t.Fatal(err)
	}
	txID := string(res.Outcome.Result.TransactionID)
	if _, err := f.svc.GetTransfer(ctx, user(t, "alice"), txID); err != nil {
		t.Fatal("sender must see the transfer:", err)
	}
	if _, err := f.svc.GetTransfer(ctx, user(t, "bob"), txID); err != nil {
		t.Fatal("recipient must see the transfer:", err)
	}
	if _, err := f.svc.GetTransfer(ctx, user(t, "carol"), txID); code(err) != domain.CodeTransactionNotFound {
		t.Fatal("a third user must not see it:", err)
	}
	dep, err := f.svc.Deposit(ctx, user(t, "alice"), app.DepositCommand{IdempotencyKey: "d", WalletID: a, Amount: usd(1)})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.GetTransfer(ctx, user(t, "alice"), string(dep.Outcome.Result.TransactionID)); code(err) != domain.CodeTransactionNotFound {
		t.Fatal("deposit is not a transfer:", err)
	}
	if v, err := f.svc.GetTransaction(ctx, service(t, "billing"), string(dep.Outcome.Result.TransactionID)); err != nil || v.Type != domain.TxDeposit {
		t.Fatal(v, err)
	}
}

func TestBusinessRejectionOrder(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 10)
	eur := f.addWallet("bob", domain.EUR, 0)
	fr := f.addWallet("carol", domain.USD, 0)
	w := f.m.wallets[fr]
	w.Status = domain.WalletFrozen
	f.m.wallets[fr] = w
	ctx := context.Background()
	if _, err := f.svc.Transfer(ctx, user(t, "alice"), app.TransferCommand{IdempotencyKey: "1", From: a, To: fr, Amount: usd(1)}); code(err) != domain.CodeWalletNotActive {
		t.Fatal(err)
	}
	if _, err := f.svc.Transfer(ctx, user(t, "alice"), app.TransferCommand{IdempotencyKey: "2", From: a, To: eur, Amount: usd(1)}); code(err) != domain.CodeCurrencyMismatch {
		t.Fatal(err)
	}
	f.m.wallets[eur] = domain.Wallet{ID: eur, OwnerID: "bob", Currency: domain.USD, Status: domain.WalletActive, BalanceMinor: 1<<63 - 5}
	if _, err := f.svc.Transfer(ctx, user(t, "alice"), app.TransferCommand{IdempotencyKey: "3", From: a, To: eur, Amount: usd(10)}); code(err) != domain.CodeBalanceOverflow {
		t.Fatal(err)
	}
}

func TestCompactedReplayRebuildsFromTransaction(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 0)
	ctx := context.Background()
	call := user(t, "alice")
	cmd := app.DepositCommand{IdempotencyKey: "k", WalletID: a, Amount: usd(5), Reference: "x", Metadata: map[string]string{"m": "1"}}
	orig, err := f.svc.Deposit(ctx, call, cmd)
	if err != nil {
		t.Fatal(err)
	}
	k := ik(call.Actor.Scope(), "k")
	rec := f.m.idem[k]
	o := *rec.Outcome
	o.Result = nil
	rec.Outcome = &o
	now := time.Now()
	rec.CompactedAt = &now
	f.m.idem[k] = rec
	again, err := f.svc.Deposit(ctx, call, cmd)
	if err != nil || !again.Replayed {
		t.Fatal(err)
	}
	if again.Outcome.Result.Metadata["m"] != "1" || again.Outcome.Result.Reference != orig.Outcome.Result.Reference ||
		again.Outcome.Result.TransactionID != orig.Outcome.Result.TransactionID || again.Outcome.Result.AmountMinor != 5 {
		t.Fatalf("%+v vs %+v", again.Outcome.Result, orig.Outcome.Result)
	}
	cmd.Amount = usd(6)
	if _, err := f.svc.Deposit(ctx, call, cmd); code(err) != domain.CodeIdempotencyKeyReused {
		t.Fatal(err)
	}
}

func TestCreateWalletAndList(t *testing.T) {
	f := newFixture(t, nil)
	ctx := context.Background()
	w, err := f.svc.CreateWallet(ctx, user(t, "alice"), app.CreateWalletCommand{Currency: domain.USD})
	if err != nil || w.BalanceMinor != 0 || w.Status != domain.WalletActive {
		t.Fatal(w, err)
	}
	if _, err := f.svc.CreateWallet(ctx, user(t, "alice"), app.CreateWalletCommand{Currency: domain.USD}); code(err) != domain.CodeWalletAlreadyExists {
		t.Fatal(err)
	}
	if _, err := f.svc.CreateWallet(ctx, user(t, "alice"), app.CreateWalletCommand{Currency: "GBP"}); code(err) != domain.CodeUnsupportedCurrency {
		t.Fatal(err)
	}
	if _, err := f.svc.CreateWallet(ctx, user(t, "alice"), app.CreateWalletCommand{Currency: domain.AMD}); err != nil {
		t.Fatal(err)
	}
	ws, err := f.svc.ListWallets(ctx, user(t, "alice"))
	if err != nil || len(ws) != 2 || ws[0].Currency != domain.AMD {
		t.Fatal(ws, err)
	}
	if got := f.auditOutcomes(); !slices.Equal(got, []string{"succeeded:", "refused:WALLET_ALREADY_EXISTS", "refused:UNSUPPORTED_CURRENCY", "succeeded:"}) {
		t.Fatal(got)
	}
}

func TestHistoryPaginationAndDashboard(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 0)
	b := f.addWallet("alice", domain.EUR, 0)
	c := f.addWallet("bob", domain.USD, 0)
	ctx := context.Background()
	call := user(t, "alice")
	for i := range 5 {
		if _, err := f.svc.Deposit(ctx, call, app.DepositCommand{IdempotencyKey: "d" + string(rune('a'+i)), WalletID: a, Amount: usd(100)}); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := f.svc.Transfer(ctx, call, app.TransferCommand{IdempotencyKey: "t", From: a, To: c, Amount: usd(30)}); err != nil {
		t.Fatal(err)
	}
	if _, err := f.svc.Deposit(ctx, call, app.DepositCommand{IdempotencyKey: "e", WalletID: b, Amount: domain.Money{AmountMinor: 7, Currency: domain.EUR}}); err != nil {
		t.Fatal(err)
	}
	two := 2
	p1, err := f.svc.History(ctx, call, string(a), "", &two)
	if err != nil || len(p1.Items) != 2 || p1.NextCursor == "" {
		t.Fatal(p1, err)
	}
	if p1.Items[0].Direction != app.Debit || p1.Items[0].CounterpartyWalletID != c || p1.Items[0].BalanceAfterMinor != 470 || p1.Items[0].AmountMinor != 30 {
		t.Fatalf("%+v", p1.Items[0])
	}
	if p1.Items[1].Direction != app.Credit || p1.Items[1].CounterpartyWalletID != "" {
		t.Fatalf("%+v", p1.Items[1])
	}
	seen := 2
	cur := p1.NextCursor
	for cur != "" {
		p, err := f.svc.History(ctx, call, string(a), cur, &two)
		if err != nil {
			t.Fatal(err)
		}
		seen += len(p.Items)
		cur = p.NextCursor
	}
	if seen != 6 {
		t.Fatalf("paged %d items, want 6", seen)
	}
	zero, big := 0, 101
	for _, l := range []*int{&zero, &big} {
		if _, err := f.svc.History(ctx, call, string(a), "", l); code(err) != domain.CodeValidationFailed {
			t.Fatal(err)
		}
	}
	if _, err := f.svc.History(ctx, call, string(a), "!!", nil); code(err) != domain.CodeValidationFailed {
		t.Fatal(err)
	}
	if _, err := f.svc.History(ctx, user(t, "bob"), string(a), "", nil); code(err) != domain.CodeWalletNotFound {
		t.Fatal(err)
	}
	three := 3
	d, err := f.svc.Dashboard(ctx, call, &three)
	if err != nil || len(d.Wallets) != 2 || len(d.Recent) != 3 || d.Recent[0].WalletID != b || f.m.recentQ.Load() != 1 {
		t.Fatalf("%+v %v queries=%d", d, err, f.m.recentQ.Load())
	}
	for _, l := range []int{0, 21} {
		if _, err := f.svc.Dashboard(ctx, call, &l); code(err) != domain.CodeValidationFailed {
			t.Fatal(err)
		}
	}
	empty, err := f.svc.Dashboard(ctx, user(t, "nobody"), nil)
	if err != nil || len(empty.Wallets) != 0 || empty.Recent == nil || f.m.recentQ.Load() != 1 {
		t.Fatal("empty dashboard must not query entries", err)
	}
}

func TestCursorCodec(t *testing.T) {
	if id, ok := app.DecodeCursor(app.EncodeCursor(42)); !ok || id != 42 {
		t.Fatal(id, ok)
	}
	for _, bad := range []string{"", "x", app.EncodeCursor(0), "djE6MDQy" /* v1:042 */, "djI6NDI" /* v2:42 */} {
		if _, ok := app.DecodeCursor(bad); ok {
			t.Errorf("DecodeCursor(%q) accepted", bad)
		}
	}
}

func TestAllCodesHaveMessages(t *testing.T) {
	for _, c := range domain.AllErrorCodes() {
		if app.Message(c) == "error" || app.Message(c) == "" {
			t.Errorf("no message for %s", c)
		}
	}
}

// Regression (increment A review): an invalid/oversized idempotency key or
// request id must never be written to the audit row, whose columns are
// VARCHAR(64); otherwise the refusal row would be lost.
func TestAuditSanitizesKeyAndRequestID(t *testing.T) {
	f := newFixture(t, nil)
	a := f.addWallet("alice", domain.USD, 0)
	long := strings.Repeat("k", 65)
	call := app.Call{Actor: user(t, "alice").Actor, RequestID: strings.Repeat("r", 65), Channel: app.ChannelREST}
	_, err := f.svc.Deposit(context.Background(), call, app.DepositCommand{IdempotencyKey: long, WalletID: a, Amount: usd(1)})
	if code(err) != domain.CodeIdempotencyKeyInvalid {
		t.Fatalf("got %v", err)
	}
	if len(f.m.audits) != 1 {
		t.Fatalf("audits = %d", len(f.m.audits))
	}
	r := f.m.audits[0]
	if r.IdempotencyKey != "" || len(r.RequestID) != 26 || r.Outcome != app.AuditRefused {
		t.Fatalf("audit row not sanitized: %+v", r)
	}
	// a valid key and request id are kept verbatim
	call.RequestID = "req-1"
	if _, err := f.svc.Deposit(context.Background(), call, app.DepositCommand{IdempotencyKey: "ok-key", WalletID: a, Amount: usd(1)}); err != nil {
		t.Fatal(err)
	}
	last := f.m.audits[len(f.m.audits)-1]
	if last.IdempotencyKey != "ok-key" || last.RequestID != "req-1" {
		t.Fatalf("valid values altered: %+v", last)
	}
	for _, tr := range f.m.txs {
		if tr.RequestID != "req-1" {
			t.Fatalf("transaction request id %q", tr.RequestID)
		}
	}
}
