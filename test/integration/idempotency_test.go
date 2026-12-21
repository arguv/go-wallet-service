package integration

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
)

// R-ID-1: 50 concurrent requests with one key ⇒ exactly one execution; every
// other caller gets the replay or IDEMPOTENCY_KEY_IN_PROGRESS; afterwards
// every retry replays the same outcome.
func TestSameKeyConcurrentSingleExecution(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 10_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	cmd := app.TransferCommand{IdempotencyKey: "pay-1", From: a, To: b, Amount: usd(250), Reference: "rent"}
	const n = 50
	var wg sync.WaitGroup
	results := make(chan error, n)
	ids := make(chan string, n)
	for range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			res, err := s.svc.Transfer(context.Background(), call(t, "alice"), cmd)
			results <- err
			if err == nil {
				ids <- res.Outcome.CommandID
			}
		}()
	}
	wg.Wait()
	close(results)
	close(ids)
	for err := range results {
		if err != nil && code(err) != domain.CodeIdempotencyKeyInProgress {
			t.Fatalf("unexpected error %v", err)
		}
	}
	seen := map[string]bool{}
	for id := range ids {
		seen[id] = true
	}
	if len(seen) != 1 {
		t.Fatalf("distinct outcomes %v", seen)
	}
	if s.balance(t, a) != 9_750 || s.balance(t, b) != 250 {
		t.Fatalf("balances %d/%d", s.balance(t, a), s.balance(t, b))
	}
	if n := s.count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'"); n != 1 {
		t.Fatalf("transfers executed: %d", n)
	}
	res, err := s.svc.Transfer(ctxT(t), call(t, "alice"), cmd)
	if err != nil || !res.Replayed {
		t.Fatalf("settled replay: %+v %v", res, err)
	}
}

// R-ID-2: same actor + key + command from another channel (gRPC call
// context) ⇒ one execution; a different actor with the same key is a
// different scope; a different command ⇒ IDEMPOTENCY_KEY_REUSED.
func TestScopeAndFingerprint(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 1_000)
	ctx := ctxT(t)
	cmd := app.TransferCommand{IdempotencyKey: "k", From: a, To: b, Amount: usd(100), Metadata: map[string]string{"x": "1", "y": "2"}}
	first, err := s.svc.Transfer(ctx, call(t, "alice"), cmd)
	if err != nil {
		t.Fatal(err)
	}
	grpcCall := call(t, "alice")
	grpcCall.Channel, grpcCall.RequestID = app.ChannelGRPC, "other-request"
	cmd2 := cmd
	cmd2.From = domain.WalletID(lower(string(a))) // adapters normalise ids
	cmd2.Metadata = map[string]string{"y": "2", "x": "1"}
	again, err := s.svc.Transfer(ctx, grpcCall, cmd2)
	if err != nil || !again.Replayed || again.Outcome.CommandID != first.Outcome.CommandID {
		t.Fatalf("cross-channel replay: %+v %v", again, err)
	}
	// bob's own key "k" is another scope
	if _, err := s.svc.Transfer(ctx, call(t, "bob"), app.TransferCommand{IdempotencyKey: "k", From: b, To: a, Amount: usd(1)}); err != nil {
		t.Fatalf("other scope: %v", err)
	}
	cmd.Reference = "changed"
	if _, err := s.svc.Transfer(ctx, call(t, "alice"), cmd); code(err) != domain.CodeIdempotencyKeyReused {
		t.Fatalf("different command: %v", err)
	}
	if s.balance(t, a) != 901 || s.balance(t, b) != 1_099 {
		t.Fatalf("balances %d/%d", s.balance(t, a), s.balance(t, b))
	}
	// one audit row per call: succeeded, replayed, succeeded (bob), refused
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE operation = 'transfer'"); n != 4 {
		t.Fatalf("audit rows %d", n)
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE outcome = 'replayed' AND channel = 'grpc' AND request_id = 'other-request'"); n != 1 {
		t.Fatalf("replay audit %d", n)
	}
}

func lower(s string) string {
	b := []byte(s)
	for i, c := range b {
		if c >= 'A' && c <= 'Z' {
			b[i] = c + 32
		}
	}
	return string(b)
}

// R-L-1..3, R-DB-4, business rules on locked values; stored rejections are
// replayed even after the state changes.
func TestBusinessRulesAndStoredRejections(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 100)
	amd := s.wallet(t, "alice", domain.AMD, 0)
	b := s.wallet(t, "bob", domain.USD, 0)
	ctx := ctxT(t)
	alice := call(t, "alice")
	cases := []struct {
		key  string
		cmd  app.TransferCommand
		want domain.ErrorCode
	}{
		{"insufficient", app.TransferCommand{From: a, To: b, Amount: usd(101)}, domain.CodeInsufficientFunds},
		{"mismatch", app.TransferCommand{From: a, To: amd, Amount: usd(1)}, domain.CodeCurrencyMismatch},
		{"not-owner", app.TransferCommand{From: b, To: a, Amount: usd(1)}, domain.CodeWalletNotFound},
		{"system", app.TransferCommand{From: a, To: domain.SystemWalletID(domain.USD), Amount: usd(1)}, domain.CodeWalletNotFound},
		{"missing", app.TransferCommand{From: a, To: domain.WalletID("01J00000000000000000000000"), Amount: usd(1)}, domain.CodeWalletNotFound},
	}
	for _, c := range cases {
		c.cmd.IdempotencyKey = c.key
		res, err := s.svc.Transfer(ctx, alice, c.cmd)
		if code(err) != c.want || res.Outcome.Status != ports.StatusRejected {
			t.Fatalf("%s: %+v %v", c.key, res, err)
		}
		rec, err := s.record(t, alice.Actor.Scope(), c.key)
		if err != nil || rec.Status != ports.StatusRejected || rec.Outcome.ErrorCode != c.want {
			t.Fatalf("%s: stored %+v %v", c.key, rec, err)
		}
	}
	// funds arrive; the insufficient rejection still replays (never retried)
	if _, err := s.setup.Deposit(ctx, alice, app.DepositCommand{IdempotencyKey: "more", WalletID: a, Amount: usd(1_000)}); err != nil {
		t.Fatal(err)
	}
	res, err := s.svc.Transfer(ctx, alice, app.TransferCommand{IdempotencyKey: "insufficient", From: a, To: b, Amount: usd(101)})
	if code(err) != domain.CodeInsufficientFunds || !res.Replayed {
		t.Fatalf("rejection replay: %+v %v", res, err)
	}
	// service actors may move between any customer wallets (AD-9)
	if _, err := s.svc.Transfer(ctx, svcCall(t, "billing"), app.TransferCommand{IdempotencyKey: "svc", From: a, To: b, Amount: usd(5)}); err != nil {
		t.Fatal(err)
	}
	// deposit into someone else's wallet ⇒ stored WALLET_NOT_FOUND
	if _, err := s.svc.Deposit(ctx, call(t, "bob"), app.DepositCommand{IdempotencyKey: "d", WalletID: a, Amount: usd(1)}); code(err) != domain.CodeWalletNotFound {
		t.Fatalf("foreign deposit: %v", err)
	}
	if s.balance(t, a) != 1_095 || s.balance(t, b) != 5 {
		t.Fatalf("balances %d/%d", s.balance(t, a), s.balance(t, b))
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE outcome = 'rejected'"); n != 6 {
		t.Fatalf("rejected audit rows %d", n)
	}
}

// R-ID-4: after compaction a success replays the identical outcome rebuilt
// from the transaction row; a rejection replays its code; a different
// command on a compacted key ⇒ REUSED.
func TestReplayAfterCompaction(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	ctx := ctxT(t)
	alice := call(t, "alice")
	cmd := app.TransferCommand{IdempotencyKey: "c1", From: a, To: b, Amount: usd(150), Reference: "ref", Metadata: map[string]string{"order": "42"}}
	orig, err := s.svc.Transfer(ctx, alice, cmd)
	if err != nil {
		t.Fatal(err)
	}
	rej := app.TransferCommand{IdempotencyKey: "c2", From: a, To: b, Amount: usd(5_000)}
	if _, err := s.svc.Transfer(ctx, alice, rej); code(err) != domain.CodeInsufficientFunds {
		t.Fatal(err)
	}
	time.Sleep(20 * time.Millisecond) // make every record older than the 10 ms prune threshold
	n, err := postgres.Prune(ctx, s.db.App, postgres.PruneOptions{OlderThan: 10 * time.Millisecond})
	if err != nil || n < 3 { // fund deposit + c1 + c2
		t.Fatalf("prune: %d %v", n, err)
	}
	rec, err := s.record(t, alice.Actor.Scope(), "c1")
	if err != nil || rec.CompactedAt == nil {
		t.Fatalf("not compacted: %+v %v", rec, err)
	}
	again, err := s.svc.Transfer(ctx, alice, cmd)
	if err != nil || !again.Replayed {
		t.Fatalf("compacted replay: %+v %v", again, err)
	}
	o, g := orig.Outcome.Result, again.Outcome.Result
	if g == nil || o.TransactionID != g.TransactionID || o.AmountMinor != g.AmountMinor || o.FromWalletID != g.FromWalletID ||
		o.ToWalletID != g.ToWalletID || o.Reference != g.Reference || g.Metadata["order"] != "42" || !o.CreatedAt.Equal(g.CreatedAt) ||
		o.Type != g.Type || o.Currency != g.Currency {
		t.Fatalf("rebuilt outcome differs:\n%+v\n%+v", o, g)
	}
	if _, err := s.svc.Transfer(ctx, alice, rej); code(err) != domain.CodeInsufficientFunds {
		t.Fatalf("compacted rejection replay: %v", err)
	}
	cmd.Amount = usd(151)
	if _, err := s.svc.Transfer(ctx, alice, cmd); code(err) != domain.CodeIdempotencyKeyReused {
		t.Fatalf("compacted key reuse: %v", err)
	}
	if s.balance(t, a) != 850 {
		t.Fatal("money moved again after compaction")
	}
}

// R-ID-1: worker stopped after claim; the lease expires; a retry takes over
// with a new token and executes once; the old worker is fenced out and its
// late release does not delete the new owner's record.
func TestStaleTakeoverAfterWorkerStopped(t *testing.T) {
	block := make(chan struct{})
	stopped := make(chan struct{})
	var once sync.Once
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}, hooks: hookFunc(func(ctx context.Context, st app.Step) error {
		if st == app.StepAfterRateLimit {
			first := false
			once.Do(func() { first = true })
			if first {
				close(stopped)
				<-block
			}
		}
		return nil
	})})
	a := s.wallet(t, "alice", domain.USD, 0)
	alice := call(t, "alice")
	cmd := app.DepositCommand{IdempotencyKey: "dep", WalletID: a, Amount: usd(700)}
	oldDone := make(chan error, 1)
	go func() { _, err := s.svc.Deposit(context.Background(), alice, cmd); oldDone <- err }()
	<-stopped
	if _, err := s.svc.Deposit(ctxT(t), alice, cmd); code(err) != domain.CodeIdempotencyKeyInProgress {
		t.Fatalf("live lease: %v", err)
	}
	s.db.ExpireLease(t, alice.Actor.Scope(), "dep")
	res, err := s.svc.Deposit(ctxT(t), alice, cmd)
	if err != nil || res.Replayed {
		t.Fatalf("takeover: %+v %v", res, err)
	}
	close(block)
	oldErr := <-oldDone
	// the old worker finds the fence lost and replays the new owner's outcome
	if oldErr != nil {
		t.Fatalf("old worker: %v", oldErr)
	}
	if s.balance(t, a) != 700 || s.count(t, "SELECT count(*) FROM transactions WHERE to_wallet_id = $1", string(a)) != 1 {
		t.Fatal("executed more than once")
	}
	rec, err := s.record(t, alice.Actor.Scope(), "dep")
	if err != nil || rec.Status != ports.StatusCompleted {
		t.Fatalf("record %+v %v", rec, err)
	}
}

// R-DB-6: lock timeout (55P03) ⇒ LOCK_TIMEOUT, claim released, same key
// succeeds later.
func TestLockTimeoutReleasesClaim(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}, store: postgres.Options{LockTimeout: 200 * time.Millisecond}})
	a := s.wallet(t, "alice", domain.USD, 0)
	ctx := ctxT(t)
	holder, err := s.db.Owner.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, "SELECT 1 FROM wallets WHERE id = $1 FOR UPDATE", string(a)); err != nil {
		t.Fatal(err)
	}
	alice := call(t, "alice")
	cmd := app.DepositCommand{IdempotencyKey: "lk", WalletID: a, Amount: usd(1)}
	_, err = s.svc.Deposit(ctx, alice, cmd)
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeLockTimeout || ae.RetryAfter != time.Second {
		t.Fatalf("got %v", err)
	}
	if _, err := s.record(t, alice.Actor.Scope(), "lk"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("claim not released: %v", err)
	}
	_ = holder.Rollback(ctx)
	if _, err := s.svc.Deposit(ctx, alice, cmd); err != nil {
		t.Fatal(err)
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE error_code = 'LOCK_TIMEOUT' AND outcome = 'refused'"); n != 1 {
		t.Fatalf("lock timeout audit %d", n)
	}
}
