package integration

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/redis"
)

// R-RL-2/5/6, R-T-3: burst of 5 then 429 with Retry-After; the refused claim
// is released and the same key succeeds after refill; a replay consumes no
// allowance (TAT unchanged); buckets are per actor and per operation.
func TestRateLimitEndToEnd(t *testing.T) {
	s := newStack(t, opts{})
	a := s.wallet(t, "alice", domain.USD, 100_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	ctx := ctxT(t)
	alice := call(t, "alice")
	for i := range 5 {
		if _, err := s.svc.Transfer(ctx, alice, app.TransferCommand{IdempotencyKey: fmt.Sprintf("t%d", i), From: a, To: b, Amount: usd(1)}); err != nil {
			t.Fatalf("request %d: %v", i+1, err)
		}
	}
	limited := app.TransferCommand{IdempotencyKey: "t5", From: a, To: b, Amount: usd(1)}
	_, err := s.svc.Transfer(ctx, alice, limited)
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeRateLimited || ae.RetryAfter != time.Second {
		t.Fatalf("6th: %v", err)
	}
	if _, err := s.record(t, alice.Actor.Scope(), "t5"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("claim kept after 429: %v", err)
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE error_code = 'RATE_LIMITED' AND outcome = 'refused' AND (details->>'retry_after_ms')::int = 1000"); n != 1 {
		t.Fatalf("429 audit rows %d", n)
	}
	// replay of an executed key: no limiter call, TAT unchanged
	lim := s.lim.(*redis.Limiter)
	key := lim.Key(ports.RateLimitKey{Scope: alice.Actor.Scope(), Operation: "transfer"})
	keys := s.redis.M.Keys()
	before, _ := s.redis.M.Get(key)
	res, err := s.svc.Transfer(ctx, alice, app.TransferCommand{IdempotencyKey: "t0", From: a, To: b, Amount: usd(1)})
	if err != nil || !res.Replayed {
		t.Fatalf("replay while limited: %+v %v", res, err)
	}
	if after, _ := s.redis.M.Get(key); after != before {
		t.Fatalf("replay consumed allowance: TAT %s -> %s (keys %v)", before, after, keys)
	}
	// other operation and other actor are independent buckets
	if _, err := s.svc.Deposit(ctx, alice, app.DepositCommand{IdempotencyKey: "d", WalletID: a, Amount: usd(1)}); err != nil {
		t.Fatalf("deposit bucket: %v", err)
	}
	if _, err := s.svc.Transfer(ctx, call(t, "bob"), app.TransferCommand{IdempotencyKey: "t0", From: b, To: a, Amount: usd(1)}); err != nil {
		t.Fatalf("bob bucket: %v", err)
	}
	// refill: one slot per second
	s.redis.Advance(time.Second)
	if _, err := s.svc.Transfer(ctx, alice, limited); err != nil {
		t.Fatalf("same key after refill: %v", err)
	}
	if s.balance(t, b) != 5 {
		t.Fatalf("bob balance %d", s.balance(t, b))
	}
}

// R-RL-6/7, R-T-3: Redis down ⇒ RATE_LIMITER_UNAVAILABLE (fail closed), claim
// released, nothing moved; reads are unaffected; recovery after restart.
func TestRateLimiterDownFailsClosedReadsUnaffected(t *testing.T) {
	s := newStack(t, opts{})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	ctx := ctxT(t)
	alice := call(t, "alice")
	s.redis.Stop()
	cmd := app.DepositCommand{IdempotencyKey: "down", WalletID: a, Amount: usd(5)}
	start := time.Now()
	_, err := s.svc.Deposit(ctx, alice, cmd)
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeRateLimiterUnavailable || ae.RetryAfter != time.Second {
		t.Fatalf("got %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("fail-closed exceeded the Redis timeout budget")
	}
	if _, err := s.record(t, alice.Actor.Scope(), "down"); !errors.Is(err, ports.ErrNotFound) {
		t.Fatalf("claim kept: %v", err)
	}
	if s.balance(t, a) != 1_000 {
		t.Fatal("money moved while limiter down")
	}
	// reads never touch the limiter
	if w, err := s.svc.GetWallet(ctx, alice, string(a)); err != nil || w.BalanceMinor != 1_000 {
		t.Fatalf("read while limiter down: %+v %v", w, err)
	}
	if _, err := s.svc.Dashboard(ctx, alice, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := s.svc.History(ctx, alice, string(a), "", nil); err != nil {
		t.Fatal(err)
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE error_code = 'RATE_LIMITER_UNAVAILABLE' AND outcome = 'refused'"); n != 1 {
		t.Fatalf("503 audit rows %d", n)
	}
	s.redis.Restart(t)
	if _, err := s.svc.Deposit(ctx, alice, cmd); err != nil {
		t.Fatalf("after restart: %v", err)
	}
}

// R-RL-4: no PostgreSQL transaction of the app role is open while the
// limiter is called (checked from a superuser session in pg_stat_activity).
func TestNoDatabaseTransactionOpenDuringLimiterCall(t *testing.T) {
	var s *stack
	var violations, checks int
	cl := &countingLimiter{}
	s = newStack(t, opts{limiter: cl})
	su := s.db.SuperConn(t)
	cl.inner = allowAll{}
	cl.check = func(ctx context.Context) {
		var n int
		err := su.QueryRow(ctx, `SELECT count(*) FROM pg_stat_activity WHERE datname = current_database()
			AND usename = 'wallet_app' AND (state LIKE 'idle in transaction%' OR backend_xid IS NOT NULL)`).Scan(&n)
		if err != nil {
			t.Error(err)
			return
		}
		checks++
		violations += n
	}
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	for i := range 5 {
		if _, err := s.svc.Transfer(ctxT(t), call(t, "alice"), app.TransferCommand{IdempotencyKey: fmt.Sprint(i), From: a, To: b, Amount: usd(1)}); err != nil {
			t.Fatal(err)
		}
	}
	if checks != 5 || violations != 0 {
		t.Fatalf("checks=%d open transactions seen=%d", checks, violations)
	}
	if cl.n() != 5 {
		t.Fatalf("limiter calls %d", cl.n())
	}
}

type allowAll struct{}

func (allowAll) Allow(context.Context, ports.RateLimitKey) (ports.RateDecision, error) {
	return ports.RateDecision{Allowed: true}, nil
}
