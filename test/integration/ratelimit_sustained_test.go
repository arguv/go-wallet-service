package integration

// Phase-7 rate-limit suite additions (R-RL-1/2/5/6, R-T-3): GCRA atomicity
// under concurrency and the sustained 60/min rate on miniredis's fake clock.

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// 20 concurrent deposits from one actor on a fresh bucket: the Lua script is
// one atomic check, so exactly the burst (5) is allowed; the 15 refusals are
// RATE_LIMITED, their claims released, nothing else moved.
func TestConcurrentBurstExactlyFiveAllowed(t *testing.T) {
	s := newStack(t, opts{})
	w := s.wallet(t, "alice", domain.USD, 0)
	const n = 20
	var ok, limited atomic.Int32
	var wg sync.WaitGroup
	for i := range n {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := s.svc.Deposit(context.Background(), call(t, "alice"),
				app.DepositCommand{IdempotencyKey: fmt.Sprintf("b-%d", i), WalletID: w, Amount: usd(1)})
			// tests assert a subset of codes; anything else fails the test
			//exhaustive:ignore
			switch code(err) {
			case "":
				ok.Add(1)
			case domain.CodeRateLimited:
				limited.Add(1)
			default:
				t.Errorf("unexpected: %v", err)
			}
		}()
	}
	wg.Wait()
	if ok.Load() != 5 || limited.Load() != n-5 {
		t.Fatalf("allowed %d, limited %d; want 5/%d", ok.Load(), limited.Load(), n-5)
	}
	if s.balance(t, w) != 5 {
		t.Fatalf("balance %d", s.balance(t, w))
	}
	if c := s.count(t, "SELECT count(*) FROM idempotency_records WHERE idempotency_key LIKE 'b-%'"); c != 5 {
		t.Fatalf("records %d: refused claims must be released", c)
	}
}

// R-RL-2: 60 requests/minute sustained, burst 5. Over one simulated minute
// (fake Redis clock advanced 1 s at a time) exactly 5 + 60 requests pass;
// each second admits exactly one, the next one is refused with a
// Retry-After of at most 1 s; half a second later the wait is ~500 ms.
func TestSustainedRateSixtyPerMinute(t *testing.T) {
	s := newStack(t, opts{})
	w := s.wallet(t, "alice", domain.USD, 0)
	ctx := ctxT(t)
	seq := 0
	try := func() error {
		seq++
		_, err := s.svc.Deposit(ctx, call(t, "alice"), app.DepositCommand{IdempotencyKey: fmt.Sprintf("s-%d", seq), WalletID: w, Amount: usd(1)})
		return err
	}
	allowed := 0
	for {
		err := try()
		if err != nil {
			if code(err) != domain.CodeRateLimited {
				t.Fatal(err)
			}
			break
		}
		allowed++
	}
	if allowed != 5 {
		t.Fatalf("burst %d, want 5", allowed)
	}
	for sec := 1; sec <= 60; sec++ {
		s.redis.Advance(time.Second)
		if err := try(); err != nil {
			t.Fatalf("second %d: first request refused: %v", sec, err)
		}
		allowed++
		err := try()
		var ae *app.Error
		if !errors.As(err, &ae) || ae.Code != domain.CodeRateLimited || ae.RetryAfter <= 0 || ae.RetryAfter > time.Second {
			t.Fatalf("second %d: second request: %v", sec, err)
		}
	}
	if allowed != 65 {
		t.Fatalf("allowed in the first minute %d, want 65", allowed)
	}
	s.redis.Advance(500 * time.Millisecond)
	err := try()
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeRateLimited || ae.RetryAfter < 400*time.Millisecond || ae.RetryAfter > 600*time.Millisecond {
		t.Fatalf("half a slot later: %v", err)
	}
	if s.balance(t, w) != 65 {
		t.Fatalf("balance %d", s.balance(t, w))
	}
}
