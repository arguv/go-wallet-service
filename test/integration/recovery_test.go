package integration

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/testsupport/faultproxy"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
)

// proxiedStore puts the money unit of work behind the PostgreSQL fault proxy.
func proxiedStore(px **faultproxy.Proxy) func(t *testing.T, db *pgtest.DB) *postgres.Store {
	return func(t *testing.T, db *pgtest.DB) *postgres.Store {
		cfg, err := pgxpool.ParseConfig(db.AppDSN)
		if err != nil {
			t.Fatal(err)
		}
		p := faultproxy.Start(t, net.JoinHostPort(cfg.ConnConfig.Host, fmt.Sprint(cfg.ConnConfig.Port)))
		host, port, _ := net.SplitHostPort(p.Addr())
		cfg.ConnConfig.Host = host
		_, _ = fmt.Sscan(port, &cfg.ConnConfig.Port)
		cfg.MaxConns = 4
		pool, err := pgxpool.NewWithConfig(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		*px = p
		return postgres.New(pool, postgres.Options{})
	}
}

// R-DB-7: COMMIT applied but unanswered ⇒ the claim is never released; the
// record (read on a fresh context) shows our token terminal ⇒ the original
// outcome is returned; a retry replays; money moved once.
func TestCommitAppliedButUnanswered(t *testing.T) {
	var px *faultproxy.Proxy
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}, pool: proxiedStore(&px)})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	alice := call(t, "alice")
	cmd := app.TransferCommand{IdempotencyKey: "fwd-drop", From: a, To: b, Amount: usd(300)}
	px.OnQuery(faultproxy.IsCommit, faultproxy.ForwardThenDrop, true)
	res, err := s.svc.Transfer(ctxT(t), alice, cmd)
	if err != nil || res.Replayed || res.Outcome.Status != ports.StatusCompleted {
		t.Fatalf("got %+v %v", res, err)
	}
	if px.Hits() != 1 {
		t.Fatalf("fault not injected (hits %d)", px.Hits())
	}
	again, err := s.svc.Transfer(ctxT(t), alice, cmd)
	if err != nil || !again.Replayed || again.Outcome.CommandID != res.Outcome.CommandID {
		t.Fatalf("retry: %+v %v", again, err)
	}
	if s.balance(t, a) != 700 || s.balance(t, b) != 300 {
		t.Fatalf("balances %d/%d", s.balance(t, a), s.balance(t, b))
	}
}

// R-DB-7: COMMIT dropped before reaching the server ⇒ OUTCOME_UNKNOWN (503),
// claim kept (processing); retries see IN_PROGRESS until the lease expires,
// then the stale takeover executes exactly once.
func TestCommitLostOutcomeUnknownThenTakeover(t *testing.T) {
	var px *faultproxy.Proxy
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}, pool: proxiedStore(&px)})
	a := s.wallet(t, "alice", domain.USD, 1_000)
	b := s.wallet(t, "bob", domain.USD, 0)
	alice := call(t, "alice")
	cmd := app.TransferCommand{IdempotencyKey: "drop", From: a, To: b, Amount: usd(300)}
	px.OnQuery(faultproxy.IsCommit, faultproxy.DropBeforeForward, true)
	_, err := s.svc.Transfer(ctxT(t), alice, cmd)
	var ae *app.Error
	if !errors.As(err, &ae) || ae.Code != domain.CodeOutcomeUnknown || ae.RetryAfter != time.Second {
		t.Fatalf("got %v", err)
	}
	rec, err := s.record(t, alice.Actor.Scope(), "drop")
	if err != nil || rec.Status != ports.StatusProcessing {
		t.Fatalf("claim must be kept: %+v %v", rec, err)
	}
	if s.balance(t, a) != 1_000 {
		t.Fatal("dropped COMMIT applied")
	}
	if _, err := s.svc.Transfer(ctxT(t), alice, cmd); code(err) != domain.CodeIdempotencyKeyInProgress {
		t.Fatalf("retry during lease: %v", err)
	}
	s.db.ExpireLease(t, alice.Actor.Scope(), "drop")
	res, err := s.svc.Transfer(ctxT(t), alice, cmd)
	if err != nil || res.Replayed {
		t.Fatalf("takeover: %+v %v", res, err)
	}
	if s.balance(t, a) != 700 || s.count(t, "SELECT count(*) FROM transactions WHERE type = 'transfer'") != 1 {
		t.Fatal("not exactly once")
	}
	if n := s.count(t, "SELECT count(*) FROM audit_logs WHERE error_code = 'OUTCOME_UNKNOWN' AND outcome = 'failed'"); n != 1 {
		t.Fatalf("outcome-unknown audit rows %d", n)
	}
}

// R-T-2: client disconnect / worker failure at each executor step ⇒ nothing
// committed, claim released (retry with the same key executes once).
func TestFailureAtEachStep(t *testing.T) {
	for _, st := range []app.Step{app.StepAfterClaim, app.StepAfterRateLimit, app.StepAfterEntries} {
		for _, mode := range []string{"cancel", "error"} {
			t.Run(string(st)+"/"+mode, func(t *testing.T) {
				var armed sync.Once
				var fire bool
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				s := newStack(t, opts{limiter: ratelimit.Unlimited{}, hooks: hookFunc(func(c context.Context, got app.Step) error {
					if got != st {
						return nil
					}
					fire = false
					armed.Do(func() { fire = true })
					if !fire {
						return nil
					}
					if mode == "cancel" {
						cancel()
						<-c.Done()
						return c.Err()
					}
					return errors.New("injected worker failure")
				})})
				a := s.wallet(t, "alice", domain.USD, 1_000)
				b := s.wallet(t, "bob", domain.USD, 0)
				alice := call(t, "alice")
				cmd := app.TransferCommand{IdempotencyKey: "step", From: a, To: b, Amount: usd(10)}
				_, err := s.svc.Transfer(ctx, alice, cmd)
				want := domain.CodeServiceUnavailable
				if mode == "cancel" {
					want = domain.CodeRequestCancelled
				}
				if code(err) != want {
					t.Fatalf("got %v, want %s", err, want)
				}
				if s.balance(t, a) != 1_000 {
					t.Fatal("money moved")
				}
				if _, err := s.record(t, alice.Actor.Scope(), "step"); !errors.Is(err, ports.ErrNotFound) {
					t.Fatalf("claim not released: %v", err)
				}
				if _, err := s.svc.Transfer(ctxT(t), alice, cmd); err != nil {
					t.Fatalf("retry: %v", err)
				}
				if s.balance(t, a) != 990 {
					t.Fatal("retry not executed exactly once")
				}
			})
		}
	}
}

// R-DB-4: 200 opposite-direction transfers in parallel: no deadlock error
// surfaces, no overdraft, totals conserved.
func TestOppositeTransfersNoDeadlockNoOverdraft(t *testing.T) {
	s := newStack(t, opts{limiter: ratelimit.Unlimited{}})
	a := s.wallet(t, "alice", domain.USD, 5_000)
	b := s.wallet(t, "bob", domain.USD, 5_000)
	var wg sync.WaitGroup
	errs := make(chan error, 200)
	for i := range 200 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			var err error
			if i%2 == 0 {
				_, err = s.svc.Transfer(context.Background(), call(t, "alice"), app.TransferCommand{IdempotencyKey: fmt.Sprintf("a%d", i), From: a, To: b, Amount: usd(int64(37 + i))})
			} else {
				_, err = s.svc.Transfer(context.Background(), call(t, "bob"), app.TransferCommand{IdempotencyKey: fmt.Sprintf("b%d", i), From: b, To: a, Amount: usd(int64(41 + i))})
			}
			if err != nil && code(err) != domain.CodeInsufficientFunds {
				errs <- err
			}
		}()
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Errorf("unexpected: %v", err)
	}
	ba, bb := s.balance(t, a), s.balance(t, b)
	if ba < 0 || bb < 0 || ba+bb != 10_000 {
		t.Fatalf("balances %d + %d", ba, bb)
	}
	// reconcile runs in the pgtest cleanup (balance_after chains, sums, Option A)
}
