// Package integration holds cross-layer invariant tests: app.Service wired to
// the real PostgreSQL store (embedded PostgreSQL 16 clone per test) and the
// real GCRA limiter (go-redis against miniredis). Architecture §16.1, AD-4.
package integration

import (
	"context"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/logx"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
	"github.com/arguv/go-wallet-service/internal/store/redis"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
	"github.com/arguv/go-wallet-service/internal/testsupport/redistest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

type stack struct {
	db    *pgtest.DB
	st    *postgres.Store
	svc   *app.Service
	setup *app.Service     // same store, Unlimited limiter: funds wallets without consuming allowance
	redis *redistest.Redis // nil when an explicit limiter is used
	lim   ports.RateLimiter
}

type opts struct {
	limiter ports.RateLimiter // nil ⇒ real GCRA on miniredis (60/min, burst 5)
	hooks   app.Hooks
	store   postgres.Options
	pool    func(t *testing.T, db *pgtest.DB) *postgres.Store // override (fault proxy)
}

func newStack(t *testing.T, o opts) *stack {
	t.Helper()
	db := pgtest.NewDB(t)
	s := &stack{db: db}
	if o.pool != nil {
		s.st = o.pool(t, db)
	} else {
		s.st = postgres.New(db.App, o.store)
	}
	s.lim = o.limiter
	if s.lim == nil {
		s.redis = redistest.Start(t)
		c, err := redis.NewClient(s.redis.URL(), 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = c.Close() })
		l, err := redis.NewLimiter(c, 60, 5, 2*time.Second)
		if err != nil {
			t.Fatal(err)
		}
		s.lim = l
	}
	// the claim/audit/read side always uses the direct pool
	direct := postgres.New(db.App, postgres.Options{})
	svc, err := app.NewService(app.Deps{UoW: s.st, Idempotency: direct.Idempotency(), Audit: direct.AuditLog(), Limiter: s.lim,
		Queries: direct, IDs: idgen.New(), Log: logx.Discard()}, app.Options{Hooks: o.hooks})
	if err != nil {
		t.Fatal(err)
	}
	s.svc = svc
	s.setup, err = app.NewService(app.Deps{UoW: direct, Idempotency: direct.Idempotency(), Audit: direct.AuditLog(),
		Limiter: ratelimit.Unlimited{}, Queries: direct, IDs: idgen.New()}, app.Options{})
	if err != nil {
		t.Fatal(err)
	}
	return s
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func call(t *testing.T, user string) app.Call {
	t.Helper()
	a, err := app.NewUserActor(user)
	if err != nil {
		t.Fatal(err)
	}
	return app.Call{Actor: a, RequestID: "req-" + user, Channel: app.ChannelREST}
}

func svcCall(t *testing.T, name string) app.Call {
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

// wallet creates a wallet for user and funds it through the Deposit use case
// (with an unlimited limiter so test setup never consumes allowance).
func (s *stack) wallet(t *testing.T, user string, c domain.Currency, fund int64) domain.WalletID {
	t.Helper()
	w, err := s.svc.CreateWallet(ctxT(t), call(t, user), app.CreateWalletCommand{Currency: c})
	if err != nil {
		t.Fatal(err)
	}
	if fund > 0 {
		if _, err := s.setup.Deposit(ctxT(t), call(t, user), app.DepositCommand{IdempotencyKey: "fund-" + string(w.ID), WalletID: w.ID,
			Amount: domain.Money{AmountMinor: fund, Currency: c}}); err != nil {
			t.Fatal(err)
		}
	}
	return w.ID
}

func (s *stack) balance(t *testing.T, id domain.WalletID) int64 {
	t.Helper()
	w, err := postgres.New(s.db.App, postgres.Options{}).GetWallet(ctxT(t), id)
	if err != nil {
		t.Fatal(err)
	}
	return w.BalanceMinor
}

func (s *stack) count(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := s.db.Owner.QueryRow(ctxT(t), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}

func (s *stack) record(t *testing.T, scope, key string) (ports.IdempotencyRecord, error) {
	t.Helper()
	return postgres.New(s.db.App, postgres.Options{}).Idempotency().Get(ctxT(t), scope, key)
}

// hookFunc adapts a function to app.Hooks.
type hookFunc func(ctx context.Context, s app.Step) error

func (h hookFunc) Step(ctx context.Context, s app.Step) error { return h(ctx, s) }

// countingLimiter wraps a limiter and counts calls.
type countingLimiter struct {
	mu    sync.Mutex
	inner ports.RateLimiter
	calls int
	check func(ctx context.Context)
}

func (c *countingLimiter) Allow(ctx context.Context, k ports.RateLimitKey) (ports.RateDecision, error) {
	c.mu.Lock()
	c.calls++
	c.mu.Unlock()
	if c.check != nil {
		c.check(ctx)
	}
	return c.inner.Allow(ctx, k)
}

func (c *countingLimiter) n() int { c.mu.Lock(); defer c.mu.Unlock(); return c.calls }
