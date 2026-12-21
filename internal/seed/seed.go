// Package seed creates the demo wallets (Alice and Bob, USD + AMD, fixed ids)
// and funds them through the normal Deposit use case with the Unlimited rate
// limiter (architecture §14, AD-14). Re-running replays: no double funding.
package seed

import (
	"context"
	"fmt"
	"log/slog"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/store/ratelimit"
)

// Wallet is one seeded wallet with its opening deposit.
type Wallet struct {
	ID       domain.WalletID
	Owner    string
	Amount   string // decimal string
	Currency domain.Currency
}

// Wallets are the fixed demo wallets.
var Wallets = []Wallet{
	{ID: "01J0SEEDA00000000000000840", Owner: "alice", Currency: domain.USD, Amount: "1500.00"},
	{ID: "01J0SEEDA00000000000000051", Owner: "alice", Currency: domain.AMD, Amount: "500000.00"},
	{ID: "01J0SEEDB00000000000000840", Owner: "bob", Currency: domain.USD, Amount: "250.00"},
	{ID: "01J0SEEDB00000000000000051", Owner: "bob", Currency: domain.AMD, Amount: "100000.00"},
}

// Run seeds through the application-role DSN.
func Run(ctx context.Context, appDSN string, log *slog.Logger) error {
	if log == nil {
		log = slog.New(slog.DiscardHandler)
	}
	pool, err := postgres.NewPool(ctx, appDSN, postgres.PoolOptions{MaxConns: 4, MinConns: 0})
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := postgres.CheckRestrictedRole(ctx, pool); err != nil {
		return err
	}
	store := postgres.New(pool, postgres.Options{Log: log})
	ids := idgen.New()
	svc, err := app.NewService(app.Deps{UoW: store, Idempotency: store.Idempotency(), Audit: store.AuditLog(),
		Limiter: ratelimit.Unlimited{}, Queries: store, IDs: ids, Log: log}, app.Options{})
	if err != nil {
		return err
	}
	return Seed(ctx, svc, ids.NewID, log)
}

// Seed runs the seeding logic against a service (tests use it directly).
func Seed(ctx context.Context, svc *app.Service, newID func() string, log *slog.Logger) error {
	for _, w := range Wallets {
		actor, err := app.NewUserActor(w.Owner)
		if err != nil {
			return err
		}
		call := app.Call{Actor: actor, RequestID: newID(), Channel: app.ChannelCLI}
		created, err := svc.EnsureWallet(ctx, call, w.ID, w.Currency)
		if err != nil {
			return fmt.Errorf("seed: wallet %s: %w", w.ID, err)
		}
		amt, err := domain.ParseAmount(w.Amount, w.Currency)
		if err != nil {
			return err
		}
		res, err := svc.Deposit(ctx, call, app.DepositCommand{IdempotencyKey: "seed-v1-" + string(w.ID), WalletID: w.ID, Amount: amt,
			Reference: "opening balance"})
		if err != nil {
			return fmt.Errorf("seed: deposit %s: %w", w.ID, err)
		}
		log.InfoContext(ctx, "seeded wallet", "wallet_id", string(w.ID), "owner", w.Owner, "currency", string(w.Currency),
			"created", created, "replayed", res.Replayed)
	}
	return nil
}
