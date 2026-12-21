package seed_test

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/seed"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

// R-OPS-1 / AD-14: seed creates Alice and Bob (USD + AMD) under fixed ids,
// funds them through the Deposit use case, and is idempotent (replays, no
// double funding). Reconcile runs in the pgtest cleanup.
func TestSeedIdempotent(t *testing.T) {
	db := pgtest.NewDB(t)
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	for range 2 {
		if err := seed.Run(ctx, db.AppDSN, nil); err != nil {
			t.Fatal(err)
		}
	}
	st := postgres.New(db.App, postgres.Options{})
	want := map[domain.WalletID]int64{
		"01J0SEEDA00000000000000840": 150_000, "01J0SEEDA00000000000000051": 50_000_000,
		"01J0SEEDB00000000000000840": 25_000, "01J0SEEDB00000000000000051": 10_000_000,
	}
	for _, w := range seed.Wallets {
		if _, ok := domain.ParseWalletID(string(w.ID)); !ok {
			t.Fatalf("seed id %s is not canonical", w.ID)
		}
		got, err := st.GetWallet(ctx, w.ID)
		if err != nil || got.OwnerID != w.Owner || got.Currency != w.Currency || got.BalanceMinor != want[w.ID] {
			t.Fatalf("%s: %+v %v", w.ID, got, err)
		}
	}
	var deposits, replays int64
	if err := db.Owner.QueryRow(ctx, "SELECT count(*) FROM transactions WHERE type = 'deposit'").Scan(&deposits); err != nil {
		t.Fatal(err)
	}
	if err := db.Owner.QueryRow(ctx, "SELECT count(*) FROM audit_logs WHERE outcome = 'replayed' AND channel = 'cli'").Scan(&replays); err != nil {
		t.Fatal(err)
	}
	if deposits != 4 || replays != 4 {
		t.Fatalf("deposits=%d replays=%d", deposits, replays)
	}
}

func TestSeedRefusesOwnerRole(t *testing.T) {
	db := pgtest.NewDB(t)
	if err := seed.Run(context.Background(), db.OwnerDSN, nil); err == nil {
		t.Fatal("seed ran as the table owner")
	}
}
