package postgres_test

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"os"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgconn"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/idgen"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/testsupport/pgtest"
)

// TestMain starts one embedded PostgreSQL 16 for the package; the template is
// migrated with the real migrations and every clone is reconciled on cleanup.
func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

var ids = idgen.New()

func newID() string { return ids.NewID() }

// syncBuf is a goroutine-safe log sink.
type syncBuf struct {
	mu sync.Mutex
	b  bytes.Buffer
}

func (s *syncBuf) Write(p []byte) (int, error) { s.mu.Lock(); defer s.mu.Unlock(); return s.b.Write(p) }
func (s *syncBuf) String() string              { s.mu.Lock(); defer s.mu.Unlock(); return s.b.String() }

// env is one disposable database with a Store on the restricted app role.
type env struct {
	db  *pgtest.DB
	st  *postgres.Store
	log *syncBuf
}

func newEnv(t *testing.T, o postgres.Options) *env {
	t.Helper()
	db := pgtest.NewDB(t)
	buf := &syncBuf{}
	if o.Log == nil {
		o.Log = slog.New(slog.NewJSONHandler(buf, &slog.HandlerOptions{Level: slog.LevelDebug}))
	}
	return &env{db: db, st: postgres.New(db.App, o), log: buf}
}

func ctxT(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func errorsIs(err, target error) bool { return errors.Is(err, target) }

func pgCode(err error) string {
	var pe *pgconn.PgError
	if errors.As(err, &pe) {
		return pe.Code
	}
	return ""
}

// createWallet inserts an active zero-balance customer wallet.
func (e *env) createWallet(t *testing.T, owner string, c domain.Currency) domain.WalletID {
	t.Helper()
	id := domain.WalletID(newID())
	now := time.Now().UTC().Truncate(time.Microsecond)
	err := e.st.Do(ctxT(t), ports.TxOptions{Name: "test.create"}, func(ctx context.Context, tx ports.Tx) error {
		return tx.Wallets().Create(ctx, domain.Wallet{ID: id, OwnerID: owner, Currency: c, Status: domain.WalletActive, CreatedAt: now, UpdatedAt: now})
	})
	if err != nil {
		t.Fatal(err)
	}
	return id
}

// deposit books a balanced deposit from the system wallet (Option A: the
// system row is neither locked nor updated).
func (e *env) deposit(t *testing.T, to domain.WalletID, c domain.Currency, amount int64) domain.TransactionID {
	t.Helper()
	txID := domain.TransactionID(newID())
	err := e.st.Do(ctxT(t), ports.TxOptions{Name: "test.deposit"}, func(ctx context.Context, tx ports.Tx) error {
		ws, err := tx.Wallets().LockCustomerWallets(ctx, []domain.WalletID{to})
		if err != nil {
			return err
		}
		if len(ws) != 1 {
			return errors.New("wallet not found")
		}
		now := time.Now().UTC().Truncate(time.Microsecond)
		bal := ws[0].BalanceMinor + amount
		if err := tx.Ledger().InsertTransaction(ctx, domain.Transaction{ID: txID, Type: domain.TxDeposit, Currency: c, AmountMinor: amount,
			FromWalletID: domain.SystemWalletID(c), ToWalletID: to, Metadata: map[string]string{"k": "v"}, InitiatedBy: "user:test",
			RequestID: "req", CreatedAt: now}); err != nil {
			return err
		}
		if err := tx.Ledger().InsertEntries(ctx, domain.Postings(txID, c, amount, domain.SystemWalletID(c), nil, to, bal, now)); err != nil {
			return err
		}
		return tx.Wallets().UpdateBalance(ctx, to, bal, now)
	})
	if err != nil {
		t.Fatal(err)
	}
	return txID
}

// transfer books a balanced customer-to-customer transfer.
func (e *env) transfer(t *testing.T, from, to domain.WalletID, c domain.Currency, amount int64) domain.TransactionID {
	t.Helper()
	txID := domain.TransactionID(newID())
	err := e.st.Do(ctxT(t), ports.TxOptions{Name: "test.transfer"}, func(ctx context.Context, tx ports.Tx) error {
		ws, err := tx.Wallets().LockCustomerWallets(ctx, []domain.WalletID{to, from})
		if err != nil {
			return err
		}
		bal := map[domain.WalletID]int64{}
		for _, w := range ws {
			bal[w.ID] = w.BalanceMinor
		}
		now := time.Now().UTC().Truncate(time.Microsecond)
		fa, ta := bal[from]-amount, bal[to]+amount
		if err := tx.Ledger().InsertTransaction(ctx, domain.Transaction{ID: txID, Type: domain.TxTransfer, Currency: c, AmountMinor: amount,
			FromWalletID: from, ToWalletID: to, Reference: "ref", InitiatedBy: "user:test", CreatedAt: now}); err != nil {
			return err
		}
		if err := tx.Ledger().InsertEntries(ctx, domain.Postings(txID, c, amount, from, &fa, to, ta, now)); err != nil {
			return err
		}
		if err := tx.Wallets().UpdateBalance(ctx, from, fa, now); err != nil {
			return err
		}
		return tx.Wallets().UpdateBalance(ctx, to, ta, now)
	})
	if err != nil {
		t.Fatal(err)
	}
	return txID
}

func (e *env) balance(t *testing.T, id domain.WalletID) int64 {
	t.Helper()
	w, err := e.st.GetWallet(ctxT(t), id)
	if err != nil {
		t.Fatal(err)
	}
	return w.BalanceMinor
}

func (e *env) count(t *testing.T, sql string, args ...any) int64 {
	t.Helper()
	var n int64
	if err := e.db.Owner.QueryRow(ctxT(t), sql, args...).Scan(&n); err != nil {
		t.Fatal(err)
	}
	return n
}
