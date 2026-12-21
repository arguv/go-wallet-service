package postgres_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres"
	"github.com/arguv/go-wallet-service/internal/testsupport/faultproxy"
)

// R-DB-5: BEGIN and the SET LOCAL timeouts go in one simple-protocol round
// trip, and the settings are in force inside the work function.
func TestBeginSetsTimeoutsAndIsolation(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	if q := postgres.BeginQuery(ports.TxOptions{}); !strings.HasPrefix(q, "BEGIN ISOLATION LEVEL READ COMMITTED; SET LOCAL lock_timeout = '10s'") {
		t.Fatalf("begin query %q", q)
	}
	for _, tc := range []struct {
		opts                      ports.TxOptions
		iso, lock, readOnly, stmt string
	}{
		{ports.TxOptions{}, "read committed", "10s", "off", "15s"},
		{ports.TxOptions{Isolation: ports.RepeatableReadReadOnly}, "repeatable read", "10s", "on", "15s"},
		{ports.TxOptions{LockTimeout: 250 * time.Millisecond}, "read committed", "250ms", "off", "15s"},
	} {
		err := e.st.Do(ctxT(t), tc.opts, func(ctx context.Context, tx ports.Tx) error {
			var iso, lock, ro, stmt, idle string
			err := postgres.RawTx(tx).QueryRow(ctx, `SELECT current_setting('transaction_isolation'), current_setting('lock_timeout'),
				current_setting('transaction_read_only'), current_setting('statement_timeout'), current_setting('idle_in_transaction_session_timeout')`).
				Scan(&iso, &lock, &ro, &stmt, &idle)
			if err != nil {
				return err
			}
			if iso != tc.iso || lock != tc.lock || ro != tc.readOnly || stmt != tc.stmt || idle != "20s" {
				return fmt.Errorf("settings iso=%s lock=%s ro=%s stmt=%s idle=%s", iso, lock, ro, stmt, idle)
			}
			return nil
		})
		if err != nil {
			t.Errorf("%+v: %v", tc.opts, err)
		}
	}
}

// R-DB-6: 40P01 and 40001 re-run fn (with alert / unexpected log); business
// errors are returned unchanged and never retried; budget is bounded.
func TestRetryPolicy(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	for _, code := range []string{"40P01", "40001"} {
		var runs atomic.Int32
		err := e.st.Do(ctxT(t), ports.TxOptions{Name: "retry"}, func(ctx context.Context, tx ports.Tx) error {
			if runs.Add(1) == 1 {
				return &pgconn.PgError{Code: code, Message: "synthetic"}
			}
			return nil
		})
		if err != nil || runs.Load() != 2 {
			t.Fatalf("%s: err=%v runs=%d", code, err, runs.Load())
		}
	}
	logs := e.log.String()
	if !strings.Contains(logs, `"msg":"deadlock detected"`) || !strings.Contains(logs, `"alert":true`) ||
		!strings.Contains(logs, `"msg":"unexpected serialization failure"`) {
		t.Fatalf("retry logs missing: %s", logs)
	}
	var runs atomic.Int32
	err := e.st.Do(ctxT(t), ports.TxOptions{Name: "exhaust"}, func(context.Context, ports.Tx) error {
		runs.Add(1)
		return &pgconn.PgError{Code: "40P01"}
	})
	if !errors.Is(err, ports.ErrRetriesExhausted) || runs.Load() != 4 {
		t.Fatalf("exhaust: err=%v runs=%d (want 1 + 3 retries)", err, runs.Load())
	}
	biz := errors.New("business rejection")
	runs.Store(0)
	err = e.st.Do(ctxT(t), ports.TxOptions{}, func(context.Context, ports.Tx) error { runs.Add(1); return biz })
	if !errors.Is(err, biz) || runs.Load() != 1 {
		t.Fatalf("business error: %v runs=%d", err, runs.Load())
	}
	// a deadline too close for another attempt stops retrying
	ctx, cancel := context.WithTimeout(context.Background(), 900*time.Millisecond)
	defer cancel()
	runs.Store(0)
	err = e.st.Do(ctx, ports.TxOptions{}, func(context.Context, ports.Tx) error { runs.Add(1); return &pgconn.PgError{Code: "40001"} })
	if !errors.Is(err, ports.ErrRetriesExhausted) || runs.Load() != 1 {
		t.Fatalf("deadline budget: %v runs=%d", err, runs.Load())
	}
}

// R-DB-6: a real two-session deadlock is detected by PostgreSQL and the loser
// is retried transparently; both units of work commit.
func TestRealDeadlockIsRetried(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	a := e.createWallet(t, "alice", domain.USD)
	b := e.createWallet(t, "bob", domain.USD)
	var barrier sync.WaitGroup
	barrier.Add(2)
	var first [2]atomic.Bool
	lockBoth := func(i int, x, y domain.WalletID) error {
		return e.st.Do(ctxT(t), ports.TxOptions{Name: "deadlock"}, func(ctx context.Context, tx ports.Tx) error {
			raw := postgres.RawTx(tx)
			if _, err := raw.Exec(ctx, "SELECT 1 FROM wallets WHERE id = $1 FOR NO KEY UPDATE", string(x)); err != nil {
				return err
			}
			if first[i].CompareAndSwap(false, true) {
				barrier.Done()
				barrier.Wait()
			}
			_, err := raw.Exec(ctx, "SELECT 1 FROM wallets WHERE id = $1 FOR NO KEY UPDATE", string(y))
			return err
		})
	}
	errs := make(chan error, 2)
	go func() { errs <- lockBoth(0, a, b) }()
	go func() { errs <- lockBoth(1, b, a) }()
	for range 2 {
		if err := <-errs; err != nil {
			t.Fatalf("deadlock not retried: %v", err)
		}
	}
	if !strings.Contains(e.log.String(), "deadlock detected") {
		t.Fatal("deadlock alert log missing")
	}
}

// R-DB-4 / R-DB-6: 55P03 is not retried and maps to ErrLockTimeout.
func TestLockTimeout(t *testing.T) {
	e := newEnv(t, postgres.Options{LockTimeout: 200 * time.Millisecond})
	w := e.createWallet(t, "alice", domain.USD)
	ctx := ctxT(t)
	holder, err := e.db.Owner.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = holder.Rollback(ctx) }()
	if _, err := holder.Exec(ctx, "SELECT 1 FROM wallets WHERE id = $1 FOR UPDATE", string(w)); err != nil {
		t.Fatal(err)
	}
	var runs atomic.Int32
	start := time.Now()
	err = e.st.Do(ctx, ports.TxOptions{Name: "lock"}, func(ctx context.Context, tx ports.Tx) error {
		runs.Add(1)
		_, err := tx.Wallets().LockCustomerWallets(ctx, []domain.WalletID{w})
		return err
	})
	if !errors.Is(err, ports.ErrLockTimeout) || runs.Load() != 1 {
		t.Fatalf("got %v runs=%d", err, runs.Load())
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("lock timeout override not applied")
	}
}

// R-DB-4: wallets are locked by ONE ordered statement; ids are sorted and
// de-duplicated; system wallets are never returned (never locked).
func TestLockCustomerWalletsSortsDedupsAndSkipsSystem(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	a := e.createWallet(t, "alice", domain.USD)
	b := e.createWallet(t, "bob", domain.USD)
	err := e.st.Do(ctxT(t), ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
		ws, err := tx.Wallets().LockCustomerWallets(ctx, []domain.WalletID{b, a, b, domain.SystemWalletID(domain.USD)})
		if err != nil {
			return err
		}
		if len(ws) != 2 || ws[0].ID >= ws[1].ID {
			return fmt.Errorf("locked %+v", ws)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
}

// R-L-2 Option A: a deposit neither updates nor locks the system wallet row,
// and its entry has no balance_after.
func TestDepositDoesNotTouchSystemWallet(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	sys := string(domain.SystemWalletID(domain.USD))
	xmin := func() string {
		var x string
		if err := e.db.Owner.QueryRow(ctxT(t), "SELECT xmin::text FROM wallets WHERE id = $1", sys).Scan(&x); err != nil {
			t.Fatal(err)
		}
		return x
	}
	before := xmin()
	// hold an exclusive row lock on the system wallet: a deposit must not wait for it
	ctx := ctxT(t)
	holder, err := e.db.Owner.Begin(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := holder.Exec(ctx, "SELECT 1 FROM wallets WHERE id = $1 FOR NO KEY UPDATE", sys); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() { e.deposit(t, w, domain.USD, 500); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		t.Fatal("deposit blocked on the system wallet row lock")
	}
	_ = holder.Rollback(ctx)
	if after := xmin(); after != before {
		t.Fatalf("system wallet row was updated (xmin %s -> %s)", before, after)
	}
	var nullBal bool
	if err := e.db.Owner.QueryRow(ctx, "SELECT balance_minor IS NULL FROM wallets WHERE id = $1", sys).Scan(&nullBal); err != nil || !nullBal {
		t.Fatalf("system balance must stay NULL: %v", err)
	}
	if n := e.count(t, "SELECT count(*) FROM ledger_entries WHERE wallet_id = $1 AND balance_after_minor IS NULL AND amount_minor = -500", sys); n != 1 {
		t.Fatalf("system entry: %d", n)
	}
	if n := e.count(t, "SELECT count(*) FROM ledger_entries WHERE wallet_id = $1 AND balance_after_minor = 500", string(w)); n != 1 {
		t.Fatalf("customer entry: %d", n)
	}
}

// R-DB-7 / AD-5: client cancellation before COMMIT rolls back and returns the
// context error.
func TestCancelBeforeCommitRollsBack(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	ctx, cancel := context.WithCancel(context.Background())
	err := e.st.Do(ctx, ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
		if err := tx.Wallets().UpdateBalance(ctx, w, 99, time.Now()); err != nil {
			return err
		}
		cancel()
		_, err := tx.Wallets().LockCustomerWallets(ctx, []domain.WalletID{w})
		return err
	})
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("got %v", err)
	}
	if e.balance(t, w) != 0 {
		t.Fatal("cancelled work was committed")
	}
}

// R-DB-7: a backend killed during the work function ⇒ ErrUnavailable (COMMIT
// never sent, nothing committed).
func TestBackendKilledBeforeCommit(t *testing.T) {
	var su *pgx.Conn
	var kill atomic.Bool
	e := newEnv(t, postgres.Options{Hooks: &postgres.Hooks{AfterBegin: func(ctx context.Context, pid uint32) error {
		if kill.Load() {
			if _, err := su.Exec(ctx, "SELECT pg_terminate_backend($1)", int64(pid)); err != nil {
				return err
			}
		}
		return nil
	}}})
	su = e.db.SuperConn(t)
	w := e.createWallet(t, "alice", domain.USD)
	kill.Store(true)
	err := e.st.Do(ctxT(t), ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
		return tx.Wallets().UpdateBalance(ctx, w, 42, time.Now())
	})
	kill.Store(false)
	if !errors.Is(err, ports.ErrUnavailable) {
		t.Fatalf("got %v", err)
	}
	if e.balance(t, w) != 0 {
		t.Fatal("killed transaction committed")
	}
}

// R-DB-7: COMMIT faults through the protocol-aware proxy.
//   - dropped before reaching the server ⇒ ErrCommitUnknown, nothing committed
//   - applied but unanswered            ⇒ ErrCommitUnknown, committed
func TestCommitOutcomeUnknown(t *testing.T) {
	e := newEnv(t, postgres.Options{})
	w := e.createWallet(t, "alice", domain.USD)
	for _, tc := range []struct {
		name      string
		action    faultproxy.Action
		committed bool
	}{
		{"drop before forward", faultproxy.DropBeforeForward, false},
		{"forward then drop", faultproxy.ForwardThenDrop, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			pool := proxiedPool(t, e)
			px := pool.proxy
			st := postgres.New(pool.Pool, postgres.Options{})
			before := e.balance(t, w)
			px.OnQuery(faultproxy.IsCommit, tc.action, true)
			err := st.Do(ctxT(t), ports.TxOptions{}, func(ctx context.Context, tx ports.Tx) error {
				return tx.Wallets().UpdateBalance(ctx, w, before+1, time.Now())
			})
			if !errors.Is(err, ports.ErrCommitUnknown) {
				t.Fatalf("got %v, want ErrCommitUnknown", err)
			}
			if px.Hits() != 1 {
				t.Fatalf("proxy rule hits = %d", px.Hits())
			}
			after := e.balance(t, w)
			if (after == before+1) != tc.committed {
				t.Fatalf("committed=%v, want %v", after == before+1, tc.committed)
			}
		})
	}
	// keep reconcile clean: balance must match entries again
	_, _ = e.db.SuperConn(t).Exec(ctxT(t), "UPDATE wallets SET balance_minor = 0 WHERE id = $1", string(w))
}

type proxied struct {
	*pgxpool.Pool
	proxy *faultproxy.Proxy
}

func proxiedPool(t *testing.T, e *env) proxied {
	t.Helper()
	cfg, err := pgxpool.ParseConfig(e.db.AppDSN)
	if err != nil {
		t.Fatal(err)
	}
	px := faultproxy.Start(t, net.JoinHostPort(cfg.ConnConfig.Host, fmt.Sprint(cfg.ConnConfig.Port)))
	host, port, _ := net.SplitHostPort(px.Addr())
	cfg.ConnConfig.Host = host
	_, _ = fmt.Sscan(port, &cfg.ConnConfig.Port)
	cfg.MaxConns = 2
	p, err := pgxpool.NewWithConfig(context.Background(), cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return proxied{Pool: p, proxy: px}
}

func TestErrorClassification(t *testing.T) {
	pg := func(code string) error { return &pgconn.PgError{Code: code} }
	work := []struct {
		err  error
		want string
	}{
		{pg("40P01"), "retryable"}, {pg("40001"), "retryable"}, {pg("55P03"), "lock_timeout"},
		{pg("08006"), "unavailable"}, {pg("57P01"), "unavailable"}, {pg("53300"), "unavailable"},
		{pg("23505"), "other"}, {pg("23514"), "other"}, {errors.New("app error"), "other"},
		{postgres.WrapDB(io.ErrUnexpectedEOF), "unavailable"}, {io.EOF, "unavailable"}, {net.ErrClosed, "unavailable"},
		{ports.ErrFenceLost, "other"},
	}
	for _, c := range work {
		if got := postgres.ClassifyWork(c.err); got != c.want {
			t.Errorf("ClassifyWork(%v) = %s, want %s", c.err, got, c.want)
		}
	}
	commit := []struct {
		err  error
		want string
	}{
		{pg("40P01"), "retryable"}, {pg("40001"), "retryable"}, {pg("23514"), "rejected"}, {pg("P0001"), "rejected"},
		{pgx.ErrTxCommitRollback, "rejected"}, {pg("57P01"), "unknown"}, {pg("08006"), "unknown"},
		{io.ErrUnexpectedEOF, "unknown"}, {context.DeadlineExceeded, "unknown"}, {errors.New("conn closed"), "unknown"},
	}
	for _, c := range commit {
		if got := postgres.ClassifyCommit(c.err); got != c.want {
			t.Errorf("ClassifyCommit(%v) = %s, want %s", c.err, got, c.want)
		}
	}
}
