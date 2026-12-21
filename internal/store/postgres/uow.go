package postgres

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/store/postgres/sqlcdb"
)

// Retry policy constants (architecture §8.4).
const (
	maxRetries     = 3
	commitTimeout  = 5 * time.Second
	minRetryBudget = time.Second
	defaultCleanup = 2 * time.Second
)

// Store implements ports.UnitOfWork, ports.IdempotencyStore, ports.AuditLog,
// ports.Queries and ports.HealthChecker on one pool.
type Store struct {
	pool    *pgxpool.Pool
	q       *sqlcdb.Queries
	log     *slog.Logger
	hooks   *Hooks
	cleanup time.Duration
	lockTO  time.Duration
}

// Options configure a Store.
type Options struct {
	Log            *slog.Logger
	Hooks          *Hooks // test-only
	CleanupTimeout time.Duration
	// LockTimeout overrides the 10 s lock_timeout of every unit of work
	// (tests use a short value to exercise 55P03). 0 = default.
	LockTimeout time.Duration
}

// New wraps a pool.
func New(pool *pgxpool.Pool, o Options) *Store {
	if o.Log == nil {
		o.Log = slog.New(slog.DiscardHandler)
	}
	if o.CleanupTimeout == 0 {
		o.CleanupTimeout = defaultCleanup
	}
	return &Store{pool: pool, q: sqlcdb.New(pool), log: o.Log, hooks: o.Hooks, cleanup: o.CleanupTimeout, lockTO: o.LockTimeout}
}

// Pool exposes the underlying pool (wiring, health, tests).
func (s *Store) Pool() *pgxpool.Pool { return s.pool }

func beginQuery(o ports.TxOptions) string {
	iso := "BEGIN ISOLATION LEVEL READ COMMITTED"
	if o.Isolation == ports.RepeatableReadReadOnly {
		iso = "BEGIN ISOLATION LEVEL REPEATABLE READ READ ONLY"
	}
	lock := "10s"
	if o.LockTimeout > 0 {
		lock = fmt.Sprintf("%dms", o.LockTimeout.Milliseconds())
	}
	// One simple-protocol round trip (no arguments): BEGIN + SET LOCAL timeouts (R-DB-5).
	return iso + "; SET LOCAL lock_timeout = '" + lock + "'; SET LOCAL statement_timeout = '15s'; " +
		"SET LOCAL idle_in_transaction_session_timeout = '20s'"
}

func (s *Store) cleanupCtx(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.cleanup)
}

// Do runs fn in one transaction with the retry policy of architecture §8.4.
func (s *Store) Do(ctx context.Context, opts ports.TxOptions, fn func(ctx context.Context, tx ports.Tx) error) error {
	for attempt := 1; ; attempt++ {
		err := s.attempt(ctx, opts, fn)
		if err == nil {
			return nil
		}
		var r *retryable
		if !errors.As(err, &r) {
			return err
		}
		if attempt > maxRetries {
			return fmt.Errorf("%w: %s after %d attempts: %w", ports.ErrRetriesExhausted, opts.Name, attempt, r.err)
		}
		if dl, ok := ctx.Deadline(); ok && time.Until(dl) < minRetryBudget {
			return fmt.Errorf("%w: %s: deadline too close: %w", ports.ErrRetriesExhausted, opts.Name, r.err)
		}
		base := 20 * time.Millisecond << (attempt - 1)
		d := min(base/2+time.Duration(rand.Int64N(int64(base))), 250*time.Millisecond) // #nosec G404 -- jitter only
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(d):
		}
	}
}

type retryable struct{ err error }

func (r *retryable) Error() string { return "retryable: " + r.err.Error() }
func (r *retryable) Unwrap() error { return r.err }

func (s *Store) logRetry(ctx context.Context, name string, err error) {
	if pgCode(err) == "40P01" {
		s.log.ErrorContext(ctx, "deadlock detected", "alert", true, "tx", name, "err", err)
	} else {
		s.log.WarnContext(ctx, "unexpected serialization failure", "tx", name, "err", err)
	}
}

func (s *Store) attempt(ctx context.Context, opts ports.TxOptions, fn func(ctx context.Context, tx ports.Tx) error) error {
	if opts.LockTimeout == 0 {
		opts.LockTimeout = s.lockTO
	}
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{BeginQuery: beginQuery(opts)})
	if err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		return fmt.Errorf("%w: begin: %w", ports.ErrUnavailable, err)
	}
	pid := tx.Conn().PgConn().PID()
	rollback := func() {
		cctx, cancel := s.cleanupCtx(ctx)
		defer cancel()
		_ = tx.Rollback(cctx)
	}
	if s.hooks != nil && s.hooks.AfterBegin != nil {
		if err := s.hooks.AfterBegin(ctx, pid); err != nil {
			rollback()
			return err
		}
	}
	if err := fn(ctx, &txAdapter{q: s.q.WithTx(tx), raw: tx}); err != nil {
		rollback()
		switch classifyWork(err) {
		case classRetryable:
			s.logRetry(ctx, opts.Name, err)
			return &retryable{err: err}
		case classLockTimeout:
			return fmt.Errorf("%w: %w", ports.ErrLockTimeout, err)
		case classUnavailable:
			if ctx.Err() != nil {
				return fmt.Errorf("%w: %w", ctx.Err(), err)
			}
			return fmt.Errorf("%w: %w", ports.ErrUnavailable, err)
		case classOther, classRejected, classUnknown:
		}
		if ctx.Err() != nil && !errors.Is(err, ctx.Err()) {
			return fmt.Errorf("%w: %w", ctx.Err(), err)
		}
		return err
	}
	if s.hooks != nil && s.hooks.BeforeCommit != nil {
		if err := s.hooks.BeforeCommit(ctx, pid); err != nil {
			rollback()
			return err
		}
	}
	// COMMIT on a detached context: client cancellation aborts only before COMMIT (AD-5).
	cctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), commitTimeout)
	defer cancel()
	err = tx.Commit(cctx)
	if err == nil {
		return nil
	}
	switch classifyCommit(err) {
	case classRetryable:
		s.logRetry(ctx, opts.Name, err)
		return &retryable{err: err}
	case classRejected:
		s.log.ErrorContext(ctx, "commit rejected", "tx", opts.Name, "err", err)
		return fmt.Errorf("%w: %w", ports.ErrCommitRejected, err)
	case classUnavailable:
		return fmt.Errorf("%w: commit not sent: %w", ports.ErrUnavailable, err)
	case classOther, classLockTimeout, classUnknown:
	}
	return fmt.Errorf("%w: %w", ports.ErrCommitUnknown, err)
}

// txAdapter wraps the sqlc queries bound to one pgx.Tx.
type txAdapter struct {
	q   *sqlcdb.Queries
	raw pgx.Tx // test access only (export_test.go)
}

func (t *txAdapter) Wallets() ports.WalletRepo            { return walletRepo{t.q} }
func (t *txAdapter) Ledger() ports.LedgerRepo             { return ledgerRepo{t.q} }
func (t *txAdapter) Idempotency() ports.IdempotencyTxRepo { return idemTxRepo{t.q} }
func (t *txAdapter) Audit() ports.AuditRepo               { return auditRepo{t.q} }
