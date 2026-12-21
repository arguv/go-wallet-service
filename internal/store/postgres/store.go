package postgres

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres/sqlcdb"
)

// Compile-time checks.
var (
	_ ports.UnitOfWork    = (*Store)(nil)
	_ ports.Queries       = (*Store)(nil)
	_ ports.HealthChecker = (*Store)(nil)
)

// Ping checks the database for readiness.
func (s *Store) Ping(ctx context.Context) error { return s.pool.Ping(ctx) }

// ---- autocommit idempotency store ----

// Idempotency returns the autocommit idempotency store.
func (s *Store) Idempotency() ports.IdempotencyStore { return idemStore{s} }

type idemStore struct{ s *Store }

// Claim implements architecture §8.5 "Claim implementation".
func (st idemStore) Claim(ctx context.Context, r ports.ClaimRequest) (ports.ClaimResult, error) {
	s := st.s
	leaseMs := r.Lease.Milliseconds()
	for range 3 {
		n, err := s.q.ClaimIdempotency(ctx, sqlcdb.ClaimIdempotencyParams{Scope: r.Scope, IdemKey: r.Key, Operation: r.Operation,
			RequestHash: r.RequestHash, OwnerToken: r.OwnerToken, LeaseMs: leaseMs})
		if err != nil {
			return ports.ClaimResult{}, fmt.Errorf("%w: claim: %w", ports.ErrUnavailable, err)
		}
		if n == 1 {
			return ports.ClaimResult{Won: true}, nil
		}
		res, retry, err := st.inspect(ctx, r, leaseMs)
		if err != nil || !retry {
			return res, err
		}
		// the record vanished (released) between INSERT and SELECT: claim again
	}
	return ports.ClaimResult{Locked: true}, nil
}

// inspect looks at an existing record in a short transaction: SKIP LOCKED
// distinguishes "a fenced worker holds it" from "terminal/processing".
func (st idemStore) inspect(ctx context.Context, r ports.ClaimRequest, leaseMs int64) (ports.ClaimResult, bool, error) {
	s := st.s
	tx, err := s.pool.BeginTx(ctx, pgx.TxOptions{BeginQuery: beginQuery(ports.TxOptions{Name: "claim"})})
	if err != nil {
		return ports.ClaimResult{}, false, fmt.Errorf("%w: claim begin: %w", ports.ErrUnavailable, err)
	}
	defer func() {
		cctx, cancel := s.cleanupCtx(ctx)
		defer cancel()
		_ = tx.Rollback(cctx)
	}()
	q := s.q.WithTx(tx)
	row, err := q.LockIdempotencyForTakeover(ctx, sqlcdb.LockIdempotencyForTakeoverParams{Scope: r.Scope, IdemKey: r.Key})
	if errors.Is(err, pgx.ErrNoRows) {
		cur, gerr := q.GetIdempotency(ctx, sqlcdb.GetIdempotencyParams{Scope: r.Scope, IdemKey: r.Key})
		if errors.Is(gerr, pgx.ErrNoRows) {
			return ports.ClaimResult{}, true, nil
		}
		if gerr != nil {
			return ports.ClaimResult{}, false, fmt.Errorf("%w: claim get: %w", ports.ErrUnavailable, gerr)
		}
		// A terminal record is immutable (guard trigger), so a row lock held by
		// another reader or by prune does not make it "in progress": replay it.
		if cur.Status != string(ports.StatusProcessing) {
			rec, err := recordFromRow(cur)
			if err != nil {
				return ports.ClaimResult{}, false, err
			}
			return ports.ClaimResult{Existing: &rec}, false, nil
		}
		return ports.ClaimResult{Locked: true}, false, nil
	}
	if err != nil {
		return ports.ClaimResult{}, false, fmt.Errorf("%w: claim lock: %w", ports.ErrUnavailable, err)
	}
	if row.LeaseExpired && row.RequestHash == r.RequestHash {
		n, err := q.TakeOverIdempotency(ctx, sqlcdb.TakeOverIdempotencyParams{NewToken: r.OwnerToken, LeaseMs: leaseMs, Scope: r.Scope, IdemKey: r.Key})
		if err != nil {
			return ports.ClaimResult{}, false, fmt.Errorf("%w: takeover: %w", ports.ErrUnavailable, err)
		}
		if n == 1 {
			if err := tx.Commit(ctx); err != nil {
				return ports.ClaimResult{}, false, fmt.Errorf("%w: takeover commit: %w", ports.ErrUnavailable, err)
			}
			s.log.InfoContext(ctx, "idempotency takeover", "scope", r.Scope)
			return ports.ClaimResult{Won: true, TookOver: true}, false, nil
		}
	}
	rec, err := recordFromRow(sqlcdb.IdempotencyRecord{Scope: row.Scope, IdempotencyKey: row.IdempotencyKey, Operation: row.Operation,
		RequestHash: row.RequestHash, Status: row.Status, OwnerToken: row.OwnerToken, LeaseExpiresAt: row.LeaseExpiresAt,
		OutcomeVersion: row.OutcomeVersion, OutcomeType: row.OutcomeType, OutcomeData: row.OutcomeData, ErrorCode: row.ErrorCode,
		CommandID: row.CommandID, CompletedAt: row.CompletedAt, CompactedAt: row.CompactedAt})
	if err != nil {
		return ports.ClaimResult{}, false, err
	}
	return ports.ClaimResult{Existing: &rec}, false, nil
}

func (st idemStore) Release(ctx context.Context, scope, key, token string) error {
	if _, err := st.s.q.ReleaseIdempotency(ctx, sqlcdb.ReleaseIdempotencyParams{Scope: scope, IdemKey: key, OwnerToken: token}); err != nil {
		return fmt.Errorf("%w: release: %w", ports.ErrUnavailable, err)
	}
	return nil
}

func (st idemStore) Get(ctx context.Context, scope, key string) (ports.IdempotencyRecord, error) {
	row, err := st.s.q.GetIdempotency(ctx, sqlcdb.GetIdempotencyParams{Scope: scope, IdemKey: key})
	if errors.Is(err, pgx.ErrNoRows) {
		return ports.IdempotencyRecord{}, ports.ErrNotFound
	}
	if err != nil {
		return ports.IdempotencyRecord{}, fmt.Errorf("%w: get record: %w", ports.ErrUnavailable, err)
	}
	return recordFromRow(row)
}

// ---- autocommit audit ----

// AuditLog returns the autocommit audit writer.
func (s *Store) AuditLog() ports.AuditLog { return auditLog{s} }

type auditLog struct{ s *Store }

func (a auditLog) Append(ctx context.Context, r ports.AuditRecord) error {
	p, err := auditParams(r)
	if err != nil {
		return err
	}
	if err := a.s.q.InsertAudit(ctx, p); err != nil {
		return fmt.Errorf("%w: audit: %w", ports.ErrUnavailable, err)
	}
	return nil
}

// ---- reads ----

func readErr(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return ports.ErrNotFound
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return fmt.Errorf("%w: %w", ports.ErrUnavailable, err)
}

// GetWallet reads one wallet.
func (s *Store) GetWallet(ctx context.Context, id domain.WalletID) (domain.Wallet, error) {
	r, err := s.q.GetWallet(ctx, string(id))
	if err != nil {
		return domain.Wallet{}, readErr(err)
	}
	return walletFromRow(r), nil
}

// ListWalletsByOwner lists an owner's wallets ordered by currency.
func (s *Store) ListWalletsByOwner(ctx context.Context, owner string) ([]domain.Wallet, error) {
	rows, err := s.q.ListWalletsByOwner(ctx, owner)
	if err != nil {
		return nil, readErr(err)
	}
	out := make([]domain.Wallet, 0, len(rows))
	for _, r := range rows {
		out = append(out, walletFromRow(r))
	}
	return out, nil
}

func limit32(n int) int32 {
	if n < 1 {
		return 1
	}
	if n > 1000 {
		return 1000
	}
	return int32(n) // #nosec G115 -- bounded above
}

// WalletHistory returns entries older than beforeEntryID (0 = newest), newest first.
func (s *Store) WalletHistory(ctx context.Context, id domain.WalletID, before int64, n int) ([]ports.HistoryRow, error) {
	rows, err := s.q.WalletHistory(ctx, sqlcdb.WalletHistoryParams{WalletID: string(id), BeforeID: before, Lim: limit32(n)})
	if err != nil {
		return nil, readErr(err)
	}
	out := make([]ports.HistoryRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, ports.HistoryRow{EntryID: r.ID, TransactionID: domain.TransactionID(r.TransactionID), Type: domain.TxType(r.Type),
			WalletID: domain.WalletID(r.WalletID), AmountMinor: r.AmountMinor, Currency: domain.Currency(r.Currency),
			BalanceAfterMinor: r.BalanceAfterMinor, FromWalletID: domain.WalletID(r.FromWalletID), ToWalletID: domain.WalletID(r.ToWalletID),
			Reference: deref(r.Reference), CreatedAt: r.CreatedAt.UTC()})
	}
	return out, nil
}

// RecentEntries returns the newest entries across wallets with ONE query.
func (s *Store) RecentEntries(ctx context.Context, ids []domain.WalletID, n int) ([]ports.HistoryRow, error) {
	keys := make([]string, len(ids))
	for i, id := range ids {
		keys[i] = string(id)
	}
	rows, err := s.q.RecentEntriesForWallets(ctx, sqlcdb.RecentEntriesForWalletsParams{WalletIds: keys, Lim: limit32(n)})
	if err != nil {
		return nil, readErr(err)
	}
	out := make([]ports.HistoryRow, 0, len(rows))
	for _, r := range rows {
		out = append(out, ports.HistoryRow{EntryID: r.ID, TransactionID: domain.TransactionID(r.TransactionID), Type: domain.TxType(r.Type),
			WalletID: domain.WalletID(r.WalletID), AmountMinor: r.AmountMinor, Currency: domain.Currency(r.Currency),
			BalanceAfterMinor: r.BalanceAfterMinor, FromWalletID: domain.WalletID(r.FromWalletID), ToWalletID: domain.WalletID(r.ToWalletID),
			Reference: deref(r.Reference), CreatedAt: r.CreatedAt.UTC()})
	}
	return out, nil
}

// GetTransaction reads one transaction header.
func (s *Store) GetTransaction(ctx context.Context, id domain.TransactionID) (domain.Transaction, error) {
	r, err := s.q.GetTransaction(ctx, string(id))
	if err != nil {
		return domain.Transaction{}, readErr(err)
	}
	return txFromRow(r)
}
