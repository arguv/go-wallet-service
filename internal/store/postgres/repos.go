package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
	"github.com/arguv/go-wallet-service/internal/store/postgres/sqlcdb"
)

// ---- conversions ----

func strPtr(s string) *string {
	if s == "" {
		return nil
	}
	return &s
}

func deref(p *string) string {
	if p == nil {
		return ""
	}
	return *p
}

func walletFromRow(r sqlcdb.Wallet) domain.Wallet {
	w := domain.Wallet{ID: domain.WalletID(r.ID), OwnerID: r.OwnerID, Currency: domain.Currency(r.Currency),
		Status: domain.WalletStatus(r.Status), IsSystem: r.OwnerID == domain.SystemOwnerID,
		CreatedAt: r.CreatedAt.UTC(), UpdatedAt: r.UpdatedAt.UTC()}
	if r.BalanceMinor != nil {
		w.BalanceMinor = *r.BalanceMinor
	}
	return w
}

func metadataJSON(md map[string]string) ([]byte, error) {
	if md == nil {
		md = map[string]string{}
	}
	return json.Marshal(md)
}

func txFromRow(r sqlcdb.Transaction) (domain.Transaction, error) {
	md := map[string]string{}
	if len(r.Metadata) > 0 {
		if err := json.Unmarshal(r.Metadata, &md); err != nil {
			return domain.Transaction{}, fmt.Errorf("postgres: transaction %s metadata: %w", r.ID, err)
		}
	}
	return domain.Transaction{ID: domain.TransactionID(r.ID), Type: domain.TxType(r.Type), Currency: domain.Currency(r.Currency),
		AmountMinor: r.AmountMinor, FromWalletID: domain.WalletID(r.FromWalletID), ToWalletID: domain.WalletID(r.ToWalletID),
		Reference: deref(r.Reference), Metadata: md, InitiatedBy: r.InitiatedBy, IdempotencyKey: deref(r.IdempotencyKey),
		RequestID: deref(r.RequestID), CreatedAt: r.CreatedAt.UTC()}, nil
}

// ---- wallets ----

type walletRepo struct{ q *sqlcdb.Queries }

func (r walletRepo) LockCustomerWallets(ctx context.Context, ids []domain.WalletID) ([]domain.Wallet, error) {
	keys := make([]string, 0, len(ids))
	for _, id := range ids {
		keys = append(keys, string(id))
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	rows, err := r.q.LockCustomerWallets(ctx, keys)
	if err != nil {
		return nil, wrapDB(err)
	}
	out := make([]domain.Wallet, 0, len(rows))
	for _, row := range rows {
		out = append(out, walletFromRow(row))
	}
	return out, nil
}

func (r walletRepo) UpdateBalance(ctx context.Context, id domain.WalletID, balance int64, now time.Time) error {
	n, err := r.q.UpdateWalletBalance(ctx, sqlcdb.UpdateWalletBalanceParams{Balance: &balance, Now: now, ID: string(id)})
	if err != nil {
		return wrapDB(err)
	}
	if n != 1 {
		return fmt.Errorf("postgres: update balance of %s affected %d rows", id, n)
	}
	return nil
}

func (r walletRepo) Create(ctx context.Context, w domain.Wallet) error {
	bal := w.BalanceMinor
	err := r.q.CreateWallet(ctx, sqlcdb.CreateWalletParams{ID: string(w.ID), OwnerID: w.OwnerID, Currency: string(w.Currency),
		Status: string(w.Status), BalanceMinor: &bal, CreatedAt: w.CreatedAt})
	if pgCode(err) == "23505" {
		return ports.ErrWalletExists
	}
	return wrapDB(err)
}

func (r walletRepo) Ensure(ctx context.Context, w domain.Wallet) (bool, error) {
	n, err := r.q.EnsureWallet(ctx, sqlcdb.EnsureWalletParams{ID: string(w.ID), OwnerID: w.OwnerID, Currency: string(w.Currency), CreatedAt: w.CreatedAt})
	if pgCode(err) == "23505" {
		return false, ports.ErrWalletExists
	}
	return n == 1, wrapDB(err)
}

// ---- ledger ----

type ledgerRepo struct{ q *sqlcdb.Queries }

func (r ledgerRepo) InsertTransaction(ctx context.Context, t domain.Transaction) error {
	md, err := metadataJSON(t.Metadata)
	if err != nil {
		return err
	}
	return wrapDB(r.q.InsertTransaction(ctx, sqlcdb.InsertTransactionParams{ID: string(t.ID), Type: string(t.Type),
		Currency: string(t.Currency), AmountMinor: t.AmountMinor, FromWalletID: string(t.FromWalletID), ToWalletID: string(t.ToWalletID),
		Reference: strPtr(t.Reference), Metadata: md, InitiatedBy: t.InitiatedBy, IdempotencyKey: strPtr(t.IdempotencyKey),
		RequestID: strPtr(t.RequestID), CreatedAt: t.CreatedAt}))
}

func (r ledgerRepo) InsertEntries(ctx context.Context, es []domain.Entry) error {
	for _, e := range es {
		if err := r.q.InsertEntry(ctx, sqlcdb.InsertEntryParams{TransactionID: string(e.TransactionID), WalletID: string(e.WalletID),
			Currency: string(e.Currency), AmountMinor: e.AmountMinor, BalanceAfterMinor: e.BalanceAfterMinor, CreatedAt: e.CreatedAt}); err != nil {
			return wrapDB(err)
		}
	}
	return nil
}

// ---- idempotency (in transaction) ----

// outcomeV1 is outcome_data version 1 (snake_case, RFC 3339 µs UTC).
type outcomeV1 struct {
	TransactionID string            `json:"transaction_id"`
	Type          string            `json:"type"`
	FromWalletID  string            `json:"from_wallet_id"`
	ToWalletID    string            `json:"to_wallet_id"`
	AmountMinor   int64             `json:"amount_minor"`
	Currency      string            `json:"currency"`
	Reference     string            `json:"reference"`
	Metadata      map[string]string `json:"metadata"`
	CreatedAt     string            `json:"created_at"`
}

const tsLayout = "2006-01-02T15:04:05.000000Z07:00"

func encodeOutcome(o ports.StoredOutcome) ([]byte, error) {
	if o.Result == nil {
		return []byte("{}"), nil
	}
	r := o.Result
	md := r.Metadata
	if md == nil {
		md = map[string]string{}
	}
	return json.Marshal(outcomeV1{TransactionID: string(r.TransactionID), Type: string(r.Type), FromWalletID: string(r.FromWalletID),
		ToWalletID: string(r.ToWalletID), AmountMinor: r.AmountMinor, Currency: string(r.Currency), Reference: r.Reference,
		Metadata: md, CreatedAt: r.CreatedAt.UTC().Format(tsLayout)})
}

func recordFromRow(r sqlcdb.IdempotencyRecord) (ports.IdempotencyRecord, error) {
	rec := ports.IdempotencyRecord{Scope: r.Scope, Key: r.IdempotencyKey, Operation: r.Operation, RequestHash: r.RequestHash,
		OwnerToken: r.OwnerToken, Status: ports.OutcomeStatus(r.Status), LeaseExpiresAt: r.LeaseExpiresAt.UTC(), CompactedAt: r.CompactedAt}
	if rec.Status == ports.StatusProcessing {
		return rec, nil
	}
	o := ports.StoredOutcome{Type: ports.OutcomeType(deref(r.OutcomeType)), Status: rec.Status, CommandID: deref(r.CommandID),
		ErrorCode: domain.ErrorCode(deref(r.ErrorCode))}
	if r.OutcomeVersion != nil {
		o.Version = int(*r.OutcomeVersion)
	}
	if r.CompletedAt != nil {
		o.CompletedAt = r.CompletedAt.UTC()
	}
	if rec.Status == ports.StatusCompleted && r.CompactedAt == nil && len(r.OutcomeData) > 0 {
		if o.Version != ports.OutcomeVersion {
			return rec, fmt.Errorf("postgres: unsupported outcome version %d", o.Version)
		}
		var v outcomeV1
		if err := json.Unmarshal(r.OutcomeData, &v); err != nil {
			return rec, fmt.Errorf("postgres: outcome data: %w", err)
		}
		ts, err := time.Parse(time.RFC3339Nano, v.CreatedAt)
		if err != nil {
			return rec, fmt.Errorf("postgres: outcome created_at: %w", err)
		}
		if v.Metadata == nil {
			v.Metadata = map[string]string{}
		}
		o.Result = &ports.TransferResult{TransactionID: domain.TransactionID(v.TransactionID), Type: domain.TxType(v.Type),
			FromWalletID: domain.WalletID(v.FromWalletID), ToWalletID: domain.WalletID(v.ToWalletID), AmountMinor: v.AmountMinor,
			Currency: domain.Currency(v.Currency), Reference: v.Reference, Metadata: v.Metadata, CreatedAt: ts.UTC()}
	}
	rec.Outcome = &o
	return rec, nil
}

type idemTxRepo struct{ q *sqlcdb.Queries }

func (r idemTxRepo) LockForFence(ctx context.Context, scope, key string) (ports.IdempotencyRecord, error) {
	row, err := r.q.LockIdempotencyForFence(ctx, sqlcdb.LockIdempotencyForFenceParams{Scope: scope, IdemKey: key})
	if errors.Is(err, pgx.ErrNoRows) {
		return ports.IdempotencyRecord{}, ports.ErrNotFound
	}
	if err != nil {
		return ports.IdempotencyRecord{}, wrapDB(err)
	}
	return recordFromRow(row)
}

func (r idemTxRepo) Complete(ctx context.Context, scope, key, token string, o ports.StoredOutcome) error {
	data, err := encodeOutcome(o)
	if err != nil {
		return err
	}
	v := int16(o.Version) // #nosec G115 -- version is a small constant
	ct := o.CompletedAt
	n, err := r.q.CompleteIdempotency(ctx, sqlcdb.CompleteIdempotencyParams{Status: string(o.Status), OutcomeVersion: &v,
		OutcomeType: strPtr(string(o.Type)), OutcomeData: data, ErrorCode: strPtr(string(o.ErrorCode)), CommandID: strPtr(o.CommandID),
		CompletedAt: &ct, Scope: scope, IdemKey: key, OwnerToken: token})
	if err != nil {
		return wrapDB(err)
	}
	if n != 1 {
		return ports.ErrFenceLost
	}
	return nil
}

// ---- audit ----

func auditParams(a ports.AuditRecord) (sqlcdb.InsertAuditParams, error) {
	d := a.Details
	if d == nil {
		d = map[string]any{}
	}
	b, err := json.Marshal(d)
	if err != nil {
		return sqlcdb.InsertAuditParams{}, err
	}
	return sqlcdb.InsertAuditParams{ID: a.ID, OccurredAt: a.OccurredAt, RequestID: a.RequestID, Channel: a.Channel,
		ActorScope: strPtr(a.ActorScope), Operation: a.Operation, Outcome: a.Outcome, ErrorCode: strPtr(string(a.ErrorCode)),
		IdempotencyKey: strPtr(a.IdempotencyKey), TransactionID: strPtr(a.TransactionID), WalletID: strPtr(a.WalletID), Details: b}, nil
}

type auditRepo struct{ q *sqlcdb.Queries }

func (r auditRepo) Append(ctx context.Context, a ports.AuditRecord) error {
	p, err := auditParams(a)
	if err != nil {
		return err
	}
	return wrapDB(r.q.InsertAudit(ctx, p))
}
