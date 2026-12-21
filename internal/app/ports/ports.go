// Package ports declares the interfaces the application layer depends on and
// the DTOs that cross them (architecture §7). Adapters live in internal/store.
// Nothing here knows about pgx, go-redis, gRPC or net/http.
package ports

import (
	"context"
	"errors"
	"time"

	"github.com/arguv/go-wallet-service/internal/domain"
)

// ---- unit of work ----

// Isolation is the transaction isolation used by UnitOfWork.Do.
type Isolation uint8

// Isolation levels.
const (
	ReadCommitted Isolation = iota
	RepeatableReadReadOnly
)

// TxOptions configures one unit of work. LockTimeout overrides the default
// 10 s lock_timeout when > 0 (tests use it to exercise 55P03 quickly).
type TxOptions struct {
	Name        string
	Isolation   Isolation
	LockTimeout time.Duration
}

// UnitOfWork runs fn in one database transaction with the retry policy of
// architecture §8.4. fn MUST be safe to re-run from the start. Errors returned
// by fn are returned unchanged after rollback unless they are retryable
// PostgreSQL errors. Infrastructure errors wrap one of the sentinels below.
type UnitOfWork interface {
	Do(ctx context.Context, opts TxOptions, fn func(ctx context.Context, tx Tx) error) error
}

// Tx gives transactional repositories. It never exposes the driver.
type Tx interface {
	Wallets() WalletRepo
	Ledger() LedgerRepo
	Idempotency() IdempotencyTxRepo
	Audit() AuditRepo
}

// Infrastructure sentinels.
var (
	ErrLockTimeout      = errors.New("lock timeout")             // 55P03
	ErrCommitUnknown    = errors.New("commit outcome unknown")   // COMMIT sent, no answer
	ErrCommitRejected   = errors.New("commit rejected")          // explicit abort, non-retryable (e.g. deferred trigger)
	ErrRetriesExhausted = errors.New("retries exhausted")        // retryable errors beyond the budget
	ErrUnavailable      = errors.New("database unavailable")     // nothing committed
	ErrWalletExists     = errors.New("wallet exists")            // unique (owner, currency)
	ErrNotFound         = errors.New("not found")                // row absent
	ErrFenceLost        = errors.New("idempotency fence lost")   // owner token no longer matches
	ErrLimiterDown      = errors.New("rate limiter unavailable") // any limiter failure (fail closed)
)

// WalletRepo is the transactional wallet repository.
type WalletRepo interface {
	// LockCustomerWallets sorts and de-duplicates ids and locks them with one
	// SELECT … FOR NO KEY UPDATE … ORDER BY id. System wallets are never returned.
	LockCustomerWallets(ctx context.Context, ids []domain.WalletID) ([]domain.Wallet, error)
	UpdateBalance(ctx context.Context, id domain.WalletID, balanceMinor int64, now time.Time) error
	Create(ctx context.Context, w domain.Wallet) error // ErrWalletExists
	// Ensure inserts an active zero-balance wallet with a fixed id if absent (seed only).
	Ensure(ctx context.Context, w domain.Wallet) (created bool, err error)
}

// LedgerRepo appends transactions and entries.
type LedgerRepo interface {
	InsertTransaction(ctx context.Context, t domain.Transaction) error
	InsertEntries(ctx context.Context, entries []domain.Entry) error
}

// IdempotencyTxRepo is the fenced, in-transaction part of idempotency.
type IdempotencyTxRepo interface {
	LockForFence(ctx context.Context, scope, key string) (IdempotencyRecord, error)     // FOR UPDATE; ErrNotFound
	Complete(ctx context.Context, scope, key, ownerToken string, o StoredOutcome) error // 0 rows ⇒ ErrFenceLost
}

// AuditRepo writes audit rows inside the business transaction.
type AuditRepo interface {
	Append(ctx context.Context, r AuditRecord) error
}

// ---- autocommit stores ----

// IdempotencyStore claims, releases and reads records outside the money transaction.
type IdempotencyStore interface {
	Claim(ctx context.Context, r ClaimRequest) (ClaimResult, error)
	// Release deletes only a processing record with the matching token; 0 rows is not an error.
	Release(ctx context.Context, scope, key, ownerToken string) error
	Get(ctx context.Context, scope, key string) (IdempotencyRecord, error) // ErrNotFound
}

// ClaimRequest asks to own (scope, key) for Lease.
type ClaimRequest struct {
	Scope, Key, Operation, RequestHash, OwnerToken string
	Lease                                          time.Duration
}

// ClaimResult describes the outcome of a claim.
type ClaimResult struct {
	Won      bool               // fresh insert or takeover; caller owns the record with OwnerToken
	TookOver bool               // won by taking over an expired lease
	Locked   bool               // row locked by a fenced worker ⇒ in progress
	Existing *IdempotencyRecord // set when !Won && !Locked
}

// IdempotencyRecord is the protocol-neutral record (R-ID-3).
type IdempotencyRecord struct {
	Scope, Key, Operation, RequestHash, OwnerToken string
	Status                                         OutcomeStatus
	LeaseExpiresAt                                 time.Time
	Outcome                                        *StoredOutcome // nil while processing; Result nil when compacted
	CompactedAt                                    *time.Time
}

// Terminal reports whether the record holds a final outcome.
func (r IdempotencyRecord) Terminal() bool {
	return r.Status == StatusCompleted || r.Status == StatusRejected
}

// AuditLog writes audit rows in autocommit (refusals, replays, failures).
type AuditLog interface {
	Append(ctx context.Context, r AuditRecord) error
}

// ---- reads ----

// Queries are autocommit reads; never audited, never rate limited.
type Queries interface {
	GetWallet(ctx context.Context, id domain.WalletID) (domain.Wallet, error)        // ErrNotFound
	ListWalletsByOwner(ctx context.Context, ownerID string) ([]domain.Wallet, error) // ordered by currency
	WalletHistory(ctx context.Context, id domain.WalletID, beforeEntryID int64, limit int) ([]HistoryRow, error)
	RecentEntries(ctx context.Context, ids []domain.WalletID, limit int) ([]HistoryRow, error) // one query
	GetTransaction(ctx context.Context, id domain.TransactionID) (domain.Transaction, error)   // ErrNotFound
}

// HistoryRow is one ledger entry joined with its transaction.
type HistoryRow struct {
	EntryID           int64
	TransactionID     domain.TransactionID
	Type              domain.TxType
	WalletID          domain.WalletID
	AmountMinor       int64 // signed
	Currency          domain.Currency
	BalanceAfterMinor *int64
	FromWalletID      domain.WalletID
	ToWalletID        domain.WalletID
	Reference         string
	CreatedAt         time.Time
}

// HealthChecker pings the database for readiness.
type HealthChecker interface {
	Ping(ctx context.Context) error
}

// ---- rate limit ----

// RateLimitKey identifies one GCRA bucket: actor scope + operation.
type RateLimitKey struct {
	Scope     string
	Operation string // "transfer" | "deposit"
}

// RateDecision is the limiter verdict.
type RateDecision struct {
	Allowed    bool
	RetryAfter time.Duration
	Remaining  int
}

// RateLimiter consumes one unit if allowed. Any error means "limiter
// unavailable" and the caller fails closed.
type RateLimiter interface {
	Allow(ctx context.Context, key RateLimitKey) (RateDecision, error)
}

// ---- misc ----

// Clock returns the current time.
type Clock interface{ Now() time.Time }

// IDGenerator returns canonical upper-case ULIDs.
type IDGenerator interface{ NewID() string }

// ---- outcome ----

// OutcomeStatus is the idempotency record status.
type OutcomeStatus string

// Statuses.
const (
	StatusProcessing OutcomeStatus = "processing"
	StatusCompleted  OutcomeStatus = "completed"
	StatusRejected   OutcomeStatus = "rejected"
)

// OutcomeType names the stored outcome.
type OutcomeType string

// Outcome types.
const (
	OutcomeTransferSucceeded OutcomeType = "transfer.succeeded"
	OutcomeTransferRejected  OutcomeType = "transfer.rejected"
	OutcomeDepositSucceeded  OutcomeType = "deposit.succeeded"
	OutcomeDepositRejected   OutcomeType = "deposit.rejected"
)

// OutcomeVersion is the outcome_data format version.
const OutcomeVersion = 1

// StoredOutcome is what an idempotency record replays. No HTTP or gRPC data.
type StoredOutcome struct {
	Version     int
	Type        OutcomeType
	Status      OutcomeStatus
	CommandID   string
	Result      *TransferResult // nil for rejections and for compacted records
	ErrorCode   domain.ErrorCode
	CompletedAt time.Time
}

// TransferResult is the success payload of a transfer or deposit.
type TransferResult struct {
	TransactionID domain.TransactionID
	Type          domain.TxType
	FromWalletID  domain.WalletID // system wallet id for deposits
	ToWalletID    domain.WalletID
	AmountMinor   int64
	Currency      domain.Currency
	Reference     string
	Metadata      map[string]string
	CreatedAt     time.Time
}

// AuditRecord is one audit_logs row. ActorScope "" ⇒ NULL. Never request bodies.
type AuditRecord struct {
	ID             string
	RequestID      string
	Channel        string
	ActorScope     string
	Operation      string
	Outcome        string
	ErrorCode      domain.ErrorCode
	IdempotencyKey string
	TransactionID  string
	WalletID       string
	Details        map[string]any
	OccurredAt     time.Time
}
