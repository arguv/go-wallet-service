package app

import (
	"time"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// Operation names used in idempotency records, rate-limit keys and audit rows.
const (
	OpTransfer     = "transfer"
	OpDeposit      = "deposit"
	OpWalletCreate = "wallet.create"
)

// CreateWalletCommand opens a wallet for the calling user.
type CreateWalletCommand struct {
	Currency domain.Currency
}

// DepositCommand credits the caller's wallet from the system wallet.
type DepositCommand struct {
	IdempotencyKey string
	WalletID       domain.WalletID
	Amount         domain.Money
	Reference      string
	Metadata       map[string]string
}

// TransferCommand moves money between two customer wallets.
type TransferCommand struct {
	IdempotencyKey string
	From, To       domain.WalletID
	Amount         domain.Money
	Reference      string
	Metadata       map[string]string
}

// CommandResult is the outcome of a money command. For a stored business
// rejection the command also returns an *Error with the stored code; Outcome
// and Replayed are always set when a stored outcome exists.
type CommandResult struct {
	Outcome  ports.StoredOutcome
	Replayed bool
}

// WalletView is a customer wallet as seen by its owner.
type WalletView struct {
	ID           domain.WalletID
	OwnerID      string
	Currency     domain.Currency
	BalanceMinor int64
	Status       domain.WalletStatus
	CreatedAt    time.Time
}

// TransactionView is a transfer or deposit.
type TransactionView = ports.TransferResult

// Direction of a ledger entry relative to a wallet.
type Direction string

// Directions.
const (
	Debit  Direction = "debit"
	Credit Direction = "credit"
)

// HistoryItem is one entry of a wallet history.
type HistoryItem struct {
	TransactionID        domain.TransactionID
	Type                 domain.TxType
	AmountMinor          int64 // absolute
	Currency             domain.Currency
	Direction            Direction
	BalanceAfterMinor    int64
	CounterpartyWalletID domain.WalletID // "" for deposits
	Reference            string
	CreatedAt            time.Time
}

// HistoryPage is a keyset page; NextCursor "" means no more rows.
type HistoryPage struct {
	Items      []HistoryItem
	NextCursor string
}

// DashboardEntry is a recent movement across the user's wallets.
type DashboardEntry struct {
	TransactionID domain.TransactionID
	WalletID      domain.WalletID
	AmountMinor   int64 // absolute
	Currency      domain.Currency
	Direction     Direction
	CreatedAt     time.Time
}

// DashboardView is the user's wallets plus recent movements.
type DashboardView struct {
	Wallets []WalletView
	Recent  []DashboardEntry
}
