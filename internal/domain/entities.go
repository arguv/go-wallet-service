package domain

import "time"

// WalletStatus is the lifecycle state of a wallet.
type WalletStatus string

// Wallet statuses.
const (
	WalletActive WalletStatus = "active"
	WalletFrozen WalletStatus = "frozen"
	WalletClosed WalletStatus = "closed"
)

// Wallet is a customer or system wallet. System wallets (Option A) have no
// cached balance: BalanceMinor is 0 and IsSystem is true.
type Wallet struct {
	ID           WalletID
	OwnerID      string
	Currency     Currency
	Status       WalletStatus
	BalanceMinor int64
	IsSystem     bool
	CreatedAt    time.Time
	UpdatedAt    time.Time
}

// TxType is the kind of ledger transaction.
type TxType string

// Transaction types (schema also allows "reversal" and "failed"; nothing creates them).
const (
	TxDeposit  TxType = "deposit"
	TxTransfer TxType = "transfer"
)

// Transaction is one movement of money (header row).
type Transaction struct {
	ID             TransactionID
	Type           TxType
	Currency       Currency
	AmountMinor    int64
	FromWalletID   WalletID
	ToWalletID     WalletID
	Reference      string
	Metadata       map[string]string
	InitiatedBy    string
	IdempotencyKey string
	RequestID      string
	CreatedAt      time.Time
}

// Entry is one signed ledger posting (debit < 0, credit > 0).
// BalanceAfterMinor is nil for system wallets.
type Entry struct {
	ID                int64
	TransactionID     TransactionID
	WalletID          WalletID
	Currency          Currency
	AmountMinor       int64
	BalanceAfterMinor *int64
	CreatedAt         time.Time
}

// Postings builds the two balanced entries of a movement of amount from
// "from" to "to". fromAfter is nil for a system debit (Option A).
func Postings(txID TransactionID, cur Currency, amount int64, from WalletID, fromAfter *int64, to WalletID, toAfter int64, at time.Time) []Entry {
	ta := toAfter
	return []Entry{
		{TransactionID: txID, WalletID: from, Currency: cur, AmountMinor: -amount, BalanceAfterMinor: fromAfter, CreatedAt: at},
		{TransactionID: txID, WalletID: to, Currency: cur, AmountMinor: amount, BalanceAfterMinor: &ta, CreatedAt: at},
	}
}
