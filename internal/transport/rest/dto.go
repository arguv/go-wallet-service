package rest

import (
	"time"

	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// Response representations (architecture §10.1). Amounts are always decimal
// strings with the exact currency scale; times are RFC 3339 UTC.

// WalletJSON is a wallet.
type WalletJSON struct {
	ID        string `json:"id"`
	Currency  string `json:"currency"`
	Balance   string `json:"balance"`
	Status    string `json:"status"`
	CreatedAt string `json:"created_at"`
}

// WalletListJSON is GET /wallets.
type WalletListJSON struct {
	Wallets []WalletJSON `json:"wallets"`
}

// DepositJSON is a deposit result.
type DepositJSON struct {
	ID        string            `json:"id"`
	WalletID  string            `json:"wallet_id"`
	Amount    string            `json:"amount"`
	Currency  string            `json:"currency"`
	Reference string            `json:"reference"`
	Metadata  map[string]string `json:"metadata"`
	CreatedAt string            `json:"created_at"`
}

// TransferJSON is a transfer.
type TransferJSON struct {
	ID           string            `json:"id"`
	FromWalletID string            `json:"from_wallet_id"`
	ToWalletID   string            `json:"to_wallet_id"`
	Amount       string            `json:"amount"`
	Currency     string            `json:"currency"`
	Reference    string            `json:"reference"`
	Metadata     map[string]string `json:"metadata"`
	CreatedAt    string            `json:"created_at"`
}

// HistoryItemJSON is one history row.
type HistoryItemJSON struct {
	ID                   string  `json:"id"`
	Type                 string  `json:"type"`
	Amount               string  `json:"amount"`
	Currency             string  `json:"currency"`
	Direction            string  `json:"direction"`
	BalanceAfter         string  `json:"balance_after"`
	CounterpartyWalletID *string `json:"counterparty_wallet_id"`
	Reference            string  `json:"reference"`
	CreatedAt            string  `json:"created_at"`
}

// HistoryJSON is GET /wallets/{id}/transactions.
type HistoryJSON struct {
	Transactions []HistoryItemJSON `json:"transactions"`
	NextCursor   *string           `json:"next_cursor"`
}

// DashboardWalletJSON is a wallet on the dashboard.
type DashboardWalletJSON struct {
	ID       string `json:"id"`
	Currency string `json:"currency"`
	Balance  string `json:"balance"`
}

// DashboardTxJSON is a recent movement on the dashboard.
type DashboardTxJSON struct {
	ID        string `json:"id"`
	WalletID  string `json:"wallet_id"`
	Amount    string `json:"amount"`
	Currency  string `json:"currency"`
	Direction string `json:"direction"`
	CreatedAt string `json:"created_at"`
}

// DashboardJSON is GET /dashboard.
type DashboardJSON struct {
	Wallets            []DashboardWalletJSON `json:"wallets"`
	RecentTransactions []DashboardTxJSON     `json:"recent_transactions"`
}

func ts(t time.Time) string { return t.UTC().Format(time.RFC3339Nano) }

func walletJSON(w app.WalletView) WalletJSON {
	return WalletJSON{ID: string(w.ID), Currency: string(w.Currency), Balance: domain.FormatAmount(w.BalanceMinor, w.Currency),
		Status: string(w.Status), CreatedAt: ts(w.CreatedAt)}
}

func md(m map[string]string) map[string]string {
	if m == nil {
		return map[string]string{}
	}
	return m
}

func depositJSON(r ports.TransferResult) DepositJSON {
	return DepositJSON{ID: string(r.TransactionID), WalletID: string(r.ToWalletID),
		Amount: domain.FormatAmount(r.AmountMinor, r.Currency), Currency: string(r.Currency), Reference: r.Reference,
		Metadata: md(r.Metadata), CreatedAt: ts(r.CreatedAt)}
}

func transferJSON(r ports.TransferResult) TransferJSON {
	return TransferJSON{ID: string(r.TransactionID), FromWalletID: string(r.FromWalletID), ToWalletID: string(r.ToWalletID),
		Amount: domain.FormatAmount(r.AmountMinor, r.Currency), Currency: string(r.Currency), Reference: r.Reference,
		Metadata: md(r.Metadata), CreatedAt: ts(r.CreatedAt)}
}

func historyJSON(p app.HistoryPage) HistoryJSON {
	out := HistoryJSON{Transactions: make([]HistoryItemJSON, 0, len(p.Items))}
	for _, it := range p.Items {
		h := HistoryItemJSON{ID: string(it.TransactionID), Type: string(it.Type),
			Amount: domain.FormatAmount(it.AmountMinor, it.Currency), Currency: string(it.Currency),
			Direction: string(it.Direction), BalanceAfter: domain.FormatAmount(it.BalanceAfterMinor, it.Currency),
			Reference: it.Reference, CreatedAt: ts(it.CreatedAt)}
		if it.CounterpartyWalletID != "" {
			c := string(it.CounterpartyWalletID)
			h.CounterpartyWalletID = &c
		}
		out.Transactions = append(out.Transactions, h)
	}
	if p.NextCursor != "" {
		c := p.NextCursor
		out.NextCursor = &c
	}
	return out
}

func dashboardJSON(v app.DashboardView) DashboardJSON {
	out := DashboardJSON{Wallets: make([]DashboardWalletJSON, 0, len(v.Wallets)),
		RecentTransactions: make([]DashboardTxJSON, 0, len(v.Recent))}
	for _, w := range v.Wallets {
		out.Wallets = append(out.Wallets, DashboardWalletJSON{ID: string(w.ID), Currency: string(w.Currency),
			Balance: domain.FormatAmount(w.BalanceMinor, w.Currency)})
	}
	for _, r := range v.Recent {
		out.RecentTransactions = append(out.RecentTransactions, DashboardTxJSON{ID: string(r.TransactionID),
			WalletID: string(r.WalletID), Amount: domain.FormatAmount(r.AmountMinor, r.Currency),
			Currency: string(r.Currency), Direction: string(r.Direction), CreatedAt: ts(r.CreatedAt)})
	}
	return out
}
