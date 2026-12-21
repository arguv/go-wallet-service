package app

import (
	"context"
	"encoding/base64"
	"strconv"
	"strings"

	"github.com/arguv/go-wallet-service/internal/domain"
)

// Read limits (architecture §8.7).
const (
	DefaultHistoryLimit   = 20
	MaxHistoryLimit       = 100
	DefaultDashboardLimit = 10
	MaxDashboardLimit     = 20
)

// EncodeCursor makes the opaque history cursor for an entry id.
func EncodeCursor(entryID int64) string {
	return base64.RawURLEncoding.EncodeToString([]byte("v1:" + strconv.FormatInt(entryID, 10)))
}

// DecodeCursor parses a cursor; ok=false for anything malformed.
func DecodeCursor(c string) (int64, bool) {
	b, err := base64.RawURLEncoding.DecodeString(c)
	if err != nil {
		return 0, false
	}
	s, found := strings.CutPrefix(string(b), "v1:")
	if !found {
		return 0, false
	}
	id, err := strconv.ParseInt(s, 10, 64)
	if err != nil || id <= 0 || strconv.FormatInt(id, 10) != s {
		return 0, false
	}
	return id, true
}

func direction(amount int64) (Direction, int64) {
	if amount < 0 {
		return Debit, -amount
	}
	return Credit, amount
}

// History returns one keyset page of a wallet's entries (newest first).
// limit nil ⇒ 20; otherwise 1–100. cursor "" ⇒ first page.
func (s *Service) History(ctx context.Context, call Call, walletID, cursor string, limit *int) (HistoryPage, error) {
	if !call.Actor.IsUser() {
		return HistoryPage{}, codeErr(domain.CodeUnauthenticated)
	}
	n := DefaultHistoryLimit
	if limit != nil {
		if *limit < 1 || *limit > MaxHistoryLimit {
			return HistoryPage{}, fieldErr(domain.CodeValidationFailed, "limit", "limit must be between 1 and 100")
		}
		n = *limit
	}
	var before int64
	if cursor != "" {
		var ok bool
		if before, ok = DecodeCursor(cursor); !ok {
			return HistoryPage{}, fieldErr(domain.CodeValidationFailed, "cursor", "cursor is invalid")
		}
	}
	w, err := s.visibleWallet(ctx, call, walletID)
	if err != nil {
		return HistoryPage{}, err
	}
	rows, err := s.q.WalletHistory(ctx, w.ID, before, n+1)
	if err != nil {
		return HistoryPage{}, readErr(err, domain.CodeWalletNotFound)
	}
	page := HistoryPage{Items: make([]HistoryItem, 0, min(len(rows), n))}
	for i, r := range rows {
		if i == n {
			page.NextCursor = EncodeCursor(rows[n-1].EntryID)
			break
		}
		dir, abs := direction(r.AmountMinor)
		it := HistoryItem{TransactionID: r.TransactionID, Type: r.Type, AmountMinor: abs, Currency: r.Currency,
			Direction: dir, Reference: r.Reference, CreatedAt: r.CreatedAt}
		if r.BalanceAfterMinor != nil {
			it.BalanceAfterMinor = *r.BalanceAfterMinor
		}
		if r.Type == domain.TxTransfer {
			if dir == Debit {
				it.CounterpartyWalletID = r.ToWalletID
			} else {
				it.CounterpartyWalletID = r.FromWalletID
			}
		}
		page.Items = append(page.Items, it)
	}
	return page, nil
}

// GetTransfer returns a transfer the user sent or received (REST). Deposits
// and anything the user is not a party to ⇒ not found.
func (s *Service) GetTransfer(ctx context.Context, call Call, txID string) (TransactionView, error) {
	t, err := s.loadTransaction(ctx, call, txID)
	if err != nil {
		return TransactionView{}, err
	}
	if t.Type != domain.TxTransfer {
		return TransactionView{}, codeErr(domain.CodeTransactionNotFound)
	}
	return resultFromTransaction(t), nil
}

// GetTransaction returns any transfer or deposit to a service actor (gRPC);
// user actors get the GetTransfer rule.
func (s *Service) GetTransaction(ctx context.Context, call Call, txID string) (TransactionView, error) {
	if call.Actor.IsUser() {
		return s.GetTransfer(ctx, call, txID)
	}
	t, err := s.loadTransaction(ctx, call, txID)
	if err != nil {
		return TransactionView{}, err
	}
	if t.Type != domain.TxTransfer && t.Type != domain.TxDeposit {
		return TransactionView{}, codeErr(domain.CodeTransactionNotFound)
	}
	return resultFromTransaction(t), nil
}

func (s *Service) loadTransaction(ctx context.Context, call Call, raw string) (domain.Transaction, error) {
	if !call.Actor.Valid() {
		return domain.Transaction{}, codeErr(domain.CodeUnauthenticated)
	}
	id, ok := domain.ParseTransactionID(raw)
	if !ok {
		return domain.Transaction{}, codeErr(domain.CodeTransactionNotFound)
	}
	t, err := s.q.GetTransaction(ctx, id)
	if err != nil {
		return domain.Transaction{}, readErr(err, domain.CodeTransactionNotFound)
	}
	if call.Actor.IsUser() {
		party, err := s.isParty(ctx, call.Actor.ID(), t)
		if err != nil {
			return domain.Transaction{}, err
		}
		if !party {
			return domain.Transaction{}, codeErr(domain.CodeTransactionNotFound)
		}
	}
	return t, nil
}

// isParty reports whether user owns the sending or the receiving customer
// wallet of t. System wallets belong to nobody.
func (s *Service) isParty(ctx context.Context, user string, t domain.Transaction) (bool, error) {
	for _, id := range []domain.WalletID{t.FromWalletID, t.ToWalletID} {
		w, err := s.q.GetWallet(ctx, id)
		if err != nil {
			return false, readErr(err, domain.CodeTransactionNotFound)
		}
		if !w.IsSystem && w.OwnerID == user {
			return true, nil
		}
	}
	return false, nil
}

// Dashboard returns the user's wallets and the most recent movements across
// them with ONE batched entries query. limit nil ⇒ 10; otherwise 1–20.
func (s *Service) Dashboard(ctx context.Context, call Call, recentLimit *int) (DashboardView, error) {
	if !call.Actor.IsUser() {
		return DashboardView{}, codeErr(domain.CodeUnauthenticated)
	}
	n := DefaultDashboardLimit
	if recentLimit != nil {
		if *recentLimit < 1 || *recentLimit > MaxDashboardLimit {
			return DashboardView{}, fieldErr(domain.CodeValidationFailed, "recent_transactions_limit", "recent_transactions_limit must be between 1 and 20")
		}
		n = *recentLimit
	}
	ws, err := s.ListWallets(ctx, call)
	if err != nil {
		return DashboardView{}, err
	}
	v := DashboardView{Wallets: ws, Recent: []DashboardEntry{}}
	if len(ws) == 0 {
		return v, nil
	}
	ids := make([]domain.WalletID, len(ws))
	for i, w := range ws {
		ids[i] = w.ID
	}
	rows, err := s.q.RecentEntries(ctx, ids, n)
	if err != nil {
		return DashboardView{}, readErr(err, domain.CodeWalletNotFound)
	}
	for _, r := range rows {
		dir, abs := direction(r.AmountMinor)
		v.Recent = append(v.Recent, DashboardEntry{TransactionID: r.TransactionID, WalletID: r.WalletID, AmountMinor: abs,
			Currency: r.Currency, Direction: dir, CreatedAt: r.CreatedAt})
	}
	return v, nil
}
