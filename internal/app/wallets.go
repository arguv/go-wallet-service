package app

import (
	"context"
	"errors"
	"time"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

func viewOf(w domain.Wallet) WalletView {
	return WalletView{ID: w.ID, OwnerID: w.OwnerID, Currency: w.Currency, BalanceMinor: w.BalanceMinor, Status: w.Status, CreatedAt: w.CreatedAt}
}

// CreateWallet opens an active zero-balance wallet for the calling user (one
// per currency). Audited; no idempotency key; no rate limit.
func (s *Service) CreateWallet(ctx context.Context, call Call, cmd CreateWalletCommand) (WalletView, error) {
	base := auditEntry{op: OpWalletCreate, details: map[string]any{"currency": string(cmd.Currency)}}
	if !call.Actor.IsUser() {
		code := domain.CodeUnauthenticated
		if call.Actor.Valid() {
			code = domain.CodeValidationFailed
		}
		s.auditAuto(ctx, call, withOutcome(base, AuditRefused, code))
		return WalletView{}, codeErr(code)
	}
	if !cmd.Currency.Valid() {
		s.auditAuto(ctx, call, withOutcome(base, AuditRefused, domain.CodeUnsupportedCurrency))
		return WalletView{}, fieldErr(domain.CodeUnsupportedCurrency, "currency", message(domain.CodeUnsupportedCurrency))
	}
	now := s.now()
	w := domain.Wallet{ID: domain.WalletID(s.ids.NewID()), OwnerID: call.Actor.ID(), Currency: cmd.Currency,
		Status: domain.WalletActive, CreatedAt: now, UpdatedAt: now}
	err := s.uow.Do(ctx, ports.TxOptions{Name: OpWalletCreate}, func(ctx context.Context, tx ports.Tx) error {
		if err := tx.Wallets().Create(ctx, w); err != nil {
			return err
		}
		a := withOutcome(base, AuditSucceeded, "")
		a.walletID = string(w.ID)
		return tx.Audit().Append(ctx, s.record(call, a))
	})
	switch {
	case err == nil:
		return viewOf(w), nil
	case errors.Is(err, ports.ErrWalletExists):
		s.auditAuto(ctx, call, withOutcome(base, AuditRefused, domain.CodeWalletAlreadyExists))
		return WalletView{}, codeErr(domain.CodeWalletAlreadyExists)
	case ctx.Err() != nil:
		s.auditAuto(ctx, call, withOutcome(base, AuditFailed, domain.CodeRequestCancelled))
		return WalletView{}, wrapErr(domain.CodeRequestCancelled, message(domain.CodeRequestCancelled), err)
	case errors.Is(err, ports.ErrUnavailable), errors.Is(err, ports.ErrRetriesExhausted), errors.Is(err, ports.ErrLockTimeout):
		s.auditAuto(ctx, call, withOutcome(base, AuditFailed, domain.CodeServiceUnavailable))
		return WalletView{}, withRetryAfter(err, domain.CodeServiceUnavailable, time.Second)
	default:
		s.log.ErrorContext(ctx, "create wallet failed", "err", err)
		s.auditAuto(ctx, call, withOutcome(base, AuditFailed, domain.CodeInternal))
		return WalletView{}, wrapErr(domain.CodeInternal, message(domain.CodeInternal), err)
	}
}

// EnsureWallet creates a wallet with a fixed id if absent (seed only, channel cli).
func (s *Service) EnsureWallet(ctx context.Context, call Call, id domain.WalletID, cur domain.Currency) (bool, error) {
	if !call.Actor.IsUser() || !cur.Valid() {
		return false, codeErr(domain.CodeValidationFailed)
	}
	if _, ok := domain.ParseWalletID(string(id)); !ok || domain.IsSystemWalletID(id) {
		return false, codeErr(domain.CodeValidationFailed)
	}
	now := s.now()
	var created bool
	err := s.uow.Do(ctx, ports.TxOptions{Name: "wallet.ensure"}, func(ctx context.Context, tx ports.Tx) error {
		c, err := tx.Wallets().Ensure(ctx, domain.Wallet{ID: id, OwnerID: call.Actor.ID(), Currency: cur,
			Status: domain.WalletActive, CreatedAt: now, UpdatedAt: now})
		if err != nil || !c {
			created = false
			return err
		}
		created = true
		return tx.Audit().Append(ctx, s.record(call, auditEntry{op: OpWalletCreate, outcome: AuditSucceeded,
			walletID: string(id), details: map[string]any{"currency": string(cur), "seed": true}}))
	})
	if err != nil {
		return false, wrapErr(domain.CodeServiceUnavailable, message(domain.CodeServiceUnavailable), err)
	}
	return created, nil
}

// readErr maps a query failure.
func readErr(err error, notFound domain.ErrorCode) error {
	if errors.Is(err, ports.ErrNotFound) {
		return codeErr(notFound)
	}
	if errors.Is(err, context.Canceled) {
		return wrapErr(domain.CodeRequestCancelled, message(domain.CodeRequestCancelled), err)
	}
	return &Error{Code: domain.CodeServiceUnavailable, Message: message(domain.CodeServiceUnavailable), RetryAfter: time.Second, cause: err}
}

// visibleWallet loads a customer wallet the actor may see.
func (s *Service) visibleWallet(ctx context.Context, call Call, raw string) (domain.Wallet, error) {
	if !call.Actor.Valid() {
		return domain.Wallet{}, codeErr(domain.CodeUnauthenticated)
	}
	id, ok := domain.ParseWalletID(raw)
	if !ok || domain.IsSystemWalletID(id) {
		return domain.Wallet{}, codeErr(domain.CodeWalletNotFound)
	}
	w, err := s.q.GetWallet(ctx, id)
	if err != nil {
		return domain.Wallet{}, readErr(err, domain.CodeWalletNotFound)
	}
	if w.IsSystem || (call.Actor.IsUser() && w.OwnerID != call.Actor.ID()) {
		return domain.Wallet{}, codeErr(domain.CodeWalletNotFound)
	}
	return w, nil
}

// GetWallet returns one wallet: own wallet for users, any customer wallet for services.
func (s *Service) GetWallet(ctx context.Context, call Call, id string) (WalletView, error) {
	w, err := s.visibleWallet(ctx, call, id)
	if err != nil {
		return WalletView{}, err
	}
	return viewOf(w), nil
}

// GetBalance is the gRPC read (same authorization as GetWallet).
func (s *Service) GetBalance(ctx context.Context, call Call, id string) (WalletView, error) {
	return s.GetWallet(ctx, call, id)
}

// ListWallets returns the user's wallets ordered by currency.
func (s *Service) ListWallets(ctx context.Context, call Call) ([]WalletView, error) {
	if !call.Actor.IsUser() {
		return nil, codeErr(domain.CodeUnauthenticated)
	}
	ws, err := s.q.ListWalletsByOwner(ctx, call.Actor.ID())
	if err != nil {
		return nil, readErr(err, domain.CodeWalletNotFound)
	}
	out := make([]WalletView, 0, len(ws))
	for _, w := range ws {
		if !w.IsSystem {
			out = append(out, viewOf(w))
		}
	}
	return out, nil
}
