package grpc

import (
	"context"

	grpclib "google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
	"google.golang.org/protobuf/types/known/timestamppb"

	ledgerv1 "github.com/arguv/go-wallet-service/gen/ledger/v1"
	"github.com/arguv/go-wallet-service/internal/app"
	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/domain"
)

// ledgerService implements wallet.ledger.v1.Ledger on the use cases. The
// actor comes from the identity interceptor and is passed explicitly.
type ledgerService struct {
	ledgerv1.UnimplementedLedgerServer
	s *Server
}

// protoIDErr enforces architecture §5.4 for proto ids: an id that is not a
// canonical ULID after normalization is INVALID_ARGUMENT / VALIDATION_FAILED
// (only REST path ids map to 404). Valid-but-unknown or invisible ids still
// reach the use case and yield NOT_FOUND. Transfer ids are checked by the use
// case's command validation with the same rule.
func protoIDErr(field, raw string) error {
	if _, ok := domain.ParseID(raw); ok {
		return nil
	}
	msg := field + " must be a ULID"
	return &app.Error{Code: domain.CodeValidationFailed, Message: msg,
		Fields: []app.FieldError{{Field: field, Code: domain.CodeValidationFailed, Message: msg}}}
}

func (l *ledgerService) GetBalance(ctx context.Context, req *ledgerv1.GetBalanceRequest) (*ledgerv1.GetBalanceResponse, error) {
	if err := protoIDErr("wallet_id", req.GetWalletId()); err != nil {
		return nil, l.s.statusErr(ctx, err)
	}
	v, err := l.s.cfg.Service.GetBalance(ctx, stateOf(ctx).call(), req.GetWalletId())
	if err != nil {
		return nil, l.s.statusErr(ctx, err)
	}
	return &ledgerv1.GetBalanceResponse{WalletId: string(v.ID), Currency: string(v.Currency), BalanceMinor: v.BalanceMinor,
		Scale: int32(v.Currency.Scale()), Status: string(v.Status)}, nil // #nosec G115 -- scale is 0..2
}

func (l *ledgerService) Transfer(ctx context.Context, req *ledgerv1.TransferRequest) (*ledgerv1.TransferResponse, error) {
	res, err := l.s.cfg.Service.Transfer(ctx, stateOf(ctx).call(), app.TransferCommand{
		IdempotencyKey: req.GetIdempotencyKey(),
		From:           domain.WalletID(req.GetFromWalletId()),
		To:             domain.WalletID(req.GetToWalletId()),
		Amount:         domain.Money{AmountMinor: req.GetAmountMinor(), Currency: domain.Currency(req.GetCurrency())},
		Reference:      req.GetReference(),
		Metadata:       req.GetMetadata(),
	})
	if res.Replayed {
		_ = grpclib.SetHeader(ctx, metadata.Pairs(MDReplayed, "true"))
	}
	if err != nil {
		return nil, l.s.statusErr(ctx, err)
	}
	if res.Outcome.Result == nil {
		return nil, l.s.statusErr(ctx, app.NewError(domain.CodeInternal, app.Message(domain.CodeInternal)))
	}
	return &ledgerv1.TransferResponse{Transaction: txProto(*res.Outcome.Result), Replayed: res.Replayed}, nil
}

func (l *ledgerService) GetTransaction(ctx context.Context, req *ledgerv1.GetTransactionRequest) (*ledgerv1.GetTransactionResponse, error) {
	if err := protoIDErr("transaction_id", req.GetTransactionId()); err != nil {
		return nil, l.s.statusErr(ctx, err)
	}
	t, err := l.s.cfg.Service.GetTransaction(ctx, stateOf(ctx).call(), req.GetTransactionId())
	if err != nil {
		return nil, l.s.statusErr(ctx, err)
	}
	return &ledgerv1.GetTransactionResponse{Transaction: txProto(t)}, nil
}

// txProto converts a transaction; deposits expose from_wallet_id "" (system
// wallets are never shown).
func txProto(r ports.TransferResult) *ledgerv1.Transaction {
	t := &ledgerv1.Transaction{Id: string(r.TransactionID), ToWalletId: string(r.ToWalletID), AmountMinor: r.AmountMinor,
		Currency: string(r.Currency), Reference: r.Reference, Metadata: r.Metadata, CreatedAt: timestamppb.New(r.CreatedAt)}
	switch r.Type {
	case domain.TxDeposit:
		t.Type = ledgerv1.TransactionType_TRANSACTION_TYPE_DEPOSIT
	case domain.TxTransfer:
		t.Type = ledgerv1.TransactionType_TRANSACTION_TYPE_TRANSFER
		t.FromWalletId = string(r.FromWalletID)
	}
	return t
}
