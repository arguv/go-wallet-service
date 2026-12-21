package grpc

import (
	"google.golang.org/grpc/codes"

	"github.com/arguv/go-wallet-service/internal/domain"
)

// Code maps an ErrorCode to a gRPC status code (architecture §5.6). The
// switch is exhaustive over domain.ErrorCode (golangci-lint exhaustive).
func Code(c domain.ErrorCode) codes.Code {
	switch c {
	case domain.CodeMalformedJSON, domain.CodeValidationFailed, domain.CodeInvalidAmount,
		domain.CodeAmountLimitExceeded, domain.CodeUnsupportedCurrency, domain.CodeSameWalletTransfer,
		domain.CodeIdempotencyKeyMissing, domain.CodeIdempotencyKeyInvalid, domain.CodeUnsupportedMediaType:
		return codes.InvalidArgument
	case domain.CodeIdempotencyKeyInProgress:
		return codes.Aborted
	case domain.CodeIdempotencyKeyReused, domain.CodeWalletNotActive, domain.CodeCurrencyMismatch,
		domain.CodeInsufficientFunds, domain.CodeBalanceOverflow:
		return codes.FailedPrecondition
	case domain.CodeUnauthenticated:
		return codes.Unauthenticated
	case domain.CodeWalletNotFound, domain.CodeTransactionNotFound:
		return codes.NotFound
	case domain.CodeWalletAlreadyExists:
		return codes.AlreadyExists
	case domain.CodeRateLimited, domain.CodePayloadTooLarge:
		return codes.ResourceExhausted
	case domain.CodeRateLimiterUnavailable, domain.CodeLockTimeout, domain.CodeOutcomeUnknown,
		domain.CodeServiceUnavailable:
		return codes.Unavailable
	case domain.CodeRouteNotFound, domain.CodeMethodNotAllowed:
		return codes.Unimplemented
	case domain.CodeHostNotAllowed:
		return codes.PermissionDenied // REST-only (SEC-1); never produced over gRPC
	case domain.CodeRequestCancelled:
		return codes.Canceled
	case domain.CodeInternal:
		return codes.Internal
	}
	return codes.Internal
}

// retryable reports the codes that carry the x-retry-after-ms trailer.
func retryable(c domain.ErrorCode) bool {
	g := Code(c)
	return (g == codes.ResourceExhausted || g == codes.Unavailable) && c != domain.CodePayloadTooLarge
}
