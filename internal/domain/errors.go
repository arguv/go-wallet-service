package domain

import "slices"

// ErrorCode is the stable application error code (architecture §5.6).
// Every mapping (HTTP, gRPC) must be exhaustive over this list.
type ErrorCode string

// Error codes.
const (
	CodeMalformedJSON            ErrorCode = "MALFORMED_JSON"
	CodeValidationFailed         ErrorCode = "VALIDATION_FAILED"
	CodeInvalidAmount            ErrorCode = "INVALID_AMOUNT"
	CodeAmountLimitExceeded      ErrorCode = "AMOUNT_LIMIT_EXCEEDED"
	CodeUnsupportedCurrency      ErrorCode = "UNSUPPORTED_CURRENCY"
	CodeSameWalletTransfer       ErrorCode = "SAME_WALLET_TRANSFER"
	CodeIdempotencyKeyMissing    ErrorCode = "IDEMPOTENCY_KEY_MISSING"
	CodeIdempotencyKeyInvalid    ErrorCode = "IDEMPOTENCY_KEY_INVALID"
	CodeIdempotencyKeyInProgress ErrorCode = "IDEMPOTENCY_KEY_IN_PROGRESS"
	CodeIdempotencyKeyReused     ErrorCode = "IDEMPOTENCY_KEY_REUSED"
	CodeUnauthenticated          ErrorCode = "UNAUTHENTICATED"
	CodeWalletNotFound           ErrorCode = "WALLET_NOT_FOUND"
	CodeTransactionNotFound      ErrorCode = "TRANSACTION_NOT_FOUND"
	CodeWalletAlreadyExists      ErrorCode = "WALLET_ALREADY_EXISTS"
	CodeWalletNotActive          ErrorCode = "WALLET_NOT_ACTIVE"
	CodeCurrencyMismatch         ErrorCode = "CURRENCY_MISMATCH"
	CodeInsufficientFunds        ErrorCode = "INSUFFICIENT_FUNDS"
	CodeBalanceOverflow          ErrorCode = "BALANCE_OVERFLOW"
	CodeRateLimited              ErrorCode = "RATE_LIMITED"
	CodeRateLimiterUnavailable   ErrorCode = "RATE_LIMITER_UNAVAILABLE"
	CodeLockTimeout              ErrorCode = "LOCK_TIMEOUT"
	CodeOutcomeUnknown           ErrorCode = "OUTCOME_UNKNOWN"
	CodeServiceUnavailable       ErrorCode = "SERVICE_UNAVAILABLE"
	CodePayloadTooLarge          ErrorCode = "PAYLOAD_TOO_LARGE"
	CodeUnsupportedMediaType     ErrorCode = "UNSUPPORTED_MEDIA_TYPE"
	CodeRouteNotFound            ErrorCode = "ROUTE_NOT_FOUND"
	CodeMethodNotAllowed         ErrorCode = "METHOD_NOT_ALLOWED"
	CodeHostNotAllowed           ErrorCode = "HOST_NOT_ALLOWED"
	CodeRequestCancelled         ErrorCode = "REQUEST_CANCELLED"
	CodeInternal                 ErrorCode = "INTERNAL"
)

// AllErrorCodes lists every code (tests assert mappings cover all of them).
func AllErrorCodes() []ErrorCode {
	return []ErrorCode{
		CodeMalformedJSON, CodeValidationFailed, CodeInvalidAmount, CodeAmountLimitExceeded,
		CodeUnsupportedCurrency, CodeSameWalletTransfer, CodeIdempotencyKeyMissing, CodeIdempotencyKeyInvalid,
		CodeIdempotencyKeyInProgress, CodeIdempotencyKeyReused, CodeUnauthenticated, CodeWalletNotFound,
		CodeTransactionNotFound, CodeWalletAlreadyExists, CodeWalletNotActive, CodeCurrencyMismatch,
		CodeInsufficientFunds, CodeBalanceOverflow, CodeRateLimited, CodeRateLimiterUnavailable,
		CodeLockTimeout, CodeOutcomeUnknown, CodeServiceUnavailable, CodePayloadTooLarge,
		CodeUnsupportedMediaType, CodeRouteNotFound, CodeMethodNotAllowed, CodeHostNotAllowed, CodeRequestCancelled,
		CodeInternal,
	}
}

// IsStoredRejection reports whether a code is a business rejection that is
// stored in the idempotency record and replayed (never retried).
func IsStoredRejection(c ErrorCode) bool {
	return slices.Contains(storedRejections, c)
}

var storedRejections = []ErrorCode{
	CodeWalletNotFound, CodeWalletNotActive, CodeCurrencyMismatch, CodeInsufficientFunds, CodeBalanceOverflow,
}
