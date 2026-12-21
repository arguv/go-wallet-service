package rest

import (
	"net/http"
	"strings"

	"github.com/arguv/go-wallet-service/internal/domain"
)

// StatusClientClosedRequest is the non-standard 499 used for REQUEST_CANCELLED
// (logged and audited only; the client is gone).
const StatusClientClosedRequest = 499

// HTTPStatus maps an ErrorCode to its HTTP status (architecture §5.6). The
// switch is exhaustive over domain.ErrorCode (golangci-lint exhaustive).
func HTTPStatus(c domain.ErrorCode) int {
	switch c {
	case domain.CodeMalformedJSON, domain.CodeIdempotencyKeyMissing, domain.CodeIdempotencyKeyInvalid:
		return http.StatusBadRequest
	case domain.CodeValidationFailed, domain.CodeInvalidAmount, domain.CodeAmountLimitExceeded,
		domain.CodeUnsupportedCurrency, domain.CodeSameWalletTransfer, domain.CodeIdempotencyKeyReused,
		domain.CodeWalletNotActive, domain.CodeCurrencyMismatch, domain.CodeInsufficientFunds,
		domain.CodeBalanceOverflow:
		return http.StatusUnprocessableEntity
	case domain.CodeIdempotencyKeyInProgress, domain.CodeWalletAlreadyExists:
		return http.StatusConflict
	case domain.CodeUnauthenticated:
		return http.StatusUnauthorized
	case domain.CodeWalletNotFound, domain.CodeTransactionNotFound, domain.CodeRouteNotFound:
		return http.StatusNotFound
	case domain.CodeRateLimited:
		return http.StatusTooManyRequests
	case domain.CodeRateLimiterUnavailable, domain.CodeLockTimeout, domain.CodeOutcomeUnknown,
		domain.CodeServiceUnavailable:
		return http.StatusServiceUnavailable
	case domain.CodePayloadTooLarge:
		return http.StatusRequestEntityTooLarge
	case domain.CodeUnsupportedMediaType:
		return http.StatusUnsupportedMediaType
	case domain.CodeMethodNotAllowed:
		return http.StatusMethodNotAllowed
	case domain.CodeHostNotAllowed:
		return http.StatusMisdirectedRequest
	case domain.CodeRequestCancelled:
		return StatusClientClosedRequest
	case domain.CodeInternal:
		return http.StatusInternalServerError
	}
	return http.StatusInternalServerError
}

// title derives the problem title from the code ("INSUFFICIENT_FUNDS" → "Insufficient funds").
func title(c domain.ErrorCode) string {
	s := strings.ToLower(strings.ReplaceAll(string(c), "_", " "))
	if s == "" {
		return "Error"
	}
	return strings.ToUpper(s[:1]) + s[1:]
}
