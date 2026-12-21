package app

import (
	"errors"
	"fmt"
	"time"

	"github.com/arguv/go-wallet-service/internal/domain"
)

// FieldError describes one invalid input field.
type FieldError struct {
	Field   string
	Code    domain.ErrorCode
	Message string
}

// Error is the application error. Transports map Code only and render Message
// (always safe text) and Fields; cause is never exposed.
type Error struct {
	Code       domain.ErrorCode
	Message    string
	Fields     []FieldError
	RetryAfter time.Duration
	cause      error
}

func (e *Error) Error() string {
	if e.cause != nil {
		return fmt.Sprintf("%s: %s: %v", e.Code, e.Message, e.cause)
	}
	return string(e.Code) + ": " + e.Message
}

// Unwrap returns the internal cause.
func (e *Error) Unwrap() error { return e.cause }

// NewError builds an *Error.
func NewError(code domain.ErrorCode, msg string) *Error { return &Error{Code: code, Message: msg} }

func wrapErr(code domain.ErrorCode, msg string, cause error) *Error {
	return &Error{Code: code, Message: msg, cause: cause}
}

func fieldErr(code domain.ErrorCode, field, msg string) *Error {
	return &Error{Code: code, Message: msg, Fields: []FieldError{{Field: field, Code: code, Message: msg}}}
}

// CodeOf extracts the ErrorCode of err (INTERNAL when err is not an *Error).
func CodeOf(err error) domain.ErrorCode {
	var e *Error
	if errors.As(err, &e) {
		return e.Code
	}
	return domain.CodeInternal
}

// messages are safe default texts per code.
func message(c domain.ErrorCode) string {
	switch c {
	case domain.CodeMalformedJSON:
		return "request body is not valid JSON"
	case domain.CodeValidationFailed:
		return "request validation failed"
	case domain.CodeInvalidAmount:
		return "amount is invalid"
	case domain.CodeAmountLimitExceeded:
		return "amount exceeds the per-command limit"
	case domain.CodeUnsupportedCurrency:
		return "currency is not supported"
	case domain.CodeSameWalletTransfer:
		return "source and destination wallets must differ"
	case domain.CodeIdempotencyKeyMissing:
		return "idempotency key is required"
	case domain.CodeIdempotencyKeyInvalid:
		return "idempotency key is invalid"
	case domain.CodeIdempotencyKeyInProgress:
		return "a request with this idempotency key is in progress"
	case domain.CodeIdempotencyKeyReused:
		return "idempotency key was used with a different request"
	case domain.CodeUnauthenticated:
		return "authentication required"
	case domain.CodeWalletNotFound:
		return "wallet not found"
	case domain.CodeTransactionNotFound:
		return "transaction not found"
	case domain.CodeWalletAlreadyExists:
		return "a wallet in this currency already exists"
	case domain.CodeWalletNotActive:
		return "wallet is not active"
	case domain.CodeCurrencyMismatch:
		return "currency does not match the wallet currency"
	case domain.CodeInsufficientFunds:
		return "insufficient funds"
	case domain.CodeBalanceOverflow:
		return "balance would overflow"
	case domain.CodeRateLimited:
		return "rate limit exceeded"
	case domain.CodeRateLimiterUnavailable:
		return "rate limiter unavailable"
	case domain.CodeLockTimeout:
		return "resource busy, retry later"
	case domain.CodeOutcomeUnknown:
		return "outcome unknown, retry with the same idempotency key"
	case domain.CodeServiceUnavailable:
		return "service unavailable"
	case domain.CodePayloadTooLarge:
		return "request body too large"
	case domain.CodeUnsupportedMediaType:
		return "unsupported media type"
	case domain.CodeRouteNotFound:
		return "route not found"
	case domain.CodeMethodNotAllowed:
		return "method not allowed"
	case domain.CodeHostNotAllowed:
		return "request host is not allowed"
	case domain.CodeRequestCancelled:
		return "request cancelled"
	case domain.CodeInternal:
		return "internal error"
	}
	return "error"
}

// Message returns the safe default text of a code (for transports).
func Message(c domain.ErrorCode) string { return message(c) }

func codeErr(c domain.ErrorCode) *Error { return NewError(c, message(c)) }
