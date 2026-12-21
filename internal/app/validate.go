package app

import (
	"errors"
	"regexp"
	"unicode"
	"unicode/utf8"

	"github.com/arguv/go-wallet-service/internal/domain"
)

// Validation limits (architecture §8.2).
const (
	MaxReferenceBytes     = 128
	MaxMetadataEntries    = 16
	MaxMetadataValueBytes = 256
)

var (
	idemKeyRe     = regexp.MustCompile(`^[!#-~]{1,64}$`)
	metadataKeyRe = regexp.MustCompile(`^[A-Za-z0-9_.-]{1,64}$`)
)

// ValidIdempotencyKey reports whether k is 1–64 chars of [\x21\x23-\x7E].
func ValidIdempotencyKey(k string) bool { return idemKeyRe.MatchString(k) }

func validateKey(k string) *Error {
	if k == "" {
		return codeErr(domain.CodeIdempotencyKeyMissing)
	}
	if !ValidIdempotencyKey(k) {
		return codeErr(domain.CodeIdempotencyKeyInvalid)
	}
	return nil
}

func validText(s string, maxBytes int) bool {
	if len(s) > maxBytes || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return false
		}
	}
	return true
}

func validateReferenceMetadata(ref string, md map[string]string) *Error {
	if !validText(ref, MaxReferenceBytes) {
		return fieldErr(domain.CodeValidationFailed, "reference", "reference must be at most 128 bytes of UTF-8 without control characters")
	}
	if len(md) > MaxMetadataEntries {
		return fieldErr(domain.CodeValidationFailed, "metadata", "metadata may have at most 16 entries")
	}
	for k, v := range md {
		if !metadataKeyRe.MatchString(k) {
			return fieldErr(domain.CodeValidationFailed, "metadata", "metadata keys must match [A-Za-z0-9_.-]{1,64}")
		}
		if !validText(v, MaxMetadataValueBytes) {
			return fieldErr(domain.CodeValidationFailed, "metadata."+k, "metadata values must be at most 256 bytes of UTF-8 without control characters")
		}
	}
	return nil
}

func validateMoney(m domain.Money) *Error {
	switch err := m.Validate(); {
	case err == nil:
		return nil
	case errors.Is(err, domain.ErrUnsupportedCurrency):
		return fieldErr(domain.CodeUnsupportedCurrency, "currency", message(domain.CodeUnsupportedCurrency))
	case errors.Is(err, domain.ErrAmountLimitExceeded):
		return fieldErr(domain.CodeAmountLimitExceeded, "amount", message(domain.CodeAmountLimitExceeded))
	default:
		return fieldErr(domain.CodeInvalidAmount, "amount", message(domain.CodeInvalidAmount))
	}
}

func validateTransfer(c *TransferCommand) *Error {
	if e := validateKey(c.IdempotencyKey); e != nil {
		return e
	}
	from, ok1 := domain.ParseWalletID(string(c.From))
	to, ok2 := domain.ParseWalletID(string(c.To))
	if !ok1 {
		return fieldErr(domain.CodeValidationFailed, "from_wallet_id", "from_wallet_id must be a ULID")
	}
	if !ok2 {
		return fieldErr(domain.CodeValidationFailed, "to_wallet_id", "to_wallet_id must be a ULID")
	}
	c.From, c.To = from, to
	if e := validateMoney(c.Amount); e != nil {
		return e
	}
	if from == to {
		return codeErr(domain.CodeSameWalletTransfer)
	}
	return validateReferenceMetadata(c.Reference, c.Metadata)
}

func validateDeposit(c *DepositCommand) *Error {
	if e := validateKey(c.IdempotencyKey); e != nil {
		return e
	}
	id, ok := domain.ParseWalletID(string(c.WalletID))
	if !ok {
		return codeErr(domain.CodeWalletNotFound)
	}
	c.WalletID = id
	if e := validateMoney(c.Amount); e != nil {
		return e
	}
	return validateReferenceMetadata(c.Reference, c.Metadata)
}
