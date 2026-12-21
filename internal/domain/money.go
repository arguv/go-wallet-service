package domain

import (
	"errors"
	"math"
)

// MaxMajorUnitsPerCommand caps a single deposit or transfer (R-M-3).
const MaxMajorUnitsPerCommand = 1_000_000

// Money errors.
var (
	ErrInvalidAmount       = errors.New("invalid amount")
	ErrAmountLimitExceeded = errors.New("amount limit exceeded")
	ErrOverflow            = errors.New("integer overflow")
)

// Money is an amount in integer minor units of a currency. No floats, ever.
type Money struct {
	AmountMinor int64
	Currency    Currency
}

// MaxMinor is the per-command maximum in minor units (USD 100_000_000, JPY 1_000_000).
func MaxMinor(c Currency) int64 { return MaxMajorUnitsPerCommand * pow10(c.Scale()) }

// AddChecked returns a+b or ErrOverflow.
func AddChecked(a, b int64) (int64, error) {
	if (b > 0 && a > math.MaxInt64-b) || (b < 0 && a < math.MinInt64-b) {
		return 0, ErrOverflow
	}
	return a + b, nil
}

// SubChecked returns a-b or ErrOverflow.
func SubChecked(a, b int64) (int64, error) {
	if (b < 0 && a > math.MaxInt64+b) || (b > 0 && a < math.MinInt64+b) {
		return 0, ErrOverflow
	}
	return a - b, nil
}

// Validate checks a command amount: supported currency, > 0, ≤ MaxMinor.
func (m Money) Validate() error {
	if !m.Currency.Valid() {
		return ErrUnsupportedCurrency
	}
	if m.AmountMinor <= 0 {
		return ErrInvalidAmount
	}
	if m.AmountMinor > MaxMinor(m.Currency) {
		return ErrAmountLimitExceeded
	}
	return nil
}
