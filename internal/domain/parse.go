package domain

import "math"

const maxAmountLen = 32

// ParseAmount parses a decimal string in the exact grammar of architecture §5.3:
//
//	amount   = integer [ "." fraction ]   (fraction only when scale > 0)
//	integer  = "0" | nonzero *digit
//	fraction = 1*scale digit
//
// ASCII only, no trimming, no sign, no exponent, never rounds. The result is
// validated (zero → ErrInvalidAmount, > MaxMinor → ErrAmountLimitExceeded).
func ParseAmount(s string, c Currency) (Money, error) {
	if !c.Valid() {
		return Money{}, ErrUnsupportedCurrency
	}
	minor, err := parseMinor(s, c.Scale())
	if err != nil {
		return Money{}, err
	}
	m := Money{AmountMinor: minor, Currency: c}
	if err := m.Validate(); err != nil {
		return Money{}, err
	}
	return m, nil
}

func parseMinor(s string, k int) (int64, error) {
	if len(s) == 0 || len(s) > maxAmountLen {
		return 0, ErrInvalidAmount
	}
	i := 0
	var v int64
	// integer part
	if s[0] == '0' {
		i = 1
	} else {
		for i < len(s) && isDigit(s[i]) {
			var err error
			if v, err = mulAdd(v, 10, int64(s[i]-'0')); err != nil {
				return 0, ErrInvalidAmount
			}
			i++
		}
		if i == 0 {
			return 0, ErrInvalidAmount
		}
	}
	frac := 0
	if i < len(s) {
		if s[i] != '.' || k == 0 {
			return 0, ErrInvalidAmount
		}
		i++
		start := i
		for i < len(s) && isDigit(s[i]) {
			var err error
			if v, err = mulAdd(v, 10, int64(s[i]-'0')); err != nil {
				return 0, ErrInvalidAmount
			}
			i++
		}
		frac = i - start
		if frac == 0 || frac > k || i != len(s) {
			return 0, ErrInvalidAmount
		}
	}
	for ; frac < k; frac++ {
		var err error
		if v, err = mulAdd(v, 10, 0); err != nil {
			return 0, ErrInvalidAmount
		}
	}
	return v, nil
}

func isDigit(b byte) bool { return b >= '0' && b <= '9' }

func mulAdd(v, m, a int64) (int64, error) {
	if v > (math.MaxInt64-a)/m {
		return 0, ErrOverflow
	}
	return v*m + a, nil
}

// FormatAmount renders minor units with exactly scale fraction digits
// ("1500.00", JPY "1500"); "-" prefix only for negatives.
func FormatAmount(minor int64, c Currency) string {
	k := c.Scale()
	neg := minor < 0
	var u uint64
	if neg {
		u = uint64(-(minor + 1)) + 1 // #nosec G115 -- -(minor+1) ≥ 0 for every negative int64
	} else {
		u = uint64(minor) // #nosec G115 -- minor ≥ 0 here
	}
	digits := make([]byte, 0, 24)
	for u > 0 {
		digits = append(digits, byte('0'+u%10))
		u /= 10
	}
	for len(digits) < k+1 {
		digits = append(digits, '0')
	}
	out := make([]byte, 0, len(digits)+2)
	if neg {
		out = append(out, '-')
	}
	for i := len(digits) - 1; i >= 0; i-- {
		out = append(out, digits[i])
		if i == k && k > 0 {
			out = append(out, '.')
		}
	}
	return string(out)
}
