package domain

import (
	"errors"
	"sort"
)

// Currency is an ISO 4217 alphabetic code from the supported registry.
type Currency string

// Supported currencies (01 OV-4: USD/EUR/AMD scale 2, JPY scale 0).
const (
	USD Currency = "USD"
	EUR Currency = "EUR"
	AMD Currency = "AMD"
	JPY Currency = "JPY"
)

// ErrUnsupportedCurrency is returned for codes outside the registry.
var ErrUnsupportedCurrency = errors.New("unsupported currency")

var registry = map[Currency]int{USD: 2, EUR: 2, AMD: 2, JPY: 0}

// ParseCurrency accepts an exact upper-case registry code only.
func ParseCurrency(s string) (Currency, error) {
	c := Currency(s)
	if _, ok := registry[c]; !ok {
		return "", ErrUnsupportedCurrency
	}
	return c, nil
}

// Valid reports whether c is in the registry.
func (c Currency) Valid() bool {
	_, ok := registry[c]
	return ok
}

// Scale is the number of minor-unit digits (0 for unknown currencies).
func (c Currency) Scale() int { return registry[c] }

// Currencies returns the registry codes sorted.
func Currencies() []Currency {
	out := make([]Currency, 0, len(registry))
	for c := range registry {
		out = append(out, c)
	}
	sort.Slice(out, func(i, j int) bool { return out[i] < out[j] })
	return out
}

func pow10(k int) int64 {
	p := int64(1)
	for range k {
		p *= 10
	}
	return p
}
