// Package ratelimit holds the Unlimited limiter. It is wired ONLY by
// `wallet seed` (architecture AD-14); never by `serve`.
package ratelimit

import (
	"context"

	"example.com/wallet/internal/app/ports"
)

// Unlimited always allows.
type Unlimited struct{}

// Allow implements ports.RateLimiter.
func (Unlimited) Allow(context.Context, ports.RateLimitKey) (ports.RateDecision, error) {
	return ports.RateDecision{Allowed: true}, nil
}
