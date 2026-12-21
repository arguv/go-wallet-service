package redis

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"strconv"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/arguv/go-wallet-service/internal/app/ports"
)

//go:embed gcra.lua
var gcraLua string

// KeyPrefix namespaces limiter keys.
const KeyPrefix = "wallet:rl:v1:"

// Limiter implements ports.RateLimiter with GCRA in one atomic Lua script.
type Limiter struct {
	rdb        goredis.Scripter
	script     *goredis.Script
	intervalMs int64
	burst      int64
	timeout    time.Duration
	prefix     string
}

var _ ports.RateLimiter = (*Limiter)(nil)

// NewLimiter builds a limiter: perMinute ∈ [1, 60000], burst ≥ 1, timeout > 0.
func NewLimiter(rdb goredis.Scripter, perMinute, burst int, timeout time.Duration) (*Limiter, error) {
	if perMinute < 1 || perMinute > 60000 || burst < 1 || timeout <= 0 {
		return nil, errors.New("redis: invalid rate limit settings")
	}
	return &Limiter{rdb: rdb, script: goredis.NewScript(gcraLua), intervalMs: int64(60000 / perMinute),
		burst: int64(burst), timeout: timeout, prefix: KeyPrefix}, nil
}

// WithPrefix returns a copy using another key prefix (real-Redis tests).
func (l *Limiter) WithPrefix(p string) *Limiter {
	c := *l
	c.prefix = p
	return &c
}

// Key returns the Redis key of a bucket.
func (l *Limiter) Key(k ports.RateLimitKey) string { return l.prefix + k.Operation + ":" + k.Scope }

// Allow consumes one unit if allowed. Any failure (timeout, connection
// refused, script error, malformed reply) is reported as ports.ErrLimiterDown:
// the caller fails closed.
func (l *Limiter) Allow(ctx context.Context, k ports.RateLimitKey) (ports.RateDecision, error) {
	ctx, cancel := context.WithTimeout(ctx, l.timeout)
	defer cancel()
	res, err := l.script.Run(ctx, l.rdb, []string{l.Key(k)},
		strconv.FormatInt(l.intervalMs, 10), strconv.FormatInt(l.burst, 10)).Int64Slice()
	if err != nil {
		return ports.RateDecision{}, fmt.Errorf("%w: %w", ports.ErrLimiterDown, err)
	}
	if len(res) != 3 || res[0] < 0 || res[0] > 1 || res[1] < 0 || res[2] < 0 {
		return ports.RateDecision{}, fmt.Errorf("%w: malformed reply %v", ports.ErrLimiterDown, res)
	}
	return ports.RateDecision{Allowed: res[0] == 1, RetryAfter: time.Duration(res[1]) * time.Millisecond, Remaining: int(res[2])}, nil
}
