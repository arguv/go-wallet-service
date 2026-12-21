// Package redis implements the GCRA rate limiter on Redis with go-redis/v9.
// The same client code runs against Redis 7 in production and miniredis in
// development and tests (ENV-RD-2). Redis is not part of readiness.
package redis

import (
	"errors"
	"time"

	goredis "github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"
)

// NewClient builds the client of architecture §9.1: every call bounded by
// timeout, no hidden retries, a single dial attempt (DialerRetries=1, so
// fail-closed does not rely only on the context deadline), no CLIENT SETINFO,
// maintenance notifications disabled.
func NewClient(url string, timeout time.Duration) (*goredis.Client, error) {
	opt, err := goredis.ParseURL(url)
	if err != nil {
		return nil, errors.New("redis: invalid URL")
	}
	opt.DialTimeout = timeout
	opt.ReadTimeout = timeout
	opt.WriteTimeout = timeout
	opt.ContextTimeoutEnabled = true
	opt.MaxRetries = -1
	opt.DialerRetries = 1
	opt.PoolSize = 20
	opt.DisableIdentity = true
	opt.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	return goredis.NewClient(opt), nil
}
