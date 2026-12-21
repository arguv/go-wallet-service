// Package redis implements the GCRA rate limiter on Redis with go-redis/v9.
// The same client code runs against Redis 7 in production and miniredis in
// development and tests (ENV-RD-2). Redis is not part of readiness.
package redis

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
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

// SetLogger routes go-redis's own log lines (dial failures, pool notices)
// through log as structured warnings, instead of plain text on stderr in the
// middle of the JSON log (MQA-2). go-redis keeps one process-wide logger, so
// this affects every client; nil leaves the current logger in place.
func SetLogger(log *slog.Logger) {
	if log == nil {
		return
	}
	goredis.SetLogger(slogAdapter{log: log})
}

// slogAdapter implements go-redis's internal Logging interface.
type slogAdapter struct{ log *slog.Logger }

func (a slogAdapter) Printf(ctx context.Context, format string, v ...any) {
	msg := fmt.Sprintf(format, v...)
	if ctx == nil { // go-redis may log without a context
		a.log.Warn("redis client", "detail", msg)
		return
	}
	a.log.WarnContext(ctx, "redis client", "detail", msg)
}
