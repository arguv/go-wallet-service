// Package config loads and validates the WALLET_* environment configuration
// (architecture §12). All errors are collected and reported together.
//
// WARNING: WALLET_IDENTITY_MODE=dev is NOT production authentication. REST
// trusts X-User-Id and gRPC trusts x-service-name (checked against an
// allowlist). While it is active, both listeners must be loopback addresses.
package config

import (
	"errors"
	"fmt"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
)

// Config is the validated service configuration.
type Config struct {
	Env                  string // development | production
	IdentityMode         string // dev (only mode until phase 8)
	RESTAddr             string
	GRPCAddr             string
	DatabaseURL          string
	MigrateDatabaseURL   string
	DBMaxConns           int32
	DBMinConns           int32
	RedisURL             string
	RedisTimeout         time.Duration
	RateLimitPerMinute   int
	RateLimitBurst       int
	GRPCServiceAllowlist []string
	IdempotencyLease     time.Duration
	CommandDeadline      time.Duration
	IdempotencyRetention time.Duration
	ShutdownTimeout      time.Duration
	ShutdownDrainDelay   time.Duration
	LogLevel             string
}

// Vars lists every supported variable with its default ("" = required where used).
var Vars = []struct{ Name, Default string }{
	{"WALLET_ENV", "development"},
	{"WALLET_IDENTITY_MODE", "dev"},
	{"WALLET_REST_ADDR", "127.0.0.1:8080"},
	{"WALLET_GRPC_ADDR", "127.0.0.1:9090"},
	{"WALLET_DATABASE_URL", ""},
	{"WALLET_MIGRATE_DATABASE_URL", ""},
	{"WALLET_DB_MAX_CONNS", "20"},
	{"WALLET_DB_MIN_CONNS", "2"},
	{"WALLET_REDIS_URL", "redis://127.0.0.1:6379/0"},
	{"WALLET_REDIS_TIMEOUT", "2s"},
	{"WALLET_RATE_LIMIT_PER_MINUTE", "60"},
	{"WALLET_RATE_LIMIT_BURST", "5"},
	{"WALLET_GRPC_SERVICE_ALLOWLIST", "billing,payouts"},
	{"WALLET_IDEMPOTENCY_LEASE", "30s"},
	{"WALLET_COMMAND_DEADLINE", "25s"},
	{"WALLET_IDEMPOTENCY_RETENTION", "168h"},
	{"WALLET_SHUTDOWN_TIMEOUT", "20s"},
	{"WALLET_SHUTDOWN_DRAIN_DELAY", "3s"},
	{"WALLET_LOG_LEVEL", "info"},
}

var serviceNameRe = regexp.MustCompile(`^[a-z][a-z0-9-]{0,62}$`)

type loader struct {
	get  func(string) string
	errs []error
}

func (l *loader) str(name string) string {
	if v := l.get(name); v != "" {
		return v
	}
	for _, v := range Vars {
		if v.Name == name {
			return v.Default
		}
	}
	return ""
}

func (l *loader) fail(name, msg string) { l.errs = append(l.errs, fmt.Errorf("%s: %s", name, msg)) }

func (l *loader) intIn(name string, lo, hi int) int {
	s := l.str(name)
	n, err := strconv.Atoi(s)
	if err != nil || n < lo || n > hi {
		l.fail(name, fmt.Sprintf("must be an integer in [%d, %d]", lo, hi))
	}
	return n
}

func (l *loader) dur(name string, lo, hi time.Duration) time.Duration {
	d, err := time.ParseDuration(l.str(name))
	if err != nil || d < lo || (hi > 0 && d > hi) {
		if hi > 0 {
			l.fail(name, fmt.Sprintf("must be a duration in [%s, %s]", lo, hi))
		} else {
			l.fail(name, fmt.Sprintf("must be a duration ≥ %s", lo))
		}
	}
	return d
}

// MaxCommandDeadline caps WALLET_COMMAND_DEADLINE (REV-2). The REST server's
// fixed WriteTimeout (35 s, rest.WriteTimeout) must exceed the command
// deadline plus the detached 5 s COMMIT budget plus rendering, so the response
// is never cut while a command may still commit; the cap also keeps the
// deadline below the default 30 s idempotency lease.
const MaxCommandDeadline = 25 * time.Second

// Load reads the configuration through getenv (os.Getenv in production).
func Load(getenv func(string) string) (Config, error) {
	l := &loader{get: getenv}
	c := Config{
		Env:                l.str("WALLET_ENV"),
		IdentityMode:       l.str("WALLET_IDENTITY_MODE"),
		RESTAddr:           l.str("WALLET_REST_ADDR"),
		GRPCAddr:           l.str("WALLET_GRPC_ADDR"),
		DatabaseURL:        l.get("WALLET_DATABASE_URL"),
		MigrateDatabaseURL: l.get("WALLET_MIGRATE_DATABASE_URL"),
		RedisURL:           l.str("WALLET_REDIS_URL"),
		LogLevel:           strings.ToLower(l.str("WALLET_LOG_LEVEL")),
	}
	if c.Env != "development" && c.Env != "production" {
		l.fail("WALLET_ENV", "must be development or production")
	}
	if c.IdentityMode != "dev" {
		l.fail("WALLET_IDENTITY_MODE", "only \"dev\" is available until phase 8 (JWT/mTLS)")
	}
	c.DBMaxConns = int32(l.intIn("WALLET_DB_MAX_CONNS", 1, 200)) // #nosec G115 -- bounded
	c.DBMinConns = int32(l.intIn("WALLET_DB_MIN_CONNS", 0, 200)) // #nosec G115 -- bounded
	if c.DBMinConns > c.DBMaxConns {
		l.fail("WALLET_DB_MIN_CONNS", "must not exceed WALLET_DB_MAX_CONNS")
	}
	if u, err := url.Parse(c.RedisURL); err != nil || (u.Scheme != "redis" && u.Scheme != "rediss") {
		l.fail("WALLET_REDIS_URL", "must be a redis:// or rediss:// URL")
	}
	c.RedisTimeout = l.dur("WALLET_REDIS_TIMEOUT", 100*time.Millisecond, 10*time.Second)
	c.RateLimitPerMinute = l.intIn("WALLET_RATE_LIMIT_PER_MINUTE", 1, 60000)
	c.RateLimitBurst = l.intIn("WALLET_RATE_LIMIT_BURST", 1, 1_000_000)
	for _, s := range strings.Split(l.str("WALLET_GRPC_SERVICE_ALLOWLIST"), ",") {
		s = strings.TrimSpace(s)
		if !serviceNameRe.MatchString(s) {
			l.fail("WALLET_GRPC_SERVICE_ALLOWLIST", fmt.Sprintf("invalid service name %q", s))
			continue
		}
		c.GRPCServiceAllowlist = append(c.GRPCServiceAllowlist, s)
	}
	c.IdempotencyLease = l.dur("WALLET_IDEMPOTENCY_LEASE", 5*time.Second, 0)
	c.CommandDeadline = l.dur("WALLET_COMMAND_DEADLINE", time.Second, MaxCommandDeadline)
	if c.CommandDeadline >= c.IdempotencyLease {
		l.fail("WALLET_COMMAND_DEADLINE", "must be shorter than WALLET_IDEMPOTENCY_LEASE")
	}
	c.IdempotencyRetention = l.dur("WALLET_IDEMPOTENCY_RETENTION", time.Hour, 0)
	c.ShutdownTimeout = l.dur("WALLET_SHUTDOWN_TIMEOUT", time.Second, 10*time.Minute)
	c.ShutdownDrainDelay = l.dur("WALLET_SHUTDOWN_DRAIN_DELAY", 0, 30*time.Second)
	if c.ShutdownDrainDelay >= c.ShutdownTimeout {
		l.fail("WALLET_SHUTDOWN_DRAIN_DELAY", "must be shorter than WALLET_SHUTDOWN_TIMEOUT")
	}
	switch c.LogLevel {
	case "debug", "info", "warn", "error":
	default:
		l.fail("WALLET_LOG_LEVEL", "must be debug, info, warn or error")
	}
	return c, errors.Join(l.errs...)
}

// CheckListeners applies the loopback rule to both listeners while
// development identity is active (R-ID-5). `serve` calls it before opening
// the database or Redis.
func (c Config) CheckListeners() error {
	if c.IdentityMode != "dev" {
		return nil
	}
	var errs []error
	if err := CheckLoopback(c.RESTAddr); err != nil {
		errs = append(errs, fmt.Errorf("WALLET_REST_ADDR: %w", err))
	}
	if err := CheckLoopback(c.GRPCAddr); err != nil {
		errs = append(errs, fmt.Errorf("WALLET_GRPC_ADDR: %w", err))
	}
	return errors.Join(errs...)
}

// RequireDatabase checks the app-role DSN (serve, reconcile, prune, seed).
func (c Config) RequireDatabase() error {
	if c.DatabaseURL == "" {
		return errors.New("WALLET_DATABASE_URL: required")
	}
	return nil
}

// RequireMigrateDatabase checks the owner-role DSN (migrate).
func (c Config) RequireMigrateDatabase() error {
	if c.MigrateDatabaseURL == "" {
		return errors.New("WALLET_MIGRATE_DATABASE_URL: required")
	}
	return nil
}

// Redact hides the password of a URL for logs.
func Redact(dsn string) string {
	u, err := url.Parse(dsn)
	if err != nil {
		return "<invalid url>"
	}
	return u.Redacted()
}
