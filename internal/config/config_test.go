package config_test

import (
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	"github.com/arguv/go-wallet-service/internal/config"
)

func env(m map[string]string) func(string) string { return func(k string) string { return m[k] } }

func TestDefaults(t *testing.T) {
	c, err := config.Load(env(nil))
	if err != nil {
		t.Fatal(err)
	}
	if c.RESTAddr != "127.0.0.1:8080" || c.GRPCAddr != "127.0.0.1:9090" || c.IdempotencyLease != 30*time.Second ||
		c.CommandDeadline != 25*time.Second || c.RateLimitPerMinute != 60 || c.RateLimitBurst != 5 ||
		c.RedisTimeout != 2*time.Second || len(c.GRPCServiceAllowlist) != 2 || c.IdempotencyRetention != 168*time.Hour {
		t.Fatalf("%+v", c)
	}
	if c.RequireDatabase() == nil || c.RequireMigrateDatabase() == nil {
		t.Fatal("DSNs must be required")
	}
}

func TestInvalidValuesAggregated(t *testing.T) {
	_, err := config.Load(env(map[string]string{
		"WALLET_ENV": "staging", "WALLET_IDENTITY_MODE": "jwt", "WALLET_DB_MAX_CONNS": "0",
		"WALLET_REDIS_TIMEOUT": "50ms", "WALLET_COMMAND_DEADLINE": "40s", "WALLET_GRPC_SERVICE_ALLOWLIST": "Billing",
		"WALLET_LOG_LEVEL": "trace", "WALLET_REST_ADDR": "0.0.0.0:8080", "WALLET_SHUTDOWN_DRAIN_DELAY": "30s",
		"WALLET_REDIS_URL": "http://x",
	}))
	if err == nil {
		t.Fatal("expected errors")
	}
	for _, name := range []string{"WALLET_ENV", "WALLET_IDENTITY_MODE", "WALLET_DB_MAX_CONNS", "WALLET_REDIS_TIMEOUT",
		"WALLET_COMMAND_DEADLINE", "WALLET_GRPC_SERVICE_ALLOWLIST", "WALLET_LOG_LEVEL",
		"WALLET_SHUTDOWN_DRAIN_DELAY", "WALLET_REDIS_URL"} {
		if !strings.Contains(err.Error(), name) {
			t.Errorf("missing error for %s in %v", name, err)
		}
	}
}

func TestCheckListeners(t *testing.T) {
	c, err := config.Load(env(map[string]string{"WALLET_REST_ADDR": "0.0.0.0:8080", "WALLET_GRPC_ADDR": ":9090"}))
	if err != nil {
		t.Fatal(err)
	}
	err = c.CheckListeners()
	if err == nil || !strings.Contains(err.Error(), "WALLET_REST_ADDR") || !strings.Contains(err.Error(), "WALLET_GRPC_ADDR") {
		t.Fatalf("CheckListeners = %v", err)
	}
	c2, _ := config.Load(env(map[string]string{"WALLET_REST_ADDR": "localhost:0", "WALLET_GRPC_ADDR": "[::1]:0"}))
	if err := c2.CheckListeners(); err != nil {
		t.Fatal(err)
	}
}

func TestCheckLoopback(t *testing.T) {
	ok := []string{"127.0.0.1:0", "127.0.0.2:0", "[::1]:0", "localhost:0", "LOCALHOST:8080", "[::ffff:127.0.0.1]:1"}
	bad := []string{"0.0.0.0:0", ":8080", "[::]:0", "10.0.0.1:0", "example.com:80", "127.0.0.1", "127.0.0.1:99999", "[fe80::1%lo0]:1", "192.168.1.1:80"}
	for _, a := range ok {
		if err := config.CheckLoopback(a); err != nil {
			t.Errorf("CheckLoopback(%q) = %v", a, err)
		}
	}
	for _, a := range bad {
		if err := config.CheckLoopback(a); err == nil {
			t.Errorf("CheckLoopback(%q) accepted", a)
		}
	}
}

func TestRedact(t *testing.T) {
	if got := config.Redact("postgres://u:secret@h:1/db"); strings.Contains(got, "secret") {
		t.Fatal(got)
	}
}

// Every variable must be documented in .env.example (R-F-2).
func TestEnvExampleParity(t *testing.T) {
	_, file, _, _ := runtime.Caller(0)
	b, err := os.ReadFile(filepath.Join(filepath.Dir(file), "..", "..", ".env.example"))
	if err != nil {
		t.Fatal(err)
	}
	for _, v := range config.Vars {
		if !strings.Contains(string(b), v.Name+"=") {
			t.Errorf(".env.example lacks %s", v.Name)
		}
	}
}

// REV-2: WALLET_COMMAND_DEADLINE is bounded by MaxCommandDeadline (so it can
// never outrun the REST WriteTimeout) and must stay below the lease.
func TestCommandDeadlineBounds(t *testing.T) {
	cases := []struct {
		name, deadline, lease string
		ok                    bool
	}{
		{"default lease, at cap", "25s", "", true},
		{"one ns over cap", "25000000001ns", "", false},
		{"over cap with larger lease", "40s", "60s", false},
		{"minimum", "1s", "", true},
		{"below minimum", "999ms", "", false},
		{"equal to lease", "10s", "10s", false},
		{"just below lease", "9s", "10s", true},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			m := map[string]string{"WALLET_COMMAND_DEADLINE": tc.deadline}
			if tc.lease != "" {
				m["WALLET_IDEMPOTENCY_LEASE"] = tc.lease
			}
			c, err := config.Load(env(m))
			if tc.ok {
				if err != nil {
					t.Fatalf("unexpected error: %v", err)
				}
				if c.CommandDeadline > config.MaxCommandDeadline || c.CommandDeadline >= c.IdempotencyLease {
					t.Fatalf("accepted out-of-range deadline %s (lease %s)", c.CommandDeadline, c.IdempotencyLease)
				}
				return
			}
			if err == nil || !strings.Contains(err.Error(), "WALLET_COMMAND_DEADLINE") {
				t.Fatalf("want WALLET_COMMAND_DEADLINE error, got %v", err)
			}
		})
	}
}
