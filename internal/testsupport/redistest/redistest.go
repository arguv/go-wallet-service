// Package redistest is the miniredis harness for tests (architecture §16.3).
// miniredis is not Redis: it runs Lua on gopher-lua (5.1) and implements a
// subset of commands. Never assume full compatibility; use REDIS_TEST_DSN for
// real-Redis parity tests. Test/dev only.
package redistest

import (
	"os"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
)

// StartTime is the fixed clock every harness starts at, so TIME is deterministic.
var StartTime = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)

// RealDSNEnv names the optional real-Redis DSN (ENV-RD-5).
const RealDSNEnv = "REDIS_TEST_DSN"

// Redis wraps a miniredis server whose TIME and TTLs move only via Advance.
type Redis struct {
	M   *miniredis.Miniredis
	now time.Time
}

// Start runs miniredis on a loopback port; it is closed on test cleanup.
func Start(t testing.TB) *Redis {
	t.Helper()
	m := miniredis.RunT(t)
	m.ClockTTL(true)
	m.SetTime(StartTime)
	return &Redis{M: m, now: StartTime}
}

// URL is a go-redis compatible URL for the server.
func (r *Redis) URL() string { return "redis://" + r.M.Addr() + "/0" }

// Addr is host:port.
func (r *Redis) Addr() string { return r.M.Addr() }

// Now is the server's current fake time.
func (r *Redis) Now() time.Time { return r.now }

// Advance moves TIME and key TTLs forward together.
func (r *Redis) Advance(d time.Duration) {
	r.now = r.now.Add(d)
	r.M.SetTime(r.now)
}

// Stop closes the server (fail-closed tests).
func (r *Redis) Stop() { r.M.Close() }

// Restart restarts a stopped server on the same address.
func (r *Redis) Restart(t testing.TB) {
	t.Helper()
	if err := r.M.Restart(); err != nil {
		t.Fatal(err)
	}
	r.M.SetTime(r.now)
}

// FailWith makes every command return msg as an error ("" clears it).
func (r *Redis) FailWith(msg string) { r.M.SetError(msg) }

// RealDSN returns REDIS_TEST_DSN or skips the test explicitly when unset.
func RealDSN(t testing.TB) string {
	t.Helper()
	dsn := os.Getenv(RealDSNEnv)
	if dsn == "" {
		t.Skip(RealDSNEnv + " not set; skipping real-Redis GCRA tests")
	}
	return dsn
}
