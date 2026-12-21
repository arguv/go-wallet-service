package redis_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"time"

	goredis "github.com/redis/go-redis/v9"

	"github.com/arguv/go-wallet-service/internal/app/ports"
	"github.com/arguv/go-wallet-service/internal/store/redis"
	"github.com/arguv/go-wallet-service/internal/testsupport/redistest"
)

const (
	perMinute = 60
	burst     = 5
	interval  = int64(1_000_000) // µs (60/min)
)

// R-RL-2 / AD-6 (unit, no Redis): 60/min, burst 5 ⇒ 5 back-to-back from idle,
// then one per second; retry-after is the wait until the next slot.
func TestModelArithmetic(t *testing.T) {
	tat, now := int64(0), int64(1_000_000_000)
	for i := range 5 {
		ok, nt, ra, rem := redis.Decide(tat, now, interval, burst)
		if !ok || ra != 0 || rem != int64(4-i) {
			t.Fatalf("request %d: ok=%v ra=%d rem=%d", i+1, ok, ra, rem)
		}
		tat = nt
	}
	ok, nt, ra, rem := redis.Decide(tat, now, interval, burst)
	if ok || ra != 1_000_000 || rem != 0 || nt != tat {
		t.Fatalf("6th: ok=%v ra=%d rem=%d tat=%d/%d", ok, ra, rem, nt, tat)
	}
	ok, _, ra, _ = redis.Decide(tat, now+999_999, interval, burst)
	if ok || ra != 1 {
		t.Fatalf("at +999.999ms: ok=%v ra=%d", ok, ra)
	}
	ok, tat, _, rem = redis.Decide(tat, now+1_000_000, interval, burst)
	if !ok || rem != 0 {
		t.Fatalf("refill after 1s: ok=%v rem=%d", ok, rem)
	}
	// long idle ⇒ full burst again
	ok, _, _, rem = redis.Decide(tat, now+60_000_000, interval, burst)
	if !ok || rem != 4 {
		t.Fatalf("after idle: ok=%v rem=%d", ok, rem)
	}
	// burst 1 ⇒ strict spacing
	ok, nt, _, _ = redis.Decide(0, now, interval, 1)
	if !ok {
		t.Fatal("burst 1 first")
	}
	if ok, _, ra, _ = redis.Decide(nt, now, interval, 1); ok || ra != 1_000_000 {
		t.Fatalf("burst 1 second: ok=%v ra=%d", ok, ra)
	}
}

func TestNewLimiterValidation(t *testing.T) {
	r := redistest.Start(t)
	c := client(t, r.URL())
	for _, tc := range []struct{ per, b int }{{0, 5}, {60001, 5}, {60, 0}} {
		if _, err := redis.NewLimiter(c, tc.per, tc.b, time.Second); err == nil {
			t.Errorf("accepted %+v", tc)
		}
	}
	if _, err := redis.NewLimiter(c, 60, 5, 0); err == nil {
		t.Error("accepted zero timeout")
	}
	l, err := redis.NewLimiter(c, 60, 5, time.Second)
	if err != nil {
		t.Fatal(err)
	}
	if k := l.Key(ports.RateLimitKey{Scope: "user:alice", Operation: "transfer"}); k != "wallet:rl:v2:transfer:user:alice" {
		t.Fatalf("key %s", k)
	}
	if _, err := redis.NewClient("http://nope", time.Second); err == nil {
		t.Fatal("invalid redis URL accepted")
	}
}

func client(t *testing.T, url string) *goredis.Client {
	t.Helper()
	c, err := redis.NewClient(url, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = c.Close() })
	return c
}

// R-RL-1 / R-T-3: the Lua script on miniredis (server TIME via SetTime) agrees
// with the pure model step by step, including the stored TAT and TTL; keys
// are per actor scope AND operation.
func TestLuaMatchesModelOnMiniredis(t *testing.T) {
	r := redistest.Start(t)
	c := client(t, r.URL())
	l, err := redis.NewLimiter(c, perMinute, burst, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := ports.RateLimitKey{Scope: "user:alice", Operation: "transfer"}
	var tat int64
	steps := []time.Duration{0, 0, 0, 0, 0, 0, 0, 300 * time.Millisecond, 700 * time.Millisecond, 0, 2500 * time.Millisecond, 0, 0, 0, time.Minute, 0}
	for i, adv := range steps {
		r.Advance(adv)
		now := r.Now().UnixMicro()
		wantOK, wantTat, wantRA, wantRem := redis.Decide(tat, now, interval, burst)
		dec, err := l.Allow(ctx, key)
		if err != nil {
			t.Fatalf("step %d: %v", i, err)
		}
		if dec.Allowed != wantOK || dec.RetryAfter != time.Duration(wantRA)*time.Microsecond || int64(dec.Remaining) != wantRem {
			t.Fatalf("step %d (+%v): lua %+v, model ok=%v ra=%d rem=%d", i, adv, dec, wantOK, wantRA, wantRem)
		}
		if wantOK {
			tat = wantTat
			stored, err := c.Get(ctx, l.Key(key)).Result()
			if err != nil {
				t.Fatal(err)
			}
			if stored != strconv.FormatInt(tat, 10) {
				t.Fatalf("step %d: stored TAT %s, model %d", i, stored, tat)
			}
			ttl := r.M.TTL(l.Key(key))
			if want := time.Duration(redis.TTLMillis(tat, now)) * time.Millisecond; ttl != want {
				t.Fatalf("step %d: TTL %v, want %v", i, ttl, want)
			}
		}
	}
	// other operation and other scope have independent buckets
	for _, k := range []ports.RateLimitKey{{Scope: "user:alice", Operation: "deposit"}, {Scope: "user:bob", Operation: "transfer"}} {
		if dec, err := l.Allow(ctx, k); err != nil || !dec.Allowed || dec.Remaining != burst-1 {
			t.Fatalf("%+v: %+v %v", k, dec, err)
		}
	}
}

// High rates are not rounded to whole milliseconds: 45000/min is one call
// every 1333 µs, not every 1 ms (which would allow 60000/min).
func TestHighRatePrecision(t *testing.T) {
	r := redistest.Start(t)
	c := client(t, r.URL())
	l, err := redis.NewLimiter(c, 45000, 1, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := ports.RateLimitKey{Scope: "service:billing", Operation: "transfer"}
	if dec, err := l.Allow(ctx, key); err != nil || !dec.Allowed {
		t.Fatalf("first: %+v %v", dec, err)
	}
	dec, err := l.Allow(ctx, key)
	if err != nil || dec.Allowed || dec.RetryAfter != 1333*time.Microsecond {
		t.Fatalf("second at the same instant: %+v %v, want refused with 1333µs", dec, err)
	}
	r.Advance(1333 * time.Microsecond)
	if dec, err := l.Allow(ctx, key); err != nil || !dec.Allowed {
		t.Fatalf("after 1333µs: %+v %v", dec, err)
	}
}

// R-RL-6 / R-T-3: any Redis failure fails closed with ErrLimiterDown within
// the timeout; recovery after restart.
func TestFailClosed(t *testing.T) {
	r := redistest.Start(t)
	c := client(t, r.URL())
	l, err := redis.NewLimiter(c, perMinute, burst, 500*time.Millisecond)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	key := ports.RateLimitKey{Scope: "user:alice", Operation: "deposit"}
	r.FailWith("LOADING Redis is loading")
	if _, err := l.Allow(ctx, key); !errors.Is(err, ports.ErrLimiterDown) {
		t.Fatalf("server error: %v", err)
	}
	r.FailWith("")
	r.Stop()
	start := time.Now()
	if _, err := l.Allow(ctx, key); !errors.Is(err, ports.ErrLimiterDown) {
		t.Fatalf("stopped: %v", err)
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("fail-closed took %v", d)
	}
	r.Restart(t)
	if dec, err := l.Allow(ctx, key); err != nil || !dec.Allowed {
		t.Fatalf("after restart: %+v %v", dec, err)
	}
	// caller cancellation also fails closed (no in-process fallback)
	cctx, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := l.Allow(cctx, key); !errors.Is(err, ports.ErrLimiterDown) {
		t.Fatalf("cancelled: %v", err)
	}
}

// ENV-RD-5: optional parity against a real Redis 7; explicitly skipped
// without REDIS_TEST_DSN.
func TestRealRedisParity(t *testing.T) {
	dsn := redistest.RealDSN(t)
	c := client(t, dsn)
	prefix := "wallet:rltest:" + strconv.FormatInt(time.Now().UnixNano(), 36) + ":"
	l, err := redis.NewLimiter(c, perMinute, burst, 2*time.Second)
	if err != nil {
		t.Fatal(err)
	}
	l = l.WithPrefix(prefix)
	key := ports.RateLimitKey{Scope: "user:alice", Operation: "transfer"}
	t.Cleanup(func() { _ = c.Del(context.Background(), l.Key(key)).Err() })
	for i := range burst {
		if dec, err := l.Allow(context.Background(), key); err != nil || !dec.Allowed {
			t.Fatalf("request %d: %+v %v", i+1, dec, err)
		}
	}
	dec, err := l.Allow(context.Background(), key)
	if err != nil || dec.Allowed || dec.RetryAfter <= 0 || dec.RetryAfter > time.Second {
		t.Fatalf("6th: %+v %v", dec, err)
	}
}
