package redistest_test

import (
	"context"
	"testing"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/redis/go-redis/v9/maintnotifications"

	"github.com/arguv/go-wallet-service/internal/testsupport/redistest"
)

// clientOptions mirrors the production client settings chosen in
// architecture §9.1 so the smoke test proves they work against miniredis.
func clientOptions(t *testing.T, url string) *redis.Options {
	t.Helper()
	opt, err := redis.ParseURL(url)
	if err != nil {
		t.Fatal(err)
	}
	opt.DialTimeout, opt.ReadTimeout, opt.WriteTimeout = 2*time.Second, 2*time.Second, 2*time.Second
	opt.ContextTimeoutEnabled = true
	opt.MaxRetries = -1
	opt.PoolSize = 20
	opt.DisableIdentity = true
	opt.MaintNotificationsConfig = &maintnotifications.Config{Mode: maintnotifications.ModeDisabled}
	return opt
}

const timeScript = `
local tm = redis.call('TIME')
local now = tonumber(tm[1]) * 1000 + math.floor(tonumber(tm[2]) / 1000)
redis.call('SET', KEYS[1], string.format('%.0f', now + tonumber(ARGV[1])), 'PX', 5000)
return { now, tonumber(redis.call('GET', KEYS[1])) }
`

// TestSmokeMiniredisGoRedis runs an EVAL with TIME through the real go-redis
// v9 client configured like production, including EVALSHA->EVAL fallback.
func TestSmokeMiniredisGoRedis(t *testing.T) {
	r := redistest.Start(t)
	rdb := redis.NewClient(clientOptions(t, r.URL()))
	t.Cleanup(func() { _ = rdb.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING: %v", err)
	}
	script := redis.NewScript(timeScript)
	res, err := script.Run(ctx, rdb, []string{"smoke:key"}, 1000).Int64Slice()
	if err != nil {
		t.Fatalf("script run: %v", err)
	}
	wantNow := redistest.StartTime.UnixMilli()
	if len(res) != 2 || res[0] != wantNow || res[1] != wantNow+1000 {
		t.Fatalf("got %v, want [%d %d]", res, wantNow, wantNow+1000)
	}
	// Second run hits the EVALSHA path; clock moves with Advance.
	r.Advance(1500 * time.Millisecond)
	res, err = script.Run(ctx, rdb, []string{"smoke:key"}, 1000).Int64Slice()
	if err != nil {
		t.Fatalf("script rerun: %v", err)
	}
	if res[0] != wantNow+1500 {
		t.Fatalf("TIME did not follow Advance: %v", res)
	}
	ttl, err := rdb.PTTL(ctx, "smoke:key").Result()
	if err != nil || ttl <= 0 || ttl > 5*time.Second {
		t.Fatalf("PTTL = %v, %v", ttl, err)
	}

	// Fail-closed precondition: a stopped server yields an error within the timeout.
	r.Stop()
	start := time.Now()
	if err := script.Run(ctx, rdb, []string{"smoke:key"}, 1000).Err(); err == nil {
		t.Fatal("expected an error with miniredis stopped")
	}
	if d := time.Since(start); d > 3*time.Second {
		t.Fatalf("error took %v; expected within the 2s budget", d)
	}
	r.Restart(t)
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Fatalf("PING after restart: %v", err)
	}
}

// TestRealRedisDSN proves the optional real-Redis path skips explicitly when
// REDIS_TEST_DSN is unset, and works through the same client otherwise.
func TestRealRedisDSN(t *testing.T) {
	dsn := redistest.RealDSN(t)
	rdb := redis.NewClient(clientOptions(t, dsn))
	t.Cleanup(func() { _ = rdb.Close() })
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	key := "wallet:smoke:" + time.Now().Format("150405.000000000")
	t.Cleanup(func() { _ = rdb.Del(context.Background(), key).Err() })
	res, err := redis.NewScript(timeScript).Run(ctx, rdb, []string{key}, 1000).Int64Slice()
	if err != nil || len(res) != 2 || res[1] != res[0]+1000 {
		t.Fatalf("real redis script: %v %v", res, err)
	}
}
