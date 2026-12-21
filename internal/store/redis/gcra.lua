-- GCRA rate limiter (architecture §9.2). One atomic check per call.
-- KEYS[1] = "wallet:rl:v2:" .. operation .. ":" .. scope
-- ARGV[1] = emission interval T in microseconds (60000000 / rate_per_minute)
-- ARGV[2] = burst B
-- returns { allowed (1|0), retry_after_us, remaining }
-- Times are integer microseconds; at ~1.8e15 they are exact in Lua's doubles.
local t     = tonumber(ARGV[1])
local burst = tonumber(ARGV[2])
local tau   = t * (burst - 1)
local tm    = redis.call('TIME')
local now   = tonumber(tm[1]) * 1000000 + tonumber(tm[2])
local tat   = now
local v     = redis.call('GET', KEYS[1])
if v then tat = tonumber(v) end
if tat < now then tat = now end
local allow_at = tat - tau
if now < allow_at then
  return { 0, allow_at - now, 0 }
end
local new_tat = tat + t
-- key lives until the bucket is full again, plus 1 s (PX is milliseconds)
local ttl_ms = math.ceil((new_tat - now) / 1000) + 1000
redis.call('SET', KEYS[1], string.format('%.0f', new_tat), 'PX', string.format('%.0f', ttl_ms))
return { 1, 0, math.floor((now + tau - tat) / t) }
