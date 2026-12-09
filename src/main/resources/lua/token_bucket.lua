-- Atomic Single-Bucket Token Bucket Rate Limiter
-- KEYS[1]: Redis hash key (e.g. "rl:rpm:tenant-a")
-- ARGV[1]: max capacity (number)
-- ARGV[2]: refill rate per second (number)
-- ARGV[3]: requested tokens (number)
-- ARGV[4]: key TTL in seconds (number)
-- Returns: { allowed (1|0), remaining_tokens (int), retry_after_seconds (int) }

local key = KEYS[1]
local capacity = tonumber(ARGV[1])
local refill_rate = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local ttl_seconds = tonumber(ARGV[4])

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local bucket = redis.call("HMGET", key, "tokens", "last_refill_ms")
local tokens = tonumber(bucket[1])
local last_refill_ms = tonumber(bucket[2])

if tokens == nil or last_refill_ms == nil then
    tokens = capacity
    last_refill_ms = now_ms
else
    local elapsed_sec = math.max(0, (now_ms - last_refill_ms) / 1000.0)
    tokens = math.min(capacity, tokens + (elapsed_sec * refill_rate))
    last_refill_ms = now_ms
end

local allowed = 0
local retry_after = 0

if tokens >= requested then
    tokens = tokens - requested
    allowed = 1
else
    local deficit = requested - tokens
    if refill_rate > 0 then
        retry_after = math.max(1, math.ceil(deficit / refill_rate))
    else
        retry_after = 60
    end
end

redis.call("HSET", key, "tokens", string.format("%.6f", tokens), "last_refill_ms", tostring(last_refill_ms))
redis.call("EXPIRE", key, ttl_seconds)

return { allowed, math.floor(tokens), retry_after }
