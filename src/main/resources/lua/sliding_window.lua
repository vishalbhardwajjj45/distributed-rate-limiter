-- Atomic Sliding Window Log Rate Limiter using Redis Sorted Set (ZSET)
-- KEYS[1]: ZSET key (e.g. "rl:sw:tenant-a")
-- ARGV[1]: max requests allowed in window
-- ARGV[2]: window size in seconds
-- ARGV[3]: requested units (typically 1)
-- ARGV[4]: unique request prefix (e.g. UUID/nanos)
-- Returns: { allowed (1|0), remaining (int), retry_after_seconds (int) }

local key = KEYS[1]
local limit = tonumber(ARGV[1])
local window_sec = tonumber(ARGV[2])
local requested = tonumber(ARGV[3])
local member_prefix = ARGV[4]

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)
local window_ms = window_sec * 1000
local cutoff_ms = now_ms - window_ms

redis.call("ZREMRANGEBYSCORE", key, "-inf", cutoff_ms)
local current = tonumber(redis.call("ZCARD", key))

local allowed = 0
local remaining = math.max(0, limit - current)
local retry_after = 0

if (current + requested) <= limit then
    for i = 1, requested do
        redis.call("ZADD", key, now_ms, member_prefix .. ":" .. tostring(i))
    end
    allowed = 1
    remaining = limit - (current + requested)
else
    local oldest = redis.call("ZRANGE", key, 0, 0, "WITHSCORES")
    if oldest[2] ~= nil then
        local oldest_ms = tonumber(oldest[2])
        local wait_ms = (oldest_ms + window_ms) - now_ms
        retry_after = math.max(1, math.ceil(wait_ms / 1000.0))
    else
        retry_after = math.max(1, window_sec)
    end
end

redis.call("PEXPIRE", key, window_ms + 1000)

return { allowed, remaining, retry_after }
