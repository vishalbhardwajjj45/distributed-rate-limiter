-- Atomic Dual-Quota Token Bucket (RPM + TPM) for LLM Gateways
-- Evaluates both Requests Per Minute (RPM) and Tokens Per Minute (TPM) in a single Redis round-trip.
-- Neither bucket is decremented if either quota would be exceeded.
-- KEYS[1]: RPM bucket key
-- KEYS[2]: TPM bucket key
-- ARGV[1]: rpm_capacity
-- ARGV[2]: rpm_refill_per_sec
-- ARGV[3]: requested_requests (typically 1)
-- ARGV[4]: tpm_capacity
-- ARGV[5]: tpm_refill_per_sec
-- ARGV[6]: requested_tokens (estimated prompt + max completion tokens)
-- ARGV[7]: ttl_seconds
-- Returns: { allowed (1|0), rpm_remaining, tpm_remaining, retry_after_seconds }

local rpm_key = KEYS[1]
local tpm_key = KEYS[2]

local rpm_cap = tonumber(ARGV[1])
local rpm_rate = tonumber(ARGV[2])
local rpm_req = tonumber(ARGV[3])

local tpm_cap = tonumber(ARGV[4])
local tpm_rate = tonumber(ARGV[5])
local tpm_req = tonumber(ARGV[6])

local ttl_seconds = tonumber(ARGV[7])

local t = redis.call("TIME")
local now_ms = tonumber(t[1]) * 1000 + math.floor(tonumber(t[2]) / 1000)

local function load_and_refill(bucket_key, cap, rate)
    local data = redis.call("HMGET", bucket_key, "tokens", "last_refill_ms")
    local tokens = tonumber(data[1])
    local last_ms = tonumber(data[2])
    if tokens == nil or last_ms == nil then
        return cap, now_ms
    end
    local elapsed_sec = math.max(0, (now_ms - last_ms) / 1000.0)
    local refilled = math.min(cap, tokens + (elapsed_sec * rate))
    return refilled, now_ms
end

local rpm_tokens, _ = load_and_refill(rpm_key, rpm_cap, rpm_rate)
local tpm_tokens, _ = load_and_refill(tpm_key, tpm_cap, tpm_rate)

local allowed = 0
local retry_after = 0

if rpm_tokens >= rpm_req and tpm_tokens >= tpm_req then
    rpm_tokens = rpm_tokens - rpm_req
    tpm_tokens = tpm_tokens - tpm_req
    allowed = 1
else
    local rpm_wait = 0
    local tpm_wait = 0
    if rpm_tokens < rpm_req then
        rpm_wait = rpm_rate > 0 and math.ceil((rpm_req - rpm_tokens) / rpm_rate) or 60
    end
    if tpm_tokens < tpm_req then
        tpm_wait = tpm_rate > 0 and math.ceil((tpm_req - tpm_tokens) / tpm_rate) or 60
    end
    retry_after = math.max(1, math.max(rpm_wait, tpm_wait))
end

redis.call("HSET", rpm_key, "tokens", string.format("%.6f", rpm_tokens), "last_refill_ms", tostring(now_ms))
redis.call("EXPIRE", rpm_key, ttl_seconds)

redis.call("HSET", tpm_key, "tokens", string.format("%.6f", tpm_tokens), "last_refill_ms", tostring(now_ms))
redis.call("EXPIRE", tpm_key, ttl_seconds)

return { allowed, math.floor(rpm_tokens), math.floor(tpm_tokens), retry_after }
