package com.vishalkumar.ratelimiter.service;

import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import org.springframework.data.redis.core.HashOperations;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.stereotype.Service;

import java.time.Duration;
import java.util.List;
import java.util.Map;

/**
 * Intentionally non-atomic Java read-modify-write Token Bucket against Redis Hash.
 * <p>
 * Exists as a reproducible anti-pattern baseline: concurrent threads read the same stale token
 * count before any thread writes back the decremented value, leaking excess requests under burst load.
 */
@Service
public class NaiveRateLimiterService implements RateLimiter {

    private static final long BUCKET_TTL_SECONDS = 300;
    private final StringRedisTemplate redisTemplate;

    public NaiveRateLimiterService(StringRedisTemplate redisTemplate) {
        this.redisTemplate = redisTemplate;
    }

    @Override
    public RateLimitDecision tryConsume(
            String key,
            long capacity,
            double refillPerSecond,
            long requestedTokens
    ) {
        HashOperations<String, String, String> ops = redisTemplate.opsForHash();
        long nowMs = System.currentTimeMillis();

        // Step 1: Non-atomic READ
        List<String> values = ops.multiGet(key, List.of("tokens", "last_refill_ms"));
        double tokens;
        long lastRefillMs;

        if (values == null || values.get(0) == null || values.get(1) == null) {
            tokens = capacity;
            lastRefillMs = nowMs;
        } else {
            double storedTokens = Double.parseDouble(values.get(0));
            lastRefillMs = Long.parseLong(values.get(1));
            double elapsedSec = Math.max(0.0, (nowMs - lastRefillMs) / 1000.0);
            tokens = Math.min(capacity, storedTokens + elapsedSec * refillPerSecond);
        }

        // Step 2: Check & Modify in JVM memory (classic TOCTOU race window)
        boolean allowed = false;
        long retryAfter = 0;
        if (tokens >= requestedTokens) {
            tokens -= requestedTokens;
            allowed = true;
        } else {
            double deficit = requestedTokens - tokens;
            retryAfter = refillPerSecond > 0
                    ? Math.max(1L, (long) Math.ceil(deficit / refillPerSecond))
                    : 60L;
        }

        // Step 3: Non-atomic WRITE
        ops.putAll(key, Map.of(
                "tokens", String.format("%.6f", tokens),
                "last_refill_ms", String.valueOf(nowMs)
        ));
        redisTemplate.expire(key, Duration.ofSeconds(BUCKET_TTL_SECONDS));

        return new RateLimitDecision(allowed, (long) Math.floor(tokens), 0L, retryAfter);
    }
}
