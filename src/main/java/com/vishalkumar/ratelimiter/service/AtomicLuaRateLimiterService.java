package com.vishalkumar.ratelimiter.service;

import com.vishalkumar.ratelimiter.config.RateLimiterProperties;
import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;

/**
 * Race-free Token Bucket rate limiter executing refill + check + decrement inside
 * a single atomic Redis Lua script invocation.
 */
@Service
public class AtomicLuaRateLimiterService implements RateLimiter {

    private static final long BUCKET_TTL_SECONDS = 300;

    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> tokenBucketScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> dualTokenBucketScript;
    private final RateLimiterProperties properties;

    public AtomicLuaRateLimiterService(
            StringRedisTemplate redisTemplate,
            @Qualifier("tokenBucketScript") @SuppressWarnings("rawtypes") DefaultRedisScript<List> tokenBucketScript,
            @Qualifier("dualTokenBucketScript") @SuppressWarnings("rawtypes") DefaultRedisScript<List> dualTokenBucketScript,
            RateLimiterProperties properties
    ) {
        this.redisTemplate = redisTemplate;
        this.tokenBucketScript = tokenBucketScript;
        this.dualTokenBucketScript = dualTokenBucketScript;
        this.properties = properties;
    }

    @Override
    public RateLimitDecision tryConsume(
            String key,
            long capacity,
            double refillPerSecond,
            long requestedTokens
    ) {
        List<?> result = redisTemplate.execute(
                tokenBucketScript,
                List.of(key),
                String.valueOf(capacity),
                String.valueOf(refillPerSecond),
                String.valueOf(requestedTokens),
                String.valueOf(BUCKET_TTL_SECONDS)
        );
        if (result == null || result.size() < 3) {
            throw new IllegalStateException("Unexpected Redis Lua token_bucket response: " + result);
        }
        boolean allowed = toLong(result.get(0)) == 1L;
        long remaining = toLong(result.get(1));
        long retryAfter = toLong(result.get(2));
        return new RateLimitDecision(allowed, remaining, 0L, retryAfter);
    }

    /**
     * Atomically checks and consumes both Requests-Per-Minute (RPM) and Tokens-Per-Minute (TPM)
     * quotas for a tenant in a single Redis round-trip.
     */
    public RateLimitDecision tryConsumeTenantLlmQuota(String tenantId, long estimatedTokens) {
        return tryConsumeDualQuota(
                "rl:rpm:" + tenantId,
                "rl:tpm:" + tenantId,
                properties.rpmCapacity(),
                properties.rpmRefillPerSecond(),
                1L,
                properties.tpmCapacity(),
                properties.tpmRefillPerSecond(),
                Math.max(1L, estimatedTokens)
        );
    }

    public RateLimitDecision tryConsumeDualQuota(
            String rpmKey,
            String tpmKey,
            long rpmCapacity,
            double rpmRefillPerSecond,
            long rpmRequested,
            long tpmCapacity,
            double tpmRefillPerSecond,
            long tpmRequested
    ) {
        List<?> result = redisTemplate.execute(
                dualTokenBucketScript,
                List.of(rpmKey, tpmKey),
                String.valueOf(rpmCapacity),
                String.valueOf(rpmRefillPerSecond),
                String.valueOf(rpmRequested),
                String.valueOf(tpmCapacity),
                String.valueOf(tpmRefillPerSecond),
                String.valueOf(tpmRequested),
                String.valueOf(BUCKET_TTL_SECONDS)
        );
        if (result == null || result.size() < 4) {
            throw new IllegalStateException("Unexpected Redis Lua dual_token_bucket response: " + result);
        }
        boolean allowed = toLong(result.get(0)) == 1L;
        long rpmRemaining = toLong(result.get(1));
        long tpmRemaining = toLong(result.get(2));
        long retryAfter = toLong(result.get(3));
        return new RateLimitDecision(allowed, rpmRemaining, tpmRemaining, retryAfter);
    }

    private static long toLong(Object value) {
        if (value instanceof Number num) {
            return num.longValue();
        }
        return Long.parseLong(String.valueOf(value));
    }
}
