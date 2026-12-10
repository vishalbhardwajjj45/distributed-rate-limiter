package com.vishalkumar.ratelimiter.service;

import com.vishalkumar.ratelimiter.config.RateLimiterProperties;
import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import io.micrometer.core.instrument.MeterRegistry;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.data.redis.core.StringRedisTemplate;
import org.springframework.data.redis.core.script.DefaultRedisScript;
import org.springframework.stereotype.Service;

import java.util.List;
import java.util.UUID;

/**
 * Race-free Rate Limiter supporting:
 *   1. Single-bucket Token Bucket (atomic Redis Lua)
 *   2. Dual-quota RPM + TPM Token Bucket (atomic Redis Lua)
 *   3. Sliding Window Log (atomic Redis ZSET Lua)
 */
@Service
public class AtomicLuaRateLimiterService implements RateLimiter {

    private static final long BUCKET_TTL_SECONDS = 300;

    private final StringRedisTemplate redisTemplate;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> tokenBucketScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> dualTokenBucketScript;
    @SuppressWarnings("rawtypes")
    private final DefaultRedisScript<List> slidingWindowScript;
    private final RateLimiterProperties properties;
    private final MeterRegistry meterRegistry;

    public AtomicLuaRateLimiterService(
            StringRedisTemplate redisTemplate,
            @Qualifier("tokenBucketScript") @SuppressWarnings("rawtypes") DefaultRedisScript<List> tokenBucketScript,
            @Qualifier("dualTokenBucketScript") @SuppressWarnings("rawtypes") DefaultRedisScript<List> dualTokenBucketScript,
            @Qualifier("slidingWindowScript") @SuppressWarnings("rawtypes") DefaultRedisScript<List> slidingWindowScript,
            RateLimiterProperties properties,
            MeterRegistry meterRegistry
    ) {
        this.redisTemplate = redisTemplate;
        this.tokenBucketScript = tokenBucketScript;
        this.dualTokenBucketScript = dualTokenBucketScript;
        this.slidingWindowScript = slidingWindowScript;
        this.properties = properties;
        this.meterRegistry = meterRegistry;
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
        recordMetric("token_bucket", allowed);
        return new RateLimitDecision(allowed, remaining, 0L, retryAfter);
    }

    /**
     * Exact Sliding Window Log rate limiter backed by Redis ZSET + Lua.
     */
    public RateLimitDecision tryConsumeSlidingWindow(
            String key,
            long limit,
            long windowSeconds,
            long requestedUnits
    ) {
        String memberPrefix = UUID.randomUUID().toString();
        List<?> result = redisTemplate.execute(
                slidingWindowScript,
                List.of(key),
                String.valueOf(limit),
                String.valueOf(Math.max(1L, windowSeconds)),
                String.valueOf(Math.max(1L, requestedUnits)),
                memberPrefix
        );
        if (result == null || result.size() < 3) {
            throw new IllegalStateException("Unexpected Redis Lua sliding_window response: " + result);
        }
        boolean allowed = toLong(result.get(0)) == 1L;
        long remaining = toLong(result.get(1));
        long retryAfter = toLong(result.get(2));
        recordMetric("sliding_window", allowed);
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
        recordMetric("dual_token_bucket", allowed);
        return new RateLimitDecision(allowed, rpmRemaining, tpmRemaining, retryAfter);
    }

    private void recordMetric(String algorithm, boolean allowed) {
        meterRegistry.counter(
                "ratelimiter.decisions.total",
                "algorithm", algorithm,
                "outcome", allowed ? "allowed" : "rejected"
        ).increment();
    }

    private static long toLong(Object value) {
        if (value instanceof Number num) {
            return num.longValue();
        }
        return Long.parseLong(String.valueOf(value));
    }
}
