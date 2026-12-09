package com.vishalkumar.ratelimiter;

import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import com.vishalkumar.ratelimiter.service.AtomicLuaRateLimiterService;
import com.vishalkumar.ratelimiter.service.NaiveRateLimiterService;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.data.redis.core.StringRedisTemplate;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class ConcurrencyComparisonIntegrationTest {

    private static final Logger log = LoggerFactory.getLogger(ConcurrencyComparisonIntegrationTest.class);

    @Autowired
    private NaiveRateLimiterService naiveRateLimiter;

    @Autowired
    private AtomicLuaRateLimiterService atomicRateLimiter;

    @Autowired
    private StringRedisTemplate redisTemplate;

    private String keyPrefix;

    @BeforeEach
    void setUp() {
        keyPrefix = "test:" + UUID.randomUUID() + ":";
    }

    @Test
    void naiveReadModifyWriteLeaksUnder100ConcurrentThreadsWhileAtomicLuaAllowsExactly10() throws InterruptedException {
        int threads = 100;
        long capacity = 10L;

        int naiveAllowed = runBurst(threads, () ->
                naiveRateLimiter.tryConsume(keyPrefix + "naive", capacity, 0.0, 1L).allowed()
        );
        int atomicAllowed = runBurst(threads, () ->
                atomicRateLimiter.tryConsume(keyPrefix + "atomic", capacity, 0.0, 1L).allowed()
        );

        log.info("BENCHMARK_RACE_PROOF threads={} capacity={} naive_allowed={} atomic_allowed={}",
                threads, capacity, naiveAllowed, atomicAllowed);

        assertThat(naiveAllowed)
                .as("Naive Java read-modify-write should leak beyond capacity=10 under 100-thread contention")
                .isGreaterThan((int) capacity);

        assertThat(atomicAllowed)
                .as("Atomic Redis Lua script must allow EXACTLY capacity=10 with 0 race leaks")
                .isEqualTo((int) capacity);
    }

    @Test
    void dualTokenBucketEvaluatesRpmAndTpmAtomicallyWithoutPartialConsume() {
        String rpmKey = keyPrefix + "rpm";
        String tpmKey = keyPrefix + "tpm";

        // Request 1: 1 req, 400 tokens against RPM=10, TPM=500 -> allowed, leaves RPM=9, TPM=100
        RateLimitDecision first = atomicRateLimiter.tryConsumeDualQuota(
                rpmKey, tpmKey, 10, 0.0, 1, 500, 0.0, 400
        );
        assertThat(first.allowed()).isTrue();
        assertThat(first.rpmRemaining()).isEqualTo(9L);
        assertThat(first.tpmRemaining()).isEqualTo(100L);

        // Request 2: 1 req, 200 tokens -> exceeds TPM (100 < 200) -> rejected, RPM MUST stay 9 (no partial consume)
        RateLimitDecision second = atomicRateLimiter.tryConsumeDualQuota(
                rpmKey, tpmKey, 10, 0.0, 1, 500, 0.0, 200
        );
        assertThat(second.allowed()).isFalse();
        assertThat(second.rpmRemaining()).isEqualTo(9L);
        assertThat(second.tpmRemaining()).isEqualTo(100L);
        assertThat(second.retryAfterSeconds()).isGreaterThanOrEqualTo(1L);

        // Clean up keys
        redisTemplate.delete(rpmKey);
        redisTemplate.delete(tpmKey);
    }

    private int runBurst(int threads, java.util.function.BooleanSupplier action) throws InterruptedException {
        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger allowedCount = new AtomicInteger(0);

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (action.getAsBoolean()) {
                        allowedCount.incrementAndGet();
                    }
                } catch (InterruptedException e) {
                    Thread.currentThread().interrupt();
                } finally {
                    done.countDown();
                }
            });
        }

        ready.await(5, TimeUnit.SECONDS);
        start.countDown();
        done.await(15, TimeUnit.SECONDS);
        pool.shutdownNow();
        return allowedCount.get();
    }
}
