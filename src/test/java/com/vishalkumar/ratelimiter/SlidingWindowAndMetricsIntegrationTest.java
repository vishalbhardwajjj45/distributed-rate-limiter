package com.vishalkumar.ratelimiter;

import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import com.vishalkumar.ratelimiter.service.AtomicLuaRateLimiterService;
import io.micrometer.core.instrument.MeterRegistry;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;

import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest
class SlidingWindowAndMetricsIntegrationTest {

    @Autowired
    private AtomicLuaRateLimiterService rateLimiter;

    @Autowired
    private MeterRegistry meterRegistry;

    @Test
    void slidingWindowLuaEnforcesExactQuotaUnder100ThreadsAndSlidesCleanly() throws InterruptedException {
        String key = "test:sw:" + UUID.randomUUID();
        long limit = 10L;
        int threads = 100;

        ExecutorService pool = Executors.newFixedThreadPool(threads);
        CountDownLatch ready = new CountDownLatch(threads);
        CountDownLatch start = new CountDownLatch(1);
        CountDownLatch done = new CountDownLatch(threads);
        AtomicInteger allowed = new AtomicInteger(0);

        for (int i = 0; i < threads; i++) {
            pool.submit(() -> {
                ready.countDown();
                try {
                    start.await();
                    if (rateLimiter.tryConsumeSlidingWindow(key, limit, 1L, 1L).allowed()) {
                        allowed.incrementAndGet();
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

        assertThat(allowed.get()).isEqualTo(10);

        // Wait >1s for the 1-second sliding window to expire, then verify new requests pass
        Thread.sleep(1150L);
        RateLimitDecision afterWindow = rateLimiter.tryConsumeSlidingWindow(key, limit, 1L, 1L);
        assertThat(afterWindow.allowed()).isTrue();
        assertThat(afterWindow.rpmRemaining()).isEqualTo(9L);

        double recordedAllowed = meterRegistry.find("ratelimiter.decisions.total")
                .tag("algorithm", "sliding_window")
                .tag("outcome", "allowed")
                .counter()
                .count();
        double recordedRejected = meterRegistry.find("ratelimiter.decisions.total")
                .tag("algorithm", "sliding_window")
                .tag("outcome", "rejected")
                .counter()
                .count();
        assertThat(recordedAllowed).isGreaterThanOrEqualTo(11.0);
        assertThat(recordedRejected).isGreaterThanOrEqualTo(90.0);
    }
}
