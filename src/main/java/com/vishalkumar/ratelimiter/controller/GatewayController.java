package com.vishalkumar.ratelimiter.controller;

import com.vishalkumar.ratelimiter.filter.RateLimitFilter;
import com.vishalkumar.ratelimiter.model.LlmChatRequest;
import com.vishalkumar.ratelimiter.model.LlmChatResponse;
import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import com.vishalkumar.ratelimiter.service.AtomicLuaRateLimiterService;
import com.vishalkumar.ratelimiter.service.LlmGatewayService;
import com.vishalkumar.ratelimiter.service.NaiveRateLimiterService;
import io.micrometer.core.instrument.MeterRegistry;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.validation.Valid;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.util.Map;

@RestController
@RequestMapping("/api/v1")
public class GatewayController {

    private final AtomicLuaRateLimiterService atomicRateLimiter;
    private final NaiveRateLimiterService naiveRateLimiter;
    private final LlmGatewayService llmGatewayService;
    private final MeterRegistry meterRegistry;

    public GatewayController(
            AtomicLuaRateLimiterService atomicRateLimiter,
            NaiveRateLimiterService naiveRateLimiter,
            LlmGatewayService llmGatewayService,
            MeterRegistry meterRegistry
    ) {
        this.atomicRateLimiter = atomicRateLimiter;
        this.naiveRateLimiter = naiveRateLimiter;
        this.llmGatewayService = llmGatewayService;
        this.meterRegistry = meterRegistry;
    }

    @GetMapping("/ping")
    public Map<String, Object> ping(HttpServletRequest request) {
        RateLimitDecision decision = (RateLimitDecision) request.getAttribute(RateLimitFilter.DECISION_ATTR);
        return Map.of(
                "status", "ok",
                "rpmRemaining", decision != null ? decision.rpmRemaining() : -1,
                "tpmRemaining", decision != null ? decision.tpmRemaining() : -1
        );
    }

    @PostMapping("/llm/chat")
    public LlmChatResponse chat(
            @Valid @RequestBody LlmChatRequest payload,
            @RequestHeader(value = "X-Simulate-Primary-Error", required = false) String simulateErrorHeader,
            HttpServletRequest request
    ) {
        RateLimitDecision decision = (RateLimitDecision) request.getAttribute(RateLimitFilter.DECISION_ATTR);
        if (decision == null) {
            decision = new RateLimitDecision(true, 0L, 0L, 0L);
        }
        boolean simulateHeader = "true".equalsIgnoreCase(simulateErrorHeader)
                || "429".equals(simulateErrorHeader)
                || "503".equals(simulateErrorHeader);
        return llmGatewayService.generateCompletion(payload, decision, simulateHeader);
    }

    @PostMapping("/ratelimit/check")
    public ResponseEntity<RateLimitDecision> checkDirect(
            @RequestParam String key,
            @RequestParam(defaultValue = "10") long capacity,
            @RequestParam(defaultValue = "0.0") double refillPerSecond,
            @RequestParam(defaultValue = "60") long windowSeconds,
            @RequestParam(defaultValue = "1") long tokens,
            @RequestParam(defaultValue = "atomic") String mode
    ) {
        RateLimitDecision decision;
        if ("naive".equalsIgnoreCase(mode)) {
            decision = naiveRateLimiter.tryConsume(key, capacity, refillPerSecond, tokens);
        } else if ("sliding_window".equalsIgnoreCase(mode)) {
            decision = atomicRateLimiter.tryConsumeSlidingWindow(key, capacity, windowSeconds, tokens);
        } else {
            decision = atomicRateLimiter.tryConsume(key, capacity, refillPerSecond, tokens);
        }

        if (!decision.allowed()) {
            return ResponseEntity.status(HttpStatus.TOO_MANY_REQUESTS)
                    .header("X-RateLimit-Remaining", String.valueOf(decision.rpmRemaining()))
                    .header("Retry-After", String.valueOf(decision.retryAfterSeconds()))
                    .body(decision);
        }
        return ResponseEntity.ok()
                .header("X-RateLimit-Remaining", String.valueOf(decision.rpmRemaining()))
                .body(decision);
    }

    @GetMapping("/ratelimit/metrics")
    public Map<String, Double> metricsSummary() {
        return Map.of(
                "tokenBucketAllowed", counterCount("token_bucket", "allowed"),
                "tokenBucketRejected", counterCount("token_bucket", "rejected"),
                "slidingWindowAllowed", counterCount("sliding_window", "allowed"),
                "slidingWindowRejected", counterCount("sliding_window", "rejected"),
                "dualQuotaAllowed", counterCount("dual_token_bucket", "allowed"),
                "dualQuotaRejected", counterCount("dual_token_bucket", "rejected")
        );
    }

    private double counterCount(String algorithm, String outcome) {
        var counter = meterRegistry.find("ratelimiter.decisions.total")
                .tag("algorithm", algorithm)
                .tag("outcome", outcome)
                .counter();
        return counter != null ? counter.count() : 0.0;
    }
}
