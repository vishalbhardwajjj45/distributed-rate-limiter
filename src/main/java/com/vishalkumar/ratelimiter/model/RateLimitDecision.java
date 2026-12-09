package com.vishalkumar.ratelimiter.model;

public record RateLimitDecision(
        boolean allowed,
        long rpmRemaining,
        long tpmRemaining,
        long retryAfterSeconds
) {
}
