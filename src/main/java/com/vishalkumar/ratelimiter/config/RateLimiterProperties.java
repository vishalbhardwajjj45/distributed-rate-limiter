package com.vishalkumar.ratelimiter.config;

import org.springframework.boot.context.properties.ConfigurationProperties;

@ConfigurationProperties(prefix = "ratelimiter")
public record RateLimiterProperties(
        long rpmCapacity,
        double rpmRefillPerSecond,
        long tpmCapacity,
        double tpmRefillPerSecond
) {
}
