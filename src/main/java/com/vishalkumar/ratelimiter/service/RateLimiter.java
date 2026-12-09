package com.vishalkumar.ratelimiter.service;

import com.vishalkumar.ratelimiter.model.RateLimitDecision;

public interface RateLimiter {

    RateLimitDecision tryConsume(String key, long capacity, double refillPerSecond, long requestedTokens);
}
