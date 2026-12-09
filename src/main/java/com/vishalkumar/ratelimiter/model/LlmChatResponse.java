package com.vishalkumar.ratelimiter.model;

public record LlmChatResponse(
        String modelUsed,
        boolean fallbackTriggered,
        String completion,
        int estimatedTokens,
        long rpmRemaining,
        long tpmRemaining,
        String providerMode
) {
}
