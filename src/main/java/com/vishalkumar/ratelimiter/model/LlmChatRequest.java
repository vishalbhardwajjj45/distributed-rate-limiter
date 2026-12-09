package com.vishalkumar.ratelimiter.model;

import jakarta.validation.constraints.Max;
import jakarta.validation.constraints.Min;
import jakarta.validation.constraints.NotBlank;

public record LlmChatRequest(
        @NotBlank String prompt,
        @Min(1) @Max(16000) Integer maxTokens,
        Boolean simulatePrimaryError
) {
    public int resolvedMaxTokens() {
        return maxTokens != null ? maxTokens : 128;
    }

    public int estimateTotalTokens() {
        int promptTokens = Math.max(1, prompt.length() / 4);
        return promptTokens + resolvedMaxTokens();
    }
}
