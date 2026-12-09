package com.vishalkumar.ratelimiter.service;

import com.vishalkumar.ratelimiter.model.LlmChatRequest;
import com.vishalkumar.ratelimiter.model.LlmChatResponse;
import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import io.github.resilience4j.circuitbreaker.annotation.CircuitBreaker;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.http.HttpHeaders;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Service;
import org.springframework.web.client.RestClient;
import org.springframework.web.client.RestClientResponseException;

import java.util.List;
import java.util.Map;

/**
 * Token-aware LLM Gateway router protected by Resilience4j CircuitBreaker.
 * Routes traffic to primaryModel and automatically fails over to fallbackModel on 429/5xx.
 */
@Service
public class LlmGatewayService {

    private final boolean mockMode;
    private final String openAiApiKey;
    private final String primaryModel;
    private final String fallbackModel;
    private final RestClient restClient;

    public LlmGatewayService(
            @Value("${llm.mock-mode:true}") boolean mockMode,
            @Value("${llm.openai-api-key:}") String openAiApiKey,
            @Value("${llm.primary-model:gpt-4o}") String primaryModel,
            @Value("${llm.fallback-model:gpt-4o-mini}") String fallbackModel
    ) {
        this.mockMode = mockMode;
        this.openAiApiKey = openAiApiKey;
        this.primaryModel = primaryModel;
        this.fallbackModel = fallbackModel;
        this.restClient = RestClient.builder()
                .baseUrl("https://api.openai.com/v1")
                .build();
    }

    @CircuitBreaker(name = "primaryLlm", fallbackMethod = "fallbackCompletion")
    public LlmChatResponse generateCompletion(
            LlmChatRequest request,
            RateLimitDecision decision,
            boolean simulateErrorHeader
    ) {
        boolean shouldFailPrimary = Boolean.TRUE.equals(request.simulatePrimaryError()) || simulateErrorHeader;
        if (shouldFailPrimary) {
            throw new UpstreamQuotaException(429, "Simulated upstream 429 Too Many Requests from " + primaryModel);
        }

        int tokens = request.estimateTotalTokens();
        if (mockMode || openAiApiKey == null || openAiApiKey.isBlank()) {
            return new LlmChatResponse(
                    primaryModel,
                    false,
                    "[mock:" + primaryModel + "] Processed prompt (" + tokens + " est. tokens)",
                    tokens,
                    decision.rpmRemaining(),
                    decision.tpmRemaining(),
                    "mock"
            );
        }

        String text = callOpenAi(primaryModel, request.prompt(), request.resolvedMaxTokens());
        return new LlmChatResponse(
                primaryModel,
                false,
                text,
                tokens,
                decision.rpmRemaining(),
                decision.tpmRemaining(),
                "openai"
        );
    }

    @SuppressWarnings("unused")
    private LlmChatResponse fallbackCompletion(
            LlmChatRequest request,
            RateLimitDecision decision,
            boolean simulateErrorHeader,
            Throwable cause
    ) {
        int tokens = request.estimateTotalTokens();
        if (!mockMode && openAiApiKey != null && !openAiApiKey.isBlank()) {
            String text = callOpenAi(fallbackModel, request.prompt(), request.resolvedMaxTokens());
            return new LlmChatResponse(
                    fallbackModel,
                    true,
                    text,
                    tokens,
                    decision.rpmRemaining(),
                    decision.tpmRemaining(),
                    "openai"
            );
        }

        return new LlmChatResponse(
                fallbackModel,
                true,
                "[mock-fallback:" + fallbackModel + "] Routed after primary failure ("
                        + cause.getClass().getSimpleName() + ")",
                tokens,
                decision.rpmRemaining(),
                decision.tpmRemaining(),
                "mock"
        );
    }

    @SuppressWarnings("unchecked")
    private String callOpenAi(String model, String prompt, int maxTokens) {
        try {
            Map<String, Object> body = Map.of(
                    "model", model,
                    "max_tokens", maxTokens,
                    "messages", List.of(Map.of("role", "user", "content", prompt))
            );
            Map<String, Object> response = restClient.post()
                    .uri("/chat/completions")
                    .header(HttpHeaders.AUTHORIZATION, "Bearer " + openAiApiKey)
                    .contentType(MediaType.APPLICATION_JSON)
                    .body(body)
                    .retrieve()
                    .body(Map.class);

            if (response != null && response.get("choices") instanceof List<?> choices && !choices.isEmpty()) {
                Object first = choices.get(0);
                if (first instanceof Map<?, ?> firstMap && firstMap.get("message") instanceof Map<?, ?> msg) {
                    return String.valueOf(msg.get("content"));
                }
            }
            return "";
        } catch (RestClientResponseException ex) {
            int status = ex.getStatusCode().value();
            if (status == 429 || status >= 500) {
                throw new UpstreamQuotaException(status, "Upstream OpenAI error " + status);
            }
            throw ex;
        }
    }
}
