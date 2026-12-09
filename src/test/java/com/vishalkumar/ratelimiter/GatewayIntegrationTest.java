package com.vishalkumar.ratelimiter;

import com.vishalkumar.ratelimiter.model.LlmChatRequest;
import com.vishalkumar.ratelimiter.model.LlmChatResponse;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.web.client.TestRestTemplate;
import org.springframework.http.HttpEntity;
import org.springframework.http.HttpHeaders;
import org.springframework.http.HttpMethod;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.test.context.TestPropertySource;

import java.util.UUID;

import static org.assertj.core.api.Assertions.assertThat;

@SpringBootTest(webEnvironment = SpringBootTest.WebEnvironment.RANDOM_PORT)
@TestPropertySource(properties = {
        "ratelimiter.rpm-capacity=5",
        "ratelimiter.rpm-refill-per-second=0.0",
        "ratelimiter.tpm-capacity=1000",
        "ratelimiter.tpm-refill-per-second=0.0"
})
class GatewayIntegrationTest {

    @Autowired
    private TestRestTemplate restTemplate;

    @Test
    void httpFilterEnforcesRpmAndReturns429WithRateLimitHeaders() {
        String tenant = "tenant-http-" + UUID.randomUUID();
        HttpHeaders headers = new HttpHeaders();
        headers.set("X-Tenant-Id", tenant);

        for (int i = 0; i < 5; i++) {
            ResponseEntity<String> okResp = restTemplate.exchange(
                    "/api/v1/ping", HttpMethod.GET, new HttpEntity<>(headers), String.class
            );
            assertThat(okResp.getStatusCode()).isEqualTo(HttpStatus.OK);
            assertThat(okResp.getHeaders().getFirst("X-RateLimit-Remaining")).isNotNull();
        }

        ResponseEntity<String> blocked = restTemplate.exchange(
                "/api/v1/ping", HttpMethod.GET, new HttpEntity<>(headers), String.class
        );
        assertThat(blocked.getStatusCode()).isEqualTo(HttpStatus.TOO_MANY_REQUESTS);
        assertThat(blocked.getHeaders().getFirst("X-RateLimit-Remaining")).isEqualTo("0");
        assertThat(blocked.getHeaders().getFirst("Retry-After")).isNotNull();
        assertThat(blocked.getBody()).contains("rate_limit_exceeded");
    }

    @Test
    void llmGatewayRoutesPrimaryAndFailsOverViaResilience4jCircuitBreaker() {
        String tenant = "tenant-llm-" + UUID.randomUUID();
        HttpHeaders headers = new HttpHeaders();
        headers.setContentType(MediaType.APPLICATION_JSON);
        headers.set("X-Tenant-Id", tenant);
        headers.set("X-Estimated-Tokens", "100");

        // Normal primary route -> gpt-4o
        LlmChatRequest okReq = new LlmChatRequest("Summarize token bucket rate limiting", 64, false);
        ResponseEntity<LlmChatResponse> primaryResp = restTemplate.postForEntity(
                "/api/v1/llm/chat", new HttpEntity<>(okReq, headers), LlmChatResponse.class
        );
        assertThat(primaryResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(primaryResp.getBody()).isNotNull();
        assertThat(primaryResp.getBody().modelUsed()).isEqualTo("gpt-4o");
        assertThat(primaryResp.getBody().fallbackTriggered()).isFalse();

        // Simulated upstream 429 -> Resilience4j fallback to gpt-4o-mini
        LlmChatRequest failReq = new LlmChatRequest("Trigger primary fallback", 64, true);
        ResponseEntity<LlmChatResponse> fallbackResp = restTemplate.postForEntity(
                "/api/v1/llm/chat", new HttpEntity<>(failReq, headers), LlmChatResponse.class
        );
        assertThat(fallbackResp.getStatusCode()).isEqualTo(HttpStatus.OK);
        assertThat(fallbackResp.getBody()).isNotNull();
        assertThat(fallbackResp.getBody().modelUsed()).isEqualTo("gpt-4o-mini");
        assertThat(fallbackResp.getBody().fallbackTriggered()).isTrue();
    }
}
