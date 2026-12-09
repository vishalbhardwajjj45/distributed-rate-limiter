package com.vishalkumar.ratelimiter.filter;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.vishalkumar.ratelimiter.model.RateLimitDecision;
import com.vishalkumar.ratelimiter.service.AtomicLuaRateLimiterService;
import jakarta.servlet.FilterChain;
import jakarta.servlet.ServletException;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import org.springframework.http.HttpStatus;
import org.springframework.http.MediaType;
import org.springframework.stereotype.Component;
import org.springframework.web.filter.OncePerRequestFilter;

import java.io.IOException;
import java.util.Map;

/**
 * HTTP Servlet Filter enforcing atomic Redis Lua RPM + TPM quotas per tenant.
 * Emits standard X-RateLimit-Remaining and Retry-After headers on 200 and 429 responses.
 */
@Component
public class RateLimitFilter extends OncePerRequestFilter {

    public static final String DECISION_ATTR = "rateLimitDecision";

    private final AtomicLuaRateLimiterService rateLimiterService;
    private final ObjectMapper objectMapper;

    public RateLimitFilter(AtomicLuaRateLimiterService rateLimiterService, ObjectMapper objectMapper) {
        this.rateLimiterService = rateLimiterService;
        this.objectMapper = objectMapper;
    }

    @Override
    protected boolean shouldNotFilter(HttpServletRequest request) {
        String path = request.getRequestURI();
        return !(path.startsWith("/api/v1/ping") || path.startsWith("/api/v1/llm"));
    }

    @Override
    protected void doFilterInternal(
            HttpServletRequest request,
            HttpServletResponse response,
            FilterChain filterChain
    ) throws ServletException, IOException {
        String tenantId = request.getHeader("X-Tenant-Id");
        if (tenantId == null || tenantId.isBlank()) {
            tenantId = "default";
        }

        long estimatedTokens = parseEstimatedTokens(request);
        RateLimitDecision decision = rateLimiterService.tryConsumeTenantLlmQuota(tenantId, estimatedTokens);

        response.setHeader("X-RateLimit-Remaining", String.valueOf(decision.rpmRemaining()));
        response.setHeader("X-RateLimit-RPM-Remaining", String.valueOf(decision.rpmRemaining()));
        response.setHeader("X-RateLimit-TPM-Remaining", String.valueOf(decision.tpmRemaining()));

        if (!decision.allowed()) {
            response.setStatus(HttpStatus.TOO_MANY_REQUESTS.value());
            response.setHeader("Retry-After", String.valueOf(decision.retryAfterSeconds()));
            response.setContentType(MediaType.APPLICATION_JSON_VALUE);
            objectMapper.writeValue(
                    response.getWriter(),
                    Map.of(
                            "error", "rate_limit_exceeded",
                            "message", "Tenant RPM or TPM quota exceeded",
                            "tenantId", tenantId,
                            "rpmRemaining", decision.rpmRemaining(),
                            "tpmRemaining", decision.tpmRemaining(),
                            "retryAfterSeconds", decision.retryAfterSeconds()
                    )
            );
            return;
        }

        request.setAttribute(DECISION_ATTR, decision);
        filterChain.doFilter(request, response);
    }

    private long parseEstimatedTokens(HttpServletRequest request) {
        String header = request.getHeader("X-Estimated-Tokens");
        if (header != null && !header.isBlank()) {
            try {
                return Math.max(1L, Long.parseLong(header.trim()));
            } catch (NumberFormatException ignored) {
                // Fall back to endpoint default below
            }
        }
        return request.getRequestURI().startsWith("/api/v1/llm") ? 128L : 1L;
    }
}
