# Distributed Rate Limiter & Token-Aware LLM Gateway

Production-grade **Distributed Token-Bucket Rate Limiter & Token-Aware LLM Gateway** built with **Java 21**, **Spring Boot 3.4**, **Redis Atomic Lua**, and **Resilience4j**.

Demonstrates **why naive Redis read-modify-write fails under concurrency** (`100/10` requests leaked) and **how single-round-trip Redis Lua scripts guarantee exact quota enforcement** (`10/10` allowed, `0%` leak) while sustaining **2,345.1 RPS** across dual **RPM + TPM** LLM quotas.

---

## Architecture & Request Flow

```mermaid
sequenceDiagram
    autonumber
    participant Client as Tenant Client
    participant Filter as RateLimitFilter (Servlet)
    participant Lua as Redis Atomic Lua<br/>(dual_token_bucket.lua)
    participant CB as Resilience4j CircuitBreaker
    participant Primary as Primary LLM (gpt-4o)
    participant Fallback as Fallback LLM (gpt-4o-mini)

    Client->>Filter: POST /api/v1/llm/chat (X-Tenant-Id, X-Estimated-Tokens)
    Filter->>Lua: EVALSHA (RPM + TPM atomic refill, check & decrement)
    alt Either RPM or TPM Exhausted
        Lua-->>Filter: {allowed: 0, rpm_rem, tpm_rem, retry_after}
        Filter-->>Client: 429 Too Many Requests + X-RateLimit-Remaining + Retry-After
    else Both Quotas Available
        Lua-->>Filter: {allowed: 1, rpm_rem, tpm_rem, 0}
        Filter->>CB: Forward request + quota headers
        CB->>Primary: Route completion
        alt Primary succeeds
            Primary-->>Client: 200 OK (modelUsed=gpt-4o, fallbackTriggered=false)
        else Primary 429 / 5xx or Circuit Open
            CB->>Fallback: Failover completion
            Fallback-->>Client: 200 OK (modelUsed=gpt-4o-mini, fallbackTriggered=true)
        end
    end
```

---

## Why Naive Redis Read-Modify-Write Fails vs. Atomic Lua

1. **`NaiveRateLimiterService` (Anti-Pattern Baseline):** Executes `HMGET` -> refills/checks in JVM memory -> `HSET`. Under 100 concurrent threads hitting a capacity-10 bucket, multiple threads read `tokens = 10` before any write completes, leaking **90 extra requests**.
2. **`AtomicLuaRateLimiterService` (Production Engine):** Executes `token_bucket.lua` / `dual_token_bucket.lua` inside Redis's single-threaded command loop using `redis.call("TIME")` for monotonic server-side clocks. Refill, quota check, and decrement execute atomically in **one network round-trip**—and in dual RPM + TPM mode, **neither bucket is decremented if either quota is insufficient**.

---

## Measured Benchmarks (Local Docker Compose + Redis 7.4)

Measured on Apple Silicon via `mvn -B test` (JUnit 5 `CountDownLatch`) and `./scripts/benchmark.sh` against the live Dockerized Spring Boot + Redis 7.4 stack:

### 1. 100-Thread Concurrency Race-Condition Proof (Bucket Capacity = 10, Refill = 0)

| Implementation | Concurrent Threads | Bucket Capacity | Requests Allowed | Over-Limit Leak Rate |
| :--- | :---: | :---: | :---: | :---: |
| **`NaiveRateLimiterService`** (Java `HMGET` + `HSET`) | 100 | 10 | **100** | **900.0%** (Race Leak) |
| **`AtomicLuaRateLimiterService`** (Redis Lua) | 100 | 10 | **10** | **0.0%** (Exact) |

### 2. Sustained Gateway Throughput (`2,000` Requests @ `32` Concurrent Workers)

| Metric | Measured Result |
| :--- | :---: |
| **Sustained Throughput** | **2,345.1 RPS** (`2,000 / 2,000` HTTP `200` in `0.853 s`) |
| **p50 Latency** | **12.37 ms** |
| **p95 Latency** | **24.71 ms** |
| **p99 Latency** | **31.60 ms** |

*(Integration test suite: **4 / 4 passed** — 100-thread race comparison, dual RPM+TPM non-partial-consume proof, HTTP `429` + `Retry-After` / `X-RateLimit-Remaining` header enforcement, and Resilience4j primary-to-fallback failover.)*

---

## Quickstart (Docker Compose — Zero Paid Keys)

```bash
cp .env.example .env
docker compose up -d --build
```

Run the reproducible concurrency & throughput benchmark:

```bash
./scripts/benchmark.sh http://localhost:8080
```

Test LLM Gateway routing & Resilience4j fallback manually:

```bash
# Normal primary model call
curl -s -X POST http://localhost:8080/api/v1/llm/chat \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: acme-corp" \
  -H "X-Estimated-Tokens: 150" \
  -d '{"prompt":"Explain Redis Lua atomicity","maxTokens":128}' | python3 -m json.tool

# Trigger primary 429 -> automatic Resilience4j fallback to gpt-4o-mini
curl -s -X POST http://localhost:8080/api/v1/llm/chat \
  -H "Content-Type: application/json" \
  -H "X-Tenant-Id: acme-corp" \
  -H "X-Estimated-Tokens: 150" \
  -H "X-Simulate-Primary-Error: 429" \
  -d '{"prompt":"Explain Redis Lua atomicity","maxTokens":128}' | python3 -m json.tool
```

---

## Running Tests Locally

```bash
docker compose up -d redis
mvn -B test
```

## Project Layout

```text
distributed-rate-limiter/
├── src/main/resources/lua/
│   ├── token_bucket.lua             # Single-bucket atomic refill + check + decrement
│   └── dual_token_bucket.lua        # Atomic dual RPM + TPM LLM quota check
├── src/main/java/com/vishalkumar/ratelimiter/
│   ├── service/
│   │   ├── NaiveRateLimiterService.java       # Non-atomic read-modify-write baseline
│   │   ├── AtomicLuaRateLimiterService.java   # Atomic Lua + dual RPM/TPM service
│   │   └── LlmGatewayService.java             # Resilience4j CircuitBreaker model router
│   ├── filter/RateLimitFilter.java            # Servlet filter (429, X-RateLimit-Remaining, Retry-After)
│   └── controller/GatewayController.java      # /api/v1/ping, /api/v1/llm/chat, /api/v1/ratelimit/check
├── src/test/java/com/vishalkumar/ratelimiter/ # JUnit 5 CountDownLatch & Gateway integration tests
├── scripts/benchmark.sh                       # Reproducible race + RPS/p99 benchmark runner
├── docker-compose.yml                         # Spring Boot gateway + Redis 7.4
└── .github/workflows/ci.yml                   # GitHub Actions CI with Redis service container
```
