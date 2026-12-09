#!/usr/bin/env python3
"""
Reproducible HTTP & Redis concurrency benchmark for distributed-rate-limiter.

Measures:
  1. 100-thread race condition proof against /api/v1/ratelimit/check (Naive vs Atomic Lua, capacity=10)
  2. Sustained multi-tenant HTTP throughput (RPS, p50/p95/p99 latency) on /api/v1/ping
"""

from __future__ import annotations

import argparse
import concurrent.futures
import json
import statistics
import time
import urllib.error
import urllib.request
import uuid


def _post_check(base_url: str, key: str, mode: str) -> int:
    url = f"{base_url}/api/v1/ratelimit/check?key={key}&capacity=10&refillPerSecond=0.0&tokens=1&mode={mode}"
    req = urllib.request.Request(url, method="POST")
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            return resp.status
    except urllib.error.HTTPError as err:
        return err.code


def _ping(base_url: str, tenant_id: str) -> tuple[int, float]:
    url = f"{base_url}/api/v1/ping"
    req = urllib.request.Request(url, headers={"X-Tenant-Id": tenant_id}, method="GET")
    t0 = time.perf_counter()
    try:
        with urllib.request.urlopen(req, timeout=5) as resp:
            resp.read()
            return resp.status, (time.perf_counter() - t0) * 1000.0
    except urllib.error.HTTPError as err:
        return err.code, (time.perf_counter() - t0) * 1000.0


def percentile(sorted_vals: list[float], pct: float) -> float:
    idx = min(len(sorted_vals) - 1, max(0, int(round((pct / 100.0) * (len(sorted_vals) - 1)))))
    return sorted_vals[idx]


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--base-url", default="http://localhost:8080")
    parser.add_argument("--total-requests", type=int, default=2000)
    parser.add_argument("--concurrency", type=int, default=32)
    args = parser.parse_args()

    # 1. Race-condition proof: 100 concurrent threads, capacity=10
    run_id = uuid.uuid4().hex[:8]
    with concurrent.futures.ThreadPoolExecutor(max_workers=100) as pool:
        naive_statuses = list(
            pool.map(lambda _: _post_check(args.base_url, f"bench:{run_id}:naive", "naive"), range(100))
        )
        atomic_statuses = list(
            pool.map(lambda _: _post_check(args.base_url, f"bench:{run_id}:atomic", "atomic"), range(100))
        )

    naive_allowed = sum(1 for s in naive_statuses if s == 200)
    atomic_allowed = sum(1 for s in atomic_statuses if s == 200)

    # Warm-up
    for i in range(50):
        _ping(args.base_url, f"warmup-{i}")

    # 2. Sustained throughput benchmark (unique tenant per request to measure pure Redis Lua + filter overhead)
    tenants = [f"bench-tenant-{run_id}-{i}" for i in range(args.total_requests)]
    t_start = time.perf_counter()
    with concurrent.futures.ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        results = list(pool.map(lambda tid: _ping(args.base_url, tid), tenants))
    total_sec = time.perf_counter() - t_start

    latencies = sorted(lat for _, lat in results)
    ok_count = sum(1 for code, _ in results if code == 200)

    summary = {
        "race_test_threads": 100,
        "race_test_capacity": 10,
        "naive_allowed": naive_allowed,
        "naive_leak_rate_pct": round(max(0, naive_allowed - 10) / 10.0 * 100.0, 1),
        "atomic_lua_allowed": atomic_allowed,
        "atomic_lua_leak_rate_pct": round(max(0, atomic_allowed - 10) / 10.0 * 100.0, 1),
        "sustained_requests": args.total_requests,
        "sustained_concurrency": args.concurrency,
        "sustained_200_ok": ok_count,
        "duration_sec": round(total_sec, 3),
        "rps": round(args.total_requests / total_sec, 1),
        "latency_p50_ms": round(statistics.median(latencies), 2),
        "latency_p95_ms": round(percentile(latencies, 95), 2),
        "latency_p99_ms": round(percentile(latencies, 99), 2),
    }
    print(json.dumps(summary, indent=2))


if __name__ == "__main__":
    main()
