#!/usr/bin/env bash
set -euo pipefail

BASE_URL="${1:-http://localhost:8080}"
echo "Running distributed-rate-limiter benchmark against ${BASE_URL}..."
python3 "$(dirname "$0")/load_bench.py" --base-url "${BASE_URL}" --total-requests 2000 --concurrency 32
