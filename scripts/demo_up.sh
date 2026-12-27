#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# Override only in the process environment; never edit or source .env.
echo "Starting SafeRun demo stack (DEMO_MODE=true, LLM_PROVIDER=fake, target crash recovery < 30s)..."
DEMO_MODE=true \
LLM_PROVIDER=fake \
LEASE_TTL_SECONDS=6 \
HTTP_TIMEOUT_SECONDS=3 \
JOB_TIMEOUT_SECONDS=12 \
RECONCILE_INTERVAL_SECONDS=3 \
RECONCILE_STALE_SECONDS=6 \
  docker compose up -d --build --wait

docker compose ps
