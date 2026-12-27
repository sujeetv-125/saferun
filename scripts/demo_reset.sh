#!/usr/bin/env bash
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

# Do not source .env or print GEMINI_API_KEY; Docker Compose lets shell variables override .env.
echo "Resetting SafeRun demo stack (LLM_PROVIDER=${LLM_PROVIDER:-<from .env or default fake>})..."
docker compose down -v --remove-orphans
docker compose up -d --build --wait
docker compose exec -T api python -m saferun.seed
docker compose ps
