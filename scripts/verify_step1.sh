#!/usr/bin/env bash
set -euo pipefail

CHECK_ONLY=false
if [[ $# -eq 1 && "$1" == "--check-only" ]]; then
  CHECK_ONLY=true
elif [[ $# -gt 0 ]]; then
  echo "Usage: $0 [--check-only]" >&2
  exit 1
fi

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO_ROOT"

if [[ "$CHECK_ONLY" == "false" ]]; then
  echo "Starting stack with docker compose up -d --build --wait..."
  docker compose up -d --build --wait
fi

failures=0

check_health() {
  local name="$1"
  local url="$2"
  local expected="$3"
  local response http_code body

  if ! response="$(curl -sS --max-time 5 -w '\n%{http_code}' "$url")"; then
    echo "FAIL: $name ($url) request failed" >&2
    failures=$((failures + 1))
    return
  fi

  http_code="$(printf '%s\n' "$response" | tail -n1)"
  body="$(printf '%s\n' "$response" | sed '$d')"

  if [[ "$http_code" != "200" ]]; then
    echo "FAIL: $name ($url) returned HTTP $http_code (body: $body)" >&2
    failures=$((failures + 1))
    return
  fi

  if ! python3 -c '
import json
import sys

body, expected = sys.argv[1], sys.argv[2]
try:
    actual_obj = json.loads(body)
except json.JSONDecodeError as exc:
    sys.exit(f"invalid JSON ({exc}): {body!r}")
expected_obj = json.loads(expected)
if actual_obj != expected_obj:
    sys.exit(f"got {body!r}, expected {expected!r}")
' "$body" "$expected"; then
    echo "FAIL: $name ($url) returned unexpected /health JSON" >&2
    failures=$((failures + 1))
    return
  fi

  echo "OK: $name ($url) -> HTTP 200 $body"
}

check_postgres() {
  local service="$1"
  local result

  if ! result="$(docker compose exec -T "$service" sh -c 'psql -v ON_ERROR_STOP=1 -U "$POSTGRES_USER" -d "$POSTGRES_DB" -tAc "SELECT 1"')"; then
    echo "FAIL: $service SELECT 1 command failed" >&2
    failures=$((failures + 1))
    return
  fi

  result="${result%$'\r'}"
  if [[ "$result" != "1" ]]; then
    echo "FAIL: $service SELECT 1 returned '$result' (expected '1')" >&2
    failures=$((failures + 1))
    return
  fi

  echo "OK: $service SELECT 1 -> $result"
}

check_redis() {
  local result

  if ! result="$(docker compose exec -T redis redis-cli ping)"; then
    echo "FAIL: redis PING command failed" >&2
    failures=$((failures + 1))
    return
  fi

  result="${result%$'\r'}"
  if [[ "$result" != "PONG" ]]; then
    echo "FAIL: redis PING returned '$result' (expected 'PONG')" >&2
    failures=$((failures + 1))
    return
  fi

  echo "OK: redis PING -> $result"
}

check_health "api" "http://127.0.0.1:8000/health" '{"status":"ok","service":"api"}'
check_health "payments" "http://127.0.0.1:8001/health" '{"status":"ok","service":"payments"}'
check_postgres "postgres"
check_postgres "payments-db"
check_redis

if [[ "$failures" -ne 0 ]]; then
  echo "FAIL: $failures check(s) failed." >&2
  exit 1
fi

echo "All Step 1 checks passed."
