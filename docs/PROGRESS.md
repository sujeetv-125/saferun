# Progress

## Current step
1B: Docker Compose stack (complete)

## Done
- Step 1A (`61ca607 chore: skelton`):
  - Created `pyproject.toml` (`saferun`, `requires-python = ">=3.12,<3.13"`, `hatchling` build backend with packages `src/saferun` and `src/payments`, Ruff `line-length = 100` with rules `E`, `F`, `I`, `B`, pytest `testpaths = ["tests"]`)
  - Created `src/saferun/__init__.py`, `src/saferun/api/__init__.py`, and `src/payments/__init__.py` (empty)
  - Created `src/saferun/api/main.py` (`GET /health` -> `{"status": "ok", "service": "api"}`)
  - Created `src/payments/main.py` (`GET /health` -> `{"status": "ok", "service": "payments"}`)
  - Created `tests/test_health.py` with two `fastapi.testclient.TestClient` tests asserting HTTP `200` and exact JSON bodies
  - Created `.gitignore`, `.env.example` (`DEMO_MODE=false`), and `README.md`
  - Resolved dependencies with `uv add fastapi uvicorn` and `uv add --dev pytest httpx ruff` (written to `uv.lock`):
    - `fastapi`: `0.168.5`
    - `uvicorn`: `0.58.0`
    - `pytest`: `9.2.0`
    - `httpx`: `0.29.0`
    - `ruff`: `0.17.8`
  - Finished Step 1A verification:
    - Started `api` (8000) and `payments` (8001) with `uvicorn`, curled `/health` on both (HTTP 200 and exact JSON), stopped both processes
    - Break test: changed `"ok"` to `"broken"` in `src/payments/main.py`, confirmed `uv run pytest -v` had `1 failed, 1 passed`; restored `"ok"` and confirmed `2 passed`
    - Created temporary `.env` with `FAKE_SECRET=123`, confirmed `git check-ignore -v .env` matched `.gitignore:1:.env` and `git status --short` omitted it, deleted `.env`
- Step 1B (Docker Compose stack):
  - Created `Dockerfile` (`python:3.12-slim` base, `uv` pinned to `0.13.14` from `ghcr.io/astral-sh/uv:0.13.14`, installs with `uv sync --frozen --no-dev`, runs as non-root user `app`, `uid=999`)
  - Created `.dockerignore` excluding `.env`, `.env.*`, `.git`, `.gitignore`, `.venv`, and caches
  - Created `compose.yaml` with `postgres`, `payments-db`, `redis`, `api`, and `payments`:
    - `postgres` and `payments-db` use separate containers and named volumes (`saferun_postgres_data` and `saferun_payments_db_data`) mounted at `/var/lib/postgresql` (PostgreSQL 18 `PGDATA` is `/var/lib/postgresql/18/docker`)
    - `api` and `payments` share the single built image `saferun-app:local` (`sha256:45e4a241c2883015d13748f14ea97c3cf061930bd037d9e392607002805778b0`)
    - All five services have healthchecks; `api` depends on healthy `postgres` and `redis`; `payments` depends on healthy `payments-db`
    - All published ports bound to `127.0.0.1` (`5432`, `5433`, `6379`, `8000`, `8001`)
    - `POSTGRES_PASSWORD` and `PAYMENTS_DB_PASSWORD` required via `${VAR:?message}` from `.env`; `DEMO_MODE` defaults to `false`
  - Updated `.env.example` with non-secret defaults and placeholder passwords
  - Created executable `scripts/verify_step1.sh` (`bash`, `set -euo pipefail`) supporting default mode (`docker compose up -d --build --wait` + checks) and `--check-only` mode
  - Updated `README.md` with `.env` setup and script usage instructions
  - Verification passed: `bash scripts/verify_step1.sh`, `docker compose ps` (all 5 healthy), Redis stop/`--check-only` break test (exit code `1`) and recovery via `docker compose up -d --wait redis` + `--check-only` (exit code `0`), empty env-file interpolation check (exit code `1`), `uv run pytest -v` (2 passed, 1 warning), `uv run ruff check .`, `uv run ruff format --check .`, `git status --short` (`.env` absent)

## Image tags
- App base image: `python:3.12-slim`
- `uv` binary stage: `ghcr.io/astral-sh/uv:0.13.14` (matches local `uv --version`: `0.13.14`)
- App image (shared by `api` and `payments`): `saferun-app:local`
- `postgres` and `payments-db`: `postgres:18` (resolved to PostgreSQL `18.7 (Debian 18.7-1.pgdg13+5)`, `PGDATA=/var/lib/postgresql/18/docker`, volume target `/var/lib/postgresql`)
- `redis`: `redis:8` (resolved to Redis server `8.12.2`)

## Decisions
- Kept `httpx` as requested for Step 1A rather than adding `httpx2`.
- Left Step 1A in its existing commit `61ca607` (`chore: skelton`) instead of amending history or creating an empty commit.
- Mounted PostgreSQL volumes at `/var/lib/postgresql` per the official `postgres:18` image documentation (changed from `/var/lib/postgresql/data` in PostgreSQL 17 and earlier).
- Used Python stdlib `urllib.request` for `api` and `payments` container healthchecks because `python:3.12-slim` does not include `curl`.
- Kept Redis without `requirepass` for Step 1B; it is bound only to `127.0.0.1:6379` on the host and used for ephemeral job delivery (no persistent volume).

## Unverified points
- Actual data persistence across `docker compose down` / `up` with tables/rows has not been tested yet (only mount targets and `PGDATA` were inspected).
- `api` and `payments` do not yet read `DATABASE_URL`, `REDIS_URL`, or `DEMO_MODE`, and have not yet connected to Postgres or Redis from Python.
- URL-encoding of special characters in DB passwords inside `DATABASE_URL` was not tested (local `.env` uses hex passwords).
- Compatibility of upcoming libraries (`arq`, Postgres driver, `langgraph-checkpoint-postgres`) with PostgreSQL `18.7` and Redis `8.12.2` is not yet verified.
- `postgres:18` `pg_upgrade --link` behavior was not tested.
- Did not inspect built image layers/contents to prove `.env` was excluded from the build context beyond verifying `.dockerignore` patterns.

## Known issues / problems
- `uv run pytest -v` emits a `StarletteDeprecationWarning` from `fastapi/testclient.py:1`: `Using \`httpx\` with \`starlette.testclient\` is deprecated; install \`httpx2\` instead.`
- Step 1A had already been committed as `61ca607` (`chore: skelton`) before Part 1 verification ran, so Part 1d had no uncommitted changes to commit as `"chore: project skeleton, spec, and health endpoints"`.
- In this environment, Docker commands require running outside the sandbox (the sandbox does not expose `/var/run/docker.sock`); `bash scripts/verify_step1.sh` failed inside the sandbox with `dial unix /var/run/docker.sock: connect: no such file or directory` and succeeded once run with Docker socket access.
