# Progress

## Current step
4C: Reconciler for stuck runs (complete; Step 4 complete)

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
- Step 1B (`cab0216 chore: add docker compose stack and verification script`):
  - Created `Dockerfile` (`python:3.12-slim` base, `uv` pinned to `0.13.14` from `ghcr.io/astral-sh/uv:0.13.14`, installs with `uv sync --frozen --no-dev`, runs as non-root user `app`, `uid=999`)
  - Created `.dockerignore` excluding `.env`, `.env.*`, `.git`, `.gitignore`, `.venv`, and caches
  - Created `compose.yaml` with `postgres`, `payments-db`, `redis`, `api`, and `payments`:
    - `postgres` and `payments-db` use separate containers and named volumes (`saferun_postgres_data` and `saferun_payments_db_data`) mounted at `/var/lib/postgresql` (PostgreSQL 18 `PGDATA` is `/var/lib/postgresql/18/docker`)
    - `api` and `payments` share the single built image `saferun-app:local`
    - All five services have healthchecks; `api` depends on healthy `postgres` and `redis`; `payments` depends on healthy `payments-db`
    - All published ports bound to `127.0.0.1` (`5432`, `5433`, `6379`, `8000`, `8001`)
    - `POSTGRES_PASSWORD` and `PAYMENTS_DB_PASSWORD` required via `${VAR:?message}` from `.env`; `DEMO_MODE` defaults to `false`
  - Updated `.env.example` with non-secret defaults and placeholder passwords
  - Created executable `scripts/verify_step1.sh` (`bash`, `set -euo pipefail`) supporting default mode (`docker compose up -d --build --wait` + checks) and `--check-only` mode
  - Updated `README.md` with `.env` setup and script usage instructions
  - Verification passed: `bash scripts/verify_step1.sh`, `docker compose ps` (all 5 healthy), Redis stop/`--check-only` break test (exit code `1`) and recovery via `docker compose up -d --wait redis` + `--check-only` (exit code `0`), empty env-file interpolation check (exit code `1`), `uv run pytest -v` (2 passed, 1 warning), `uv run ruff check .`, `uv run ruff format --check .`, `git status --short` (`.env` absent)
- Step 1C (`17b2d59 ci: add lint, test and compose checks`):
  - Created `.github/workflows/ci.yml` with `push` and `pull_request` triggers and `permissions: contents: read`
  - Pinned actions by commit SHA verified via `git ls-remote` against official repos:
    - `actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1` (`v7.0.1`)
    - `actions/setup-python@6d4fd22b20465ccc0f7354476588e8df7c9ca0e0` (`v7.1.0`)
    - `astral-sh/setup-uv@36300bab3f61b84e19f32b6bd26b7897f3c7e951` (`v10.4.2`)
  - Jobs `test` (Python 3.12, uv 0.13.14, `uv sync --frozen`, `ruff check`, `ruff format --check`, `pytest -v`) and `compose` (generates `.env` with random hex passwords from `.env.example` without printing them, runs `bash scripts/verify_step1.sh`, dumps `docker compose ps --all` and logs on failure)
  - Pushed to `origin/master` and confirmed both jobs succeeded in run `51958981893` (https://github.com/sujeetv-125/saferun/actions/runs/51958981893)
- Step 2 (app database schema, migrations, and seed data):
  - Added dependencies with `uv add alembic sqlalchemy 'psycopg[binary]'`:
    - `alembic`: `1.20.1`
    - `sqlalchemy`: `2.1.10`
    - `psycopg`: `3.3.11`
    - `psycopg-binary`: `3.3.11`
  - Created `src/saferun/db.py` (`get_database_url()`, `make_engine()`) reading `DATABASE_URL` from the environment
  - Created `alembic.ini` (empty `sqlalchemy.url`), `alembic/env.py` (reads `DATABASE_URL` via `saferun.db.get_database_url()`, `target_metadata = None`, no ORM models / no autogenerate), `alembic/script.py.mako`, and hand-written SQL migration `alembic/versions/0001_initial_schema.py` (`revision = "0001"`, `down_revision = None`)
  - Created all 7 app tables with explicit names for every PK, FK, UNIQUE, CHECK, partial unique index, trigger function, and trigger:
    - `customers`, `orders`, `tickets` (`order_ref` untrusted text with no FK), `runs` (`uq_runs_active_ticket`), `actions` (`fk_actions_order_customer_price`, refund/replacement/auto-limit checks, `uq_actions_idempotency_key`, `uq_actions_id_args_hash`, `uq_actions_one_per_order`, `trg_actions_immutable`, `trg_actions_final_status`), `approvals` (`uq_approvals_action_id`, `fk_approvals_action_args_hash`, `ck_approvals_decision`), `run_events` (`id bigint GENERATED ALWAYS AS IDENTITY`)
  - Created `src/saferun/seed.py` (`python -m saferun.seed`) inserting synthetic `@example.com` data with fixed UUIDs and `ON CONFLICT (id) DO NOTHING`, relative delivery dates, no runs/actions, covering all 8 required ticket cases (2000, 5000, 5001, delivered 45 days ago, not yet delivered, cross-customer `order_ref`, four eligible 4000 orders for Dave, and a prompt-injection ticket body requesting a 100000 refund)
  - Updated `Dockerfile` to copy `alembic.ini` and `alembic/` into the image
  - Updated `compose.yaml`: switched `api` `DATABASE_URL` scheme to `postgresql+psycopg://`, added one-shot `migrate` service (`alembic upgrade head`, `restart: "no"`), and gated `api` on `migrate: condition: service_completed_successfully`
  - Added real PostgreSQL tests in `tests/test_db.py` targeting separate `saferun_test` DB rebuilt from migrations (fails rather than skips if unreachable; uses SQLAlchemy `URL` objects so tracebacks redact passwords), covering every named constraint/index/trigger, valid/blocked cases, two concurrent refunds on one order, `upgrade` -> `downgrade base` -> `upgrade head`, and idempotent seeding
  - Break test: temporarily removed `uq_actions_one_per_order` from `0001_initial_schema.py` and confirmed `uv run pytest -v` failed 4 tests (`test_uq_actions_one_per_order_blocks_refund_then_replacement`, `test_uq_actions_one_per_order_blocks_second_refund_while_unknown`, `test_concurrent_refunds_on_one_order_only_one_commits`, `test_upgrade_downgrade_base_upgrade_again`; 4 failed, 78 passed); restored the index and confirmed `82 passed`
  - Updated `.github/workflows/ci.yml` (`test` job runs a `postgres:18` service with `POSTGRES_DB=saferun_test` and `TEST_DATABASE_URL`) and `README.md` (test, lint, migration, and seed commands)
- Part 1 fix (`4c9363d fix: make succeeded actions and approvals immutable`):
  - Added hand-written migration `alembic/versions/0002_immutable_succeeded_and_approvals.py` (`revision = "0002"`, `down_revision = "0001"`) without editing migration `0001`:
    - Updated `fn_actions_final_status()` so `succeeded` is final alongside `rejected` and `failed`, and `result` cannot change once `status = 'succeeded'`
    - Added `fn_approvals_immutable()` and `trg_approvals_immutable` (`BEFORE UPDATE OR DELETE ON approvals FOR EACH ROW`)
    - `downgrade()` drops the approvals trigger/function and restores the `0001` `fn_actions_final_status()` definition
  - Extended `tests/test_db.py`: parametrized `succeeded` -> every other status rejected, `result` mutation rejected (JSON->JSON, JSON->NULL, NULL->JSON), second refund still blocked after failed status-change attempt, `approvals` UPDATE/DELETE rejected, and `test_upgrade_downgrade_base_upgrade_again` covering `0002 -> 0001 -> base -> head`
  - Verified `uv run ruff check .`, `uv run ruff format --check .`, and `uv run pytest -v` (`95 passed, 1 warning`)
- Step 3 (mock payment service with idempotency and fault modes):
  - Added `src/payments/db.py` (`get_database_url()`, `make_engine()` with `pool_size=20, max_overflow=20`) and expanded `src/payments/main.py` with zero imports from `saferun`
  - Added hand-written Alembic setup `alembic_payments.ini`, `alembic_payments/env.py` (reads `DATABASE_URL` via `payments.db.get_database_url()`), `alembic_payments/script.py.mako`, and `alembic_payments/versions/0001_initial_schema.py` creating `operations` with named constraints (`pk_operations`, `uq_operations_idempotency_key`, `ck_operations_type`, `ck_operations_amount_cents`, `ck_operations_email_fields`, `ck_operations_template`) and NO uniqueness on `order_id`
  - Implemented `POST /refunds`, `POST /replacements`, `POST /emails` (templates `refund_issued`, `replacement_sent`, `request_rejected`; nothing sent), `GET /operations` (oldest first), `GET /operations/{key}` (`404` if absent), strict integers (`StrictInt`), `extra="forbid"`, required non-blank `Idempotency-Key`, SHA-256 `request_hash` over `type` plus canonical JSON arguments, `INSERT ... ON CONFLICT (idempotency_key) DO NOTHING` in one transaction, `Idempotent-Replayed: true` on matching replays, `409` on mismatch, validation errors before DB/fault touch
  - Implemented in-memory fault injection (`POST /admin/faults`, `DELETE /admin/faults`) registered only when `FAULTS_ENABLED=true` (otherwise routes return `404`): `error_before_commit`, `error_after_commit`, `delay_before_commit`, `delay_after_commit`; applies to replays too; delays use `await asyncio.sleep(...)` outside any DB transaction
  - Updated `Dockerfile` (copies `alembic_payments.ini` and `alembic_payments/`), `compose.yaml` (one-shot `payments-migrate`, `payments` waits on `service_completed_successfully`, `postgresql+psycopg://`, `FAULTS_ENABLED=${FAULTS_ENABLED:-false}`), `.env.example` (`FAULTS_ENABLED=false`), `scripts/verify_step1.sh` (checks `alembic_version` `0002` on `postgres`, `0001` and `operations` table on `payments-db`, and `POST /admin/faults` returns `404`), `README.md`, and `.github/workflows/ci.yml` (second `postgres:18` service `payments-db` on port `5433` for `payments_test`)
  - Added `tests/test_payments.py` (real PostgreSQL `payments_test`, fails if unreachable): import isolation AST check, all constraints + no uniqueness on `order_id`, `upgrade -> downgrade base -> upgrade head`, all endpoints/replays/conflicts/canonical ordering/validation errors not consuming keys/two keys for one order, 20 concurrent requests with one key, concurrent same key with two different amounts (and ten distinct amounts), all 4 fault modes including `times` exhaustion + replay + non-blocking event loop + zero `idle in transaction` connections, disabled `404`s, and a real `uvicorn` subprocess with `delay_after_commit` where `httpx` times out and retries with the same key
  - Break test: temporarily removed `if existing.request_hash != request_hash:` check in `src/payments/main.py` and confirmed `uv run pytest -v` failed 3 tests (`test_idempotency_conflict_different_args_or_endpoint`, `test_concurrent_same_key_two_different_amounts_one_succeeds_rest_409`, `test_concurrent_same_key_ten_distinct_amounts_one_succeeds_rest_409`; `3 failed, 125 passed`); restored it and confirmed `128 passed`
  - Verified `uv run pytest -v` (`128 passed, 1 warning`), `uv run ruff check .`, `uv run ruff format --check .`, and `bash scripts/verify_step1.sh` (all checks OK)
- Step 4 part 1 (run leases, fencing, policy, and action ledger; no ARQ/HTTP/AI):
  - Added hand-written migration `alembic/versions/0003_action_uniques_and_transitions.py` (`revision = "0003"`, `down_revision = "0002"`) without editing migrations `0001` or `0002`:
    - Added `CONSTRAINT uq_actions_run_id_type UNIQUE (run_id, type)` on `actions`
    - Updated `fn_actions_final_status()` so `unknown` may only change to `executing` or `succeeded` (leaving `unknown` unchanged is permitted), and `executing` may not return to `proposed`, `awaiting_approval`, or `approved`
    - `downgrade()` restores the `0002` `fn_actions_final_status()` definition and drops `uq_actions_run_id_type`
  - Created `src/saferun/leases.py` (`Lease`, `StaleLease`, `acquire`, `assert_lease`, `renew`, `release`, `record_run_event`) using `clock_timestamp()` exclusively and `SELECT ... FOR UPDATE` inside `assert_lease`; every write calls `assert_lease` first in the same transaction
  - Created `src/saferun/policy.py` (`AUTO_LIMIT_CENTS = 5000`, `CUSTOMER_AUTO_CAP_CENTS = 10000`, `RETURN_WINDOW_DAYS = 30`, `PolicyOrder`, `PolicyDecision`, `PolicyRejected`, `compute_args_hash`, `evaluate_action_policy`) enforcing all SPEC section 4 rules with strict integer cents and canonical JSON SHA-256 hashing matching `payments.main.compute_request_hash`
  - Created `src/saferun/ledger.py` (`ActionRecord`, `ExecutionTicket`, `ActionNotFound`, `InvalidActionTransition`, `save_action`, `start_execution`, `finish_execution`): derives `customer_id` and email from the run's ticket/customer, locks the `customers` row `FOR UPDATE` before summing auto refunds (excluding `rejected`/`failed`), returns existing `(run_id, type)` unchanged, catches `uq_actions_one_per_order` via savepoint as `PolicyRejected`, commits `action.rejected` `run_events` on policy rejections, and writes `run_events` in the same transaction on state changes
  - Updated `tests/test_db.py` setups for 4 tests that previously inserted two refunds on the same `run_id`, extended `test_upgrade_downgrade_base_upgrade_again` with a `0002` downgrade check and updated the `head` version assertion from `0002` to `0003` (plus `uq_actions_run_id_type` check), and updated `scripts/verify_step1.sh` to expect `alembic_version` `0003` on `postgres`
  - Added real PostgreSQL tests in `tests/test_leases_ledger.py` covering 10 concurrent acquires, takeover fencing (different and identical owner names) across every write function, expired-not-taken-over rejection using `clock_timestamp()` inside an open transaction, `FOR UPDATE NOWAIT` lock verification, repeat `save_action` idempotency, every policy rule and boundary (`5000`/`5001`, cap `10000`/`10001`, 30-day delivery boundary, cross-customer order, concurrent one-per-order), 4 concurrent 4000-cent refunds with barrier overlap, all allowed/forbidden `start_execution` and `finish_execution` transitions, and direct SQL tests for both migration `0003` database rules
  - Break test (1): removed `or row.fencing_token != lease.token` from `src/saferun/leases.py`; failed `tests/test_leases_ledger.py::test_after_takeover_old_lease_rejected_by_all_writes[worker-1]` (`1 failed, 185 passed, 1 warning in 9.13s`); restored
  - Break test (2): removed `_lock_customer(conn, customer_id)` from `src/saferun/ledger.py`; failed `tests/test_leases_ledger.py::test_four_concurrent_4000_cent_refunds_enforce_customer_cap` (`assert 4 == 2`; `1 failed, 185 passed, 1 warning in 7.17s`); restored
  - Repeated `test_four_concurrent_4000_cent_refunds_enforce_customer_cap` 10 times with the lock restored: all 10 passed (`1 passed, 57 deselected` each run)
  - Verified `uv run ruff check .`, `uv run ruff format --check .`, `uv run pytest -v` (`186 passed, 1 warning in 9.01s`), and `bash scripts/verify_step1.sh` (`postgres alembic_version -> 0003`, all checks passed)
- Step 4 part 1 deadlock fix (`e9a1ea1 fix: use FOR NO KEY UPDATE on customer lock to avoid deadlock`):
  - Added deterministic overlap test `test_concurrent_refund_and_replacement_on_same_order_no_deadlock` in `tests/test_leases_ledger.py` where a refund holds the customer lock while a replacement inserts into `actions` for the same order on a separate run
  - Reproduced PostgreSQL `DeadlockDetected` on `customers` (`FOR KEY SHARE` from FK trigger vs refund `FOR UPDATE`, waiting on `uq_actions_one_per_order`)
  - Changed `_lock_customer` in `src/saferun/ledger.py` from `FOR UPDATE` to `FOR NO KEY UPDATE`
  - Verified both deadlock test and cap test pass (`2 passed, 57 deselected`), confirmed cap test still fails without `_lock_customer` (`assert 4 == 2`), restored, and passed all `59 passed` in `tests/test_leases_ledger.py`
- Step 4 part 2 (action executor, ARQ worker, and devtools; no AI and no reconciler):
  - Added `arq==0.28.0` and moved `httpx>=0.29.0` into runtime dependencies via `uv add arq httpx` (also pulled `redis==5.3.1`, `hiredis==3.5.0`, `pyjwt==2.15.1`)
  - Verified ARQ `0.28.0` behavior directly from installed package source (`arq/worker.py`, `arq/connections.py`, `arq/cli.py`, `arq/constants.py`): `Retry(defer=...)` score scheduling, `max_tries` (`job_try > max_tries`), `_job_id` check against job and result keys, `keep_result=0` disabling result keys in both `finish_job` and `finish_failed_job`, and `arq --check` sentinel key (`health_check_interval + 1`s TTL)
  - Created `src/saferun/executor.py` (`process_run(run_id, owner)`, `RunProcessResult`, `get_timeouts`): acquires lease (no-op if `None`), sorts refund/replacement before email, executes runnable actions with `start_execution` -> exact saved args and `Idempotency-Key` -> `finish_execution`, maps `200`/`201` -> `succeeded`, `400`/`404`/`422` -> `failed`, `409`/timeout/connection error/5xx/other -> `unknown`, writes `action.conflict_needs_attention` (`needs_attention: true`) and releases as `failed` without auto-retry on `409`, gates `refund_issued`/`replacement_sent` emails on that action being `succeeded` in the same run, stops on unknown and releases as `queued`, releases as `waiting_approval` if any `awaiting_approval`, `completed` if all succeeded, `failed` on any failed or empty actions (with `run.failed` event), renews lease in background (writing nothing more after `StaleLease`), enforces `HTTP_TIMEOUT_SECONDS < LEASE_TTL_SECONDS`, holds no DB transaction during HTTP calls, and runs blocking DB calls via `asyncio.to_thread`
  - Created `src/saferun/worker.py` (`WorkerSettings`, `process_run_job`, `enqueue_run`, `job_id_for_run`, `owner_for_attempt`, `retry_delay_seconds`): unique owner per attempt, job id `run:{run_id}`, `keep_result = 0` on both `WorkerSettings` and `func(...)`, retry delay `min(5 * attempt, 30)`, `max_tries = 10`, `health_check_interval = 10`, shared SQLAlchemy engine created in `startup` and disposed in `shutdown`
  - Created `src/saferun/devtools.py` (`python -m saferun.devtools <scenario>` for `small-refund` and `big-refund`): creates a run for the seeded ticket, saves actions through `save_action`, releases lease as `queued`, enqueues in Redis, and prints the run id
  - Updated `compose.yaml` (added `worker` service with `PAYMENTS_URL`, `DATABASE_URL`, `REDIS_URL`, and `arq saferun.worker.WorkerSettings --check` healthcheck), `scripts/verify_step1.sh` (added `check_worker`), and `.github/workflows/ci.yml` (added `redis:8` service and `TEST_REDIS_URL=redis://127.0.0.1:6379/15` for pytest isolation)
  - Added real-infrastructure tests in `tests/test_executor_worker.py` (PostgreSQL `saferun_test` + `payments_test`, Redis DB 15, real `uvicorn` payments subprocess, real ARQ worker subprocess): outcome mappings, `error_after_commit` and `delay_after_commit` timeout retries with single payment row and same key, unchanged args after order/customer mutation, email gating, two concurrent workers making one payment call, streaming call longer than TTL keeping lease via renewal with zero `idle in transaction` connections, worker losing lease during call writing nothing, `Retry(defer=5)` check, and full E2E through real ARQ worker + Redis + `devtools` + `--check` + `keep_result=0` requeue check
  - Break test: temporarily mapped `5xx` to `"failed"` in `src/saferun/executor.py`; failed 7 tests (`test_outcome_mapping_all_status_codes[500-...]`, `[502-...]`, `[503-...]`, `test_error_after_commit_retry_succeeds_with_single_payment_row`, `test_retry_never_changes_args_even_if_order_and_customer_changed`, `test_email_not_sent_when_refund_failed_or_unknown_or_absent`, `test_worker_job_raises_retry_with_expected_delay_on_error_after_commit`; `7 failed, 20 passed in 11.36s`); restored
  - Verified `uv run ruff check .`, `uv run ruff format --check .`, `uv run pytest -v` (`214 passed, 1 warning in 20.25s`), and `bash scripts/verify_step1.sh` (`saferun-worker-1` healthy, worker health check passed, all checks passed)
- Step 4C (reconciler for stuck runs; no AI):
  - Created `src/saferun/reconciler.py` (`ReconcileResult`, `get_reconcile_config`, `find_stuck_runs`, `reconcile_once`, `reconcile_loop`) with read-only PostgreSQL selection using `clock_timestamp()`, `ORDER BY updated_at ASC, id ASC`, and `LIMIT :batch_limit` (`DEFAULT_RECONCILE_BATCH_LIMIT = 100`), matching `(status = 'running' AND lease_expires_at IS NOT NULL AND lease_expires_at <= clock_timestamp())` or `(status = 'queued' AND updated_at <= clock_timestamp() - make_interval(secs => :stale_seconds))` (`RECONCILE_STALE_SECONDS`, default `60.0`), never touching `waiting_approval`/`completed`/`failed`/`rejected` and never modifying `runs` or `actions`, enqueueing with `saferun.worker.enqueue_run` (same `run:{run_id}` job id)
  - Updated `src/saferun/worker.py`: `startup` starts `reconcile_loop` as an `asyncio.Task` using `ctx["engine"]` and `ctx["redis"]` (runs once immediately, then every `RECONCILE_INTERVAL_SECONDS`, default `15.0`, logging errors and continuing); `shutdown` cancels and awaits it before disposing the engine
  - Updated `compose.yaml`: added `restart: unless-stopped` on the `worker` service
  - Added real PostgreSQL + Redis + payments + ARQ tests in `tests/test_reconciler.py` (9 tests): config defaults/validation, selection/exclusion around both time limits + oldest-first + batch limit + read-only DB snapshot, `FLUSHDB` recovery via real ARQ worker subprocess with 1 payment row, existing job non-duplication, two concurrent reconcilers + two workers causing 1 payment call, expired running run with `executing` action finished with the same idempotency key and 1 payment row, run that exhausted ARQ `max_tries` picked up again after becoming stale, loop surviving an enqueue error and succeeding next pass, and worker `startup`/`shutdown` lifecycle
  - Break test: temporarily removed the expired-lease branch from `find_stuck_runs` in `src/saferun/reconciler.py`; failed 2 tests (`tests/test_reconciler.py::test_selection_states_time_limits_ordering_batch_limit_and_read_only`, `tests/test_reconciler.py::test_expired_running_run_with_executing_action_finishes_with_same_key`; `2 failed, 7 passed, 3 warnings in 3.52s`); restored
  - Verified `uv run ruff check .` (`All checks passed!`), `uv run ruff format --check .` (`30 files already formatted`), `uv run pytest -v` (`223 passed, 5 warnings in 23.14s`), `bash scripts/verify_step1.sh` (`saferun-worker-1` healthy, worker health check passed, all checks passed), and `git status --short`

## Open items
- S7 checkpoint fencing (fencing LangGraph checkpoint writes) is still open for Step 6.
- Policy lives in `src/saferun/policy.py` and Step 6 must use `save_action` (in `src/saferun/ledger.py`) rather than duplicating policy logic or writing to `actions` directly.
- Customer cap (S4: 10000 cents of automatic refunds per customer, all time; pending and unknown-outcome refunds count toward the cap) is now enforced in `save_action` (`src/saferun/ledger.py`) under a `customers` row `FOR NO KEY UPDATE` lock; Step 6 must route proposals through `save_action`.

## Image tags
- App base image: `python:3.12-slim`
- `uv` binary stage: `ghcr.io/astral-sh/uv:0.13.14` (matches local `uv --version`: `0.13.14`)
- App image (shared by `migrate`, `payments-migrate`, `api`, `payments`, and `worker`): `saferun-app:local`
- `postgres` and `payments-db`: `postgres:18` (resolved to PostgreSQL `18.7 (Debian 18.7-1.pgdg13+5)`, `PGDATA=/var/lib/postgresql/18/docker`, volume target `/var/lib/postgresql`)
- `redis`: `redis:8` (resolved to Redis server `8.12.2`)

## Decisions
- Kept `httpx` as requested for Step 1A rather than adding `httpx2`.
- Left Step 1A in its existing commit `61ca607` (`chore: skelton`) instead of amending history or creating an empty commit.
- Mounted PostgreSQL volumes at `/var/lib/postgresql` per the official `postgres:18` image documentation (changed from `/var/lib/postgresql/data` in PostgreSQL 17 and earlier).
- Used Python stdlib `urllib.request` for `api` and `payments` container healthchecks because `python:3.12-slim` does not include `curl`.
- Kept Redis without `requirepass` for Step 1B; it is bound only to `127.0.0.1:6379` on the host and used for ephemeral job delivery (no persistent volume).
- Used `psycopg[binary]` (`3.3.11`) so `python:3.12-slim` needs no build toolchain or `libpq-dev`.
- Read `DATABASE_URL` directly inside `alembic/env.py` via `create_engine(..., poolclass=pool.NullPool)` instead of writing it into `alembic.ini` (avoids storing credentials in config files and avoids `configparser` `%`-escaping pitfalls).
- Used `postgresql+psycopg://` explicitly in `compose.yaml` (for `migrate` and `api`) and CI. (SQLAlchemy 2.1 also defaults bare `postgresql://` to `psycopg`.)
- Protected `actions.id` in `trg_actions_immutable` in addition to the 10 listed immutable columns (`run_id`, `type`, `customer_id`, `order_id`, `order_price_cents`, `amount_cents`, `args`, `args_hash`, `idempotency_key`, `is_auto`) and `DELETE`.
- Conditionally registered `/admin/faults` routes inside `create_app()` only when `FAULTS_ENABLED=true`, so requests with any body or method return `404` when disabled.
- Used `async def` handlers with `await asyncio.sleep(...)` and `run_in_threadpool` (with `pool_size=20, max_overflow=20` on `payments` engine) so delays neither block the event loop nor hold a database transaction open, while 20 concurrent requests hit PostgreSQL genuinely in parallel.

## Unverified points
- `api` web handlers do not yet read `DATABASE_URL`, `REDIS_URL`, or `DEMO_MODE` (`migrate`, `seed`, `payments-migrate`, and `payments` do read `DATABASE_URL`, and `payments` reads `FAULTS_ENABLED`).
- `FAULTS_ENABLED=true` inside the Docker Compose `payments` container was not toggled live (tested in pytest with `create_app(..., faults_enabled=True)` and a real `uvicorn` subprocess); `verify_step1.sh` verified the default `FAULTS_ENABLED=false` returns `404`.
- URL-encoding of special characters in DB passwords inside `DATABASE_URL` was not tested (local `.env` uses hex passwords; CI `test` job uses `postgres`).
- Could not directly confirm whether `arq-docs.helpmanual.io` matches ARQ `0.28.0` verbatim versus an earlier version (runtime behavior was verified against the installed `arq==0.28.0` source code instead).
- Compatibility of `langgraph-checkpoint-postgres` with PostgreSQL `18.7` is not yet verified (`arq==0.28.0` with `redis==5.3.1` and Redis `8.12.2` is now verified via pytest and Compose).
- `postgres:18` `pg_upgrade --link` behavior was not tested.
- Did not inspect built image layers/contents to prove `.env` was excluded from the build context beyond verifying `.dockerignore` patterns.
- `uq_orders_id_customer_price` and `uq_actions_id_args_hash` cannot be directly violated via duplicate rows without hitting `pk_orders` / `pk_actions` first; their definitions are asserted via `pg_constraint`, and enforcement is exercised through `fk_actions_order_customer_price` and `fk_approvals_action_args_hash`.
- Full `docker compose down` / `up` persistence with seeded rows has not been tested explicitly (though `saferun-postgres-1` retained revision `0001` across the second `up -d --build --wait`).

## Known issues / problems
- `uv run pytest -v` emits a `StarletteDeprecationWarning` from `fastapi/testclient.py:1`: `Using \`httpx\` with \`starlette.testclient\` is deprecated; install \`httpx2\` instead.`
- Step 1A had already been committed as `61ca607` (`chore: skelton`) before Part 1 verification ran, so Part 1d had no uncommitted changes to commit as `"chore: project skeleton, spec, and health endpoints"`.
- In this environment, Docker commands, host loopback Postgres access from pytest, and `.git` writes / network commands require running outside the sandbox.
- Ruff classifies `from alembic import command` as first-party because of the local `alembic/` directory (benign import-sorting quirk).
- Known limit: a run that always fails (keeps returning to `queued` with `unknown` outcomes) is requeued indefinitely by the reconciler after each `RECONCILE_STALE_SECONDS` window (no dead-letter queue or max-requeue cap yet).
- In `tests/test_reconciler.py`, `arq.worker.Worker.close()` emits a `DeprecationWarning` calling `self.pool.close(close_connection_pool=True)` on `redis-py` 5.3.1 (4 extra warnings alongside the existing `StarletteDeprecationWarning`).
