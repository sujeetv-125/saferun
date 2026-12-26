# SafeRun

A customer support agent project for mock refunds, replacements, and emails.

## Install

```bash
uv sync
```

## Test

Tests run against real PostgreSQL databases named `saferun_test` (port `5432`) and `payments_test` (port `5433`), each built from its Alembic migrations, and fail if either is unreachable. Start the Compose stack first (or point `TEST_DATABASE_URL` and `TEST_PAYMENTS_DATABASE_URL` at running PostgreSQL 18 servers; if unset, tests fall back to `127.0.0.1:5432/saferun_test` and `127.0.0.1:5433/payments_test` using credentials from `.env`):

```bash
uv run pytest -v
```

Or with explicit URLs:

```bash
TEST_DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun_test" \
TEST_PAYMENTS_DATABASE_URL="postgresql+psycopg://payments:<password>@127.0.0.1:5433/payments_test" \
uv run pytest -v
```

Lint and format checks:

```bash
uv run ruff check .
uv run ruff format --check .
```

## Database migrations and seed data

Compose runs two one-shot migration services before starting the APIs: `migrate` (`alembic upgrade head`) before `api`, and `payments-migrate` (`alembic -c alembic_payments.ini upgrade head`) before `payments`. To run migrations manually against each database:

```bash
# App database
DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun" uv run alembic upgrade head
DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun" uv run alembic downgrade base

# Payments database
DATABASE_URL="postgresql+psycopg://payments:<password>@127.0.0.1:5433/payments" uv run alembic -c alembic_payments.ini upgrade head
DATABASE_URL="postgresql+psycopg://payments:<password>@127.0.0.1:5433/payments" uv run alembic -c alembic_payments.ini downgrade base
```

Seeding is always manual (safe to run multiple times, synthetic `@example.com` data with fixed UUIDs):

```bash
docker compose exec api python -m saferun.seed
```

Or from the host:

```bash
DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun" uv run python -m saferun.seed
```

## Mock payment service

`payments` (`http://127.0.0.1:8001`) is an isolated service with its own database (`payments-db`) and no imports from `saferun`. It supports idempotent `POST /refunds`, `POST /replacements`, and `POST /emails` (requiring `Idempotency-Key`), plus `GET /operations` (oldest first) and `GET /operations/{key}`.

Fault injection routes (`POST /admin/faults` and `DELETE /admin/faults`) are enabled only when `FAULTS_ENABLED=true` (defaults to `false`; otherwise those routes return `404`).

## Docker Compose

Create a local `.env` from `.env.example` and replace both placeholder passwords with random URL-safe (e.g. hex) values:

```bash
cp .env.example .env
# Generate two separate random values (one for POSTGRES_PASSWORD, one for PAYMENTS_DB_PASSWORD):
python3 -c 'import secrets; print(secrets.token_hex(24))'
# or:
openssl rand -hex 24
```

Set `POSTGRES_PASSWORD` and `PAYMENTS_DB_PASSWORD` in `.env` (never commit `.env`). `DEMO_MODE` and `FAULTS_ENABLED` default to `false`.

Build, start, and verify the stack:

```bash
bash scripts/verify_step1.sh
```

Run checks against an already-running stack without starting or rebuilding anything:

```bash
bash scripts/verify_step1.sh --check-only
```
