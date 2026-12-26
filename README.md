# SafeRun

A customer support agent project for mock refunds, replacements, and emails.

## Install

```bash
uv sync
```

## Test

Tests run against a real PostgreSQL database named `saferun_test` (built from the Alembic migrations) and fail if it is unreachable. Start the Compose stack first (or point `TEST_DATABASE_URL` at a running PostgreSQL 18 server; if unset, tests fall back to `127.0.0.1:5432/saferun_test` using `POSTGRES_USER` and `POSTGRES_PASSWORD` from `.env`):

```bash
uv run pytest -v
```

Or with an explicit URL:

```bash
TEST_DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun_test" uv run pytest -v
```

Lint and format checks:

```bash
uv run ruff check .
uv run ruff format --check .
```

## Database migrations and seed data

Compose runs a one-shot `migrate` service (`alembic upgrade head`) before starting `api`. To run migrations manually against a database:

```bash
DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun" uv run alembic upgrade head
DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun" uv run alembic downgrade base
```

Seeding is always manual (safe to run multiple times, synthetic `@example.com` data with fixed UUIDs):

```bash
docker compose exec api python -m saferun.seed
```

Or from the host:

```bash
DATABASE_URL="postgresql+psycopg://saferun:<password>@127.0.0.1:5432/saferun" uv run python -m saferun.seed
```

## Docker Compose

Create a local `.env` from `.env.example` and replace both placeholder passwords with random URL-safe (e.g. hex) values:

```bash
cp .env.example .env
# Generate two separate random values (one for POSTGRES_PASSWORD, one for PAYMENTS_DB_PASSWORD):
python3 -c 'import secrets; print(secrets.token_hex(24))'
# or:
openssl rand -hex 24
```

Set `POSTGRES_PASSWORD` and `PAYMENTS_DB_PASSWORD` in `.env` (never commit `.env`). `DEMO_MODE` defaults to `false`.

Build, start, and verify the stack:

```bash
bash scripts/verify_step1.sh
```

Run checks against an already-running stack without starting or rebuilding anything:

```bash
bash scripts/verify_step1.sh --check-only
```
