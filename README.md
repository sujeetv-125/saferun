# SafeRun

A customer support agent project for mock refunds, replacements, and emails.

## Install

```bash
uv sync
```

## Test

```bash
uv run pytest -v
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
