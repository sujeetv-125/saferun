# Progress

## Current step
1A: project skeleton (complete)

## Done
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
- Verification passed: `uv sync`, `uv run pytest -v` (2 passed, 1 warning), `uv run ruff check .`, `uv run ruff format --check .`

## Decisions
- Kept `httpx` as requested for Step 1A rather than adding `httpx2`.

## Known issues
- `uv run pytest -v` emits a `StarletteDeprecationWarning` from `fastapi/testclient.py:1`: `Using \`httpx\` with \`starlette.testclient\` is deprecated; install \`httpx2\` instead.`
