"""Tests for Step 9 Part C: worker timer validation, compose defaults, and demo recovery time."""

from __future__ import annotations

import logging
import os
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator

import pytest
import yaml
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

from saferun.api.auth import CSRF_HEADER_NAME, CSRF_HEADER_VALUE, AuthSettings
from saferun.api.main import create_app
from saferun.api.passwords import hash_password
from saferun.demo_crash import DEMO_CRASH_EXIT_CODE
from saferun.worker import validate_worker_timers
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REPO_ROOT,
    PaymentsServer,
    ensure_and_reset_db,
    fetch_actions,
    fetch_events,
    fetch_operations,
    flush_redis,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    resolve_test_redis_url,
    start_worker,
    truncate_app_tables,
    truncate_payments_tables,
    wait_for_run_status,
)

CSRF_HEADERS = {CSRF_HEADER_NAME: CSRF_HEADER_VALUE}
OPERATOR_PASSWORD = "recovery-timer-operator-password-99"

# Exact demo timer values used by scripts/demo_up.sh.
DEMO_LEASE_TTL_S = 6.0
DEMO_HTTP_TIMEOUT_S = 3.0
DEMO_JOB_TIMEOUT_S = 12.0
DEMO_RECONCILE_INTERVAL_S = 3.0
DEMO_RECONCILE_STALE_S = 6.0


@pytest.fixture(scope="module")
def app_db_url() -> str:
    return resolve_app_test_db_url()


@pytest.fixture(scope="module")
def payments_db_url() -> str:
    return resolve_payments_test_db_url()


@pytest.fixture(scope="module")
def app_engine(app_db_url: str) -> Iterator[Engine]:
    parsed = make_url(app_db_url)
    ensure_and_reset_db(parsed, APP_TEST_DB_NAME, ALEMBIC_INI)
    for name in ("saferun", "saferun.api", "saferun.demo_crash", "saferun.worker"):
        logging.getLogger(name).disabled = False
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
        with engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE auth_sessions"))
        truncate_app_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_engine(payments_db_url: str) -> Iterator[Engine]:
    parsed = make_url(payments_db_url)
    ensure_and_reset_db(parsed, PAYMENTS_TEST_DB_NAME, ALEMBIC_PAYMENTS_INI)
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
        truncate_payments_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_server(payments_db_url: str, payments_engine: Engine) -> Iterator[PaymentsServer]:
    del payments_engine
    with PaymentsServer(payments_db_url) as server:
        yield server


@pytest.fixture(scope="module")
def operator_hash() -> str:
    return hash_password(OPERATOR_PASSWORD)


@pytest.fixture(autouse=True)
def _clean_state(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> Iterator[None]:
    with app_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE auth_sessions"))
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    payments_server.clear_faults()
    try:
        yield
    finally:
        payments_server.clear_faults()
        with app_engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE auth_sessions"))
        truncate_app_tables(app_engine)
        truncate_payments_tables(payments_engine)


def test_validate_worker_timers_accepts_defaults_and_demo_and_rejects_unsafe() -> None:
    # Defaults are safe for both fake and gemini.
    assert validate_worker_timers(
        lease_ttl_s=30,
        http_timeout_s=10,
        job_timeout_s=60,
        llm_provider="gemini",
        llm_timeout_s=15,
        reconcile_stale_s=60,
        reconcile_interval_s=15,
    ) == (30.0, 10.0, 60.0, 60.0, 15.0)

    # Demo values are safe for fake LLM.
    assert validate_worker_timers(
        lease_ttl_s=DEMO_LEASE_TTL_S,
        http_timeout_s=DEMO_HTTP_TIMEOUT_S,
        job_timeout_s=DEMO_JOB_TIMEOUT_S,
        llm_provider="fake",
        reconcile_stale_s=DEMO_RECONCILE_STALE_S,
        reconcile_interval_s=DEMO_RECONCILE_INTERVAL_S,
    ) == (6.0, 3.0, 12.0, 6.0, 3.0)

    # Demo values are rejected for gemini when LLM_TIMEOUT_SECONDS=15 (15 + 6 >= 12).
    with pytest.raises(ValueError, match="LLM_TIMEOUT_SECONDS"):
        validate_worker_timers(
            lease_ttl_s=DEMO_LEASE_TTL_S,
            http_timeout_s=DEMO_HTTP_TIMEOUT_S,
            job_timeout_s=DEMO_JOB_TIMEOUT_S,
            llm_provider="gemini",
            llm_timeout_s=15,
            reconcile_stale_s=DEMO_RECONCILE_STALE_S,
            reconcile_interval_s=DEMO_RECONCILE_INTERVAL_S,
        )

    # JOB_TIMEOUT_SECONDS <= 2 * HTTP_TIMEOUT_SECONDS rejected even for fake LLM.
    with pytest.raises(ValueError, match=r"2 \* HTTP_TIMEOUT_SECONDS"):
        validate_worker_timers(
            lease_ttl_s=12,
            http_timeout_s=10,
            job_timeout_s=20,
            llm_provider="fake",
            reconcile_stale_s=60,
            reconcile_interval_s=15,
        )

    # HTTP_TIMEOUT_SECONDS >= LEASE_TTL_SECONDS rejected.
    with pytest.raises(ValueError, match="shorter than LEASE_TTL_SECONDS"):
        validate_worker_timers(
            lease_ttl_s=10,
            http_timeout_s=10,
            job_timeout_s=60,
            llm_provider="fake",
            reconcile_stale_s=60,
            reconcile_interval_s=15,
        )

    # LEASE_TTL_SECONDS >= JOB_TIMEOUT_SECONDS rejected.
    with pytest.raises(ValueError, match="longer than LEASE_TTL_SECONDS"):
        validate_worker_timers(
            lease_ttl_s=30,
            http_timeout_s=5,
            job_timeout_s=30,
            llm_provider="fake",
            reconcile_stale_s=60,
            reconcile_interval_s=15,
        )

    # Real worker subprocess refuses to start with unsafe timer settings.
    env = os.environ.copy()
    env["DATABASE_URL"] = "postgresql+psycopg://unused:unused@127.0.0.1:1/unused"
    env["REDIS_URL"] = resolve_test_redis_url()
    env["PAYMENTS_URL"] = "http://127.0.0.1:1"
    env["LLM_PROVIDER"] = "gemini"
    env["GEMINI_API_KEY"] = "fake-key-for-startup-validation"
    env["LLM_TIMEOUT_SECONDS"] = "15"
    env["HTTP_TIMEOUT_SECONDS"] = "10"
    env["LEASE_TTL_SECONDS"] = "15"
    env["JOB_TIMEOUT_SECONDS"] = "25"
    proc = subprocess.run(
        [sys.executable, "-m", "arq", "saferun.worker.WorkerSettings"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert proc.returncode != 0
    combined = proc.stdout + proc.stderr
    assert "JOB_TIMEOUT_SECONDS" in combined


def test_compose_timer_defaults_and_demo_up_script() -> None:
    compose = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    worker_env = compose["services"]["worker"]["environment"]
    assert worker_env["LEASE_TTL_SECONDS"] == "${LEASE_TTL_SECONDS:-30}"
    assert worker_env["HTTP_TIMEOUT_SECONDS"] == "${HTTP_TIMEOUT_SECONDS:-10}"
    assert worker_env["JOB_TIMEOUT_SECONDS"] == "${JOB_TIMEOUT_SECONDS:-60}"
    assert worker_env["LLM_TIMEOUT_SECONDS"] == "${LLM_TIMEOUT_SECONDS:-15}"
    assert worker_env["RECONCILE_INTERVAL_SECONDS"] == "${RECONCILE_INTERVAL_SECONDS:-15}"
    assert worker_env["RECONCILE_STALE_SECONDS"] == "${RECONCILE_STALE_SECONDS:-60}"

    api_env = compose["services"]["api"]["environment"]
    assert api_env["PAYMENTS_URL"] == "http://payments:8001"

    script_path = REPO_ROOT / "scripts" / "demo_up.sh"
    assert os.access(script_path, os.X_OK)
    script_text = script_path.read_text(encoding="utf-8")
    assert "DEMO_MODE=true" in script_text
    assert "LLM_PROVIDER=fake" in script_text
    assert "LEASE_TTL_SECONDS=6" in script_text
    assert "HTTP_TIMEOUT_SECONDS=3" in script_text
    assert "JOB_TIMEOUT_SECONDS=12" in script_text
    assert "RECONCILE_INTERVAL_SECONDS=3" in script_text
    assert "RECONCILE_STALE_SECONDS=6" in script_text
    script_code = "\n".join(
        line for line in script_text.splitlines() if not line.lstrip().startswith("#")
    )
    assert "source .env" not in script_code
    assert "sed " not in script_code
    assert ">> .env" not in script_code
    assert "> .env" not in script_code
    syntax = subprocess.run(["bash", "-n", str(script_path)], capture_output=True, text=True)
    assert syntax.returncode == 0, syntax.stderr


def test_real_worker_demo_crash_recovers_under_30_seconds(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis_url = resolve_test_redis_url()
    flush_redis(redis_url)
    monkeypatch.setenv("DEMO_MODE", "true")
    monkeypatch.setenv("LLM_PROVIDER", "fake")
    app = create_app(
        engine=app_engine,
        settings=AuthSettings(
            operator_username="operator",
            operator_password_hash=operator_hash,
            demo_mode=True,
            cookie_secure=False,
        ),
        redis_url=redis_url,
        payments_url=payments_server.base_url,
    )
    visitor = TestClient(app)
    assert visitor.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200

    worker_a = start_worker(
        name="worker-a-demo-timers",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        lease_ttl_s=DEMO_LEASE_TTL_S,
        http_timeout_s=DEMO_HTTP_TIMEOUT_S,
        job_timeout_s=DEMO_JOB_TIMEOUT_S,
        reconcile_interval_s=DEMO_RECONCILE_INTERVAL_S,
        reconcile_stale_s=DEMO_RECONCILE_STALE_S,
        wait_for_health=True,
    )
    worker_b = None
    try:
        t_resp = visitor.post(
            "/demo/tickets", json={"scenario": "large_refund"}, headers=CSRF_HEADERS
        )
        assert t_resp.status_code == 201
        tid = uuid.UUID(t_resp.json()["ticket_id"])
        r_resp = visitor.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS)
        assert r_resp.status_code == 202
        run_id = uuid.UUID(r_resp.json()["run_id"])
        wait_for_run_status(app_engine, run_id, "waiting_approval", watch_workers=(worker_a,))
        pending = visitor.get(f"/runs/{run_id}").json()["pending_approval"]
        assert pending is not None

        arm_resp = visitor.post(f"/runs/{run_id}/crash", headers=CSRF_HEADERS)
        assert arm_resp.status_code == 202

        dec_resp = visitor.post(
            f"/actions/{pending['action_id']}/decision",
            json={"args_hash": pending["args_hash"], "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert dec_resp.status_code == 200

        rc = worker_a.proc.wait(timeout=15.0)
        crash_time = time.monotonic()
        assert rc == DEMO_CRASH_EXIT_CODE, worker_a.read_logs()
        mid_ops = fetch_operations(payments_engine)
        assert len(mid_ops) == 1
        refund_key = mid_ops[0].idempotency_key

        worker_b = start_worker(
            name="worker-b-demo-timers",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            lease_ttl_s=DEMO_LEASE_TTL_S,
            http_timeout_s=DEMO_HTTP_TIMEOUT_S,
            job_timeout_s=DEMO_JOB_TIMEOUT_S,
            reconcile_interval_s=DEMO_RECONCILE_INTERVAL_S,
            reconcile_stale_s=DEMO_RECONCILE_STALE_S,
            wait_for_health=True,
        )
        wait_for_run_status(
            app_engine,
            run_id,
            "completed",
            timeout_s=35.0,
            watch_workers=(worker_b,),
        )
        recovery_seconds = time.monotonic() - crash_time
        print(f"\nMEASURED DEMO CRASH RECOVERY TIME: {recovery_seconds:.2f}s")
        assert recovery_seconds < 30.0, f"expected recovery < 30s, measured {recovery_seconds:.2f}s"

        final_ops = fetch_operations(payments_engine)
        assert len(final_ops) == 2
        assert {op.type for op in final_ops} == {"refund", "email"}
        refund_op = next(op for op in final_ops if op.type == "refund")
        assert refund_op.idempotency_key == refund_key

        events = [e.type for e in fetch_events(app_engine, run_id)]
        assert "demo.crash_armed" in events
        assert "demo.crash_fired" in events
        assert events.count("demo.crash_fired") == 1
        actions = {a.type: a for a in fetch_actions(app_engine, run_id)}
        assert actions["refund"].status == "succeeded"
        assert actions["email"].status == "succeeded"
    finally:
        worker_a.stop()
        if worker_b is not None:
            worker_b.stop()
        flush_redis(redis_url)
