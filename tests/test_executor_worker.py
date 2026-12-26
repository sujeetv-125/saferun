import asyncio
import json
import os
import pathlib
import socket
import subprocess
import sys
import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import uvicorn
from alembic.config import Config
from arq.connections import create_pool
from arq.worker import Retry, create_worker
from fastapi import FastAPI
from fastapi.responses import JSONResponse, StreamingResponse
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import IntegrityError, OperationalError

from alembic import command
from saferun import crashpoints, executor, seed
from saferun.devtools import create_scenario_run
from saferun.executor import RunProcessResult, get_timeouts, process_run
from saferun.leases import acquire, release
from saferun.ledger import finish_execution, save_action, start_execution
from saferun.policy import PolicyRejected
from saferun.worker import (
    DEFAULT_JOB_TIMEOUT_SECONDS,
    MAX_TRIES,
    WorkerSettings,
    enqueue_run,
    get_job_timeout_seconds,
    get_redis_settings,
    job_id_for_run,
    owner_for_attempt,
    process_run_job,
    retry_delay_seconds,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
ALEMBIC_INI = REPO_ROOT / "alembic.ini"
ALEMBIC_PAYMENTS_INI = REPO_ROOT / "alembic_payments.ini"
APP_TEST_DB_NAME = "saferun_test"
PAYMENTS_TEST_DB_NAME = "payments_test"
DEFAULT_TEST_REDIS_URL = "redis://127.0.0.1:6379/15"


def _load_dotenv_values() -> dict[str, str]:
    env_path = REPO_ROOT / ".env"
    if not env_path.exists():
        return {}
    values: dict[str, str] = {}
    for raw_line in env_path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def _resolve_app_test_db_url() -> str:
    env_url = os.environ.get("TEST_DATABASE_URL")
    if env_url:
        parsed = make_url(env_url)
        if parsed.database != APP_TEST_DB_NAME:
            raise RuntimeError(
                f"TEST_DATABASE_URL must target {APP_TEST_DB_NAME!r}, got {parsed.database!r}"
            )
        return env_url
    dotenv = _load_dotenv_values()
    user = os.environ.get("POSTGRES_USER") or dotenv.get("POSTGRES_USER") or "saferun"
    password = os.environ.get("POSTGRES_PASSWORD") or dotenv.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError("TEST_DATABASE_URL not set and POSTGRES_PASSWORD missing")
    return f"postgresql+psycopg://{user}:{password}@127.0.0.1:5432/{APP_TEST_DB_NAME}"


def _resolve_payments_test_db_url() -> str:
    env_url = os.environ.get("TEST_PAYMENTS_DATABASE_URL")
    if env_url:
        parsed = make_url(env_url)
        if parsed.database != PAYMENTS_TEST_DB_NAME:
            raise RuntimeError(
                "TEST_PAYMENTS_DATABASE_URL must target "
                f"{PAYMENTS_TEST_DB_NAME!r}, got {parsed.database!r}"
            )
        return env_url
    dotenv = _load_dotenv_values()
    user = os.environ.get("PAYMENTS_DB_USER") or dotenv.get("PAYMENTS_DB_USER") or "payments"
    password = os.environ.get("PAYMENTS_DB_PASSWORD") or dotenv.get("PAYMENTS_DB_PASSWORD")
    if not password:
        raise RuntimeError("TEST_PAYMENTS_DATABASE_URL not set and PAYMENTS_DB_PASSWORD missing")
    return f"postgresql+psycopg://{user}:{password}@127.0.0.1:5433/{PAYMENTS_TEST_DB_NAME}"


def _resolve_test_redis_url() -> str:
    return os.environ.get("TEST_REDIS_URL", DEFAULT_TEST_REDIS_URL)


def _ensure_and_reset_db(test_url: URL, expected_name: str, alembic_ini: pathlib.Path) -> None:
    assert test_url.database == expected_name
    try:
        probe = create_engine(test_url, connect_args={"connect_timeout": 5})
        try:
            with probe.connect() as conn:
                conn.execute(text("SELECT 1"))
        finally:
            probe.dispose()
    except OperationalError as exc:
        if f'database "{expected_name}" does not exist' not in str(exc):
            raise RuntimeError(
                f"PostgreSQL {test_url.host}:{test_url.port}/{expected_name} unreachable: {exc}"
            ) from exc
        admin_engine = create_engine(
            test_url.set(database="postgres"),
            isolation_level="AUTOCOMMIT",
            connect_args={"connect_timeout": 5},
        )
        try:
            with admin_engine.connect() as conn:
                exists = conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :name"),
                    {"name": expected_name},
                ).scalar()
                if not exists:
                    conn.execute(text(f'CREATE DATABASE "{expected_name}"'))
        finally:
            admin_engine.dispose()

    reset_engine = create_engine(test_url, connect_args={"connect_timeout": 5})
    try:
        with reset_engine.begin() as conn:
            conn.execute(text("DROP SCHEMA IF EXISTS public CASCADE"))
            conn.execute(text("CREATE SCHEMA public"))
    finally:
        reset_engine.dispose()

    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = test_url.render_as_string(hide_password=False)
    try:
        command.upgrade(Config(str(alembic_ini)), "head")
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


def _truncate_app_tables(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                TRUNCATE TABLE
                    run_events,
                    approvals,
                    actions,
                    runs,
                    tickets,
                    orders,
                    customers
                RESTART IDENTITY
                """
            )
        )


def _truncate_payments_tables(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE operations"))


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _wait_for_http_health(url: str, proc: subprocess.Popen[str] | None = None) -> None:
    deadline = time.monotonic() + 10.0
    with httpx.Client(timeout=1.0) as probe:
        while time.monotonic() < deadline:
            if proc is not None and proc.poll() is not None:
                _, stderr = proc.communicate(timeout=2)
                raise RuntimeError(f"subprocess exited early with {proc.returncode}: {stderr}")
            try:
                if probe.get(url).status_code == 200:
                    return
            except httpx.HTTPError:
                time.sleep(0.1)
    raise RuntimeError(f"{url} did not become healthy in time")


def _stop_process(proc: subprocess.Popen[str]) -> None:
    if proc.poll() is not None:
        return
    proc.terminate()
    try:
        proc.wait(timeout=5)
    except subprocess.TimeoutExpired:
        proc.kill()
        proc.wait(timeout=5)


@pytest.fixture(scope="module")
def app_db_url_raw() -> str:
    return _resolve_app_test_db_url()


@pytest.fixture(scope="module")
def payments_db_url_raw() -> str:
    return _resolve_payments_test_db_url()


@pytest.fixture(scope="module")
def app_engine(app_db_url_raw: str) -> Iterator[Engine]:
    parsed = make_url(app_db_url_raw)
    _ensure_and_reset_db(parsed, APP_TEST_DB_NAME, ALEMBIC_INI)
    engine = create_engine(parsed, pool_size=15, max_overflow=15)
    try:
        yield engine
    finally:
        _truncate_app_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_engine(payments_db_url_raw: str) -> Iterator[Engine]:
    parsed = make_url(payments_db_url_raw)
    _ensure_and_reset_db(parsed, PAYMENTS_TEST_DB_NAME, ALEMBIC_PAYMENTS_INI)
    engine = create_engine(parsed, pool_size=15, max_overflow=15)
    try:
        yield engine
    finally:
        _truncate_payments_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_server_url(payments_db_url_raw: str, payments_engine: Engine) -> Iterator[str]:
    del payments_engine
    port = _find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["DATABASE_URL"] = payments_db_url_raw
    env["FAULTS_ENABLED"] = "true"
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "payments.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        _wait_for_http_health(f"{base_url}/health", proc)
        yield base_url
    finally:
        _stop_process(proc)


@pytest.fixture(autouse=True)
def _clean_state(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> Iterator[None]:
    _truncate_app_tables(app_engine)
    _truncate_payments_tables(payments_engine)
    with httpx.Client(timeout=5.0) as client:
        client.delete(f"{payments_server_url}/admin/faults")
    try:
        yield
    finally:
        with httpx.Client(timeout=5.0) as client:
            client.delete(f"{payments_server_url}/admin/faults")
        _truncate_app_tables(app_engine)
        _truncate_payments_tables(payments_engine)


@pytest.fixture()
def redis_url() -> Iterator[str]:
    url = _resolve_test_redis_url()

    async def _flush() -> None:
        pool = await create_pool(get_redis_settings(url))
        try:
            await pool.flushdb()
        finally:
            await pool.aclose()

    asyncio.run(_flush())
    try:
        yield url
    finally:
        asyncio.run(_flush())


class _ThreadedUvicorn:
    def __init__(self, app: FastAPI) -> None:
        self.port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self.port}"
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=self.port,
            log_level="error",
            lifespan="off",
        )
        self.server = uvicorn.Server(config)
        self.thread = threading.Thread(target=self.server.run, daemon=True)

    def __enter__(self) -> "_ThreadedUvicorn":
        self.thread.start()
        _wait_for_http_health(f"{self.base_url}/health")
        return self

    def __exit__(self, *_: Any) -> None:
        self.server.should_exit = True
        self.thread.join(timeout=5)
        assert not self.thread.is_alive()


def _create_customer_order_run(
    engine: Engine,
    *,
    email: str | None = None,
    price_cents: int = 2000,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Cust')"),
            {"id": cid, "email": email or f"{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Widget', :price, 'delivered',
                        clock_timestamp() - interval '2 days')
                """
            ),
            {"id": oid, "cid": cid, "price": price_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Help', 'Please help', :order_ref)
                """
            ),
            {"id": tid, "cid": cid, "order_ref": str(oid)},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return cid, oid, rid


def _fetch_run(engine: Engine, run_id: uuid.UUID) -> Any:
    with engine.connect() as conn:
        return conn.execute(
            text(
                """
                SELECT id, status, lease_owner, lease_expires_at, fencing_token
                FROM runs
                WHERE id = :run_id
                """
            ),
            {"run_id": run_id},
        ).one()


def _fetch_actions(engine: Engine, run_id: uuid.UUID) -> list[Any]:
    with engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, type, status, amount_cents, args, args_hash,
                           idempotency_key, result, is_auto
                    FROM actions
                    WHERE run_id = :run_id
                    ORDER BY CASE WHEN type IN ('refund', 'replacement') THEN 0 ELSE 1 END, type
                    """
                ),
                {"run_id": run_id},
            ).all()
        )


def _fetch_events(engine: Engine, run_id: uuid.UUID) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text("SELECT type, payload FROM run_events WHERE run_id = :run_id ORDER BY id ASC"),
            {"run_id": run_id},
        ).all()
    return [{"type": r.type, "payload": r.payload} for r in rows]


def _fetch_operations(payments_engine: Engine) -> list[Any]:
    with payments_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT idempotency_key, type, order_id, amount_cents,
                           recipient, template, response
                    FROM operations
                    ORDER BY created_at ASC, id ASC
                    """
                )
            ).all()
        )


def _prepare_refund_and_email_run(
    engine: Engine,
    *,
    amount_cents: int = 2000,
    price_cents: int | None = None,
    email: str | None = None,
    include_email: bool = True,
    template: str = "refund_issued",
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    cid, oid, rid = _create_customer_order_run(
        engine,
        email=email,
        price_cents=amount_cents if price_cents is None else price_cents,
    )
    lease = acquire(engine, rid, "setup", ttl=30)
    assert lease is not None
    save_action(engine, lease, "refund", order_id=oid, amount_cents=amount_cents)
    if include_email:
        save_action(engine, lease, "email", order_id=oid, template=template)
    release(engine, lease, "queued")
    return cid, oid, rid


# --- Config and worker unit checks ---


def test_timeout_validation_and_env_config(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LEASE_TTL_SECONDS", "12")
    monkeypatch.setenv("HTTP_TIMEOUT_SECONDS", "4")
    ttl, http_timeout, interval = get_timeouts()
    assert ttl == 12.0
    assert http_timeout == 4.0
    assert interval == 4.0

    monkeypatch.setenv("LEASE_TTL_SECONDS", "5")
    monkeypatch.setenv("HTTP_TIMEOUT_SECONDS", "5")
    with pytest.raises(ValueError, match="shorter than"):
        get_timeouts()

    monkeypatch.setenv("HTTP_TIMEOUT_SECONDS", "6")
    with pytest.raises(ValueError, match="shorter than"):
        get_timeouts()


def test_worker_settings_and_retry_helpers() -> None:
    rid = uuid.uuid4()
    jid = job_id_for_run(rid)
    assert str(rid) in jid
    assert [retry_delay_seconds(i) for i in range(1, 11)] == [
        5,
        10,
        15,
        20,
        25,
        30,
        30,
        30,
        30,
        30,
    ]
    owners = {owner_for_attempt(jid, i) for i in range(1, 5)}
    assert len(owners) == 4
    assert owner_for_attempt(jid, 1) != owner_for_attempt(jid, 1)
    assert WorkerSettings.keep_result == 0
    assert WorkerSettings.max_tries == MAX_TRIES == 10
    assert WorkerSettings.job_timeout == DEFAULT_JOB_TIMEOUT_SECONDS == 60.0
    assert all(fn.keep_result_s == 0 for fn in WorkerSettings.functions)
    assert all(fn.max_tries == 10 for fn in WorkerSettings.functions)
    assert all(fn.timeout_s is None for fn in WorkerSettings.functions)

    async def _check_worker() -> tuple[float, float]:
        worker = create_worker(WorkerSettings, handle_signals=False)
        return worker.job_timeout_s, worker.in_progress_timeout_s

    assert asyncio.run(_check_worker()) == (60.0, 70.0)


def test_job_timeout_config_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("JOB_TIMEOUT_SECONDS", raising=False)
    monkeypatch.delenv("LEASE_TTL_SECONDS", raising=False)
    assert get_job_timeout_seconds() == 60.0

    monkeypatch.setenv("LEASE_TTL_SECONDS", "5")
    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "12")
    assert get_job_timeout_seconds() == 12.0

    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "5")
    with pytest.raises(ValueError, match="longer than"):
        get_job_timeout_seconds()

    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "4")
    with pytest.raises(ValueError, match="longer than"):
        get_job_timeout_seconds()


def test_crashpoints_behavior(monkeypatch: pytest.MonkeyPatch) -> None:
    import signal

    calls: list[tuple[int, int]] = []
    monkeypatch.setattr(crashpoints.os, "kill", lambda pid, sig: calls.append((pid, sig)))

    monkeypatch.delenv("CRASH_TESTS_ENABLED", raising=False)
    monkeypatch.setenv("CRASH_POINT", "after_acquire")
    crashpoints.hit("after_acquire")
    assert calls == []

    monkeypatch.setenv("CRASH_TESTS_ENABLED", "true")
    monkeypatch.setenv("CRASH_POINT", "other_point")
    crashpoints.hit("after_acquire")
    assert calls == []

    monkeypatch.setenv("CRASH_POINT", "after_acquire")
    monkeypatch.delenv("CRASH_MODE", raising=False)
    crashpoints.hit("after_acquire")
    assert calls == [(os.getpid(), signal.SIGKILL)]

    calls.clear()
    monkeypatch.setenv("CRASH_MODE", "stop")
    crashpoints.hit("after_acquire")
    assert calls == [(os.getpid(), signal.SIGSTOP)]

    monkeypatch.setenv("CRASH_MODE", "bogus")
    with pytest.raises(ValueError, match="CRASH_MODE"):
        crashpoints.hit("after_acquire")


# --- Outcome mapping tests ---


@pytest.mark.parametrize(
    ("status_code", "expected_action", "expected_run", "expected_retry", "expected_attention"),
    [
        (200, "succeeded", "completed", False, False),
        (201, "succeeded", "completed", False, False),
        (400, "failed", "failed", False, False),
        (404, "failed", "failed", False, False),
        (422, "failed", "failed", False, False),
        (409, "unknown", "failed", False, True),
        (500, "unknown", "queued", True, False),
        (502, "unknown", "queued", True, False),
        (503, "unknown", "queued", True, False),
        (429, "unknown", "queued", True, False),
        (418, "unknown", "queued", True, False),
        (204, "unknown", "queued", True, False),
    ],
)
def test_outcome_mapping_all_status_codes(
    app_engine: Engine,
    status_code: int,
    expected_action: str,
    expected_run: str,
    expected_retry: bool,
    expected_attention: bool,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, include_email=True)
    calls: list[str] = []

    stub_app = FastAPI()

    @stub_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @stub_app.post("/refunds")
    def refund() -> JSONResponse:
        calls.append("/refunds")
        body: dict[str, Any] = {"status": "stub", "code": status_code}
        if status_code == 204:
            return JSONResponse(status_code=204, content=None)
        return JSONResponse(status_code=status_code, content=body)

    @stub_app.post("/emails")
    def email() -> JSONResponse:
        calls.append("/emails")
        return JSONResponse(status_code=201, content={"status": "succeeded"})

    with _ThreadedUvicorn(stub_app) as server:
        result = asyncio.run(
            process_run(
                rid,
                "worker-map",
                engine=app_engine,
                payments_url=server.base_url,
                lease_ttl_s=5.0,
                http_timeout_s=2.0,
            )
        )

    assert result.acquired is True
    assert result.status == expected_run
    assert result.should_retry is expected_retry
    assert result.needs_attention is expected_attention
    assert result.stale_lease is False

    actions = _fetch_actions(app_engine, rid)
    assert len(actions) == 2
    refund_action, email_action = actions
    assert refund_action.status == expected_action

    if expected_action == "succeeded":
        assert email_action.status == "succeeded"
        assert calls == ["/refunds", "/emails"]
    else:
        assert email_action.status == "proposed"
        assert calls == ["/refunds"]

    run_row = _fetch_run(app_engine, rid)
    assert run_row.status == expected_run
    assert run_row.lease_owner is None
    assert run_row.lease_expires_at is None

    events = _fetch_events(app_engine, rid)
    conflict_events = [e for e in events if e["payload"].get("needs_attention") is True]
    if status_code == 409:
        assert len(conflict_events) == 1
        assert conflict_events[0]["payload"]["status_code"] == 409
    else:
        assert conflict_events == []


def test_outcome_mapping_connection_error_is_unknown(app_engine: Engine) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, include_email=True)
    unused_port = _find_free_port()

    result = asyncio.run(
        process_run(
            rid,
            "worker-conn-err",
            engine=app_engine,
            payments_url=f"http://127.0.0.1:{unused_port}",
            lease_ttl_s=5.0,
            http_timeout_s=1.0,
        )
    )

    assert result == RunProcessResult(acquired=True, status="queued", should_retry=True)
    refund_action, email_action = _fetch_actions(app_engine, rid)
    assert refund_action.status == "unknown"
    assert "ConnectError" in str(refund_action.result)
    assert email_action.status == "proposed"
    assert _fetch_run(app_engine, rid).status == "queued"


def test_outcome_mapping_timeout_is_unknown(app_engine: Engine) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, include_email=True)
    slow_app = FastAPI()

    @slow_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @slow_app.post("/refunds")
    async def refund() -> JSONResponse:
        await asyncio.sleep(0.5)
        return JSONResponse(status_code=201, content={"status": "succeeded"})

    with _ThreadedUvicorn(slow_app) as server:
        result = asyncio.run(
            process_run(
                rid,
                "worker-timeout",
                engine=app_engine,
                payments_url=server.base_url,
                lease_ttl_s=5.0,
                http_timeout_s=0.1,
            )
        )

    assert result == RunProcessResult(acquired=True, status="queued", should_retry=True)
    refund_action, email_action = _fetch_actions(app_engine, rid)
    assert refund_action.status == "unknown"
    assert "Timeout" in str(refund_action.result)
    assert email_action.status == "proposed"


def test_empty_actions_fails_with_event(app_engine: Engine, payments_server_url: str) -> None:
    _, _, rid = _create_customer_order_run(app_engine)
    result = asyncio.run(
        process_run(
            rid,
            "worker-empty",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert result == RunProcessResult(acquired=True, status="failed")
    assert _fetch_run(app_engine, rid).status == "failed"
    events = _fetch_events(app_engine, rid)
    assert len(events) == 1
    assert events[0]["type"] == "run.failed"
    assert events[0]["payload"]["reason"] == "no_actions"


def test_awaiting_approval_releases_waiting_approval_without_payment_call(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(
        app_engine,
        amount_cents=5001,
        price_cents=5001,
        include_email=True,
    )
    result = asyncio.run(
        process_run(
            rid,
            "worker-approval",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert result == RunProcessResult(acquired=True, status="waiting_approval")
    assert _fetch_run(app_engine, rid).status == "waiting_approval"
    refund_action, email_action = _fetch_actions(app_engine, rid)
    assert refund_action.status == "awaiting_approval"
    assert email_action.status == "proposed"
    assert _fetch_operations(payments_engine) == []


# --- Real payments subprocess fault/retry tests ---


def test_error_after_commit_retry_succeeds_with_single_payment_row(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=True)
    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={"mode": "error_after_commit", "operation": "refund", "times": 1, "delay_ms": 0},
        )
        assert resp.status_code == 201

    first = asyncio.run(
        process_run(
            rid,
            "worker-try-1",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert first == RunProcessResult(acquired=True, status="queued", should_retry=True)
    refund_1, email_1 = _fetch_actions(app_engine, rid)
    assert refund_1.status == "unknown"
    assert email_1.status == "proposed"
    ops_after_first = _fetch_operations(payments_engine)
    assert len(ops_after_first) == 1
    assert ops_after_first[0].type == "refund"
    assert ops_after_first[0].idempotency_key == refund_1.idempotency_key

    second = asyncio.run(
        process_run(
            rid,
            "worker-try-2",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert second == RunProcessResult(acquired=True, status="completed")
    refund_2, email_2 = _fetch_actions(app_engine, rid)
    assert refund_2.status == "succeeded"
    assert email_2.status == "succeeded"
    ops_after_second = _fetch_operations(payments_engine)
    assert [op.type for op in ops_after_second] == ["refund", "email"]
    assert ops_after_second[0].idempotency_key == refund_1.idempotency_key
    assert ops_after_second[1].idempotency_key == email_1.idempotency_key


def test_timeout_after_commit_retry_succeeds_with_single_payment_row(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2500, include_email=True)
    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={
                "mode": "delay_after_commit",
                "operation": "refund",
                "times": 1,
                "delay_ms": 500,
            },
        )
        assert resp.status_code == 201

    first = asyncio.run(
        process_run(
            rid,
            "worker-try-1",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=2.0,
            http_timeout_s=0.15,
        )
    )
    assert first == RunProcessResult(acquired=True, status="queued", should_retry=True)
    refund_1, email_1 = _fetch_actions(app_engine, rid)
    assert refund_1.status == "unknown"
    assert email_1.status == "proposed"

    # Wait briefly for payments subprocess sleep to finish.
    time.sleep(0.5)
    ops_after_first = _fetch_operations(payments_engine)
    assert len(ops_after_first) == 1
    assert ops_after_first[0].type == "refund"
    assert ops_after_first[0].idempotency_key == refund_1.idempotency_key

    second = asyncio.run(
        process_run(
            rid,
            "worker-try-2",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert second == RunProcessResult(acquired=True, status="completed")
    refund_2, email_2 = _fetch_actions(app_engine, rid)
    assert refund_2.status == "succeeded"
    assert email_2.status == "succeeded"
    ops_after_second = _fetch_operations(payments_engine)
    assert [op.type for op in ops_after_second] == ["refund", "email"]
    assert ops_after_second[0].idempotency_key == refund_1.idempotency_key
    assert ops_after_second[0].response == refund_2.result


def test_retry_never_changes_args_even_if_order_and_customer_changed(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    cid, oid, rid = _prepare_refund_and_email_run(
        app_engine,
        amount_cents=2000,
        price_cents=2000,
        email="original@example.com",
        include_email=True,
    )
    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={"mode": "error_before_commit", "operation": "refund", "times": 1, "delay_ms": 0},
        )
        assert resp.status_code == 201

    first = asyncio.run(
        process_run(
            rid,
            "worker-try-1",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert first.should_retry is True
    assert _fetch_operations(payments_engine) == []

    # Mutate order and customer records between attempts.
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE orders SET product_name = 'Changed Widget', status = 'shipped', "
                "delivered_at = NULL WHERE id = :oid"
            ),
            {"oid": oid},
        )
        conn.execute(
            text("UPDATE customers SET email = 'changed@example.com' WHERE id = :cid"),
            {"cid": cid},
        )

    second = asyncio.run(
        process_run(
            rid,
            "worker-try-2",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert second == RunProcessResult(acquired=True, status="completed")

    refund_action, email_action = _fetch_actions(app_engine, rid)
    ops = _fetch_operations(payments_engine)
    assert len(ops) == 2
    assert ops[0].type == "refund"
    assert ops[0].amount_cents == 2000
    assert ops[0].idempotency_key == refund_action.idempotency_key
    assert ops[1].type == "email"
    assert ops[1].recipient == "original@example.com"
    assert ops[1].template == "refund_issued"
    assert ops[1].idempotency_key == email_action.idempotency_key


def test_retry_404_after_committed_lost_response_keeps_unknown_and_blocks_second_refund(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    cid, oid, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=True)
    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={"mode": "error_after_commit", "operation": "refund", "times": 1, "delay_ms": 0},
        )
        assert resp.status_code == 201

    first = asyncio.run(
        process_run(
            rid,
            "worker-try-1",
            engine=app_engine,
            payments_url=payments_server_url,
            lease_ttl_s=5.0,
            http_timeout_s=2.0,
        )
    )
    assert first == RunProcessResult(acquired=True, status="queued", should_retry=True)
    refund_1, email_1 = _fetch_actions(app_engine, rid)
    assert refund_1.status == "unknown"
    assert email_1.status == "proposed"
    ops = _fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].idempotency_key == refund_1.idempotency_key

    calls: list[str] = []
    stub_app = FastAPI()

    @stub_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @stub_app.post("/refunds")
    def refund() -> JSONResponse:
        calls.append("/refunds")
        return JSONResponse(status_code=404, content={"detail": "not found"})

    @stub_app.post("/emails")
    def email() -> JSONResponse:
        calls.append("/emails")
        return JSONResponse(status_code=201, content={"status": "succeeded"})

    with _ThreadedUvicorn(stub_app) as server:
        second = asyncio.run(
            process_run(
                rid,
                "worker-try-2",
                engine=app_engine,
                payments_url=server.base_url,
                lease_ttl_s=5.0,
                http_timeout_s=2.0,
            )
        )

    assert calls == ["/refunds"]
    assert second == RunProcessResult(
        acquired=True,
        status="failed",
        should_retry=False,
        needs_attention=True,
    )
    refund_2, email_2 = _fetch_actions(app_engine, rid)
    assert refund_2.status == "unknown"
    assert email_2.status == "proposed"
    run_row = _fetch_run(app_engine, rid)
    assert run_row.status == "failed"
    assert run_row.lease_owner is None
    assert run_row.lease_expires_at is None
    attention_events = [
        e for e in _fetch_events(app_engine, rid) if e["payload"].get("needs_attention") is True
    ]
    assert len(attention_events) == 1
    assert attention_events[0]["payload"]["status_code"] == 404

    # A second refund for the same order must still be blocked by policy and the DB constraint.
    tid2 = uuid.uuid4()
    rid2 = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO tickets (id, customer_id, subject, body, order_ref) "
                "VALUES (:id, :cid, 'Again', 'Refund again', :order_ref)"
            ),
            {"id": tid2, "cid": cid, "order_ref": str(oid)},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid2, "tid": tid2},
        )
    lease2 = acquire(app_engine, rid2, "setup-2", ttl=30)
    assert lease2 is not None
    with pytest.raises(PolicyRejected, match="already"):
        save_action(app_engine, lease2, "refund", order_id=oid, amount_cents=2000)
    with pytest.raises(IntegrityError):
        with app_engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO actions (
                        run_id, type, customer_id, order_id, order_price_cents,
                        amount_cents, args, args_hash, idempotency_key, is_auto, status
                    )
                    VALUES (
                        :run_id, 'refund', :cid, :oid, 2000,
                        2000, CAST(:args AS jsonb), :args_hash, :key, true, 'proposed'
                    )
                    """
                ),
                {
                    "run_id": rid2,
                    "cid": cid,
                    "oid": oid,
                    "args": json.dumps({"order_id": str(oid), "amount_cents": 2000}),
                    "args_hash": refund_1.args_hash,
                    "key": f"{rid2}:refund",
                },
            )


@pytest.mark.parametrize("initial_status", ["executing", "unknown"])
@pytest.mark.parametrize("status_code", [400, 404, 422, 409])
def test_retry_non_2xx_client_errors_record_unknown_and_need_attention(
    app_engine: Engine,
    initial_status: str,
    status_code: int,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=True)
    refund_action, _ = _fetch_actions(app_engine, rid)
    lease = acquire(app_engine, rid, "prev-worker", ttl=30)
    assert lease is not None
    start_execution(app_engine, lease, refund_action.id)
    if initial_status == "unknown":
        finish_execution(app_engine, lease, refund_action.id, "unknown", {"error": "timeout"})
    release(app_engine, lease, "queued")

    calls: list[str] = []
    stub_app = FastAPI()

    @stub_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @stub_app.post("/refunds")
    def refund() -> JSONResponse:
        calls.append("/refunds")
        return JSONResponse(status_code=status_code, content={"detail": f"err-{status_code}"})

    @stub_app.post("/emails")
    def email() -> JSONResponse:
        calls.append("/emails")
        return JSONResponse(status_code=201, content={"status": "succeeded"})

    with _ThreadedUvicorn(stub_app) as server:
        result = asyncio.run(
            process_run(
                rid,
                "retry-worker",
                engine=app_engine,
                payments_url=server.base_url,
                lease_ttl_s=5.0,
                http_timeout_s=2.0,
            )
        )

    assert calls == ["/refunds"]
    assert result == RunProcessResult(
        acquired=True,
        status="failed",
        should_retry=False,
        needs_attention=True,
    )
    refund_after, email_after = _fetch_actions(app_engine, rid)
    assert refund_after.status == "unknown"
    assert email_after.status == "proposed"
    assert _fetch_run(app_engine, rid).status == "failed"
    attention_events = [
        e for e in _fetch_events(app_engine, rid) if e["payload"].get("needs_attention") is True
    ]
    assert len(attention_events) == 1
    assert attention_events[0]["payload"]["status_code"] == status_code


@pytest.mark.parametrize("initial_status", ["executing", "unknown"])
@pytest.mark.parametrize("mode", [500, 502, 503, "timeout"])
def test_retry_timeouts_and_5xx_still_retry(
    app_engine: Engine,
    initial_status: str,
    mode: int | str,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=True)
    refund_action, _ = _fetch_actions(app_engine, rid)
    lease = acquire(app_engine, rid, "prev-worker", ttl=30)
    assert lease is not None
    start_execution(app_engine, lease, refund_action.id)
    if initial_status == "unknown":
        finish_execution(app_engine, lease, refund_action.id, "unknown", {"error": "prev"})
    release(app_engine, lease, "queued")

    stub_app = FastAPI()

    @stub_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @stub_app.post("/refunds")
    async def refund() -> JSONResponse:
        if mode == "timeout":
            await asyncio.sleep(0.5)
            return JSONResponse(status_code=201, content={"status": "succeeded"})
        return JSONResponse(status_code=int(mode), content={"detail": "server-error"})

    with _ThreadedUvicorn(stub_app) as server:
        result = asyncio.run(
            process_run(
                rid,
                "retry-worker",
                engine=app_engine,
                payments_url=server.base_url,
                lease_ttl_s=5.0,
                http_timeout_s=0.1 if mode == "timeout" else 2.0,
            )
        )

    assert result == RunProcessResult(acquired=True, status="queued", should_retry=True)
    refund_after, email_after = _fetch_actions(app_engine, rid)
    assert refund_after.status == "unknown"
    assert email_after.status == "proposed"
    assert _fetch_run(app_engine, rid).status == "queued"
    attention_events = [
        e for e in _fetch_events(app_engine, rid) if e["payload"].get("needs_attention") is True
    ]
    assert attention_events == []


# --- Email gating tests ---


def test_email_not_sent_when_refund_failed_or_unknown_or_absent(
    app_engine: Engine,
    payments_engine: Engine,
) -> None:
    calls: list[str] = []
    mode = {"refund_status": 400}

    stub_app = FastAPI()

    @stub_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @stub_app.post("/refunds")
    def refund() -> JSONResponse:
        calls.append("/refunds")
        return JSONResponse(status_code=mode["refund_status"], content={"detail": "boom"})

    @stub_app.post("/replacements")
    def replacement() -> JSONResponse:
        calls.append("/replacements")
        return JSONResponse(status_code=422, content={"detail": "bad"})

    @stub_app.post("/emails")
    def email() -> JSONResponse:
        calls.append("/emails")
        return JSONResponse(status_code=201, content={"status": "succeeded"})

    with _ThreadedUvicorn(stub_app) as server:
        # Case 1: refund failed (400) -> refund_issued email never sent
        _, _, r_fail = _prepare_refund_and_email_run(app_engine, include_email=True)
        res_fail = asyncio.run(
            process_run(r_fail, "w", engine=app_engine, payments_url=server.base_url)
        )
        assert res_fail.status == "failed"
        assert calls == ["/refunds"]

        # Case 2: refund unknown (500) -> refund_issued email never sent
        calls.clear()
        mode["refund_status"] = 500
        _, _, r_unk = _prepare_refund_and_email_run(app_engine, include_email=True)
        res_unk = asyncio.run(
            process_run(r_unk, "w", engine=app_engine, payments_url=server.base_url)
        )
        assert res_unk.status == "queued"
        assert res_unk.should_retry is True
        assert calls == ["/refunds"]

        # Case 3: replacement failed (422) -> replacement_sent email never sent
        calls.clear()
        _, oid, r_rep = _create_customer_order_run(app_engine, price_cents=2000)
        l_rep = acquire(app_engine, r_rep, "setup", ttl=30)
        assert l_rep is not None
        save_action(app_engine, l_rep, "replacement", order_id=oid)
        save_action(app_engine, l_rep, "email", order_id=oid, template="replacement_sent")
        release(app_engine, l_rep, "queued")
        res_rep = asyncio.run(
            process_run(r_rep, "w", engine=app_engine, payments_url=server.base_url)
        )
        assert res_rep.status == "failed"
        assert calls == ["/replacements"]

        # Case 4: email(refund_issued) alone without a refund action -> never sent, fails
        calls.clear()
        _, oid2, r_only_email = _create_customer_order_run(app_engine, price_cents=2000)
        l_only = acquire(app_engine, r_only_email, "setup", ttl=30)
        assert l_only is not None
        save_action(app_engine, l_only, "email", order_id=oid2, template="refund_issued")
        release(app_engine, l_only, "queued")
        res_only = asyncio.run(
            process_run(r_only_email, "w", engine=app_engine, payments_url=server.base_url)
        )
        assert res_only.status == "failed"
        assert calls == []
        assert _fetch_actions(app_engine, r_only_email)[0].status == "proposed"
        assert _fetch_events(app_engine, r_only_email)[-1]["type"] == "run.failed"

    assert _fetch_operations(payments_engine) == []


# --- Concurrency, renewal, fencing, and non-blocking event loop tests ---


def test_two_workers_on_one_run_make_one_payment_call(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=True)
    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={
                "mode": "delay_before_commit",
                "operation": "refund",
                "times": 1,
                "delay_ms": 250,
            },
        )
        assert resp.status_code == 201

    async def _run_both() -> tuple[RunProcessResult, RunProcessResult]:
        r1, r2 = await asyncio.gather(
            process_run(
                rid,
                "worker-a",
                engine=app_engine,
                payments_url=payments_server_url,
                lease_ttl_s=5.0,
                http_timeout_s=2.0,
            ),
            process_run(
                rid,
                "worker-b",
                engine=app_engine,
                payments_url=payments_server_url,
                lease_ttl_s=5.0,
                http_timeout_s=2.0,
            ),
        )
        return r1, r2

    res1, res2 = asyncio.run(_run_both())
    acquired = [r for r in (res1, res2) if r.acquired]
    skipped = [r for r in (res1, res2) if not r.acquired]
    assert len(acquired) == 1
    assert len(skipped) == 1
    assert acquired[0].status == "completed"

    ops = _fetch_operations(payments_engine)
    assert [op.type for op in ops] == ["refund", "email"]


def test_call_longer_than_ttl_keeps_lease_through_renewal_and_no_open_tx(
    app_engine: Engine,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=False)
    entered = threading.Event()
    idle_in_tx_count: list[int] = []

    stream_app = FastAPI()

    @stream_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @stream_app.post("/refunds")
    async def slow_refund() -> StreamingResponse:
        entered.set()

        async def _chunks() -> Any:
            payload = json.dumps({"status": "succeeded", "id": "stream-op"})
            yield payload[:10].encode()
            await asyncio.sleep(0.35)
            yield payload[10:25].encode()
            await asyncio.sleep(0.35)
            yield payload[25:].encode()
            await asyncio.sleep(0.25)

        return StreamingResponse(_chunks(), status_code=201, media_type="application/json")

    with _ThreadedUvicorn(stream_app) as server:

        async def _scenario() -> tuple[RunProcessResult, Any, list[float]]:
            ticks: list[float] = []
            task = asyncio.create_task(
                process_run(
                    rid,
                    "worker-renew",
                    engine=app_engine,
                    payments_url=server.base_url,
                    lease_ttl_s=0.6,
                    http_timeout_s=0.55,
                    renew_interval_s=0.15,
                )
            )
            while not entered.is_set() and not task.done():
                await asyncio.sleep(0.01)
            assert entered.is_set()

            with app_engine.connect() as conn:
                idle_in_tx = conn.execute(
                    text(
                        """
                        SELECT count(*)
                        FROM pg_stat_activity
                        WHERE datname = current_database()
                          AND state = 'idle in transaction'
                        """
                    )
                ).scalar_one()
                idle_in_tx_count.append(int(idle_in_tx))

            # Keep polling event loop ticks and wait past the initial 0.6s TTL.
            t0 = time.monotonic()
            while time.monotonic() - t0 < 0.75:
                ticks.append(time.monotonic())
                await asyncio.sleep(0.05)

            # Initial TTL (0.6s) has elapsed; background renewal must keep the lease locked.
            intruder = await asyncio.to_thread(acquire, app_engine, rid, "intruder", 10.0)
            result = await task
            return result, intruder, ticks

        result, intruder, ticks = asyncio.run(_scenario())

    assert idle_in_tx_count == [0]
    assert intruder is None
    assert len(ticks) >= 10
    assert result == RunProcessResult(acquired=True, status="completed")
    assert _fetch_run(app_engine, rid).status == "completed"
    assert _fetch_actions(app_engine, rid)[0].status == "succeeded"


def test_worker_losing_lease_during_call_writes_nothing(app_engine: Engine) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=True)
    request_entered = threading.Event()
    allow_response = threading.Event()
    renewal_detected_stale = threading.Event()

    real_renew = executor.renew

    def tracked_renew(*args: Any, **kwargs: Any) -> Any:
        try:
            return real_renew(*args, **kwargs)
        except Exception:
            renewal_detected_stale.set()
            raise

    hold_app = FastAPI()

    @hold_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok"}

    @hold_app.post("/refunds")
    async def hold_refund() -> JSONResponse:
        request_entered.set()
        await asyncio.to_thread(allow_response.wait, 10.0)
        return JSONResponse(status_code=201, content={"status": "succeeded"})

    with _ThreadedUvicorn(hold_app) as server:
        old_renew = executor.renew
        executor.renew = tracked_renew  # type: ignore[assignment]
        try:

            async def _scenario() -> tuple[RunProcessResult, Any, list[Any], list[dict[str, Any]]]:
                task = asyncio.create_task(
                    process_run(
                        rid,
                        "worker-stale",
                        engine=app_engine,
                        payments_url=server.base_url,
                        lease_ttl_s=1.0,
                        http_timeout_s=0.9,
                        renew_interval_s=0.1,
                    )
                )
                while not request_entered.is_set() and not task.done():
                    await asyncio.sleep(0.01)
                assert request_entered.is_set()

                # Force lease expiry and take over with worker-2.
                with app_engine.begin() as conn:
                    conn.execute(
                        text(
                            "UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 s' "
                            "WHERE id = :rid"
                        ),
                        {"rid": rid},
                    )
                new_lease = await asyncio.to_thread(acquire, app_engine, rid, "worker-2", 30.0)
                assert new_lease is not None
                assert new_lease.token == 3

                while not renewal_detected_stale.is_set():
                    await asyncio.sleep(0.01)

                snap_run = _fetch_run(app_engine, rid)
                snap_actions = _fetch_actions(app_engine, rid)
                snap_events = _fetch_events(app_engine, rid)

                allow_response.set()
                res = await task
                return res, snap_run, snap_actions, snap_events

            result, snap_run, snap_actions, snap_events = asyncio.run(_scenario())
        finally:
            executor.renew = old_renew  # type: ignore[assignment]

    assert result == RunProcessResult(acquired=True, stale_lease=True)
    assert _fetch_run(app_engine, rid) == snap_run
    assert _fetch_actions(app_engine, rid) == snap_actions
    assert _fetch_events(app_engine, rid) == snap_events
    assert _fetch_run(app_engine, rid).lease_owner == "worker-2"
    assert _fetch_run(app_engine, rid).fencing_token == 3
    assert _fetch_actions(app_engine, rid)[0].status == "executing"


def test_worker_job_raises_retry_with_expected_delay_on_error_after_commit(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
) -> None:
    _, _, rid = _prepare_refund_and_email_run(app_engine, amount_cents=2000, include_email=False)
    with httpx.Client(timeout=5.0) as client:
        assert (
            client.post(
                f"{payments_server_url}/admin/faults",
                json={
                    "mode": "error_after_commit",
                    "operation": "refund",
                    "times": 1,
                    "delay_ms": 0,
                },
            ).status_code
            == 201
        )

    ctx = {
        "engine": app_engine,
        "payments_url": payments_server_url,
        "job_id": job_id_for_run(rid),
        "job_try": 1,
    }
    with pytest.raises(Retry) as exc_info:
        asyncio.run(process_run_job(ctx, str(rid)))
    assert exc_info.value.defer_score == 5000

    ctx["job_try"] = 2
    asyncio.run(process_run_job(ctx, str(rid)))
    assert _fetch_run(app_engine, rid).status == "completed"
    ops = _fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].idempotency_key == _fetch_actions(app_engine, rid)[0].idempotency_key


# --- End-to-end real ARQ worker + Redis + devtools + payments subprocess ---


def test_e2e_real_arq_worker_redis_devtools_and_no_kept_result(
    app_engine: Engine,
    app_db_url_raw: str,
    payments_engine: Engine,
    payments_server_url: str,
    redis_url: str,
) -> None:
    seed.seed(app_engine)

    worker_env = os.environ.copy()
    worker_env["DATABASE_URL"] = app_db_url_raw
    worker_env["PAYMENTS_URL"] = payments_server_url
    worker_env["REDIS_URL"] = redis_url

    worker_proc = subprocess.Popen(
        [sys.executable, "-m", "arq", "saferun.worker.WorkerSettings"],
        cwd=str(REPO_ROOT),
        env=worker_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        # Wait for the worker health-check sentinel key in Redis.
        async def _wait_worker_health() -> None:
            pool = await create_pool(get_redis_settings(redis_url))
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    if worker_proc.poll() is not None:
                        _, stderr = worker_proc.communicate(timeout=2)
                        raise RuntimeError(f"arq worker exited early: {stderr}")
                    if await pool.get(WorkerSettings.health_check_key):
                        return
                    await asyncio.sleep(0.1)
                raise RuntimeError("ARQ worker health check key did not appear in Redis")
            finally:
                await pool.aclose()

        asyncio.run(_wait_worker_health())

        check = subprocess.run(
            [sys.executable, "-m", "arq", "saferun.worker.WorkerSettings", "--check"],
            cwd=str(REPO_ROOT),
            env=worker_env,
            capture_output=True,
            text=True,
            timeout=10,
        )
        assert check.returncode == 0, check.stderr

        # Enqueue small-refund through devtools CLI.
        cli = subprocess.run(
            [sys.executable, "-m", "saferun.devtools", "small-refund"],
            cwd=str(REPO_ROOT),
            env=worker_env,
            capture_output=True,
            text=True,
            timeout=15,
            check=True,
        )
        small_run_id = uuid.UUID(cli.stdout.strip())

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if _fetch_run(app_engine, small_run_id).status == "completed":
                break
            time.sleep(0.1)
        assert _fetch_run(app_engine, small_run_id).status == "completed"

        small_actions = _fetch_actions(app_engine, small_run_id)
        assert [(a.type, a.status) for a in small_actions] == [
            ("refund", "succeeded"),
            ("email", "succeeded"),
        ]
        ops = _fetch_operations(payments_engine)
        assert [(op.type, op.amount_cents, op.template) for op in ops] == [
            ("refund", 2000, None),
            ("email", None, "refund_issued"),
        ]

        # Verify no kept result blocks a later requeue with the same job id.
        async def _verify_requeue_allowed() -> None:
            pool = await create_pool(get_redis_settings(redis_url))
            try:
                jid = job_id_for_run(small_run_id)
                assert await pool.get(f"arq:result:{jid}") is None
                requeued = await enqueue_run(pool, small_run_id)
                assert requeued is not None
                assert requeued.job_id == jid
                # Give worker a moment to pick it up as a no-op (run is completed).
                await asyncio.sleep(0.8)
                assert await pool.get(f"arq:result:{jid}") is None
            finally:
                await pool.aclose()

        asyncio.run(_verify_requeue_allowed())

        # Also run big-refund (5001) -> ends waiting_approval with no extra payment row.
        big_run_id = create_scenario_run(app_engine, "big-refund")

        async def _enqueue_big() -> None:
            pool = await create_pool(get_redis_settings(redis_url))
            try:
                job = await enqueue_run(pool, big_run_id)
                assert job is not None
            finally:
                await pool.aclose()

        asyncio.run(_enqueue_big())

        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if _fetch_run(app_engine, big_run_id).status == "waiting_approval":
                break
            time.sleep(0.1)
        assert _fetch_run(app_engine, big_run_id).status == "waiting_approval"
        big_actions = _fetch_actions(app_engine, big_run_id)
        assert [(a.type, a.status, a.amount_cents) for a in big_actions] == [
            ("refund", "awaiting_approval", 5001)
        ]
        assert len(_fetch_operations(payments_engine)) == 2
    finally:
        _stop_process(worker_proc)
