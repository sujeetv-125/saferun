import asyncio
import contextlib
import logging
import os
import pathlib
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from alembic.config import Config
from arq.connections import ArqRedis, create_pool
from arq.constants import (
    in_progress_key_prefix,
    job_key_prefix,
    result_key_prefix,
    retry_key_prefix,
)
from arq.jobs import Job
from arq.worker import Worker, func
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import OperationalError

from alembic import command
from saferun import worker as worker_mod
from saferun.leases import acquire, release
from saferun.ledger import save_action, start_execution
from saferun.reconciler import (
    DEFAULT_RECONCILE_INTERVAL_SECONDS,
    DEFAULT_RECONCILE_STALE_SECONDS,
    get_reconcile_config,
    reconcile_loop,
    reconcile_once,
)
from saferun.worker import (
    JOB_NAME,
    enqueue_run,
    get_redis_settings,
    job_id_for_run,
    process_run_job,
    shutdown,
    startup,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
ALEMBIC_INI = REPO_ROOT / "alembic.ini"
ALEMBIC_PAYMENTS_INI = REPO_ROOT / "alembic_payments.ini"
APP_TEST_DB_NAME = "saferun_test"
PAYMENTS_TEST_DB_NAME = "payments_test"
DEFAULT_TEST_REDIS_URL = "redis://127.0.0.1:6379/15"
QUEUE_KEY = "arq:queue"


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


def _wait_for_http_health(url: str, proc: subprocess.Popen[str]) -> None:
    deadline = time.monotonic() + 10.0
    with httpx.Client(timeout=1.0) as probe:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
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


def _create_run(
    engine: Engine,
    *,
    status: str = "queued",
    price_cents: int = 2000,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Cust')"),
            {"id": cid, "email": f"{cid}@example.com"},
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
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, :status)"),
            {"id": rid, "tid": tid, "status": status},
        )
    return cid, oid, rid


def _prepare_refund_run(
    engine: Engine,
    *,
    amount_cents: int = 2000,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    cid, oid, rid = _create_run(engine, status="queued", price_cents=amount_cents)
    lease = acquire(engine, rid, "setup", ttl=30)
    assert lease is not None
    save_action(engine, lease, "refund", order_id=oid, amount_cents=amount_cents)
    release(engine, lease, "queued")
    return cid, oid, rid


def _set_run_times(
    engine: Engine,
    run_id: uuid.UUID,
    *,
    updated_ago_s: float,
    lease_owner: str | None = None,
    lease_offset_s: float | None = None,
) -> None:
    with engine.begin() as conn:
        if lease_offset_s is None:
            conn.execute(
                text(
                    """
                    UPDATE runs
                    SET updated_at = clock_timestamp() - make_interval(secs => :updated_ago_s),
                        lease_owner = :lease_owner,
                        lease_expires_at = NULL
                    WHERE id = :run_id
                    """
                ),
                {
                    "run_id": run_id,
                    "updated_ago_s": updated_ago_s,
                    "lease_owner": lease_owner,
                },
            )
        else:
            conn.execute(
                text(
                    """
                    UPDATE runs
                    SET updated_at = clock_timestamp() - make_interval(secs => :updated_ago_s),
                        lease_owner = :lease_owner,
                        lease_expires_at = clock_timestamp()
                            + make_interval(secs => :lease_offset_s)
                    WHERE id = :run_id
                    """
                ),
                {
                    "run_id": run_id,
                    "updated_ago_s": updated_ago_s,
                    "lease_owner": lease_owner,
                    "lease_offset_s": lease_offset_s,
                },
            )


def _fetch_run(engine: Engine, run_id: uuid.UUID) -> Any:
    with engine.connect() as conn:
        return conn.execute(
            text(
                """
                SELECT id, status, lease_owner, lease_expires_at, fencing_token, updated_at
                FROM runs
                WHERE id = :run_id
                """
            ),
            {"run_id": run_id},
        ).one()


def _snapshot_runs_and_actions(
    engine: Engine,
) -> tuple[list[tuple[Any, ...]], list[tuple[Any, ...]]]:
    with engine.connect() as conn:
        runs = [
            tuple(row)
            for row in conn.execute(
                text(
                    """
                    SELECT id, ticket_id, status, lease_owner, lease_expires_at,
                           fencing_token, created_at, updated_at
                    FROM runs
                    ORDER BY id
                    """
                )
            ).all()
        ]
        actions = [
            tuple(row)
            for row in conn.execute(
                text(
                    """
                    SELECT id, run_id, type, status, idempotency_key, result, created_at, updated_at
                    FROM actions
                    ORDER BY id
                    """
                )
            ).all()
        ]
    return runs, actions


def _fetch_actions(engine: Engine, run_id: uuid.UUID) -> list[Any]:
    with engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, type, status, amount_cents, args, idempotency_key, result
                    FROM actions
                    WHERE run_id = :run_id
                    ORDER BY created_at, id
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
                    SELECT idempotency_key, type, order_id, amount_cents, response
                    FROM operations
                    ORDER BY created_at ASC, id ASC
                    """
                )
            ).all()
        )


# --- Unit tests ---


def test_reconcile_config_defaults_and_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("RECONCILE_STALE_SECONDS", raising=False)
    monkeypatch.delenv("RECONCILE_INTERVAL_SECONDS", raising=False)
    assert get_reconcile_config() == (
        DEFAULT_RECONCILE_STALE_SECONDS,
        DEFAULT_RECONCILE_INTERVAL_SECONDS,
    )
    assert DEFAULT_RECONCILE_STALE_SECONDS == 60.0
    assert DEFAULT_RECONCILE_INTERVAL_SECONDS == 15.0

    monkeypatch.setenv("RECONCILE_STALE_SECONDS", "25")
    monkeypatch.setenv("RECONCILE_INTERVAL_SECONDS", "7.5")
    assert get_reconcile_config() == (25.0, 7.5)

    monkeypatch.setenv("RECONCILE_STALE_SECONDS", "0")
    with pytest.raises(ValueError, match="RECONCILE_STALE_SECONDS"):
        get_reconcile_config()

    monkeypatch.setenv("RECONCILE_STALE_SECONDS", "nan")
    with pytest.raises(ValueError, match="RECONCILE_STALE_SECONDS"):
        get_reconcile_config()


# --- Real PostgreSQL + Redis integration tests ---


def test_selection_states_time_limits_ordering_batch_limit_and_read_only(
    app_engine: Engine,
    redis_url: str,
) -> None:
    # Selectable runs (oldest updated_at first: queued_oldest -> queued_stale -> running_expired).
    _, _, queued_oldest = _create_run(app_engine, status="queued")
    _set_run_times(app_engine, queued_oldest, updated_ago_s=120)

    _, _, queued_stale = _create_run(app_engine, status="queued")
    _set_run_times(app_engine, queued_stale, updated_ago_s=61)

    _, oid_exp, running_expired = _create_run(app_engine, status="queued")
    exp_lease = acquire(app_engine, running_expired, "crashed-worker", ttl=30)
    assert exp_lease is not None
    exp_action = save_action(app_engine, exp_lease, "refund", order_id=oid_exp, amount_cents=2000)
    start_execution(app_engine, exp_lease, exp_action.id)
    _set_run_times(
        app_engine,
        running_expired,
        updated_ago_s=31,
        lease_owner="crashed-worker",
        lease_offset_s=-1,
    )

    # Non-selectable runs around both time limits and all forbidden states.
    _, _, queued_fresh = _create_run(app_engine, status="queued")
    _set_run_times(app_engine, queued_fresh, updated_ago_s=58)

    _, _, running_unexpired = _create_run(app_engine, status="running")
    _set_run_times(
        app_engine,
        running_unexpired,
        updated_ago_s=120,
        lease_owner="alive-worker",
        lease_offset_s=5,
    )

    _, _, running_null_lease = _create_run(app_engine, status="running")
    _set_run_times(
        app_engine,
        running_null_lease,
        updated_ago_s=120,
        lease_owner=None,
        lease_offset_s=None,
    )

    forbidden_runs: list[uuid.UUID] = []
    for forbidden_status in ("waiting_approval", "completed", "failed", "rejected"):
        _, _, frid = _create_run(app_engine, status=forbidden_status)
        _set_run_times(
            app_engine,
            frid,
            updated_ago_s=3600,
            lease_owner="old-owner",
            lease_offset_s=-60,
        )
        forbidden_runs.append(frid)

    before_snapshot = _snapshot_runs_and_actions(app_engine)

    async def _run() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            first = await reconcile_once(app_engine, pool, batch_limit=2)
            assert first.selected == (queued_oldest, queued_stale)
            assert first.enqueued == (queued_oldest, queued_stale)

            second = await reconcile_once(app_engine, pool, batch_limit=10)
            assert second.selected == (queued_oldest, queued_stale, running_expired)
            assert second.enqueued == (running_expired,)

            queued_ids = {
                raw.decode() if isinstance(raw, bytes) else raw
                for raw in await pool.zrange(QUEUE_KEY, 0, -1)
            }
            assert queued_ids == {
                job_id_for_run(queued_oldest),
                job_id_for_run(queued_stale),
                job_id_for_run(running_expired),
            }
            for excluded in (
                queued_fresh,
                running_unexpired,
                running_null_lease,
                *forbidden_runs,
            ):
                assert job_id_for_run(excluded) not in queued_ids
        finally:
            await pool.aclose()

    asyncio.run(_run())

    # Reconciler never modifies runs or actions.
    assert _snapshot_runs_and_actions(app_engine) == before_snapshot

    # Custom stale_seconds time limit is respected around its boundary too.
    _, _, custom_stale = _create_run(app_engine, status="queued")
    _set_run_times(app_engine, custom_stale, updated_ago_s=11)
    _, _, custom_fresh = _create_run(app_engine, status="queued")
    _set_run_times(app_engine, custom_fresh, updated_ago_s=8)

    async def _run_custom() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            res = await reconcile_once(app_engine, pool, stale_seconds=10, batch_limit=10)
            assert custom_stale in res.selected
            assert custom_fresh not in res.selected
        finally:
            await pool.aclose()

    asyncio.run(_run_custom())


def test_flushdb_requeues_queued_run_and_completes_with_one_payment_row(
    app_engine: Engine,
    app_db_url_raw: str,
    payments_engine: Engine,
    payments_server_url: str,
    redis_url: str,
) -> None:
    _, _, rid = _prepare_refund_run(app_engine, amount_cents=2000)

    async def _enqueue_then_flush() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            job = await enqueue_run(pool, rid)
            assert job is not None
            await pool.flushdb()
            assert await pool.zcard(QUEUE_KEY) == 0
            assert await pool.get(job_key_prefix + job_id_for_run(rid)) is None
        finally:
            await pool.aclose()

    asyncio.run(_enqueue_then_flush())
    _set_run_times(app_engine, rid, updated_ago_s=61)

    worker_env = os.environ.copy()
    worker_env["DATABASE_URL"] = app_db_url_raw
    worker_env["PAYMENTS_URL"] = payments_server_url
    worker_env["REDIS_URL"] = redis_url
    worker_env["RECONCILE_INTERVAL_SECONDS"] = "1"

    worker_proc = subprocess.Popen(
        [sys.executable, "-m", "arq", "saferun.worker.WorkerSettings"],
        cwd=str(REPO_ROOT),
        env=worker_env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if worker_proc.poll() is not None:
                _, stderr = worker_proc.communicate(timeout=2)
                raise RuntimeError(f"arq worker exited early: {stderr}")
            if _fetch_run(app_engine, rid).status == "completed":
                break
            time.sleep(0.1)
        assert _fetch_run(app_engine, rid).status == "completed"
    finally:
        _stop_process(worker_proc)

    actions = _fetch_actions(app_engine, rid)
    assert len(actions) == 1
    assert actions[0].status == "succeeded"
    ops = _fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].type == "refund"
    assert ops[0].amount_cents == 2000
    assert ops[0].idempotency_key == actions[0].idempotency_key


def test_existing_job_is_not_duplicated(app_engine: Engine, redis_url: str) -> None:
    _, _, rid = _prepare_refund_run(app_engine, amount_cents=1500)
    _set_run_times(app_engine, rid, updated_ago_s=61)
    jid = job_id_for_run(rid)

    async def _run() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            job = await enqueue_run(pool, rid)
            assert job is not None
            before_count = await pool.zcard(QUEUE_KEY)
            before_score = await pool.zscore(QUEUE_KEY, jid)
            before_payload = await pool.get(job_key_prefix + jid)
            assert before_count == 1
            assert before_score is not None
            assert before_payload is not None

            for _ in range(2):
                res = await reconcile_once(app_engine, pool)
                assert res.selected == (rid,)
                assert res.enqueued == ()

            assert await pool.zcard(QUEUE_KEY) == 1
            assert await pool.zscore(QUEUE_KEY, jid) == before_score
            assert await pool.get(job_key_prefix + jid) == before_payload
        finally:
            await pool.aclose()

    asyncio.run(_run())


def test_two_reconcilers_at_once_cause_one_payment_call(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
    redis_url: str,
) -> None:
    _, _, rid = _prepare_refund_run(app_engine, amount_cents=2200)
    _set_run_times(app_engine, rid, updated_ago_s=61)

    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={
                "mode": "delay_before_commit",
                "operation": "refund",
                "times": 1,
                "delay_ms": 200,
            },
        )
        assert resp.status_code == 201

    async def _run() -> None:
        settings = get_redis_settings(redis_url)
        pool_a = await create_pool(settings)
        pool_b = await create_pool(settings)
        worker_a = Worker(
            functions=[func(process_run_job, name=JOB_NAME, keep_result=0, max_tries=10)],
            redis_pool=pool_a,
            ctx={"engine": app_engine, "payments_url": payments_server_url},
            keep_result=0,
            max_tries=10,
            poll_delay=0.05,
            handle_signals=False,
        )
        worker_b = Worker(
            functions=[func(process_run_job, name=JOB_NAME, keep_result=0, max_tries=10)],
            redis_pool=pool_b,
            ctx={"engine": app_engine, "payments_url": payments_server_url},
            keep_result=0,
            max_tries=10,
            poll_delay=0.05,
            handle_signals=False,
        )
        try:
            res_a, res_b = await asyncio.gather(
                reconcile_once(app_engine, pool_a),
                reconcile_once(app_engine, pool_b),
            )
            assert res_a.selected == (rid,)
            assert res_b.selected == (rid,)
            assert len(res_a.enqueued) + len(res_b.enqueued) == 1
            assert await pool_a.zcard(QUEUE_KEY) == 1

            task_a = asyncio.create_task(worker_a.main())
            task_b = asyncio.create_task(worker_b.main())
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    if _fetch_run(app_engine, rid).status == "completed":
                        break
                    await asyncio.sleep(0.05)
                assert _fetch_run(app_engine, rid).status == "completed"
            finally:
                task_a.cancel()
                task_b.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task_a
                with contextlib.suppress(asyncio.CancelledError):
                    await task_b
                await worker_a.close()
                await worker_b.close()
        finally:
            await pool_a.aclose()
            await pool_b.aclose()

    asyncio.run(_run())

    actions = _fetch_actions(app_engine, rid)
    assert len(actions) == 1
    assert actions[0].status == "succeeded"
    ops = _fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].idempotency_key == actions[0].idempotency_key
    started_events = [
        e for e in _fetch_events(app_engine, rid) if e["type"] == "action.execution_started"
    ]
    assert len(started_events) == 1


def test_expired_running_run_with_executing_action_finishes_with_same_key(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
    redis_url: str,
) -> None:
    _, oid, rid = _create_run(app_engine, status="queued", price_cents=3000)
    crashed_lease = acquire(app_engine, rid, "crashed-worker", ttl=30)
    assert crashed_lease is not None
    action = save_action(app_engine, crashed_lease, "refund", order_id=oid, amount_cents=3000)
    ticket = start_execution(app_engine, crashed_lease, action.id)

    # Simulate the crashed worker having committed the payment before dying mid-execution.
    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/refunds",
            json=ticket.args,
            headers={"Idempotency-Key": ticket.idempotency_key},
        )
        assert resp.status_code == 201

    _set_run_times(
        app_engine,
        rid,
        updated_ago_s=31,
        lease_owner="crashed-worker",
        lease_offset_s=-1,
    )
    before_snapshot = _snapshot_runs_and_actions(app_engine)

    async def _run() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            res = await reconcile_once(app_engine, pool)
            assert res.selected == (rid,)
            assert res.enqueued == (rid,)

            # Reconciler only reads Postgres and enqueues; run/action stay unchanged.
            assert _snapshot_runs_and_actions(app_engine) == before_snapshot
            assert _fetch_run(app_engine, rid).status == "running"
            assert _fetch_actions(app_engine, rid)[0].status == "executing"

            worker = Worker(
                functions=[func(process_run_job, name=JOB_NAME, keep_result=0, max_tries=10)],
                redis_pool=pool,
                ctx={"engine": app_engine, "payments_url": payments_server_url},
                keep_result=0,
                max_tries=10,
                poll_delay=0.05,
                handle_signals=False,
            )
            task = asyncio.create_task(worker.main())
            try:
                deadline = time.monotonic() + 10.0
                while time.monotonic() < deadline:
                    if _fetch_run(app_engine, rid).status == "completed":
                        break
                    await asyncio.sleep(0.05)
                assert _fetch_run(app_engine, rid).status == "completed"
            finally:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                await worker.close()
        finally:
            await pool.aclose()

    asyncio.run(_run())

    run_row = _fetch_run(app_engine, rid)
    assert run_row.status == "completed"
    assert run_row.fencing_token == 2
    assert run_row.lease_owner is None

    actions = _fetch_actions(app_engine, rid)
    assert len(actions) == 1
    assert actions[0].status == "succeeded"
    assert actions[0].idempotency_key == ticket.idempotency_key

    ops = _fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].idempotency_key == ticket.idempotency_key


def test_run_that_exhausted_arq_tries_is_picked_up_again(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server_url: str,
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(worker_mod, "retry_delay_seconds", lambda _attempt: 0)
    _, _, rid = _prepare_refund_run(app_engine, amount_cents=1800)
    original_key = _fetch_actions(app_engine, rid)[0].idempotency_key
    jid = job_id_for_run(rid)

    with httpx.Client(timeout=5.0) as client:
        resp = client.post(
            f"{payments_server_url}/admin/faults",
            json={
                "mode": "error_before_commit",
                "operation": "refund",
                "times": 2,
                "delay_ms": 0,
            },
        )
        assert resp.status_code == 201

    async def _run() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        worker = Worker(
            functions=[func(process_run_job, name=JOB_NAME, keep_result=0, max_tries=2)],
            redis_pool=pool,
            ctx={"engine": app_engine, "payments_url": payments_server_url},
            keep_result=0,
            max_tries=2,
            poll_delay=0.05,
            handle_signals=False,
        )
        task = asyncio.create_task(worker.main())
        try:
            job = await enqueue_run(pool, rid)
            assert job is not None

            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                if (
                    await pool.get(job_key_prefix + jid) is None
                    and await pool.get(retry_key_prefix + jid) is None
                    and await pool.get(in_progress_key_prefix + jid) is None
                    and await pool.get(result_key_prefix + jid) is None
                    and await pool.zscore(QUEUE_KEY, jid) is None
                ):
                    break
                await asyncio.sleep(0.05)

            assert await pool.get(job_key_prefix + jid) is None
            assert await pool.get(result_key_prefix + jid) is None
            assert await pool.zscore(QUEUE_KEY, jid) is None
            assert _fetch_run(app_engine, rid).status == "queued"
            assert _fetch_actions(app_engine, rid)[0].status == "unknown"
            assert _fetch_operations(payments_engine) == []

            started_before = [
                e for e in _fetch_events(app_engine, rid) if e["type"] == "action.execution_started"
            ]
            assert len(started_before) == 2

            # Once stale in PostgreSQL, the reconciler picks it up again.
            _set_run_times(app_engine, rid, updated_ago_s=61)
            res = await reconcile_once(app_engine, pool)
            assert res.selected == (rid,)
            assert res.enqueued == (rid,)

            deadline = time.monotonic() + 10.0
            while time.monotonic() < deadline:
                if _fetch_run(app_engine, rid).status == "completed":
                    break
                await asyncio.sleep(0.05)
            assert _fetch_run(app_engine, rid).status == "completed"
        finally:
            task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await task
            await worker.close()
            await pool.aclose()

    asyncio.run(_run())

    actions = _fetch_actions(app_engine, rid)
    assert len(actions) == 1
    assert actions[0].status == "succeeded"
    assert actions[0].idempotency_key == original_key
    ops = _fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].idempotency_key == original_key


def test_reconcile_loop_survives_enqueue_error_and_works_next_pass(
    app_engine: Engine,
    redis_url: str,
    caplog: pytest.LogCaptureFixture,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # alembic/env.py calls fileConfig(..., disable_existing_loggers=True) during module setup.
    monkeypatch.setattr(logging.getLogger("saferun.reconciler"), "disabled", False)
    _, _, rid = _prepare_refund_run(app_engine, amount_cents=1200)
    _set_run_times(app_engine, rid, updated_ago_s=61)
    attempts = 0
    succeeded = asyncio.Event()

    async def flaky_enqueue(redis: ArqRedis, run_id: uuid.UUID) -> Job | None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise ConnectionError("redis temporarily down")
        job = await enqueue_run(redis, run_id)
        succeeded.set()
        return job

    async def _run() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        loop_task = asyncio.create_task(
            reconcile_loop(
                app_engine,
                pool,
                stale_seconds=60,
                interval_seconds=0.05,
                enqueue_fn=flaky_enqueue,
            )
        )
        try:
            await asyncio.wait_for(succeeded.wait(), timeout=5.0)
            assert await pool.zscore(QUEUE_KEY, job_id_for_run(rid)) is not None
        finally:
            loop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await loop_task
            await pool.aclose()

    with caplog.at_level(logging.ERROR):
        asyncio.run(_run())

    assert attempts >= 2
    assert "redis temporarily down" in caplog.text


def test_worker_startup_runs_reconciler_immediately_and_shutdown_cancels_it(
    app_engine: Engine,
    redis_url: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("RECONCILE_STALE_SECONDS", "60")
    monkeypatch.setenv("RECONCILE_INTERVAL_SECONDS", "3600")
    _, _, rid = _prepare_refund_run(app_engine, amount_cents=1100)
    _set_run_times(app_engine, rid, updated_ago_s=61)

    async def _run() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        ctx: dict[str, Any] = {"engine": app_engine, "redis": pool}
        try:
            await startup(ctx)
            task = ctx.get("reconciler_task")
            assert isinstance(task, asyncio.Task)

            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if await pool.zscore(QUEUE_KEY, job_id_for_run(rid)) is not None:
                    break
                await asyncio.sleep(0.02)
            assert await pool.zscore(QUEUE_KEY, job_id_for_run(rid)) is not None

            await shutdown(ctx)
            assert "reconciler_task" not in ctx
            assert task.done()
            assert task.cancelled()
        finally:
            await pool.aclose()

    asyncio.run(_run())
