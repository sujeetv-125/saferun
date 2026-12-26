"""Reusable crash-recovery test harness for real ARQ workers, Postgres, Redis, and payments."""

from __future__ import annotations

import asyncio
import os
import pathlib
import signal
import socket
import subprocess
import sys
import tempfile
import time
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from typing import IO, Any, Literal

import httpx
from alembic.config import Config
from arq.connections import create_pool
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import OperationalError

from alembic import command
from saferun.leases import acquire, release
from saferun.ledger import save_action
from saferun.worker import HEALTH_CHECK_KEY, enqueue_run, get_redis_settings

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent
ALEMBIC_INI = REPO_ROOT / "alembic.ini"
ALEMBIC_PAYMENTS_INI = REPO_ROOT / "alembic_payments.ini"
APP_TEST_DB_NAME = "saferun_test"
PAYMENTS_TEST_DB_NAME = "payments_test"
DEFAULT_TEST_REDIS_URL = "redis://127.0.0.1:6379/15"

# Short timeouts so crash tests run quickly while keeping HTTP < LEASE_TTL < JOB_TIMEOUT.
DEFAULT_LEASE_TTL_S = 1.5
DEFAULT_HTTP_TIMEOUT_S = 0.6
DEFAULT_JOB_TIMEOUT_S = 2.0
DEFAULT_RECONCILE_INTERVAL_S = 1.0
DEFAULT_RECONCILE_STALE_S = 2.0
DEFAULT_HEALTH_TIMEOUT_S = 10.0
DEFAULT_CRASH_WAIT_TIMEOUT_S = 10.0
DEFAULT_RECOVERY_TIMEOUT_S = 30.0

REFUND_EMAIL_CRASH_POINTS: tuple[str, ...] = (
    "after_acquire",
    "after_start:refund",
    "after_response:refund",
    "after_finish:refund",
    "after_start:email",
    "after_response:email",
    "after_finish:email",
    "before_release",
)

REPLACEMENT_EMAIL_CRASH_POINTS: tuple[str, ...] = (
    "after_acquire",
    "after_start:replacement",
    "after_response:replacement",
    "after_finish:replacement",
    "after_start:email",
    "after_response:email",
    "after_finish:email",
    "before_release",
)

AGENT_CRASH_POINTS: tuple[str, ...] = (
    "after_llm",
    "after_plan_saved",
)

AGENT_APPROVAL_CRASH_POINTS: tuple[str, ...] = (
    "after_interrupt_saved",
    "after_resume",
)

Scenario = Literal["refund_email", "replacement_email"]


@dataclass(frozen=True)
class SavedAction:
    id: uuid.UUID
    type: str
    order_id: uuid.UUID | None
    amount_cents: int | None
    args: dict[str, Any]
    args_hash: str
    idempotency_key: str


@dataclass(frozen=True)
class PreparedRun:
    customer_id: uuid.UUID
    order_id: uuid.UUID
    ticket_id: uuid.UUID
    run_id: uuid.UUID
    scenario: Scenario
    actions: tuple[SavedAction, ...]


@dataclass(frozen=True)
class RunSnapshot:
    run: tuple[Any, ...]
    actions: tuple[tuple[Any, ...], ...]
    events: tuple[tuple[Any, ...], ...]
    fencing_token: int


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


def resolve_app_test_db_url() -> str:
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


def resolve_payments_test_db_url() -> str:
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


def resolve_test_redis_url() -> str:
    return os.environ.get("TEST_REDIS_URL", DEFAULT_TEST_REDIS_URL)


def ensure_and_reset_db(test_url: URL, expected_name: str, alembic_ini: pathlib.Path) -> None:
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
        if alembic_ini == ALEMBIC_INI:
            from saferun.checkpoints import setup_checkpoints

            setup_checkpoints(os.environ["DATABASE_URL"])
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


def truncate_app_tables(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                TRUNCATE TABLE
                    checkpoint_writes,
                    checkpoint_blobs,
                    checkpoints,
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


def truncate_payments_tables(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE operations"))


def flush_redis(redis_url: str) -> None:
    async def _flush() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            await pool.flushdb()
        finally:
            await pool.aclose()

    asyncio.run(_flush())


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _read_log_file(log_file: IO[str]) -> str:
    log_file.flush()
    log_file.seek(0)
    return log_file.read()


def stop_process(proc: subprocess.Popen[str], *, timeout_s: float = 5.0) -> None:
    if proc.poll() is not None:
        return
    try:
        # Resume stopped processes (SIGSTOP) so SIGTERM can actually terminate them.
        os.kill(proc.pid, signal.SIGCONT)
    except ProcessLookupError:
        return
    try:
        proc.terminate()
        proc.wait(timeout=timeout_s)
    except ProcessLookupError:
        return
    except subprocess.TimeoutExpired:
        try:
            proc.kill()
            os.kill(proc.pid, signal.SIGCONT)
        except ProcessLookupError:
            return
        proc.wait(timeout=timeout_s)


class ManagedWorker:
    """Real ARQ worker subprocess with temp-file log capture and safe cleanup."""

    def __init__(self, proc: subprocess.Popen[str], log_file: IO[str], name: str) -> None:
        self.proc = proc
        self._log_file = log_file
        self.name = name

    @property
    def pid(self) -> int:
        return self.proc.pid

    def read_logs(self) -> str:
        return _read_log_file(self._log_file)

    def stop(self) -> None:
        try:
            stop_process(self.proc)
        finally:
            self._log_file.close()


class PaymentsServer:
    """Real uvicorn payments subprocess with fault injection enabled."""

    def __init__(self, payments_db_url: str, *, timeout_s: float = DEFAULT_HEALTH_TIMEOUT_S):
        self._payments_db_url = payments_db_url
        self._timeout_s = timeout_s
        self._port = _find_free_port()
        self.base_url = f"http://127.0.0.1:{self._port}"
        self._proc: subprocess.Popen[str] | None = None
        self._log_file: IO[str] | None = None

    def __enter__(self) -> PaymentsServer:
        env = os.environ.copy()
        env["DATABASE_URL"] = self._payments_db_url
        env["FAULTS_ENABLED"] = "true"
        self._log_file = tempfile.TemporaryFile(mode="w+")
        self._proc = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "uvicorn",
                "payments.main:app",
                "--host",
                "127.0.0.1",
                "--port",
                str(self._port),
            ],
            cwd=str(REPO_ROOT),
            env=env,
            stdout=self._log_file,
            stderr=subprocess.STDOUT,
            text=True,
        )
        try:
            deadline = time.monotonic() + self._timeout_s
            with httpx.Client(timeout=1.0) as probe:
                while time.monotonic() < deadline:
                    if self._proc.poll() is not None:
                        logs = _read_log_file(self._log_file)
                        raise RuntimeError(
                            f"payments exited early with {self._proc.returncode}:\n{logs}"
                        )
                    try:
                        if probe.get(f"{self.base_url}/health").status_code == 200:
                            return self
                    except httpx.HTTPError:
                        time.sleep(0.05)
            logs = _read_log_file(self._log_file)
            raise TimeoutError(f"payments {self.base_url}/health timed out:\n{logs}")
        except BaseException:
            self.__exit__(None, None, None)
            raise

    def __exit__(self, *_: Any) -> None:
        if self._proc is not None:
            stop_process(self._proc)
            self._proc = None
        if self._log_file is not None:
            self._log_file.close()
            self._log_file = None

    def add_fault(
        self,
        *,
        mode: str,
        operation: str,
        times: int = 1,
        delay_ms: int = 0,
    ) -> None:
        with httpx.Client(timeout=5.0) as client:
            resp = client.post(
                f"{self.base_url}/admin/faults",
                json={
                    "mode": mode,
                    "operation": operation,
                    "times": times,
                    "delay_ms": delay_ms,
                },
            )
            assert resp.status_code == 201, resp.text

    def clear_faults(self) -> None:
        with httpx.Client(timeout=5.0) as client:
            resp = client.delete(f"{self.base_url}/admin/faults")
            assert resp.status_code == 200, resp.text


def start_worker(
    *,
    name: str,
    app_db_url: str,
    payments_url: str,
    redis_url: str,
    lease_ttl_s: float = DEFAULT_LEASE_TTL_S,
    http_timeout_s: float = DEFAULT_HTTP_TIMEOUT_S,
    job_timeout_s: float = DEFAULT_JOB_TIMEOUT_S,
    reconcile_interval_s: float = DEFAULT_RECONCILE_INTERVAL_S,
    reconcile_stale_s: float = DEFAULT_RECONCILE_STALE_S,
    crash_point: str | None = None,
    crash_mode: Literal["kill", "stop"] = "kill",
    wait_for_health: bool = True,
    health_timeout_s: float = DEFAULT_HEALTH_TIMEOUT_S,
) -> ManagedWorker:
    """Spawn a real ARQ worker subprocess with optional crash-point configuration."""
    env = os.environ.copy()
    env["DATABASE_URL"] = app_db_url
    env["PAYMENTS_URL"] = payments_url
    env["REDIS_URL"] = redis_url
    env["LEASE_TTL_SECONDS"] = str(lease_ttl_s)
    env["HTTP_TIMEOUT_SECONDS"] = str(http_timeout_s)
    env["JOB_TIMEOUT_SECONDS"] = str(job_timeout_s)
    env["RECONCILE_INTERVAL_SECONDS"] = str(reconcile_interval_s)
    env["RECONCILE_STALE_SECONDS"] = str(reconcile_stale_s)
    if crash_point is not None:
        env["CRASH_TESTS_ENABLED"] = "true"
        env["CRASH_POINT"] = crash_point
        env["CRASH_MODE"] = crash_mode
    else:
        env.pop("CRASH_TESTS_ENABLED", None)
        env.pop("CRASH_POINT", None)
        env.pop("CRASH_MODE", None)

    log_file = tempfile.TemporaryFile(mode="w+")
    proc = subprocess.Popen(
        [sys.executable, "-m", "arq", "saferun.worker.WorkerSettings"],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=log_file,
        stderr=subprocess.STDOUT,
        text=True,
    )
    worker = ManagedWorker(proc=proc, log_file=log_file, name=name)
    if wait_for_health:
        try:
            wait_for_worker_health(worker, redis_url, timeout_s=health_timeout_s)
        except BaseException:
            worker.stop()
            raise
    return worker


def wait_for_worker_health(
    worker: ManagedWorker,
    redis_url: str,
    *,
    health_key: str = HEALTH_CHECK_KEY,
    timeout_s: float = DEFAULT_HEALTH_TIMEOUT_S,
) -> None:
    async def _wait() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            deadline = time.monotonic() + timeout_s
            while time.monotonic() < deadline:
                if worker.proc.poll() is not None:
                    raise RuntimeError(
                        f"worker {worker.name} exited early with {worker.proc.returncode}:\n"
                        f"{worker.read_logs()}"
                    )
                if await pool.get(health_key):
                    return
                await asyncio.sleep(0.05)
            raise TimeoutError(
                f"worker {worker.name} health key {health_key!r} timed out after {timeout_s}s:\n"
                f"{worker.read_logs()}"
            )
        finally:
            await pool.aclose()

    asyncio.run(_wait())


def wait_for_sigkill(
    worker: ManagedWorker,
    *,
    timeout_s: float = DEFAULT_CRASH_WAIT_TIMEOUT_S,
) -> int:
    try:
        rc = worker.proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError(
            f"worker {worker.name} was not killed within {timeout_s}s:\n{worker.read_logs()}"
        ) from exc
    assert rc == -signal.SIGKILL, (
        f"expected worker {worker.name} to die by SIGKILL ({-signal.SIGKILL}), got {rc}:\n"
        f"{worker.read_logs()}"
    )
    return rc


def wait_for_worker_stopped(
    worker: ManagedWorker,
    *,
    timeout_s: float = DEFAULT_CRASH_WAIT_TIMEOUT_S,
) -> None:
    stat_path = pathlib.Path(f"/proc/{worker.pid}/stat")
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        rc = worker.proc.poll()
        if rc is not None:
            raise RuntimeError(
                f"worker {worker.name} exited with {rc} instead of stopping:\n{worker.read_logs()}"
            )
        stat_text = stat_path.read_text()
        state = stat_text.rsplit(")", 1)[1].strip().split()[0]
        if state in ("T", "t"):
            return
        time.sleep(0.02)
    raise TimeoutError(
        f"worker {worker.name} did not enter stopped state within {timeout_s}s:\n"
        f"{worker.read_logs()}"
    )


def wait_for_log_match(
    worker: ManagedWorker,
    markers: Sequence[str],
    *,
    timeout_s: float = DEFAULT_CRASH_WAIT_TIMEOUT_S,
) -> str:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        logs = worker.read_logs()
        for marker in markers:
            if marker in logs:
                return marker
        rc = worker.proc.poll()
        if rc is not None:
            raise RuntimeError(
                f"worker {worker.name} exited with {rc} before logging {markers!r}:\n{logs}"
            )
        time.sleep(0.05)
    raise TimeoutError(
        f"worker {worker.name} did not log any of {markers!r} within {timeout_s}s:\n"
        f"{worker.read_logs()}"
    )


def prepare_run(
    app_engine: Engine,
    *,
    scenario: Scenario,
    amount_cents: int = 2000,
    price_cents: int = 2000,
) -> PreparedRun:
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Crash User')"),
            {"id": cid, "email": f"{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Crash Widget', :price, 'delivered',
                        clock_timestamp() - interval '2 days')
                """
            ),
            {"id": oid, "cid": cid, "price": price_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Crash test', 'Please help', :order_ref)
                """
            ),
            {"id": tid, "cid": cid, "order_ref": str(oid)},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )

    lease = acquire(app_engine, rid, "setup", ttl=30)
    assert lease is not None
    if scenario == "refund_email":
        primary = save_action(app_engine, lease, "refund", order_id=oid, amount_cents=amount_cents)
        email = save_action(app_engine, lease, "email", order_id=oid, template="refund_issued")
    elif scenario == "replacement_email":
        primary = save_action(app_engine, lease, "replacement", order_id=oid)
        email = save_action(app_engine, lease, "email", order_id=oid, template="replacement_sent")
    else:
        raise ValueError(f"Unsupported scenario: {scenario!r}")
    release(app_engine, lease, "queued")

    saved = tuple(
        SavedAction(
            id=a.id,
            type=a.type,
            order_id=a.order_id,
            amount_cents=a.amount_cents,
            args=dict(a.args),
            args_hash=a.args_hash,
            idempotency_key=a.idempotency_key,
        )
        for a in (primary, email)
    )
    return PreparedRun(
        customer_id=cid,
        order_id=oid,
        ticket_id=tid,
        run_id=rid,
        scenario=scenario,
        actions=saved,
    )


def prepare_agent_run(
    app_engine: Engine,
    *,
    amount_cents: int = 2000,
    price_cents: int = 2000,
) -> PreparedRun:
    """Create a queued agent run with NO pre-saved actions."""
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    dollars = amount_cents // 100
    cents = amount_cents % 100
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Agent Crash User')"
            ),
            {"id": cid, "email": f"{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Crash Gadget', :price, 'delivered',
                        clock_timestamp() - interval '2 days')
                """
            ),
            {"id": oid, "cid": cid, "price": price_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Refund request', :body, :order_ref)
                """
            ),
            {
                "id": tid,
                "cid": cid,
                "body": f"Item arrived broken. Please refund ${dollars}.{cents:02d}.",
                "order_ref": str(oid),
            },
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )

    return PreparedRun(
        customer_id=cid,
        order_id=oid,
        ticket_id=tid,
        run_id=rid,
        scenario="refund_email",
        actions=(),
    )


def enqueue(redis_url: str, run_id: uuid.UUID) -> None:
    async def _enqueue() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            job = await enqueue_run(pool, run_id)
            assert job is not None
        finally:
            await pool.aclose()

    asyncio.run(_enqueue())


def fetch_run(app_engine: Engine, run_id: uuid.UUID) -> Any:
    with app_engine.connect() as conn:
        return conn.execute(
            text(
                """
                SELECT id, ticket_id, status, lease_owner, lease_expires_at,
                       fencing_token, created_at, updated_at
                FROM runs
                WHERE id = :run_id
                """
            ),
            {"run_id": run_id},
        ).one()


def fetch_actions(app_engine: Engine, run_id: uuid.UUID) -> list[Any]:
    with app_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, run_id, type, customer_id, order_id, order_price_cents,
                           amount_cents, args, args_hash, idempotency_key,
                           is_auto, status, result, created_at, updated_at
                    FROM actions
                    WHERE run_id = :run_id
                    ORDER BY CASE WHEN type IN ('refund', 'replacement') THEN 0 ELSE 1 END, type, id
                    """
                ),
                {"run_id": run_id},
            ).all()
        )


def fetch_events(app_engine: Engine, run_id: uuid.UUID) -> list[Any]:
    with app_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, run_id, type, payload, created_at
                    FROM run_events
                    WHERE run_id = :run_id
                    ORDER BY id ASC
                    """
                ),
                {"run_id": run_id},
            ).all()
        )


def fetch_operations(payments_engine: Engine) -> list[Any]:
    with payments_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, idempotency_key, type, request_hash, order_id,
                           amount_cents, recipient, template, response, created_at
                    FROM operations
                    ORDER BY created_at ASC, id ASC
                    """
                )
            ).all()
        )


def snapshot_app_state(app_engine: Engine, run_id: uuid.UUID) -> RunSnapshot:
    run_row = fetch_run(app_engine, run_id)
    actions = fetch_actions(app_engine, run_id)
    events = fetch_events(app_engine, run_id)
    return RunSnapshot(
        run=tuple(run_row),
        actions=tuple(tuple(row) for row in actions),
        events=tuple(tuple(row) for row in events),
        fencing_token=int(run_row.fencing_token),
    )


def wait_for_run_status(
    app_engine: Engine,
    run_id: uuid.UUID,
    expected_status: str,
    *,
    timeout_s: float = DEFAULT_RECOVERY_TIMEOUT_S,
    watch_workers: Sequence[ManagedWorker] = (),
) -> Any:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for worker in watch_workers:
            rc = worker.proc.poll()
            if rc is not None:
                raise RuntimeError(
                    f"watched worker {worker.name} exited early with {rc}:\n{worker.read_logs()}"
                )
        row = fetch_run(app_engine, run_id)
        if row.status == expected_status:
            return row
        time.sleep(0.05)

    row = fetch_run(app_engine, run_id)
    actions = [(a.type, a.status, a.idempotency_key) for a in fetch_actions(app_engine, run_id)]
    worker_logs = "\n".join(f"--- {w.name} ---\n{w.read_logs()}" for w in watch_workers)
    raise TimeoutError(
        f"run {run_id} did not reach {expected_status!r} within {timeout_s}s "
        f"(status={row.status!r}, lease_owner={row.lease_owner!r}, "
        f"token={row.fencing_token}, actions={actions}):\n{worker_logs}"
    )


def wait_for_operation_committed(
    payments_engine: Engine,
    idempotency_key: str,
    *,
    timeout_s: float = DEFAULT_CRASH_WAIT_TIMEOUT_S,
    watch_workers: Sequence[ManagedWorker] = (),
) -> Any:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        for worker in watch_workers:
            rc = worker.proc.poll()
            if rc is not None:
                raise RuntimeError(
                    f"watched worker {worker.name} exited early with {rc}:\n{worker.read_logs()}"
                )
        with payments_engine.connect() as conn:
            row = conn.execute(
                text(
                    """
                    SELECT id, idempotency_key, type, order_id, amount_cents, recipient, template
                    FROM operations
                    WHERE idempotency_key = :key
                    """
                ),
                {"key": idempotency_key},
            ).fetchone()
        if row is not None:
            return row
        time.sleep(0.02)
    worker_logs = "\n".join(f"--- {w.name} ---\n{w.read_logs()}" for w in watch_workers)
    raise TimeoutError(
        f"operation {idempotency_key!r} did not commit within {timeout_s}s:\n{worker_logs}"
    )


def assert_run_invariants(
    app_engine: Engine,
    payments_engine: Engine,
    prepared: PreparedRun,
) -> None:
    """Verify every required post-recovery invariant across app DB and payments DB."""
    run_row = fetch_run(app_engine, prepared.run_id)
    assert run_row.status == "completed", f"expected completed, got {run_row.status!r}"
    assert run_row.lease_owner is None
    assert run_row.lease_expires_at is None

    actions = fetch_actions(app_engine, prepared.run_id)
    assert len(actions) == len(prepared.actions)
    actions_by_id = {a.id: a for a in actions}
    for saved in prepared.actions:
        actual = actions_by_id[saved.id]
        assert actual.status == "succeeded", f"{saved.type} status={actual.status!r}"
        assert actual.type == saved.type
        assert actual.order_id == saved.order_id
        assert actual.amount_cents == saved.amount_cents
        assert actual.args == saved.args
        assert actual.args_hash == saved.args_hash
        assert actual.idempotency_key == saved.idempotency_key

    ops = fetch_operations(payments_engine)
    assert len(ops) == len(prepared.actions), (
        f"expected {len(prepared.actions)} operations rows, got {len(ops)}: "
        f"{[(op.type, op.idempotency_key) for op in ops]}"
    )
    ops_by_key = {op.idempotency_key: op for op in ops}
    for saved in prepared.actions:
        assert saved.idempotency_key in ops_by_key, (
            f"missing saved idempotency key {saved.idempotency_key!r}; "
            f"got {list(ops_by_key.keys())!r}"
        )
        op = ops_by_key[saved.idempotency_key]
        actual = actions_by_id[saved.id]
        assert op.type == saved.type
        assert op.order_id == saved.order_id
        if saved.type == "refund":
            assert op.amount_cents == saved.args["amount_cents"]
            assert op.recipient is None
            assert op.template is None
        elif saved.type == "replacement":
            assert op.amount_cents is None
            assert op.recipient is None
            assert op.template is None
        elif saved.type == "email":
            assert op.amount_cents is None
            assert op.recipient == saved.args["to"]
            assert op.template == saved.args["template"]
        else:
            raise AssertionError(f"Unexpected action type: {saved.type!r}")
        assert op.response == actual.result


def assert_agent_refund_invariants(
    app_engine: Engine,
    payments_engine: Engine,
    prepared: PreparedRun,
    *,
    amount_cents: int,
) -> None:
    """Verify post-recovery invariants for an agent refund+email run (no pre-saved actions)."""
    run_row = fetch_run(app_engine, prepared.run_id)
    assert run_row.status == "completed", f"expected completed, got {run_row.status!r}"
    assert run_row.lease_owner is None
    assert run_row.lease_expires_at is None

    events = fetch_events(app_engine, prepared.run_id)
    plan_events = [e for e in events if e.type in ("plan.saved", "plan.rejected", "plan.no_action")]
    assert len(plan_events) == 1, f"expected exactly 1 plan event, got {plan_events}"
    assert plan_events[0].type == "plan.saved"

    actions = fetch_actions(app_engine, prepared.run_id)
    assert [a.type for a in actions] == ["refund", "email"]
    refund_action, email_action = actions
    assert refund_action.status == "succeeded"
    assert refund_action.order_id == prepared.order_id
    assert refund_action.amount_cents == amount_cents
    assert refund_action.idempotency_key == f"{prepared.run_id}:refund"
    assert email_action.status == "succeeded"
    assert email_action.order_id == prepared.order_id
    assert email_action.args["template"] == "refund_issued"
    assert email_action.args["to"] == f"{prepared.customer_id}@example.com"
    assert email_action.idempotency_key == f"{prepared.run_id}:email"

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2, f"expected 2 operations, got {ops}"
    ops_by_key = {op.idempotency_key: op for op in ops}
    assert ops_by_key[refund_action.idempotency_key].amount_cents == amount_cents
    assert ops_by_key[refund_action.idempotency_key].order_id == prepared.order_id
    assert ops_by_key[refund_action.idempotency_key].response == refund_action.result
    assert ops_by_key[email_action.idempotency_key].template == "refund_issued"
    assert (
        ops_by_key[email_action.idempotency_key].recipient == f"{prepared.customer_id}@example.com"
    )
    assert ops_by_key[email_action.idempotency_key].response == email_action.result
