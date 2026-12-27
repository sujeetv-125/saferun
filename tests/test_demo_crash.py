"""Tests for Part B: demo crash button API, worker os._exit, recovery, and global cooldown."""

from __future__ import annotations

import logging
import subprocess
import threading
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
import yaml
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

from saferun.api.auth import (
    CSRF_HEADER_NAME,
    CSRF_HEADER_VALUE,
    SESSION_COOKIE_NAME,
    AuthSettings,
)
from saferun.api.main import create_app
from saferun.api.passwords import hash_password
from saferun.api.ratelimit import RATE_LIMIT_EXCEEDED_DETAIL, RateLimitSettings
from saferun.demo_crash import DEMO_CRASH_EXIT_CODE, claim_demo_crash
from saferun.leases import StaleLease, acquire
from saferun.seed import TICKET_ALICE_5001, seed
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REPO_ROOT,
    ManagedWorker,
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
OPERATOR_PASSWORD = "crash-btn-operator-password-99"


def _make_settings(operator_hash: str, *, demo_mode: bool = True) -> AuthSettings:
    return AuthSettings(
        operator_username="operator",
        operator_password_hash=operator_hash,
        demo_mode=demo_mode,
        cookie_secure=False,
        operator_session_seconds=28800,
        visitor_session_seconds=3600,
    )


def _comparable_headers(response: httpx.Response) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in response.headers.items()
        if k.lower() not in {"date", "content-length"}
    }


def _fetch_run_with_crash(engine: Engine, run_id: uuid.UUID) -> Any:
    with engine.connect() as conn:
        return conn.execute(
            text(
                """
                SELECT id, ticket_id, status, lease_owner, lease_expires_at,
                       fencing_token, crash_armed_at, crash_fired_at, created_at, updated_at
                FROM runs
                WHERE id = :run_id
                """
            ),
            {"run_id": run_id},
        ).one()


def _wait_for_exit_code(
    worker: ManagedWorker,
    expected_code: int,
    *,
    timeout_s: float = 15.0,
) -> int:
    try:
        rc = worker.proc.wait(timeout=timeout_s)
    except subprocess.TimeoutExpired as exc:
        raise TimeoutError(
            f"worker {worker.name} did not exit within {timeout_s}s:\n{worker.read_logs()}"
        ) from exc
    assert rc == expected_code, (
        f"expected worker {worker.name} exit code {expected_code}, got {rc}:\n{worker.read_logs()}"
    )
    return rc


def _new_visitor(app: Any) -> tuple[TestClient, str]:
    client = TestClient(app)
    resp = client.post("/auth/demo", headers=CSRF_HEADERS)
    assert resp.status_code == 200, resp.text
    return client, resp.json()["subject"]


def _new_operator(app: Any) -> TestClient:
    client = TestClient(app)
    resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": OPERATOR_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert resp.status_code == 200, resp.text
    return client


def _create_waiting_large_refund(
    app_engine: Engine,
    visitor: TestClient,
    *,
    worker: ManagedWorker,
) -> tuple[uuid.UUID, uuid.UUID, str]:
    t_resp = visitor.post("/demo/tickets", json={"scenario": "large_refund"}, headers=CSRF_HEADERS)
    assert t_resp.status_code == 201, t_resp.text
    ticket_id = uuid.UUID(t_resp.json()["ticket_id"])
    r_resp = visitor.post(f"/tickets/{ticket_id}/runs", headers=CSRF_HEADERS)
    assert r_resp.status_code == 202, r_resp.text
    run_id = uuid.UUID(r_resp.json()["run_id"])
    wait_for_run_status(app_engine, run_id, "waiting_approval", watch_workers=(worker,))
    detail = visitor.get(f"/runs/{run_id}").json()
    pending = detail["pending_approval"]
    assert pending is not None
    return run_id, uuid.UUID(pending["action_id"]), pending["args_hash"]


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
    for name in ("saferun", "saferun.api", "saferun.demo_crash"):
        logging.getLogger(name).disabled = False
    engine = create_engine(parsed, pool_size=15, max_overflow=15)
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


@pytest.fixture()
def redis_url() -> Iterator[str]:
    url = resolve_test_redis_url()
    flush_redis(url)
    try:
        yield url
    finally:
        flush_redis(url)


def test_crash_button_real_worker_exits_and_restart_completes_once(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DEMO_MODE", "true")
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)

    worker_a = start_worker(
        name="worker-a-demo-crash",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    worker_b = None
    try:
        run_id, action_id, args_hash = _create_waiting_large_refund(
            app_engine, visitor, worker=worker_a
        )
        token_before = int(_fetch_run_with_crash(app_engine, run_id).fencing_token)

        # First arm returns 202 and records demo.crash_armed.
        arm1 = visitor.post(f"/runs/{run_id}/crash", headers=CSRF_HEADERS)
        assert arm1.status_code == 202, arm1.text
        assert arm1.headers.get("cache-control") == "no-store"
        assert arm1.json() == {"run_id": str(run_id), "status": "waiting_approval", "armed": True}

        # Repeating returns 200 without duplicating demo.crash_armed.
        arm2 = visitor.post(f"/runs/{run_id}/crash", headers=CSRF_HEADERS)
        assert arm2.status_code == 200, arm2.text
        assert arm2.json() == {"run_id": str(run_id), "status": "waiting_approval", "armed": True}

        armed_row = _fetch_run_with_crash(app_engine, run_id)
        assert armed_row.crash_armed_at is not None
        assert armed_row.crash_fired_at is None
        assert [e.type for e in fetch_events(app_engine, run_id) if e.type.startswith("demo.")] == [
            "demo.crash_armed"
        ]

        # Approve still works after arming.
        dec_resp = visitor.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert dec_resp.status_code == 200, dec_resp.text

        # Real worker subprocess calls payments (refund accepted), commits crash_fired_at,
        # and exits via os._exit(DEMO_CRASH_EXIT_CODE) before committing refund result.
        _wait_for_exit_code(worker_a, DEMO_CRASH_EXIT_CODE, timeout_s=15.0)

        mid_run = _fetch_run_with_crash(app_engine, run_id)
        assert mid_run.status == "running"
        assert mid_run.crash_fired_at is not None
        assert int(mid_run.fencing_token) == token_before + 1
        mid_actions = {a.type: a for a in fetch_actions(app_engine, run_id)}
        assert mid_actions["refund"].status == "executing"
        assert mid_actions["email"].status == "proposed"
        mid_ops = fetch_operations(payments_engine)
        assert len(mid_ops) == 1
        assert mid_ops[0].type == "refund"
        refund_key = mid_ops[0].idempotency_key

        # Restart worker (still with DEMO_MODE=true): must recover cleanly and NOT crash again.
        worker_b = start_worker(
            name="worker-b-demo-crash-restart",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            wait_for_health=False,
        )
        done_run = wait_for_run_status(
            app_engine,
            run_id,
            "completed",
            watch_workers=(worker_b,),
        )
        assert int(done_run.fencing_token) == token_before + 2
        assert worker_b.proc.poll() is None
    finally:
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert set(ops_by_type) == {"refund", "email"}
    assert ops_by_type["refund"].idempotency_key == refund_key
    assert ops_by_type["refund"].amount_cents == 9000
    assert ops_by_type["email"].template == "refund_issued"

    events = fetch_events(app_engine, run_id)
    demo_event_types = [e.type for e in events if e.type.startswith("demo.")]
    assert demo_event_types == ["demo.crash_armed", "demo.crash_fired"]
    event_ids = [e.id for e in events]
    assert event_ids == sorted(event_ids)
    # GET /runs/{run_id} exposes event types without leaking internal payloads.
    detail = visitor.get(f"/runs/{run_id}").json()
    assert [e["type"] for e in detail["events"] if e["type"].startswith("demo.")] == [
        "demo.crash_armed",
        "demo.crash_fired",
    ]


def test_reject_after_arming_never_crashes(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DEMO_MODE", "true")
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)

    worker = start_worker(
        name="worker-demo-crash-reject",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        run_id, action_id, args_hash = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )
        assert visitor.post(f"/runs/{run_id}/crash", headers=CSRF_HEADERS).status_code == 202
        dec = visitor.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "reject"},
            headers=CSRF_HEADERS,
        )
        assert dec.status_code == 200
        wait_for_run_status(app_engine, run_id, "rejected", watch_workers=(worker,))
        assert worker.proc.poll() is None
    finally:
        worker.stop()

    row = _fetch_run_with_crash(app_engine, run_id)
    assert row.crash_armed_at is not None
    assert row.crash_fired_at is None
    ops = fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].type == "email"
    assert ops[0].template == "request_rejected"
    assert [e.type for e in fetch_events(app_engine, run_id) if e.type.startswith("demo.")] == [
        "demo.crash_armed"
    ]


def test_crash_endpoint_auth_isolation_status_concurrency_and_write_limit(
    app_engine: Engine,
    app_db_url: str,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    seed(app_engine)
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    anon = TestClient(app)
    visitor_a, _ = _new_visitor(app)
    visitor_b, _ = _new_visitor(app)
    operator = _new_operator(app)

    seeded_run_id = uuid.UUID(
        operator.post(f"/tickets/{TICKET_ALICE_5001}/runs", headers=CSRF_HEADERS).json()["run_id"]
    )
    worker = start_worker(
        name="worker-demo-crash-auth",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        run_a, _, _ = _create_waiting_large_refund(app_engine, visitor_a, worker=worker)
        wait_for_run_status(app_engine, seeded_run_id, "waiting_approval", watch_workers=(worker,))
    finally:
        worker.stop()

    # CSRF enforced first (403).
    for bad_headers in ([], [(CSRF_HEADER_NAME, "0")]):
        assert visitor_a.post(f"/runs/{run_a}/crash", headers=bad_headers).status_code == 403

    # Unauthenticated 401 and operator 403 when DEMO_MODE=true.
    assert anon.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS).status_code == 401
    assert operator.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS).status_code == 403

    # Demo mode off returns 404 for anon, visitor, and operator.
    app_off = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=False),
        redis_url=redis_url,
    )
    assert TestClient(app_off).post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS).status_code == 404
    op_off = TestClient(app_off)
    op_off.cookies.set(SESSION_COOKIE_NAME, operator.cookies.get(SESSION_COOKIE_NAME) or "")
    assert op_off.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS).status_code == 404
    va_off = TestClient(app_off)
    va_off.cookies.set(SESSION_COOKIE_NAME, visitor_a.cookies.get(SESSION_COOKIE_NAME) or "")
    assert va_off.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS).status_code == 404

    # Other visitor gets identical 404 for missing, visitor A's, and seeded runs.
    missing_resp = visitor_b.post(f"/runs/{uuid.uuid4()}/crash", headers=CSRF_HEADERS)
    other_resp = visitor_b.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS)
    seeded_resp = visitor_b.post(f"/runs/{seeded_run_id}/crash", headers=CSRF_HEADERS)
    for resp in (other_resp, seeded_resp):
        assert resp.status_code == 404
        assert resp.text == missing_resp.text
        assert _comparable_headers(resp) == _comparable_headers(missing_resp)
    assert _fetch_run_with_crash(app_engine, run_a).crash_armed_at is None
    assert _fetch_run_with_crash(app_engine, seeded_run_id).crash_armed_at is None

    # Wrong statuses return 409 without modifying crash_armed_at or emitting events.
    for bad_status in ("queued", "running", "completed", "failed", "rejected"):
        with app_engine.begin() as conn:
            conn.execute(
                text("UPDATE runs SET status = :st WHERE id = :id"),
                {"st": bad_status, "id": run_a},
            )
        bad_resp = visitor_a.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS)
        assert bad_resp.status_code == 409, f"{bad_status} -> {bad_resp.status_code}"
        assert _fetch_run_with_crash(app_engine, run_a).crash_armed_at is None
        assert [e for e in fetch_events(app_engine, run_a) if e.type.startswith("demo.")] == []

    # Concurrent arming yields exactly one 202 and rest 200, one demo.crash_armed event.
    with app_engine.begin() as conn:
        conn.execute(
            text("UPDATE runs SET status = 'waiting_approval' WHERE id = :id"),
            {"id": run_a},
        )
    tok_a = visitor_a.cookies.get(SESSION_COOKIE_NAME) or ""
    barrier = threading.Barrier(5)
    codes: list[int] = []
    lock = threading.Lock()

    def _arm() -> None:
        tc = TestClient(app)
        tc.cookies.set(SESSION_COOKIE_NAME, tok_a)
        barrier.wait()
        r = tc.post(f"/runs/{run_a}/crash", headers=CSRF_HEADERS)
        with lock:
            codes.append(r.status_code)

    threads = [threading.Thread(target=_arm) for _ in range(5)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
        assert not t.is_alive()
    assert sorted(codes) == [200] * 4 + [202]
    assert [e.type for e in fetch_events(app_engine, run_a) if e.type.startswith("demo.")] == [
        "demo.crash_armed"
    ]

    # Verify POST /runs/{run_id}/crash shares WRITES_PER_SESSION_MINUTE.
    limited_app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        rate_limit_settings=RateLimitSettings(writes_per_session_minute=2),
    )
    lv, _ = _new_visitor(limited_app)
    assert lv.post(f"/runs/{uuid.uuid4()}/crash", headers=CSRF_HEADERS).status_code == 404
    assert lv.post(f"/runs/{uuid.uuid4()}/crash", headers=CSRF_HEADERS).status_code == 404
    third = lv.post(f"/runs/{uuid.uuid4()}/crash", headers=CSRF_HEADERS)
    assert third.status_code == 429
    assert third.headers.get("retry-after") is not None
    assert third.json() == {"detail": RATE_LIMIT_EXCEEDED_DETAIL}


def test_global_cooldown_sequential_concurrent_and_expiry(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("DEMO_MODE", "true")
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor_1, _ = _new_visitor(app)
    visitor_2, _ = _new_visitor(app)

    # 1. Concurrent claim across two distinct armed visitor runs behind a barrier.
    worker_prep = start_worker(
        name="worker-cooldown-prep",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        run1, action1, hash1 = _create_waiting_large_refund(
            app_engine, visitor_1, worker=worker_prep
        )
        run2, action2, hash2 = _create_waiting_large_refund(
            app_engine, visitor_2, worker=worker_prep
        )
        assert visitor_1.post(f"/runs/{run1}/crash", headers=CSRF_HEADERS).status_code == 202
        assert visitor_2.post(f"/runs/{run2}/crash", headers=CSRF_HEADERS).status_code == 202
    finally:
        worker_prep.stop()

    with app_engine.begin() as conn:
        conn.execute(
            text("UPDATE runs SET status = 'queued' WHERE id IN (:r1, :r2)"),
            {"r1": run1, "r2": run2},
        )
    lease1 = acquire(app_engine, run1, "conc-1", ttl=30)
    lease2 = acquire(app_engine, run2, "conc-2", ttl=30)
    assert lease1 is not None and lease2 is not None

    barrier = threading.Barrier(2)
    results: list[tuple[uuid.UUID, str]] = []
    lock = threading.Lock()

    def _claim(lease: Any, act_id: uuid.UUID) -> None:
        barrier.wait()
        outcome = claim_demo_crash(app_engine, lease, action_id=act_id, demo_mode=True)
        with lock:
            results.append((lease.run_id, outcome))

    t1 = threading.Thread(target=_claim, args=(lease1, action1))
    t2 = threading.Thread(target=_claim, args=(lease2, action2))
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)
    assert not t1.is_alive() and not t2.is_alive()

    outcomes_by_run = dict(results)
    assert sorted(outcomes_by_run.values()) == ["fired", "skipped"]
    winner_id = next(rid for rid, out in results if out == "fired")
    loser_id = next(rid for rid, out in results if out == "skipped")

    assert _fetch_run_with_crash(app_engine, winner_id).crash_fired_at is not None
    assert _fetch_run_with_crash(app_engine, loser_id).crash_fired_at is None
    assert "demo.crash_fired" in [e.type for e in fetch_events(app_engine, winner_id)]
    assert "demo.crash_skipped" in [e.type for e in fetch_events(app_engine, loser_id)]

    # 2. Sequential run within 60s cooldown via real worker logs demo.crash_skipped & completes.
    worker_seq = start_worker(
        name="worker-cooldown-seq",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        run3, action3, hash3 = _create_waiting_large_refund(
            app_engine, visitor_1, worker=worker_seq
        )
        assert visitor_1.post(f"/runs/{run3}/crash", headers=CSRF_HEADERS).status_code == 202
        dec3 = visitor_1.post(
            f"/actions/{action3}/decision",
            json={"args_hash": hash3, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert dec3.status_code == 200
        wait_for_run_status(app_engine, run3, "completed", watch_workers=(worker_seq,))
        assert worker_seq.proc.poll() is None
        assert _fetch_run_with_crash(app_engine, run3).crash_fired_at is None
        assert [e.type for e in fetch_events(app_engine, run3) if e.type.startswith("demo.")] == [
            "demo.crash_armed",
            "demo.crash_skipped",
        ]
    finally:
        worker_seq.stop()

    # 3. After 60s has elapsed, a new armed run can fire again.
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE runs SET crash_fired_at = clock_timestamp() - interval '61 seconds' "
                "WHERE id = :id"
            ),
            {"id": winner_id},
        )
    worker_after = start_worker(
        name="worker-cooldown-after-60s",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        run4, action4, hash4 = _create_waiting_large_refund(
            app_engine, visitor_2, worker=worker_after
        )
        assert visitor_2.post(f"/runs/{run4}/crash", headers=CSRF_HEADERS).status_code == 202
        dec4 = visitor_2.post(
            f"/actions/{action4}/decision",
            json={"args_hash": hash4, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert dec4.status_code == 200
        _wait_for_exit_code(worker_after, DEMO_CRASH_EXIT_CODE, timeout_s=15.0)
        assert _fetch_run_with_crash(app_engine, run4).crash_fired_at is not None
        assert "demo.crash_fired" in [e.type for e in fetch_events(app_engine, run4)]
    finally:
        worker_after.stop()

    # Keep flake check clean on unused locals.
    del hash1, hash2
    assert len([op for op in fetch_operations(payments_engine) if op.type == "refund"]) == 2


def test_unowned_run_demo_off_worker_and_stale_lease_never_crash(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    seed(app_engine)
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)
    operator = _new_operator(app)

    # 1. Worker with DEMO_MODE=false never crashes even on an armed visitor run.
    monkeypatch.setenv("DEMO_MODE", "false")
    worker_off = start_worker(
        name="worker-demo-off",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        v_run, v_action, v_hash = _create_waiting_large_refund(
            app_engine, visitor, worker=worker_off
        )
        assert visitor.post(f"/runs/{v_run}/crash", headers=CSRF_HEADERS).status_code == 202
        dec = visitor.post(
            f"/actions/{v_action}/decision",
            json={"args_hash": v_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert dec.status_code == 200
        wait_for_run_status(app_engine, v_run, "completed", watch_workers=(worker_off,))
        assert worker_off.proc.poll() is None
    finally:
        worker_off.stop()
    assert _fetch_run_with_crash(app_engine, v_run).crash_fired_at is None
    assert [e.type for e in fetch_events(app_engine, v_run) if e.type.startswith("demo.")] == [
        "demo.crash_armed"
    ]

    # 2. Unowned run never crashes even if DEMO_MODE=true and crash_armed_at is forced in DB.
    monkeypatch.setenv("DEMO_MODE", "true")
    worker_on = start_worker(
        name="worker-demo-on-unowned",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        seeded_run = uuid.UUID(
            operator.post(f"/tickets/{TICKET_ALICE_5001}/runs", headers=CSRF_HEADERS).json()[
                "run_id"
            ]
        )
        wait_for_run_status(app_engine, seeded_run, "waiting_approval", watch_workers=(worker_on,))
        with app_engine.begin() as conn:
            conn.execute(
                text("UPDATE runs SET crash_armed_at = clock_timestamp() WHERE id = :id"),
                {"id": seeded_run},
            )
        pending = operator.get(f"/runs/{seeded_run}").json()["pending_approval"]
        dec_seed = operator.post(
            f"/actions/{pending['action_id']}/decision",
            json={"args_hash": pending["args_hash"], "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert dec_seed.status_code == 200
        wait_for_run_status(app_engine, seeded_run, "completed", watch_workers=(worker_on,))
        assert worker_on.proc.poll() is None
    finally:
        worker_on.stop()
    assert _fetch_run_with_crash(app_engine, seeded_run).crash_fired_at is None
    assert [
        e.type for e in fetch_events(app_engine, seeded_run) if e.type.startswith("demo.")
    ] == []

    # 3. Stale lease raises StaleLease and writes nothing.
    worker_stale_prep = start_worker(
        name="worker-stale-prep",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        s_run, s_action, _ = _create_waiting_large_refund(
            app_engine, visitor, worker=worker_stale_prep
        )
        assert visitor.post(f"/runs/{s_run}/crash", headers=CSRF_HEADERS).status_code == 202
    finally:
        worker_stale_prep.stop()
    with app_engine.begin() as conn:
        conn.execute(text("UPDATE runs SET status = 'queued' WHERE id = :id"), {"id": s_run})
    stale_lease = acquire(app_engine, s_run, "old-worker", ttl=30)
    assert stale_lease is not None
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' "
                "WHERE id = :id"
            ),
            {"id": s_run},
        )
    new_lease = acquire(app_engine, s_run, "new-worker", ttl=30)
    assert new_lease is not None and new_lease.token > stale_lease.token
    with pytest.raises(StaleLease):
        claim_demo_crash(app_engine, stale_lease, action_id=s_action, demo_mode=True)
    assert _fetch_run_with_crash(app_engine, s_run).crash_fired_at is None
    assert [e.type for e in fetch_events(app_engine, s_run) if e.type.startswith("demo.")] == [
        "demo.crash_armed"
    ]
    assert len([op for op in fetch_operations(payments_engine) if op.type == "refund"]) == 2


def test_compose_worker_restart_and_demo_mode() -> None:
    compose = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    worker_cfg = compose["services"]["worker"]
    assert worker_cfg["restart"] == "unless-stopped"
    assert worker_cfg["environment"]["DEMO_MODE"] == "${DEMO_MODE:-false}"
