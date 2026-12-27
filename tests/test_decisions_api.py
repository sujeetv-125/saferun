"""Tests for Step 8B-2 HTTP approve/reject endpoint (POST /actions/{action_id}/decision)."""

from __future__ import annotations

import asyncio
import logging
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

import saferun.devtools as devtools_mod
from saferun.api.auth import (
    CSRF_HEADER_NAME,
    CSRF_HEADER_VALUE,
    SESSION_COOKIE_NAME,
    AuthSettings,
)
from saferun.api.main import create_app
from saferun.api.passwords import hash_password
from saferun.leases import acquire, release
from saferun.ledger import save_action
from saferun.seed import ORDER_ALICE_5001, TICKET_ALICE_5001, seed
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    PaymentsServer,
    ensure_and_reset_db,
    fetch_actions,
    fetch_events,
    fetch_operations,
    fetch_run,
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
OPERATOR_PASSWORD = "decisions-api-operator-password-99"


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
    for name in ("saferun", "saferun.runs", "saferun.approvals", "saferun.api"):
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


def _make_settings(operator_hash: str, *, demo_mode: bool = True) -> AuthSettings:
    return AuthSettings(
        operator_username="operator",
        operator_password_hash=operator_hash,
        demo_mode=demo_mode,
        cookie_secure=False,
        operator_session_seconds=28800,
        visitor_session_seconds=3600,
    )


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


def _cookie_value(client: TestClient) -> str:
    value = client.cookies.get(SESSION_COOKIE_NAME)
    assert value is not None
    return value


def _find_unused_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _comparable_headers(response: httpx.Response) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in response.headers.items()
        if k.lower() not in {"date", "content-length"}
    }


def _fetch_approvals(app_engine: Engine) -> list[Any]:
    with app_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, action_id, args_hash, decision, decided_by, decided_at
                    FROM approvals
                    ORDER BY decided_at ASC, id ASC
                    """
                )
            ).all()
        )


def _snapshot_db(app_engine: Engine) -> tuple[list[Any], list[Any], list[Any], list[Any]]:
    with app_engine.connect() as conn:
        runs = [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT id, status, lease_owner, lease_expires_at, fencing_token, updated_at "
                    "FROM runs ORDER BY id"
                )
            ).all()
        ]
        actions = [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT id, run_id, type, status, args, args_hash, updated_at "
                    "FROM actions ORDER BY id"
                )
            ).all()
        ]
        approvals = [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT id, action_id, args_hash, decision, decided_by, decided_at "
                    "FROM approvals ORDER BY id"
                )
            ).all()
        ]
        events = [
            tuple(r)
            for r in conn.execute(
                text("SELECT id, run_id, type, payload FROM run_events ORDER BY id")
            ).all()
        ]
    return runs, actions, approvals, events


def _customer_email_for_ticket(app_engine: Engine, ticket_id: uuid.UUID) -> tuple[uuid.UUID, str]:
    with app_engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT o.id AS order_id, c.email
                FROM tickets t
                JOIN customers c ON c.id = t.customer_id
                JOIN orders o ON o.customer_id = c.id
                WHERE t.id = :tid
                LIMIT 1
                """
            ),
            {"tid": ticket_id},
        ).one()
    return row.order_id, row.email


def _create_waiting_large_refund(
    app_engine: Engine,
    client: TestClient,
    *,
    worker: Any,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str, uuid.UUID, str]:
    create_resp = client.post(
        "/demo/tickets",
        json={"scenario": "large_refund"},
        headers=CSRF_HEADERS,
    )
    assert create_resp.status_code == 201, create_resp.text
    ticket_id = uuid.UUID(create_resp.json()["ticket_id"])
    order_id, customer_email = _customer_email_for_ticket(app_engine, ticket_id)

    start_resp = client.post(f"/tickets/{ticket_id}/runs", headers=CSRF_HEADERS)
    assert start_resp.status_code == 202, start_resp.text
    run_id = uuid.UUID(start_resp.json()["run_id"])

    wait_for_run_status(app_engine, run_id, "waiting_approval", watch_workers=(worker,))
    detail_resp = client.get(f"/runs/{run_id}")
    assert detail_resp.status_code == 200, detail_resp.text
    pending = detail_resp.json()["pending_approval"]
    assert pending is not None
    return (
        ticket_id,
        run_id,
        uuid.UUID(pending["action_id"]),
        pending["args_hash"],
        order_id,
        customer_email,
    )


def test_approve_gives_exactly_one_refund_and_one_email(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, subject = _new_visitor(app)

    worker = start_worker(
        name="worker-http-approve",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_id, action_id, args_hash, order_id, customer_email = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )
        assert fetch_operations(payments_engine) == []

        resp = visitor.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            params={"decided_by": "spoofed-query"},
            headers={**CSRF_HEADERS, "X-Decided-By": "spoofed-header"},
        )
        assert resp.status_code == 200, resp.text
        assert resp.headers.get("cache-control") == "no-store"
        assert resp.json() == {"run_id": str(run_id), "status": "queued"}

        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].action_id == action_id
    assert approvals[0].args_hash == args_hash
    assert approvals[0].decision == "approved"
    assert approvals[0].decided_by == subject

    actions = {a.type: a for a in fetch_actions(app_engine, run_id)}
    assert set(actions) == {"refund", "email"}
    assert actions["refund"].status == "succeeded"
    assert actions["email"].status == "succeeded"

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert set(ops_by_type) == {"refund", "email"}
    assert ops_by_type["refund"].order_id == order_id
    assert ops_by_type["refund"].amount_cents == 9000
    assert ops_by_type["email"].template == "refund_issued"
    assert ops_by_type["email"].recipient == customer_email


def test_reject_gives_no_refund_and_expected_email(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, subject = _new_visitor(app)

    worker = start_worker(
        name="worker-http-reject",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_id, action_id, args_hash, _, customer_email = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )

        resp = visitor.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "reject"},
            headers=CSRF_HEADERS,
        )
        assert resp.status_code == 200, resp.text
        assert resp.headers.get("cache-control") == "no-store"
        assert resp.json() == {"run_id": str(run_id), "status": "queued"}

        wait_for_run_status(app_engine, run_id, "rejected", watch_workers=(worker,))
    finally:
        worker.stop()

    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].action_id == action_id
    assert approvals[0].args_hash == args_hash
    assert approvals[0].decision == "rejected"
    assert approvals[0].decided_by == subject

    actions = {a.type: a for a in fetch_actions(app_engine, run_id)}
    assert set(actions) == {"refund", "email"}
    assert actions["refund"].status == "rejected"
    assert actions["email"].status == "succeeded"

    ops = fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].type == "email"
    assert ops[0].template == "request_rejected"
    assert ops[0].recipient == customer_email


def test_wrong_hash_then_correct_hash_and_second_decision_409(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)

    worker = start_worker(
        name="worker-http-hash-and-repeat",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_id, action_id, args_hash, order_id, customer_email = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )
        before = _snapshot_db(app_engine)

        for bad_hash in ("0" * 64, ""):
            wrong_resp = visitor.post(
                f"/actions/{action_id}/decision",
                json={"args_hash": bad_hash, "decision": "approve"},
                headers=CSRF_HEADERS,
            )
            assert wrong_resp.status_code == 409, wrong_resp.text
            assert wrong_resp.headers.get("cache-control") == "no-store"
            assert args_hash not in wrong_resp.text
            assert wrong_resp.json() == {"detail": "Action hash mismatch"}
            assert _snapshot_db(app_engine) == before

        ok_resp = visitor.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert ok_resp.status_code == 200, ok_resp.text
        assert ok_resp.json() == {"run_id": str(run_id), "status": "queued"}

        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    after = _snapshot_db(app_engine)
    for second_decision in ("approve", "reject"):
        repeat_resp = visitor.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": second_decision},
            headers=CSRF_HEADERS,
        )
        assert repeat_resp.status_code == 409, repeat_resp.text
        assert repeat_resp.headers.get("cache-control") == "no-store"
        assert args_hash not in repeat_resp.text
        assert repeat_resp.json() == {"detail": "Action already decided"}
        assert _snapshot_db(app_engine) == after

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert ops_by_type["refund"].order_id == order_id
    assert ops_by_type["refund"].amount_cents == 9000
    assert ops_by_type["email"].recipient == customer_email


def test_non_waiting_run_and_non_awaiting_action_return_409_without_changes(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)
    tid = uuid.UUID(
        visitor.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).json()["ticket_id"]
    )
    order_id, _ = _customer_email_for_ticket(app_engine, tid)
    rid = uuid.UUID(visitor.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).json()["run_id"])
    lease = acquire(app_engine, rid, "setup", ttl=30)
    assert lease is not None
    auto_action = save_action(app_engine, lease, "refund", order_id=order_id, amount_cents=2000)
    release(app_engine, lease, "queued")

    before_queued = _snapshot_db(app_engine)
    resp_queued = visitor.post(
        f"/actions/{auto_action.id}/decision",
        json={"args_hash": auto_action.args_hash, "decision": "approve"},
        headers=CSRF_HEADERS,
    )
    assert resp_queued.status_code == 409
    assert resp_queued.headers.get("cache-control") == "no-store"
    assert auto_action.args_hash not in resp_queued.text
    assert _snapshot_db(app_engine) == before_queued

    with app_engine.begin() as conn:
        conn.execute(
            text("UPDATE runs SET status = 'waiting_approval' WHERE id = :rid"),
            {"rid": rid},
        )
    before_waiting = _snapshot_db(app_engine)
    resp_auto = visitor.post(
        f"/actions/{auto_action.id}/decision",
        json={"args_hash": auto_action.args_hash, "decision": "approve"},
        headers=CSRF_HEADERS,
    )
    assert resp_auto.status_code == 409
    assert resp_auto.headers.get("cache-control") == "no-store"
    assert auto_action.args_hash not in resp_auto.text
    assert _snapshot_db(app_engine) == before_waiting


def test_concurrent_approve_and_reject_one_wins_and_payments_match(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, subject = _new_visitor(app)
    token = _cookie_value(visitor)

    worker = start_worker(
        name="worker-http-race-approve-reject",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_id, action_id, args_hash, order_id, customer_email = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )

        barrier = threading.Barrier(2)
        outcomes: list[tuple[str, int, dict[str, Any]]] = []
        lock = threading.Lock()

        def _submit(decision: str) -> None:
            thread_client = TestClient(app)
            thread_client.cookies.set(SESSION_COOKIE_NAME, token)
            barrier.wait()
            resp = thread_client.post(
                f"/actions/{action_id}/decision",
                json={"args_hash": args_hash, "decision": decision},
                headers=CSRF_HEADERS,
            )
            with lock:
                outcomes.append((decision, resp.status_code, resp.json()))

        t_approve = threading.Thread(target=_submit, args=("approve",))
        t_reject = threading.Thread(target=_submit, args=("reject",))
        t_approve.start()
        t_reject.start()
        t_approve.join(timeout=15)
        t_reject.join(timeout=15)
        assert not t_approve.is_alive()
        assert not t_reject.is_alive()

        wins = [item for item in outcomes if item[1] == 200]
        losses = [item for item in outcomes if item[1] == 409]
        assert len(wins) == 1
        assert len(losses) == 1
        winner = wins[0][0]
        expected_db_decision = "approved" if winner == "approve" else "rejected"
        expected_run_status = "completed" if winner == "approve" else "rejected"

        wait_for_run_status(app_engine, run_id, expected_run_status, watch_workers=(worker,))
    finally:
        worker.stop()

    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].decision == expected_db_decision
    assert approvals[0].decided_by == subject

    approval_events = [
        e.type
        for e in fetch_events(app_engine, run_id)
        if e.type in ("approval.approved", "approval.rejected")
    ]
    assert approval_events == [f"approval.{expected_db_decision}"]

    ops = fetch_operations(payments_engine)
    if winner == "approve":
        assert len(ops) == 2
        ops_by_type = {op.type: op for op in ops}
        assert set(ops_by_type) == {"refund", "email"}
        assert ops_by_type["refund"].order_id == order_id
        assert ops_by_type["refund"].amount_cents == 9000
        assert ops_by_type["email"].template == "refund_issued"
        assert ops_by_type["email"].recipient == customer_email
    else:
        assert len(ops) == 1
        assert ops[0].type == "email"
        assert ops[0].template == "request_rejected"
        assert ops[0].recipient == customer_email


def test_eight_concurrent_approves_one_200_and_one_refund(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, subject = _new_visitor(app)
    token = _cookie_value(visitor)

    worker = start_worker(
        name="worker-http-8-approves",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_id, action_id, args_hash, order_id, customer_email = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )

        barrier = threading.Barrier(8)
        statuses: list[int] = []
        lock = threading.Lock()

        def _approve() -> None:
            thread_client = TestClient(app)
            thread_client.cookies.set(SESSION_COOKIE_NAME, token)
            barrier.wait()
            resp = thread_client.post(
                f"/actions/{action_id}/decision",
                json={"args_hash": args_hash, "decision": "approve"},
                headers=CSRF_HEADERS,
            )
            with lock:
                statuses.append(resp.status_code)

        threads = [threading.Thread(target=_approve) for _ in range(8)]
        for t in threads:
            t.start()
        for t in threads:
            t.join(timeout=15)
            assert not t.is_alive()

        assert sorted(statuses) == [200] + [409] * 7
        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].decision == "approved"
    assert approvals[0].decided_by == subject

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert set(ops_by_type) == {"refund", "email"}
    assert ops_by_type["refund"].order_id == order_id
    assert ops_by_type["refund"].amount_cents == 9000
    assert ops_by_type["email"].template == "refund_issued"
    assert ops_by_type["email"].recipient == customer_email


def test_visitor_b_gets_identical_404_even_with_correct_hash_and_operator_can_decide(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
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
    visitor_a, _ = _new_visitor(app)
    visitor_b, _ = _new_visitor(app)
    operator = _new_operator(app)
    operator_token = _cookie_value(operator)

    # Also create a seeded waiting_approval action owned by no visitor (operator-only).
    seeded_run_id = uuid.UUID(
        operator.post(f"/tickets/{TICKET_ALICE_5001}/runs", headers=CSRF_HEADERS).json()["run_id"]
    )
    seeded_lease = acquire(app_engine, seeded_run_id, "setup-seed", ttl=30)
    assert seeded_lease is not None
    seeded_action = save_action(
        app_engine, seeded_lease, "refund", order_id=ORDER_ALICE_5001, amount_cents=5001
    )
    release(app_engine, seeded_lease, "waiting_approval")

    worker = start_worker(
        name="worker-http-ownership",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_id, action_id, args_hash, order_id, customer_email = _create_waiting_large_refund(
            app_engine, visitor_a, worker=worker
        )
        before = _snapshot_db(app_engine)
        missing_id = uuid.uuid4()

        missing_resp = visitor_b.post(
            f"/actions/{missing_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        other_correct_hash = visitor_b.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        other_wrong_hash = visitor_b.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": "0" * 64, "decision": "reject"},
            headers=CSRF_HEADERS,
        )
        seeded_resp = visitor_b.post(
            f"/actions/{seeded_action.id}/decision",
            json={"args_hash": seeded_action.args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        for resp in (missing_resp, other_correct_hash, other_wrong_hash, seeded_resp):
            assert resp.status_code == 404, resp.text
            assert resp.text == missing_resp.text
            assert _comparable_headers(resp) == _comparable_headers(missing_resp)
            assert resp.headers.get("cache-control") == "no-store"
        assert _snapshot_db(app_engine) == before

        # Operator gets the identical 404 on a nonexistent action.
        op_missing = operator.post(
            f"/actions/{missing_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert op_missing.status_code == 404
        assert op_missing.text == missing_resp.text
        assert _comparable_headers(op_missing) == _comparable_headers(missing_resp)

        # Operator can decide a visitor's action even when DEMO_MODE=false.
        app_off = create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=False),
            redis_url=redis_url,
        )
        operator_off = TestClient(app_off)
        operator_off.cookies.set(SESSION_COOKIE_NAME, operator_token)
        op_resp = operator_off.post(
            f"/actions/{action_id}/decision",
            json={"args_hash": args_hash, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        assert op_resp.status_code == 200, op_resp.text
        assert op_resp.json() == {"run_id": str(run_id), "status": "queued"}

        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].action_id == action_id
    assert approvals[0].decision == "approved"
    assert approvals[0].decided_by == "operator"

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert ops_by_type["refund"].order_id == order_id
    assert ops_by_type["refund"].amount_cents == 9000
    assert ops_by_type["email"].recipient == customer_email


def test_injected_decided_by_and_invalid_bodies_give_422_without_changes(
    app_engine: Engine,
    app_db_url: str,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)

    worker = start_worker(
        name="worker-http-422",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, _, action_id, args_hash, _, _ = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )
    finally:
        worker.stop()

    before = _snapshot_db(app_engine)
    bad_payloads: list[dict[str, Any]] = [
        {"args_hash": args_hash, "decision": "approve", "decided_by": "admin"},
        {"args_hash": args_hash, "decision": "approve", "extra": True},
        {"args_hash": args_hash, "decision": "approved"},
        {"args_hash": args_hash, "decision": "rejected"},
        {"args_hash": 12345, "decision": "approve"},
        {"args_hash": args_hash},
        {"decision": "approve"},
        {},
    ]
    for payload in bad_payloads:
        resp = visitor.post(
            f"/actions/{action_id}/decision",
            json=payload,
            headers=CSRF_HEADERS,
        )
        assert resp.status_code == 422, f"{payload!r} -> {resp.status_code}: {resp.text}"
        assert resp.headers.get("cache-control") == "no-store"
        details = resp.json()["detail"]
        assert isinstance(details, list)
        for err in details:
            assert "input" not in err
            assert "ctx" not in err
            assert "url" not in err
        assert _snapshot_db(app_engine) == before


def test_unauthenticated_401_missing_csrf_403_and_demo_off_rejects_visitor(
    app_engine: Engine,
    app_db_url: str,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    anon = TestClient(app)
    visitor, _ = _new_visitor(app)
    visitor_token = _cookie_value(visitor)

    worker = start_worker(
        name="worker-http-auth-csrf",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, _, action_id, args_hash, _, _ = _create_waiting_large_refund(
            app_engine, visitor, worker=worker
        )
    finally:
        worker.stop()

    before = _snapshot_db(app_engine)
    body = {"args_hash": args_hash, "decision": "approve"}

    assert (
        anon.post(f"/actions/{action_id}/decision", json=body, headers=CSRF_HEADERS).status_code
        == 401
    )
    bad_cookie = TestClient(app)
    bad_cookie.cookies.set(SESSION_COOKIE_NAME, "not-a-valid-session-token")
    assert (
        bad_cookie.post(
            f"/actions/{action_id}/decision", json=body, headers=CSRF_HEADERS
        ).status_code
        == 401
    )

    for bad_headers in (
        [],
        [(CSRF_HEADER_NAME, "0")],
        [(CSRF_HEADER_NAME, "1"), (CSRF_HEADER_NAME, "1")],
    ):
        resp = visitor.post(f"/actions/{action_id}/decision", json=body, headers=bad_headers)
        assert resp.status_code == 403
        assert resp.headers.get("cache-control") == "no-store"

    # Old visitor cookie is rejected with 401 when DEMO_MODE=false.
    app_off = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=False),
        redis_url=redis_url,
    )
    visitor_off = TestClient(app_off)
    visitor_off.cookies.set(SESSION_COOKIE_NAME, visitor_token)
    assert (
        visitor_off.post(
            f"/actions/{action_id}/decision", json=body, headers=CSRF_HEADERS
        ).status_code
        == 401
    )
    assert _snapshot_db(app_engine) == before


def test_redis_down_responds_200_quickly_and_reconciler_completes_run(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
) -> None:
    app_live = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app_live)
    visitor_token = _cookie_value(visitor)

    worker_prep = start_worker(
        name="worker-http-redis-prep",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        _, run_refused, action_refused, hash_refused, order_refused, email_refused = (
            _create_waiting_large_refund(app_engine, visitor, worker=worker_prep)
        )
        _, run_hang, action_hang, hash_hang, order_hang, email_hang = _create_waiting_large_refund(
            app_engine, visitor, worker=worker_prep
        )
    finally:
        worker_prep.stop()

    # 1. Connection-refused Redis port returns 200 quickly.
    closed_port = _find_unused_local_port()
    app_refused = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=f"redis://127.0.0.1:{closed_port}/0",
    )
    client_refused = TestClient(app_refused)
    client_refused.cookies.set(SESSION_COOKIE_NAME, visitor_token)
    t0 = time.monotonic()
    resp_refused = client_refused.post(
        f"/actions/{action_refused}/decision",
        json={"args_hash": hash_refused, "decision": "approve"},
        headers=CSRF_HEADERS,
    )
    elapsed_refused = time.monotonic() - t0
    assert resp_refused.status_code == 200, resp_refused.text
    assert elapsed_refused < 4.0
    assert resp_refused.json() == {"run_id": str(run_refused), "status": "queued"}
    assert fetch_run(app_engine, run_refused).status == "queued"

    # 2. Hanging accept-only TCP server also returns 200 quickly.
    stop_event = threading.Event()
    server_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_sock.bind(("127.0.0.1", 0))
    server_sock.listen(1)
    server_sock.settimeout(0.1)
    hang_port = int(server_sock.getsockname()[1])
    accepted: list[socket.socket] = []

    def _accept_and_hang() -> None:
        while not stop_event.is_set():
            try:
                conn_sock, _ = server_sock.accept()
                accepted.append(conn_sock)
            except TimeoutError:
                continue

    t_srv = threading.Thread(target=_accept_and_hang, daemon=True)
    t_srv.start()
    try:
        app_hang = create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=f"redis://127.0.0.1:{hang_port}/0",
        )
        client_hang = TestClient(app_hang)
        client_hang.cookies.set(SESSION_COOKIE_NAME, visitor_token)
        t1 = time.monotonic()
        resp_hang = client_hang.post(
            f"/actions/{action_hang}/decision",
            json={"args_hash": hash_hang, "decision": "approve"},
            headers=CSRF_HEADERS,
        )
        elapsed_hang = time.monotonic() - t1
        assert resp_hang.status_code == 200, resp_hang.text
        assert elapsed_hang < 4.0
        assert resp_hang.json() == {"run_id": str(run_hang), "status": "queued"}
        assert fetch_run(app_engine, run_hang).status == "queued"
    finally:
        stop_event.set()
        t_srv.join(timeout=2)
        for sock in accepted:
            sock.close()
        server_sock.close()

    assert len(_fetch_approvals(app_engine)) == 2

    # Start a real ARQ worker on the live test Redis; reconciler picks up and completes both runs.
    worker_recover = start_worker(
        name="worker-http-reconcile",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        reconcile_interval_s=0.5,
        reconcile_stale_s=1.0,
        wait_for_health=True,
    )
    try:
        wait_for_run_status(app_engine, run_refused, "completed", watch_workers=(worker_recover,))
        wait_for_run_status(app_engine, run_hang, "completed", watch_workers=(worker_recover,))
    finally:
        worker_recover.stop()

    ops = fetch_operations(payments_engine)
    assert len(ops) == 4
    refunds = {op.order_id: op.amount_cents for op in ops if op.type == "refund"}
    emails = {op.recipient: op.template for op in ops if op.type == "email"}
    assert refunds == {order_refused: 9000, order_hang: 9000}
    assert emails == {email_refused: "refund_issued", email_hang: "refund_issued"}


def test_devtools_approve_uses_shared_runs_enqueue_helper(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[tuple[tuple[uuid.UUID, ...], bool]] = []
    target_run = uuid.uuid4()

    async def _fake_enqueue_runs(
        run_ids: tuple[uuid.UUID, ...],
        *,
        raise_if_already_queued: bool = True,
    ) -> tuple[uuid.UUID, ...]:
        calls.append((tuple(run_ids), raise_if_already_queued))
        return tuple(run_ids)

    monkeypatch.setattr(devtools_mod, "enqueue_runs", _fake_enqueue_runs)
    devtools_mod._enqueue_after_decision(target_run)
    assert calls == [((target_run,), False)]
    # Sanity check helper is callable under asyncio.run cleanly.
    assert asyncio.iscoroutinefunction(devtools_mod.enqueue_runs)
