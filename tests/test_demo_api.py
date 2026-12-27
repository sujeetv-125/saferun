"""Tests for Step 8B-1 demo tickets, run start, read endpoints, ownership, and Redis outage."""

from __future__ import annotations

import logging
import os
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
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

from saferun.api.auth import CSRF_HEADER_NAME, CSRF_HEADER_VALUE, SESSION_COOKIE_NAME, AuthSettings
from saferun.api.main import create_app
from saferun.api.passwords import hash_password
from saferun.devtools import create_agent_runs_for_seeded_tickets_with_skipped
from saferun.seed import (
    TICKET_ALICE_2000,
    TICKET_ALICE_5001,
    TICKET_BOB_SHIPPED,
    TICKET_CAROL_WRONG_ORDER,
    seed,
)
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
OPERATOR_PASSWORD = "demo-api-operator-password-99"
FORBIDDEN_RESPONSE_KEYS = frozenset(
    {
        "idempotency_key",
        "lease_owner",
        "lease_expires_at",
        "fencing_token",
        "payload",
        "result",
        "token_hash",
    }
)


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
    for name in ("saferun", "saferun.runs", "saferun.api", "saferun.api.auth"):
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


def _collect_keys(obj: Any) -> set[str]:
    keys: set[str] = set()
    if isinstance(obj, dict):
        for k, v in obj.items():
            keys.add(str(k))
            keys.update(_collect_keys(v))
    elif isinstance(obj, list):
        for item in obj:
            keys.update(_collect_keys(item))
    return keys


def _comparable_headers(response: httpx.Response) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in response.headers.items()
        if k.lower() not in {"date", "content-length"}
    }


@pytest.mark.parametrize(
    ("scenario", "expected_status", "expected_price", "expected_money_type"),
    [
        ("small_refund", "completed", 2000, "refund"),
        ("large_refund", "waiting_approval", 9000, "refund"),
        ("replacement", "completed", 3000, "replacement"),
    ],
)
def test_each_demo_scenario_reaches_expected_status_with_fake_llm(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    operator_hash: str,
    scenario: str,
    expected_status: str,
    expected_price: int,
    expected_money_type: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, subject = _new_visitor(app)

    create_resp = visitor.post(
        "/demo/tickets",
        json={"scenario": scenario},
        headers=CSRF_HEADERS,
    )
    assert create_resp.status_code == 201, create_resp.text
    ticket_id = uuid.UUID(create_resp.json()["ticket_id"])
    assert create_resp.json() == {"ticket_id": str(ticket_id)}

    # Verify synthetic customer, order, and ticket created properly.
    with app_engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT c.email, o.id AS order_id, o.price_cents, o.status AS order_status,
                       o.delivered_at, t.owner_subject, t.order_ref
                FROM tickets t
                JOIN customers c ON c.id = t.customer_id
                JOIN orders o ON o.customer_id = c.id
                WHERE t.id = :tid
                """
            ),
            {"tid": ticket_id},
        ).one()
    assert row.email.endswith("@example.com")
    assert row.price_cents == expected_price
    assert row.order_status == "delivered"
    assert row.delivered_at is not None
    assert row.owner_subject == subject
    assert row.order_ref == str(row.order_id)

    worker = start_worker(
        name=f"worker-demo-{scenario}",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        start_resp = visitor.post(f"/tickets/{ticket_id}/runs", headers=CSRF_HEADERS)
        assert start_resp.status_code == 202, start_resp.text
        body = start_resp.json()
        run_id = uuid.UUID(body["run_id"])
        assert body == {"run_id": str(run_id), "status": "queued"}

        # Starting again returns 200 with the existing run.
        repeat_resp = visitor.post(f"/tickets/{ticket_id}/runs", headers=CSRF_HEADERS)
        assert repeat_resp.status_code == 200
        assert repeat_resp.json()["run_id"] == str(run_id)

        wait_for_run_status(app_engine, run_id, expected_status, watch_workers=(worker,))
    finally:
        worker.stop()

    # Starting again after completion/waiting_approval still returns 200 with the same run.
    after_resp = visitor.post(f"/tickets/{ticket_id}/runs", headers=CSRF_HEADERS)
    assert after_resp.status_code == 200
    assert after_resp.json() == {"run_id": str(run_id), "status": expected_status}

    detail_resp = visitor.get(f"/runs/{run_id}")
    assert detail_resp.status_code == 200, detail_resp.text
    detail = detail_resp.json()
    assert detail["id"] == str(run_id)
    assert detail["ticket_id"] == str(ticket_id)
    assert detail["status"] == expected_status
    event_ids = [e["id"] for e in detail["events"]]
    assert event_ids == sorted(event_ids)
    assert event_ids == [e.id for e in fetch_events(app_engine, run_id)]
    assert all(set(e.keys()) == {"id", "type", "created_at"} for e in detail["events"])

    db_actions = fetch_actions(app_engine, run_id)
    ops = fetch_operations(payments_engine)
    if expected_status == "waiting_approval":
        assert len(ops) == 0
        assert len(db_actions) == 1
        money_action = db_actions[0]
        assert detail["pending_approval"] == {
            "action_id": str(money_action.id),
            "args_hash": money_action.args_hash,
            "args": money_action.args,
        }
        assert detail["pending_approval"]["args"] == {
            "order_id": str(row.order_id),
            "amount_cents": expected_price,
        }
    else:
        assert detail["pending_approval"] is None
        assert len(ops) == 2
        assert {op.type for op in ops} == {expected_money_type, "email"}
        money_action = next(a for a in db_actions if a.type == expected_money_type)
        assert money_action.status == "succeeded"

    action_by_type = {a["type"]: a for a in detail["actions"]}
    assert expected_money_type in action_by_type
    assert set(action_by_type[expected_money_type].keys()) == {
        "id",
        "type",
        "amount_cents",
        "status",
        "created_at",
        "updated_at",
    }
    if expected_money_type == "refund":
        assert action_by_type["refund"]["amount_cents"] == expected_price
    else:
        assert action_by_type["replacement"]["amount_cents"] is None


def test_demo_ticket_validation_rejects_unknown_fields_and_operator(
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
    operator = _new_operator(app)

    for payload in (
        {"scenario": "small_refund", "amount_cents": 100},
        {"scenario": "small_refund", "body": "override"},
        {"scenario": "unknown"},
        {},
    ):
        resp = visitor.post("/demo/tickets", json=payload, headers=CSRF_HEADERS)
        assert resp.status_code == 422, f"{payload!r} -> {resp.status_code}: {resp.text}"

    op_resp = operator.post(
        "/demo/tickets",
        json={"scenario": "small_refund"},
        headers=CSRF_HEADERS,
    )
    assert op_resp.status_code == 403

    with app_engine.connect() as conn:
        assert int(conn.execute(text("SELECT count(*) FROM tickets")).scalar_one()) == 0


def test_demo_ticket_cap_of_five_sequential_and_concurrent(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor_a, subject_a = _new_visitor(app)
    token_a = _cookie_value(visitor_a)

    # Concurrent burst of 10 requests with the same visitor session must yield 5x 201 and 5x 429.
    barrier = threading.Barrier(10)
    statuses: list[int] = []
    lock = threading.Lock()

    def _submit() -> None:
        thread_client = TestClient(app)
        thread_client.cookies.set(SESSION_COOKIE_NAME, token_a)
        barrier.wait()
        resp = thread_client.post(
            "/demo/tickets",
            json={"scenario": "small_refund"},
            headers=CSRF_HEADERS,
        )
        with lock:
            statuses.append(resp.status_code)

    threads = [threading.Thread(target=_submit) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
        assert not t.is_alive()

    assert sorted(statuses) == [201] * 5 + [429] * 5

    # Sequential 6th call also returns 429.
    extra = visitor_a.post(
        "/demo/tickets",
        json={"scenario": "replacement"},
        headers=CSRF_HEADERS,
    )
    assert extra.status_code == 429

    with app_engine.connect() as conn:
        t_count = int(
            conn.execute(
                text("SELECT count(*) FROM tickets WHERE owner_subject = :s"),
                {"s": subject_a},
            ).scalar_one()
        )
        c_count = int(conn.execute(text("SELECT count(*) FROM customers")).scalar_one())
        o_count = int(conn.execute(text("SELECT count(*) FROM orders")).scalar_one())
    assert (t_count, c_count, o_count) == (5, 5, 5)

    # A second visitor session has its own independent cap of 5.
    visitor_b, _ = _new_visitor(app)
    for _ in range(5):
        r = visitor_b.post("/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS)
        assert r.status_code == 201
    r6 = visitor_b.post("/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS)
    assert r6.status_code == 429


def test_concurrent_run_starts_create_one_run_and_one_refund(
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
    token = _cookie_value(visitor)
    create_resp = visitor.post(
        "/demo/tickets",
        json={"scenario": "small_refund"},
        headers=CSRF_HEADERS,
    )
    assert create_resp.status_code == 201
    ticket_id = uuid.UUID(create_resp.json()["ticket_id"])

    barrier = threading.Barrier(8)
    results: list[tuple[int, dict[str, Any]]] = []
    lock = threading.Lock()

    def _start() -> None:
        thread_client = TestClient(app)
        thread_client.cookies.set(SESSION_COOKIE_NAME, token)
        barrier.wait()
        resp = thread_client.post(f"/tickets/{ticket_id}/runs", headers=CSRF_HEADERS)
        with lock:
            results.append((resp.status_code, resp.json()))

    threads = [threading.Thread(target=_start) for _ in range(8)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
        assert not t.is_alive()

    status_codes = sorted(code for code, _ in results)
    assert status_codes == [200] * 7 + [202]
    run_ids = {body["run_id"] for _, body in results}
    assert len(run_ids) == 1
    run_id = uuid.UUID(next(iter(run_ids)))

    with app_engine.connect() as conn:
        run_count = int(
            conn.execute(
                text("SELECT count(*) FROM runs WHERE ticket_id = :tid"),
                {"tid": ticket_id},
            ).scalar_one()
        )
    assert run_count == 1

    worker = start_worker(
        name="worker-concurrent-runs",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    assert sorted(op.type for op in ops) == ["email", "refund"]
    refund_ops = [op for op in ops if op.type == "refund"]
    assert len(refund_ops) == 1
    assert refund_ops[0].amount_cents == 2000


def test_ownership_isolation_identical_404_filtered_lists_and_operator_sees_all(
    app_engine: Engine,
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

    tid_a = uuid.UUID(
        visitor_a.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).json()["ticket_id"]
    )
    tid_b = uuid.UUID(
        visitor_b.post(
            "/demo/tickets", json={"scenario": "large_refund"}, headers=CSRF_HEADERS
        ).json()["ticket_id"]
    )
    rid_a = uuid.UUID(
        visitor_a.post(f"/tickets/{tid_a}/runs", headers=CSRF_HEADERS).json()["run_id"]
    )
    rid_b = uuid.UUID(
        visitor_b.post(f"/tickets/{tid_b}/runs", headers=CSRF_HEADERS).json()["run_id"]
    )
    rid_seeded = uuid.UUID(
        operator.post(f"/tickets/{TICKET_ALICE_2000}/runs", headers=CSRF_HEADERS).json()["run_id"]
    )

    # Seed one action per run so GET /ledger filtering is verified directly.
    with app_engine.begin() as conn:
        for idx, (tid, rid, amount) in enumerate(
            (
                (tid_a, rid_a, 2000),
                (tid_b, rid_b, 9000),
                (TICKET_ALICE_2000, rid_seeded, 2000),
            ),
            start=1,
        ):
            info = conn.execute(
                text(
                    """
                    SELECT t.customer_id, o.id AS order_id, o.price_cents
                    FROM tickets t
                    JOIN orders o ON o.customer_id = t.customer_id
                    WHERE t.id = :tid
                    ORDER BY o.price_cents ASC, o.id ASC
                    LIMIT 1
                    """
                ),
                {"tid": tid},
            ).one()
            conn.execute(
                text(
                    """
                    INSERT INTO actions (
                        run_id, type, customer_id, order_id, order_price_cents, amount_cents,
                        args, args_hash, idempotency_key, is_auto, status
                    )
                    VALUES (
                        :run_id, 'refund', :customer_id, :order_id, :price, :amount,
                        CAST(:args AS jsonb), :args_hash, :idem_key, :is_auto, :status
                    )
                    """
                ),
                {
                    "run_id": rid,
                    "customer_id": info.customer_id,
                    "order_id": info.order_id,
                    "price": info.price_cents,
                    "amount": amount,
                    "args": f'{{"order_id":"{info.order_id}","amount_cents":{amount}}}',
                    "args_hash": f"hash-{idx}",
                    "idem_key": f"{rid}:refund",
                    "is_auto": amount <= 5000,
                    "status": "proposed" if amount <= 5000 else "awaiting_approval",
                },
            )

    missing_id = uuid.uuid4()

    # Visitor A gets identical 404 on nonexistent, visitor B's, and seeded tickets/runs.
    missing_ticket = visitor_a.get(f"/tickets/{missing_id}")
    b_ticket = visitor_a.get(f"/tickets/{tid_b}")
    seeded_ticket = visitor_a.get(f"/tickets/{TICKET_ALICE_2000}")
    for resp in (b_ticket, seeded_ticket):
        assert resp.status_code == 404
        assert resp.text == missing_ticket.text
        assert _comparable_headers(resp) == _comparable_headers(missing_ticket)

    missing_start = visitor_a.post(f"/tickets/{missing_id}/runs", headers=CSRF_HEADERS)
    b_start = visitor_a.post(f"/tickets/{tid_b}/runs", headers=CSRF_HEADERS)
    seeded_start = visitor_a.post(f"/tickets/{TICKET_ALICE_2000}/runs", headers=CSRF_HEADERS)
    for resp in (b_start, seeded_start):
        assert resp.status_code == 404
        assert resp.text == missing_start.text
        assert _comparable_headers(resp) == _comparable_headers(missing_start)

    missing_run = visitor_a.get(f"/runs/{missing_id}")
    b_run = visitor_a.get(f"/runs/{rid_b}")
    seeded_run = visitor_a.get(f"/runs/{rid_seeded}")
    for resp in (b_run, seeded_run):
        assert resp.status_code == 404
        assert resp.text == missing_run.text
        assert _comparable_headers(resp) == _comparable_headers(missing_run)

    # Lists are strictly filtered per visitor.
    assert [t["id"] for t in visitor_a.get("/tickets").json()] == [str(tid_a)]
    assert [t["id"] for t in visitor_b.get("/tickets").json()] == [str(tid_b)]
    assert [a["run_id"] for a in visitor_a.get("/ledger").json()] == [str(rid_a)]
    assert [a["run_id"] for a in visitor_b.get("/ledger").json()] == [str(rid_b)]

    # Operator sees all tickets, runs, and ledger actions.
    op_tickets = {t["id"] for t in operator.get("/tickets").json()}
    assert {str(tid_a), str(tid_b), str(TICKET_ALICE_2000), str(TICKET_ALICE_5001)}.issubset(
        op_tickets
    )
    assert len(op_tickets) == 13
    assert operator.get(f"/tickets/{tid_a}").status_code == 200
    assert operator.get(f"/tickets/{tid_b}").status_code == 200
    assert operator.get(f"/runs/{rid_a}").status_code == 200
    assert operator.get(f"/runs/{rid_b}").status_code == 200
    assert operator.get(f"/runs/{rid_seeded}").status_code == 200
    op_ledger_runs = {a["run_id"] for a in operator.get("/ledger").json()}
    assert op_ledger_runs == {str(rid_a), str(rid_b), str(rid_seeded)}


def test_ticket_order_fields_scoped_to_ticket_customer_and_safe_for_non_uuid(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    seed(app_engine)
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)
    operator = _new_operator(app)

    demo_tid = visitor.post(
        "/demo/tickets", json={"scenario": "large_refund"}, headers=CSRF_HEADERS
    ).json()["ticket_id"]

    # Visitor gets item name, price, and delivery date for their own order.
    visitor_ticket = visitor.get(f"/tickets/{demo_tid}").json()
    assert visitor_ticket["order_product_name"] == "Noise-Cancelling Headphones"
    assert visitor_ticket["order_price_cents"] == 9000
    assert visitor_ticket["order_delivered_at"] is not None

    visitor_list = visitor.get("/tickets").json()
    assert len(visitor_list) == 1
    assert visitor_list[0]["order_product_name"] == "Noise-Cancelling Headphones"
    assert visitor_list[0]["order_price_cents"] == 9000
    assert visitor_list[0]["order_delivered_at"] is not None

    # Cross-customer order_ref (Carol referencing Bob's order) must not leak Bob's order details.
    carol_ticket = operator.get(f"/tickets/{TICKET_CAROL_WRONG_ORDER}").json()
    assert carol_ticket["order_product_name"] is None
    assert carol_ticket["order_price_cents"] is None
    assert carol_ticket["order_delivered_at"] is None

    # Own undelivered order exposes name and price, with delivered_at = None.
    bob_shipped = operator.get(f"/tickets/{TICKET_BOB_SHIPPED}").json()
    assert bob_shipped["order_product_name"] == "Webcam Cover"
    assert bob_shipped["order_price_cents"] == 2500
    assert bob_shipped["order_delivered_at"] is None

    # Non-UUID order_ref must not error and leaves order fields None.
    bad_ref_tid = uuid.uuid4()
    with app_engine.begin() as conn:
        alice_id = conn.execute(
            text("SELECT customer_id FROM tickets WHERE id = :tid"),
            {"tid": TICKET_ALICE_2000},
        ).scalar_one()
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :customer_id, 'Bad ref', 'Body', 'not-a-uuid')
                """
            ),
            {"id": bad_ref_tid, "customer_id": alice_id},
        )
    bad_ticket = operator.get(f"/tickets/{bad_ref_tid}").json()
    assert bad_ticket["order_product_name"] is None
    assert bad_ticket["order_price_cents"] is None
    assert bad_ticket["order_delivered_at"] is None


def test_unauthenticated_401_and_missing_csrf_403(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    anon = TestClient(app)
    some_id = uuid.uuid4()

    assert (
        anon.post("/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS)
    ).status_code == 401
    assert anon.get("/tickets").status_code == 401
    assert anon.get(f"/tickets/{some_id}").status_code == 401
    assert anon.post(f"/tickets/{some_id}/runs", headers=CSRF_HEADERS).status_code == 401
    assert anon.get(f"/runs/{some_id}").status_code == 401
    assert anon.get("/ledger").status_code == 401

    visitor, _ = _new_visitor(app)
    tid = visitor.post(
        "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
    ).json()["ticket_id"]

    for bad_headers in (
        [],
        [(CSRF_HEADER_NAME, "0")],
        [(CSRF_HEADER_NAME, "1"), (CSRF_HEADER_NAME, "1")],
    ):
        assert (
            visitor.post(
                "/demo/tickets",
                json={"scenario": "small_refund"},
                headers=bad_headers,
            ).status_code
            == 403
        )
        assert visitor.post(f"/tickets/{tid}/runs", headers=bad_headers).status_code == 403

    # Demo off also enforces CSRF before 404.
    app_off = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=False),
        redis_url=redis_url,
    )
    assert (
        TestClient(app_off).post("/demo/tickets", json={"scenario": "small_refund"}).status_code
        == 403
    )


def test_demo_off_blocks_creation_and_old_visitor_sessions_but_allows_operator(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app_on = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor_on, _ = _new_visitor(app_on)
    visitor_token = _cookie_value(visitor_on)
    tid = visitor_on.post(
        "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
    ).json()["ticket_id"]
    rid = visitor_on.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).json()["run_id"]

    operator_on = _new_operator(app_on)
    operator_token = _cookie_value(operator_on)

    # Recreate app with DEMO_MODE=false pointing at the same DB containing the old visitor session.
    app_off = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=False),
        redis_url=redis_url,
    )
    visitor_off = TestClient(app_off)
    visitor_off.cookies.set(SESSION_COOKIE_NAME, visitor_token)

    assert (
        visitor_off.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).status_code
        == 404
    )
    assert visitor_off.get("/auth/me").status_code == 401
    assert visitor_off.get("/tickets").status_code == 401
    assert visitor_off.get(f"/tickets/{tid}").status_code == 401
    assert visitor_off.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).status_code == 401
    assert visitor_off.get(f"/runs/{rid}").status_code == 401
    assert visitor_off.get("/ledger").status_code == 401

    anon_off = TestClient(app_off)
    assert (
        anon_off.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).status_code
        == 404
    )

    operator_off = TestClient(app_off)
    operator_off.cookies.set(SESSION_COOKIE_NAME, operator_token)
    assert (
        operator_off.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).status_code
        == 404
    )
    assert operator_off.get("/auth/me").status_code == 200
    assert operator_off.get("/tickets").status_code == 200
    assert operator_off.get(f"/runs/{rid}").status_code == 200
    assert operator_off.get("/ledger").status_code == 200


def test_redis_down_responds_202_quickly_and_reconciler_recovers_run(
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
    visitor_live, _ = _new_visitor(app_live)
    visitor_token = _cookie_value(visitor_live)
    tid = visitor_live.post(
        "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
    ).json()["ticket_id"]

    closed_port = _find_unused_local_port()
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=f"redis://127.0.0.1:{closed_port}/0",
    )
    visitor = TestClient(app)
    visitor.cookies.set(SESSION_COOKIE_NAME, visitor_token)

    t0 = time.monotonic()
    resp = visitor.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS)
    elapsed = time.monotonic() - t0
    assert resp.status_code == 202, resp.text
    assert elapsed < 4.0
    body = resp.json()
    run_id = uuid.UUID(body["run_id"])
    assert body == {"run_id": str(run_id), "status": "queued"}
    assert fetch_run(app_engine, run_id).status == "queued"

    # Also verify a hanging accept-only TCP server finishes quickly (< 4s).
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
        visitor_hang_live, _ = _new_visitor(app_live)
        visitor_hang_token = _cookie_value(visitor_hang_live)
        tid_hang = visitor_hang_live.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).json()["ticket_id"]

        app_hang = create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=f"redis://127.0.0.1:{hang_port}/0",
        )
        visitor_hang = TestClient(app_hang)
        visitor_hang.cookies.set(SESSION_COOKIE_NAME, visitor_hang_token)
        t1 = time.monotonic()
        hang_resp = visitor_hang.post(f"/tickets/{tid_hang}/runs", headers=CSRF_HEADERS)
        hang_elapsed = time.monotonic() - t1
        assert hang_resp.status_code == 202, hang_resp.text
        assert hang_elapsed < 4.0
        hang_run_id = uuid.UUID(hang_resp.json()["run_id"])
    finally:
        stop_event.set()
        t_srv.join(timeout=2)
        for s in accepted:
            s.close()
        server_sock.close()

    # Now start a real ARQ worker pointing at the real test Redis; reconciler picks up both runs.
    worker = start_worker(
        name="worker-reconcile-api",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        reconcile_interval_s=0.5,
        reconcile_stale_s=1.0,
        wait_for_health=True,
    )
    try:
        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
        wait_for_run_status(app_engine, hang_run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    ops = fetch_operations(payments_engine)
    assert {op.idempotency_key for op in ops} == {
        f"{run_id}:refund",
        f"{run_id}:email",
        f"{hang_run_id}:refund",
        f"{hang_run_id}:email",
    }


def test_responses_contain_no_idempotency_keys_lease_tokens_or_raw_payloads(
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
    secret_sentinel = "INTERNAL-SECRET-ERROR-SENTINEL-XYZ"

    create_resp = visitor.post(
        "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
    )
    tid = create_resp.json()["ticket_id"]
    start_resp = visitor.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS)
    run_id = uuid.UUID(start_resp.json()["run_id"])

    worker = start_worker(
        name="worker-redact-check",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    # Inject a synthetic run_event containing secrets and idempotency keys in payload.
    with app_engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO run_events (run_id, type, payload)
                VALUES (:rid, 'debug.internal', CAST(:payload AS jsonb))
                """
            ),
            {
                "rid": run_id,
                "payload": (
                    f'{{"error":"{secret_sentinel}","idempotency_key":"{run_id}:refund",'
                    '"lease_owner":"secret-owner","fencing_token":42}'
                ),
            },
        )

    idempotency_keys = [a.idempotency_key for a in fetch_actions(app_engine, run_id)]
    assert len(idempotency_keys) == 2

    responses = [
        create_resp,
        start_resp,
        visitor.get("/tickets"),
        visitor.get(f"/tickets/{tid}"),
        visitor.get(f"/runs/{run_id}"),
        visitor.get("/ledger"),
    ]
    for resp in responses:
        assert resp.status_code in (200, 201, 202), resp.text
        parsed_keys = _collect_keys(resp.json())
        assert parsed_keys.isdisjoint(FORBIDDEN_RESPONSE_KEYS), parsed_keys
        assert secret_sentinel not in resp.text
        assert "secret-owner" not in resp.text
        for key in idempotency_keys:
            assert key not in resp.text


def test_agent_all_skips_owned_tickets(
    app_engine: Engine,
    app_db_url: str,
    redis_url: str,
    operator_hash: str,
) -> None:
    seed(app_engine)
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    visitor, _ = _new_visitor(app)
    demo_tid = uuid.UUID(
        visitor.post(
            "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
        ).json()["ticket_id"]
    )
    # Mark one seeded ticket as visitor-owned too.
    with app_engine.begin() as conn:
        conn.execute(
            text("UPDATE tickets SET owner_subject = 'visitor:owned-seed' WHERE id = :tid"),
            {"tid": TICKET_ALICE_2000},
        )

    created, skipped = create_agent_runs_for_seeded_tickets_with_skipped(app_engine)
    assert len(created) == 10
    assert [(s.ticket_id, s.run_id, s.status) for s in skipped] == [(TICKET_ALICE_2000, None, None)]

    with app_engine.connect() as conn:
        owned_runs = int(
            conn.execute(
                text(
                    """
                    SELECT count(*)
                    FROM runs r
                    JOIN tickets t ON t.id = r.ticket_id
                    WHERE t.owner_subject IS NOT NULL
                    """
                )
            ).scalar_one()
        )
    assert owned_runs == 0

    # Verify CLI output also skips the owned ticket and creates no runs for owned tickets.
    env = os.environ.copy()
    env["DATABASE_URL"] = app_db_url
    env["REDIS_URL"] = redis_url
    proc = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "agent-all"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert str(TICKET_ALICE_2000) in proc.stdout
    assert "reason=owned" in proc.stdout
    assert str(demo_tid) not in proc.stdout
    with app_engine.connect() as conn:
        owned_runs_after = int(
            conn.execute(
                text(
                    """
                    SELECT count(*)
                    FROM runs r
                    JOIN tickets t ON t.id = r.ticket_id
                    WHERE t.owner_subject IS NOT NULL
                    """
                )
            ).scalar_one()
        )
    assert owned_runs_after == 0
