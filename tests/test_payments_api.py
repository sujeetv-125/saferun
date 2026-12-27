"""Tests for Step 9 Part B: GET /runs/{run_id}/payments and FastAPI static serving."""

from __future__ import annotations

import http.server
import json
import logging
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from pathlib import Path
from typing import Any
from urllib.parse import unquote

import httpx
import pytest
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

from saferun.api.auth import (
    CSRF_HEADER_NAME,
    CSRF_HEADER_VALUE,
    AuthSettings,
)
from saferun.api.main import create_app
from saferun.api.passwords import hash_password
from saferun.api.payments_client import PAYMENTS_UNAVAILABLE_DETAIL
from saferun.seed import TICKET_ALICE_2000, seed
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    PaymentsServer,
    ensure_and_reset_db,
    fetch_actions,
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
OPERATOR_PASSWORD = "payments-api-operator-password-99"
EXPECTED_PAYMENT_KEYS = frozenset({"type", "amount_cents", "status", "created_at"})


class _SpyPaymentsServer:
    """Minimal HTTP server recording every requested path and serving stubbed responses."""

    def __init__(
        self,
        *,
        records_by_key: dict[str, dict[str, Any]] | None = None,
        status_override: int | None = None,
        delay_s: float = 0.0,
    ) -> None:
        self.paths: list[str] = []
        self._lock = threading.Lock()
        self.records_by_key = records_by_key or {}
        self.status_override = status_override
        self.delay_s = delay_s
        outer = self

        class Handler(http.server.BaseHTTPRequestHandler):
            def do_GET(self) -> None:  # noqa: N802
                with outer._lock:
                    outer.paths.append(self.path)
                if outer.delay_s > 0:
                    time.sleep(outer.delay_s)
                if outer.status_override is not None:
                    self._send_json(outer.status_override, {"detail": "fault"})
                    return
                if self.path == "/operations":
                    self._send_json(500, {"detail": "list-all endpoint must never be called"})
                    return
                if self.path.startswith("/operations/"):
                    key = unquote(self.path[len("/operations/") :])
                    record = outer.records_by_key.get(key)
                    if record is None:
                        self._send_json(404, {"detail": "Operation not found"})
                    else:
                        self._send_json(200, record)
                    return
                self._send_json(404, {"detail": "Not found"})

            def _send_json(self, code: int, body: dict[str, Any]) -> None:
                raw = json.dumps(body).encode("utf-8")
                self.send_response(code)
                self.send_header("Content-Type", "application/json")
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                try:
                    self.wfile.write(raw)
                except BrokenPipeError:
                    pass

            def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
                del format, args

        self._server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), Handler)
        self.port = int(self._server.server_address[1])
        self.base_url = f"http://127.0.0.1:{self.port}"
        self._thread = threading.Thread(target=self._server.serve_forever, daemon=True)

    def __enter__(self) -> _SpyPaymentsServer:
        self._thread.start()
        return self

    def __exit__(self, *_: Any) -> None:
        self._server.shutdown()
        self._server.server_close()
        self._thread.join(timeout=5.0)


def _find_unused_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _comparable_headers(response: httpx.Response) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in response.headers.items()
        if k.lower() not in {"date", "content-length"}
    }


def _make_settings(operator_hash: str, *, demo_mode: bool = True) -> AuthSettings:
    return AuthSettings(
        operator_username="operator",
        operator_password_hash=operator_hash,
        demo_mode=demo_mode,
        cookie_secure=False,
        operator_session_seconds=28800,
        visitor_session_seconds=3600,
    )


def _new_visitor(app: Any) -> TestClient:
    client = TestClient(app)
    resp = client.post("/auth/demo", headers=CSRF_HEADERS)
    assert resp.status_code == 200, resp.text
    return client


def _new_operator(app: Any) -> TestClient:
    client = TestClient(app)
    resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": OPERATOR_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert resp.status_code == 200, resp.text
    return client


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
    for name in ("saferun", "saferun.api", "saferun.api.payments_client"):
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
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[None]:
    redis_url = resolve_test_redis_url()
    monkeypatch.setenv("REDIS_URL", redis_url)
    flush_redis(redis_url)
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
        flush_redis(redis_url)


def test_run_payments_endpoint_ownership_auth_identical_404_and_no_secret_fields(
    app_engine: Engine,
    app_db_url: str,
    payments_server: PaymentsServer,
    operator_hash: str,
) -> None:
    seed(app_engine)
    redis_url = resolve_test_redis_url()
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        payments_url=payments_server.base_url,
    )
    visitor_a = _new_visitor(app)
    visitor_b = _new_visitor(app)
    operator = _new_operator(app)
    anon = TestClient(app)

    worker = start_worker(
        name="worker-payments-api",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        t_resp = visitor_a.post(
            "/demo/tickets",
            json={"scenario": "small_refund"},
            headers=CSRF_HEADERS,
        )
        assert t_resp.status_code == 201
        tid = uuid.UUID(t_resp.json()["ticket_id"])
        r_resp = visitor_a.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS)
        assert r_resp.status_code == 202
        run_id = uuid.UUID(r_resp.json()["run_id"])
        wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))

        seed_run_resp = operator.post(f"/tickets/{TICKET_ALICE_2000}/runs", headers=CSRF_HEADERS)
        assert seed_run_resp.status_code == 202
        seeded_run_id = uuid.UUID(seed_run_resp.json()["run_id"])
        wait_for_run_status(app_engine, seeded_run_id, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    actions = fetch_actions(app_engine, run_id)
    action_keys = {a.idempotency_key for a in actions}
    assert len(action_keys) == 2

    # 401 when unauthenticated.
    assert anon.get(f"/runs/{run_id}/payments").status_code == 401

    # Visitor A sees only type, amount_cents, status, created_at (never keys or recipients).
    a_resp = visitor_a.get(f"/runs/{run_id}/payments")
    assert a_resp.status_code == 200, a_resp.text
    assert a_resp.headers.get("cache-control") == "no-store"
    records = a_resp.json()
    assert len(records) == 2
    for rec in records:
        assert set(rec.keys()) == EXPECTED_PAYMENT_KEYS
    raw_text = a_resp.text
    for key in action_keys:
        assert key not in raw_text
    assert "@example.com" not in raw_text
    assert "recipient" not in raw_text
    assert "idempotency_key" not in raw_text
    by_type = {rec["type"]: rec for rec in records}
    assert by_type["refund"]["amount_cents"] == 2000
    assert by_type["refund"]["status"] == "succeeded"
    assert by_type["email"]["amount_cents"] is None
    assert by_type["email"]["status"] == "succeeded"

    # Operator can also inspect visitor A's run payments.
    op_resp = operator.get(f"/runs/{run_id}/payments")
    assert op_resp.status_code == 200
    assert op_resp.json() == records

    # Identical 404 as GET /runs/{run_id} for visitor B, seeded run, and nonexistent UUID.
    missing_id = uuid.uuid4()
    for target in (run_id, seeded_run_id, missing_id):
        detail_404 = visitor_b.get(f"/runs/{target}")
        pay_404 = visitor_b.get(f"/runs/{target}/payments")
        assert detail_404.status_code == 404
        assert pay_404.status_code == 404
        assert pay_404.text == detail_404.text
        assert _comparable_headers(pay_404) == _comparable_headers(detail_404)

    # Demo-off rejects visitor session with 401 while operator still succeeds.
    app_demo_off = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=False),
        redis_url=redis_url,
        payments_url=payments_server.base_url,
    )
    v_off = TestClient(app_demo_off)
    v_off.cookies.update(visitor_a.cookies)
    assert v_off.get(f"/runs/{run_id}/payments").status_code == 401
    op_off = _new_operator(app_demo_off)
    assert op_off.get(f"/runs/{run_id}/payments").status_code == 200


def test_run_payments_uses_per_key_endpoint_never_list_all_and_omits_404_keys(
    app_engine: Engine,
    operator_hash: str,
) -> None:
    seed(app_engine)
    redis_url = resolve_test_redis_url()
    # Create a run with two saved actions directly (one recorded, one returning 404).
    key_found = "k-found-1"
    key_missing = "k-missing-2"
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Spy User')"),
            {"id": cid, "email": f"spy-{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Cable', 2000, 'delivered', clock_timestamp() - interval '1 day')
                """
            ),
            {"id": oid, "cid": cid},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Spy', 'Refund', :order_ref)
                """
            ),
            {"id": tid, "cid": cid, "order_ref": str(oid)},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'running')"),
            {"id": rid, "tid": tid},
        )
        conn.execute(
            text(
                """
                INSERT INTO actions (
                    id, run_id, type, customer_id, order_id, order_price_cents,
                    amount_cents, args, args_hash, idempotency_key, is_auto, status
                )
                VALUES
                    (:id1, :rid, 'refund', :cid, :oid, 2000, 2000,
                     CAST(:args1 AS jsonb), 'h1', :k1, true, 'executing'),
                    (:id2, :rid, 'email', :cid, :oid, 2000, NULL,
                     CAST(:args2 AS jsonb), 'h2', :k2, true, 'proposed')
                """
            ),
            {
                "id1": uuid.uuid4(),
                "id2": uuid.uuid4(),
                "rid": rid,
                "cid": cid,
                "oid": oid,
                "args1": '{"amount_cents":2000}',
                "args2": '{"template":"refund_issued"}',
                "k1": key_found,
                "k2": key_missing,
            },
        )

    stub_record = {
        "id": str(uuid.uuid4()),
        "idempotency_key": key_found,
        "type": "refund",
        "request_hash": "abc",
        "order_id": str(oid),
        "amount_cents": 2000,
        "recipient": "secret-email@example.com",
        "template": None,
        "response": {"status": "succeeded"},
        "created_at": "2026-12-27T10:00:00+00:00",
    }
    with _SpyPaymentsServer(records_by_key={key_found: stub_record}) as spy:
        app = create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            payments_url=spy.base_url,
        )
        operator = _new_operator(app)
        resp = operator.get(f"/runs/{rid}/payments")
        assert resp.status_code == 200, resp.text
        assert resp.json() == [
            {
                "type": "refund",
                "amount_cents": 2000,
                "status": "succeeded",
                "created_at": "2026-12-27T10:00:00Z",
            }
        ]
        assert "secret-email@example.com" not in resp.text
        assert key_found not in resp.text
        assert "/operations" not in spy.paths
        assert set(spy.paths) == {f"/operations/{key_found}", f"/operations/{key_missing}"}


def test_run_payments_returns_503_quickly_when_payments_down_slow_or_erroring(
    app_engine: Engine,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    redis_url = resolve_test_redis_url()
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Down User')"),
            {"id": cid, "email": f"down-{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Item', 2000, 'delivered', clock_timestamp() - interval '1 day')
                """
            ),
            {"id": oid, "cid": cid},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Down', 'Refund', :order_ref)
                """
            ),
            {"id": tid, "cid": cid, "order_ref": str(oid)},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'running')"),
            {"id": rid, "tid": tid},
        )
        conn.execute(
            text(
                """
                INSERT INTO actions (
                    id, run_id, type, customer_id, order_id, order_price_cents,
                    amount_cents, args, args_hash, idempotency_key, is_auto, status
                )
                VALUES (
                    :aid, :rid, 'refund', :cid, :oid, 2000, 2000,
                    CAST(:args AS jsonb), 'h1', 'down-key-1', true, 'executing'
                )
                """
            ),
            {
                "aid": uuid.uuid4(),
                "rid": rid,
                "cid": cid,
                "oid": oid,
                "args": '{"amount_cents":2000}',
            },
        )

    # 1. Connection refused.
    closed_url = f"http://127.0.0.1:{_find_unused_port()}"
    app_down = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        payments_url=closed_url,
        payments_timeout_s=0.5,
    )
    op_down = _new_operator(app_down)
    t0 = time.monotonic()
    r_down = op_down.get(f"/runs/{rid}/payments")
    assert time.monotonic() - t0 < 2.0
    assert r_down.status_code == 503
    assert r_down.headers.get("cache-control") == "no-store"
    assert r_down.json() == {"detail": PAYMENTS_UNAVAILABLE_DETAIL}

    # 2. Slow/hanging payment service times out quickly.
    with _SpyPaymentsServer(delay_s=2.0) as slow_srv:
        app_slow = create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            payments_url=slow_srv.base_url,
            payments_timeout_s=0.3,
        )
        op_slow = _new_operator(app_slow)
        t0 = time.monotonic()
        r_slow = op_slow.get(f"/runs/{rid}/payments")
        assert time.monotonic() - t0 < 1.5
        assert r_slow.status_code == 503
        assert r_slow.json() == {"detail": PAYMENTS_UNAVAILABLE_DETAIL}

    # 3. Payment service returns 500.
    with _SpyPaymentsServer(status_override=500) as err_srv:
        app_err = create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            payments_url=err_srv.base_url,
            payments_timeout_s=0.5,
        )
        op_err = _new_operator(app_err)
        r_err = op_err.get(f"/runs/{rid}/payments")
        assert r_err.status_code == 503
        assert r_err.json() == {"detail": PAYMENTS_UNAVAILABLE_DETAIL}

    # 4. Missing PAYMENTS_URL returns 503.
    monkeypatch.delenv("PAYMENTS_URL", raising=False)
    app_unset = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        payments_url=None,
    )
    op_unset = _new_operator(app_unset)
    r_unset = op_unset.get(f"/runs/{rid}/payments")
    assert r_unset.status_code == 503
    assert r_unset.json() == {"detail": PAYMENTS_UNAVAILABLE_DETAIL}


def test_static_serving_serves_frontend_without_shadowing_api_404s(
    app_engine: Engine,
    operator_hash: str,
    tmp_path: Path,
) -> None:
    dist_dir = tmp_path / "dist"
    assets_dir = dist_dir / "assets"
    assets_dir.mkdir(parents=True)
    (dist_dir / "index.html").write_text("<!doctype html><html><body>SafeRun UI</body></html>")
    (assets_dir / "app-test.js").write_text("console.log('ok');")

    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=resolve_test_redis_url(),
        static_dir=dist_dir,
    )
    client = TestClient(app)

    # Root serves SPA HTML and /assets serves built JS.
    root_resp = client.get("/")
    assert root_resp.status_code == 200
    assert "text/html" in root_resp.headers["content-type"]
    assert "SafeRun UI" in root_resp.text
    assert root_resp.headers.get("cache-control") == "no-cache"
    assert "access-control-allow-origin" not in root_resp.headers

    asset_resp = client.get("/assets/app-test.js")
    assert asset_resp.status_code == 200
    assert "console.log('ok');" in asset_resp.text
    assert client.get("/assets/does-not-exist.js").status_code == 404

    # Health endpoint and unknown routes remain JSON (never shadowed by index.html).
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "service": "api"}

    for unknown_path in ("/does-not-exist", "/auth/unknown", "/runs/a/b/c", "/tickets/a/b"):
        resp = client.get(unknown_path)
        assert resp.status_code == 404
        assert "application/json" in resp.headers["content-type"]
        assert resp.json() == {"detail": "Not Found"}

    # Authenticated missing run still returns exact JSON 404 (not HTML).
    op = _new_operator(app)
    missing_run = op.get(f"/runs/{uuid.uuid4()}")
    assert missing_run.status_code == 404
    assert missing_run.json() == {"detail": "Run not found"}
    missing_pay = op.get(f"/runs/{uuid.uuid4()}/payments")
    assert missing_pay.status_code == 404
    assert missing_pay.json() == {"detail": "Run not found"}
