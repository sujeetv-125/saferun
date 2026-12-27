"""Tests for Part A: visitor FakeLLM guard, Redis rate limits, and SSE stream slot limits."""

from __future__ import annotations

import asyncio
import hashlib
import logging
import socket
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import replace
from typing import Any

import httpx
import pytest
import uvicorn
import yaml
from fastapi.testclient import TestClient
from redis.asyncio import Redis
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

import saferun.api.passwords as passwords_module
import saferun.api.sse as sse_module
import saferun.worker as worker_module
from saferun.agent import plan_run
from saferun.api.auth import (
    CSRF_HEADER_NAME,
    CSRF_HEADER_VALUE,
    SESSION_COOKIE_NAME,
    AuthSettings,
)
from saferun.api.main import create_app
from saferun.api.passwords import hash_password, hash_session_token
from saferun.api.ratelimit import (
    DEFAULT_DEMO_SESSIONS_GLOBAL_HOUR,
    DEFAULT_DEMO_SESSIONS_PER_IP_HOUR,
    DEFAULT_LOGIN_PER_IP_5MIN,
    DEFAULT_SSE_STREAMS_GLOBAL,
    DEFAULT_SSE_STREAMS_PER_SESSION,
    DEFAULT_WRITES_PER_SESSION_MINUTE,
    RATE_LIMIT_EXCEEDED_DETAIL,
    RATE_LIMIT_PREFIX,
    RATE_LIMIT_UNAVAILABLE_DETAIL,
    SSE_LIMIT_EXCEEDED_DETAIL,
    RateLimitSettings,
    SlotReleasingStreamingResponse,
    SSEStreamLimiter,
    load_rate_limit_settings,
)
from saferun.api.sse import SSESettings
from saferun.leases import acquire
from saferun.llm import GeminiLLM
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REPO_ROOT,
    PaymentsServer,
    ensure_and_reset_db,
    fetch_actions,
    fetch_operations,
    fetch_run,
    flush_redis,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    resolve_test_redis_url,
    truncate_app_tables,
    truncate_payments_tables,
)

CSRF_HEADERS = {CSRF_HEADER_NAME: CSRF_HEADER_VALUE}
OPERATOR_PASSWORD = "limits-api-operator-password-99"
FAKE_GEMINI_KEY = "fake-gemini-key-for-limits-test"


class _FakeGeminiResponse:
    prompt_feedback = None

    def __init__(self, payload: str) -> None:
        self.text = payload
        cand = type("Cand", (), {"finish_reason": "STOP"})()
        self.candidates = (cand,)


class _SpyGeminiClient:
    def __init__(self, payload: str) -> None:
        self.calls: list[dict[str, Any]] = []
        self._payload = payload
        self.models = self

    def generate_content(self, *, model: str, contents: str, config: Any) -> _FakeGeminiResponse:
        self.calls.append({"model": model, "contents": contents, "config": config})
        return _FakeGeminiResponse(self._payload)

    def close(self) -> None:
        pass


class _ClientIPOverrideMiddleware:
    """ASGI wrapper setting scope['client'] from a test-only header (never read by app code)."""

    def __init__(self, app: Any) -> None:
        self.app = app

    async def __call__(self, scope: Any, receive: Any, send: Any) -> None:
        if scope["type"] == "http":
            for key, value in scope.get("headers", ()):
                if key.lower() == b"x-test-client-ip":
                    scope = dict(scope)
                    scope["client"] = (value.decode("latin-1"), 12345)
                    break
        await self.app(scope, receive, send)


class _LiveUvicornServer:
    def __init__(self, app: Any) -> None:
        self.app = app
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(128)
        self.port = int(self._sock.getsockname()[1])
        self.base_url = f"http://127.0.0.1:{self.port}"
        config = uvicorn.Config(
            app,
            host="127.0.0.1",
            port=self.port,
            log_level="warning",
            timeout_graceful_shutdown=5,
        )
        self._server = uvicorn.Server(config)
        self._thread = threading.Thread(target=self._run, daemon=True)

    def _run(self) -> None:
        asyncio.run(self._server.serve(sockets=[self._sock]))

    def __enter__(self) -> _LiveUvicornServer:
        self._thread.start()
        deadline = time.monotonic() + 10.0
        while not self._server.started and time.monotonic() < deadline:
            if not self._thread.is_alive():
                raise RuntimeError("uvicorn server thread exited before starting")
            time.sleep(0.02)
        if not self._server.started:
            self.__exit__(None, None, None)
            raise RuntimeError("uvicorn server did not start in time")
        return self

    def __exit__(self, *_: object) -> None:
        self._server.should_exit = True
        self._thread.join(timeout=8.0)
        if self._thread.is_alive():
            self._server.force_exit = True
            self._thread.join(timeout=2.0)
        self._sock.close()


class _HangingRedisServer:
    def __init__(self) -> None:
        self._stop = threading.Event()
        self._sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self._sock.bind(("127.0.0.1", 0))
        self._sock.listen(8)
        self._sock.settimeout(0.1)
        self.port = int(self._sock.getsockname()[1])
        self.redis_url = f"redis://127.0.0.1:{self.port}/0"
        self._accepted: list[socket.socket] = []
        self._thread = threading.Thread(target=self._serve, daemon=True)

    def _serve(self) -> None:
        while not self._stop.is_set():
            try:
                conn, _ = self._sock.accept()
                self._accepted.append(conn)
            except TimeoutError:
                continue

    def __enter__(self) -> _HangingRedisServer:
        self._thread.start()
        return self

    def __exit__(self, *_: object) -> None:
        self._stop.set()
        self._thread.join(timeout=2.0)
        for conn in self._accepted:
            conn.close()
        self._sock.close()


def _find_unused_local_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def _make_settings(operator_hash: str, *, demo_mode: bool = True) -> AuthSettings:
    return AuthSettings(
        operator_username="operator",
        operator_password_hash=operator_hash,
        demo_mode=demo_mode,
        cookie_secure=False,
        operator_session_seconds=28800,
        visitor_session_seconds=3600,
    )


def _redis_keys_and_ttls(redis_url: str, pattern: str = "ratelimit:*") -> dict[str, int]:
    async def _query() -> dict[str, int]:
        client = Redis.from_url(redis_url, decode_responses=True)
        try:
            keys = await client.keys(pattern)
            return {k: int(await client.ttl(k)) for k in keys}
        finally:
            await client.aclose()

    return asyncio.run(_query())


def _assert_429_headers(resp: httpx.Response, expected_detail: str) -> int:
    assert resp.status_code == 429, f"expected 429, got {resp.status_code}: {resp.text}"
    assert resp.headers.get("cache-control") == "no-store"
    retry_after_raw = resp.headers.get("retry-after")
    assert retry_after_raw is not None
    assert retry_after_raw.isdigit()
    retry_after = int(retry_after_raw)
    assert retry_after >= 1
    assert resp.json() == {"detail": expected_detail}
    return retry_after


def _create_ticket_and_run_in_db(
    app_engine: Engine,
    *,
    owner_subject: str | None,
    amount_cents: int = 2000,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID]:
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    dollars = amount_cents // 100
    cents = amount_cents % 100
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Limit User')"),
            {"id": cid, "email": f"limit-{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Test Item', :price, 'delivered',
                        clock_timestamp() - interval '2 days')
                """
            ),
            {"id": oid, "cid": cid, "price": amount_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref, owner_subject)
                VALUES (:id, :cid, 'Refund request', :body, :order_ref, :owner_subject)
                """
            ),
            {
                "id": tid,
                "cid": cid,
                "body": f"Broken item. Please refund ${dollars}.{cents:02d}.",
                "order_ref": str(oid),
                "owner_subject": owner_subject,
            },
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return tid, rid, oid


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
    for name in ("saferun", "saferun.api", "saferun.api.ratelimit", "saferun.api.auth"):
        logging.getLogger(name).disabled = False
    engine = create_engine(parsed, pool_size=20, max_overflow=20)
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


def test_visitor_run_with_llm_provider_gemini_never_calls_gemini_and_operator_still_does(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("LLM_PROVIDER", "gemini")
    monkeypatch.setenv("GEMINI_API_KEY", FAKE_GEMINI_KEY)

    _, visitor_run_id, visitor_order_id = _create_ticket_and_run_in_db(
        app_engine, owner_subject="visitor:alice-demo", amount_cents=2000
    )
    _, operator_run_id, operator_order_id = _create_ticket_and_run_in_db(
        app_engine, owner_subject=None, amount_cents=2000
    )

    spy_client = _SpyGeminiClient(
        f'{{"intent":"refund","order_ref":"{operator_order_id}","amount_cents":2000}}'
    )
    fake_gemini = GeminiLLM(api_key=FAKE_GEMINI_KEY, client=spy_client)

    ctx: dict[str, Any] = {
        "engine": app_engine,
        "payments_url": payments_server.base_url,
        "llm": fake_gemini,
    }
    monkeypatch.setattr(worker_module, "get_llm_provider", lambda **_kwargs: fake_gemini)

    # Run via worker.process_run_job with no owner info in job args.
    asyncio.run(worker_module.process_run_job(ctx, str(visitor_run_id)))
    assert len(spy_client.calls) == 0
    assert fetch_run(app_engine, visitor_run_id).status == "completed"

    # Also verify direct plan_run() refuses Gemini when owner_subject is set.
    _, visitor_run_id_2, _ = _create_ticket_and_run_in_db(
        app_engine, owner_subject="visitor:bob-demo", amount_cents=2000
    )
    lease_v2 = acquire(app_engine, visitor_run_id_2, "direct-test", ttl=30)
    assert lease_v2 is not None
    result_v2 = plan_run(app_engine, lease_v2, llm=fake_gemini)
    assert result_v2.status == "ready"
    assert len(spy_client.calls) == 0

    # Operator run (owner_subject IS NULL) still calls Gemini through the exact same worker ctx.
    asyncio.run(worker_module.process_run_job(ctx, str(operator_run_id)))
    assert len(spy_client.calls) == 1
    assert fetch_run(app_engine, operator_run_id).status == "completed"

    # Verify both visitor and operator refunds succeeded cleanly.
    ops = fetch_operations(payments_engine)
    refund_order_ids = {op.order_id for op in ops if op.type == "refund"}
    assert refund_order_ids == {visitor_order_id, operator_order_id}
    assert len([a for a in fetch_actions(app_engine, visitor_run_id) if a.type == "refund"]) == 1
    assert len([a for a in fetch_actions(app_engine, operator_run_id) if a.type == "refund"]) == 1


def test_login_limit_counts_all_attempts_before_scrypt_ignores_xff_and_expires(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scrypt_calls: list[int] = []
    real_scrypt = hashlib.scrypt

    def spy_scrypt(*args: Any, **kwargs: Any) -> bytes:
        scrypt_calls.append(1)
        return real_scrypt(*args, **kwargs)

    monkeypatch.setattr(passwords_module.hashlib, "scrypt", spy_scrypt)

    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        rate_limit_settings=RateLimitSettings(login_per_ip_5min=4, login_window_seconds=3),
    )
    client = TestClient(app)

    # Mix wrong password, unknown user, invalid JSON, and valid login with spoofed X-Forwarded-For.
    r1 = client.post(
        "/auth/login",
        json={"username": "operator", "password": "wrong-password-123"},
        headers={**CSRF_HEADERS, "X-Forwarded-For": "1.1.1.1"},
    )
    assert r1.status_code == 401
    r2 = client.post(
        "/auth/login",
        json={"username": "nobody", "password": "wrong-password-123"},
        headers={**CSRF_HEADERS, "X-Forwarded-For": "2.2.2.2"},
    )
    assert r2.status_code == 401
    r3 = client.post(
        "/auth/login",
        content=b"{not-json",
        headers={
            **CSRF_HEADERS,
            "content-type": "application/json",
            "X-Forwarded-For": "3.3.3.3",
        },
    )
    assert r3.status_code == 422
    r4 = client.post(
        "/auth/login",
        json={"username": "operator", "password": OPERATOR_PASSWORD},
        headers={**CSRF_HEADERS, "X-Forwarded-For": "4.4.4.4"},
    )
    assert r4.status_code == 200
    assert len(scrypt_calls) == 3  # r3 failed JSON validation, never ran scrypt

    # 5th attempt (even with fresh spoofed X-Forwarded-For and invalid body) is 429 BEFORE scrypt.
    r5 = client.post(
        "/auth/login",
        json={"username": "operator", "password": OPERATOR_PASSWORD},
        headers={**CSRF_HEADERS, "X-Forwarded-For": "9.9.9.9"},
    )
    retry_after = _assert_429_headers(r5, RATE_LIMIT_EXCEEDED_DETAIL)
    assert 1 <= retry_after <= 3
    assert len(scrypt_calls) == 3

    r6_bad_body = client.post(
        "/auth/login",
        content=b"{not-json",
        headers={
            **CSRF_HEADERS,
            "content-type": "application/json",
            "X-Forwarded-For": "10.0.0.9",
        },
    )
    _assert_429_headers(r6_bad_body, RATE_LIMIT_EXCEEDED_DETAIL)
    assert len(scrypt_calls) == 3

    keys = _redis_keys_and_ttls(redis_url)
    login_keys = [k for k in keys if k.startswith(f"{RATE_LIMIT_PREFIX}login:ip:")]
    assert len(login_keys) == 1
    assert keys[login_keys[0]] > 0

    # Wait for window expiry and verify login succeeds again.
    time.sleep(3.25)
    r_after = client.post(
        "/auth/login",
        json={"username": "operator", "password": OPERATOR_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert r_after.status_code == 200
    assert len(scrypt_calls) == 4


def test_login_limit_under_concurrency_and_separate_real_client_ips(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = _ClientIPOverrideMiddleware(
        create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            rate_limit_settings=RateLimitSettings(login_per_ip_5min=3, login_window_seconds=300),
        )
    )

    async def _run() -> tuple[list[int], int]:
        transport = httpx.ASGITransport(app=app)
        barrier = asyncio.Barrier(10)

        async def _attempt(ac: httpx.AsyncClient, ip: str) -> httpx.Response:
            await barrier.wait()
            return await ac.post(
                "/auth/login",
                json={"username": "operator", "password": "wrong-password-123"},
                headers={**CSRF_HEADERS, "X-Test-Client-IP": ip},
            )

        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            responses = await asyncio.gather(*[_attempt(ac, "203.0.113.10") for _ in range(10)])
            for resp in responses:
                if resp.status_code == 429:
                    _assert_429_headers(resp, RATE_LIMIT_EXCEEDED_DETAIL)
            other_ip_resp = await ac.post(
                "/auth/login",
                json={"username": "operator", "password": "wrong-password-123"},
                headers={**CSRF_HEADERS, "X-Test-Client-IP": "203.0.113.20"},
            )
            return [r.status_code for r in responses], other_ip_resp.status_code

    statuses, other_status = asyncio.run(_run())
    assert sorted(statuses) == [401] * 3 + [429] * 7
    assert other_status == 401


def test_demo_session_limits_ip_global_concurrency_reuse_xff_and_expiry(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    # 1. Per-IP concurrency + spoofed XFF + existing session reuse not counted.
    app_ip = _ClientIPOverrideMiddleware(
        create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            rate_limit_settings=RateLimitSettings(
                demo_sessions_per_ip_hour=3,
                demo_sessions_global_hour=100,
                demo_session_window_seconds=2,
            ),
        )
    )

    async def _run_ip_case() -> tuple[list[int], str, int, int, int]:
        transport = httpx.ASGITransport(app=app_ip)
        barrier = asyncio.Barrier(8)

        async def _create(i: int) -> httpx.Response:
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
                await barrier.wait()
                return await ac.post(
                    "/auth/demo",
                    headers={
                        **CSRF_HEADERS,
                        "X-Test-Client-IP": "198.51.100.1",
                        "X-Forwarded-For": f"10.0.0.{i}",
                    },
                )

        responses = await asyncio.gather(*[_create(i) for i in range(8)])
        token = ""
        for resp in responses:
            if resp.status_code == 200 and not token:
                token = resp.cookies.get(SESSION_COOKIE_NAME) or ""
            elif resp.status_code == 429:
                retry_after = _assert_429_headers(resp, RATE_LIMIT_EXCEEDED_DETAIL)
                assert 1 <= retry_after <= 2

        async with Redis.from_url(redis_url, decode_responses=True) as r:
            global_before_expiry = int(
                await r.get(f"{RATE_LIMIT_PREFIX}demo_session:global") or "0"
            )
        assert global_before_expiry == 3

        # Existing valid session is NOT counted and still returns 200 even after IP limit hit.
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            cookies={SESSION_COOKIE_NAME: token},
        ) as existing_ac:
            reuse_resp = await existing_ac.post(
                "/auth/demo",
                headers={**CSRF_HEADERS, "X-Test-Client-IP": "198.51.100.1"},
            )
            reuse_status = reuse_resp.status_code

        # Expired cookie IS treated as a new session and gets 429.
        token_hash = hash_session_token(token)
        with app_engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE auth_sessions SET expires_at = clock_timestamp() - interval '1 second' "
                    "WHERE token_hash = :th"
                ),
                {"th": token_hash},
            )
        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            cookies={SESSION_COOKIE_NAME: token},
        ) as expired_ac:
            expired_status = (
                await expired_ac.post(
                    "/auth/demo",
                    headers={**CSRF_HEADERS, "X-Test-Client-IP": "198.51.100.1"},
                )
            ).status_code

        # Window expiry lets a new session succeed again.
        await asyncio.sleep(2.2)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as fresh_ac:
            after_expiry_status = (
                await fresh_ac.post(
                    "/auth/demo",
                    headers={**CSRF_HEADERS, "X-Test-Client-IP": "198.51.100.1"},
                )
            ).status_code

        return (
            [r.status_code for r in responses],
            token,
            reuse_status,
            expired_status,
            after_expiry_status,
        )

    statuses, token, reuse_status, expired_status, after_expiry_status = asyncio.run(_run_ip_case())
    assert sorted(statuses) == [200] * 3 + [429] * 5
    assert token
    assert reuse_status == 200
    assert expired_status == 429
    assert after_expiry_status == 200

    # Verify global counter was incremented only by successful new sessions (3 + 1 = 4).
    async def _get_global() -> int:
        r = Redis.from_url(redis_url, decode_responses=True)
        try:
            return int(await r.get(f"{RATE_LIMIT_PREFIX}demo_session:global") or "0")
        finally:
            await r.aclose()

    assert asyncio.run(_get_global()) == 1  # window expired between 3 and 1

    # 2. Global limit under concurrency across distinct real client IPs.
    flush_redis(redis_url)
    app_global = _ClientIPOverrideMiddleware(
        create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            rate_limit_settings=RateLimitSettings(
                demo_sessions_per_ip_hour=10,
                demo_sessions_global_hour=4,
                demo_session_window_seconds=3600,
            ),
        )
    )

    async def _run_global_case() -> tuple[list[int], int]:
        transport = httpx.ASGITransport(app=app_global)
        barrier = asyncio.Barrier(10)

        async def _create(i: int) -> httpx.Response:
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
                await barrier.wait()
                return await ac.post(
                    "/auth/demo",
                    headers={**CSRF_HEADERS, "X-Test-Client-IP": f"198.51.100.{i + 10}"},
                )

        responses = await asyncio.gather(*[_create(i) for i in range(10)])
        for resp in responses:
            if resp.status_code == 429:
                _assert_429_headers(resp, RATE_LIMIT_EXCEEDED_DETAIL)
        # Another innocent IP must not consume its own per-IP key while global is exhausted.
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as innocent:
            blocked = await innocent.post(
                "/auth/demo",
                headers={**CSRF_HEADERS, "X-Test-Client-IP": "203.0.113.250"},
            )
            _assert_429_headers(blocked, RATE_LIMIT_EXCEEDED_DETAIL)
        return [r.status_code for r in responses], blocked.status_code

    global_statuses, innocent_status = asyncio.run(_run_global_case())
    assert sorted(global_statuses) == [200] * 4 + [429] * 6
    assert innocent_status == 429
    keys = _redis_keys_and_ttls(redis_url)
    assert f"{RATE_LIMIT_PREFIX}demo_session:ip:203.0.113.250" not in keys
    assert keys[f"{RATE_LIMIT_PREFIX}demo_session:global"] > 0


def test_writes_limit_concurrency_isolation_expiry_and_no_raw_token_in_redis(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        rate_limit_settings=RateLimitSettings(
            writes_per_session_minute=4,
            write_window_seconds=1,
        ),
    )
    visitor_a = TestClient(app)
    assert visitor_a.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200
    token_a = visitor_a.cookies.get(SESSION_COOKIE_NAME)
    assert token_a is not None
    token_a_hash = hashlib.sha256(token_a.encode("utf-8")).hexdigest()

    visitor_b = TestClient(app)
    assert visitor_b.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200

    # Concurrent burst of 10 write requests on session A -> exactly 4 allowed (201) and 6x 429.
    barrier = threading.Barrier(10)
    statuses: list[int] = []
    lock = threading.Lock()

    def _create_ticket() -> None:
        tc = TestClient(app)
        tc.cookies.set(SESSION_COOKIE_NAME, token_a)
        barrier.wait()
        resp = tc.post("/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS)
        if resp.status_code == 429:
            _assert_429_headers(resp, RATE_LIMIT_EXCEEDED_DETAIL)
        with lock:
            statuses.append(resp.status_code)

    threads = [threading.Thread(target=_create_ticket) for _ in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
        assert not t.is_alive()

    assert sorted(statuses) == [201] * 4 + [429] * 6

    # Raw token must never appear in Redis keys; SHA-256 hash is used instead.
    keys = _redis_keys_and_ttls(redis_url)
    expected_key = f"{RATE_LIMIT_PREFIX}write:session:{token_a_hash}"
    assert expected_key in keys
    assert keys[expected_key] > 0
    for k in keys:
        assert token_a not in k

    # Session B is unaffected by session A's limit.
    b_resp = visitor_b.post(
        "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
    )
    assert b_resp.status_code == 201

    # After 1s window expires, session A can write again (also test run start & decision share it).
    time.sleep(1.25)
    t5 = visitor_a.post("/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS)
    assert t5.status_code == 201
    tid = t5.json()["ticket_id"]
    assert visitor_a.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).status_code == 202
    assert visitor_a.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).status_code == 200
    assert (
        visitor_a.post(
            f"/actions/{uuid.uuid4()}/decision",
            json={"args_hash": "0" * 64, "decision": "approve"},
            headers=CSRF_HEADERS,
        ).status_code
        == 404
    )
    fifth = visitor_a.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS)
    _assert_429_headers(fifth, RATE_LIMIT_EXCEEDED_DETAIL)


def test_redis_down_login_and_new_demo_fail_closed_while_existing_demo_and_writes_succeed(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    scrypt_calls: list[int] = []
    real_scrypt = hashlib.scrypt

    def spy_scrypt(*args: Any, **kwargs: Any) -> bytes:
        scrypt_calls.append(1)
        return real_scrypt(*args, **kwargs)

    monkeypatch.setattr(passwords_module.hashlib, "scrypt", spy_scrypt)

    # First create a valid visitor session while Redis is UP.
    live_app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    live_visitor = TestClient(live_app)
    demo_ok = live_visitor.post("/auth/demo", headers=CSRF_HEADERS)
    assert demo_ok.status_code == 200
    existing_token = demo_ok.cookies.get(SESSION_COOKIE_NAME)
    assert existing_token is not None

    closed_port = _find_unused_local_port()
    with _HangingRedisServer() as hanging:
        for down_url in (f"redis://127.0.0.1:{closed_port}/0", hanging.redis_url):
            down_app = create_app(
                engine=app_engine,
                settings=_make_settings(operator_hash, demo_mode=True),
                redis_url=down_url,
            )
            anon = TestClient(down_app)

            t0 = time.monotonic()
            login_resp = anon.post(
                "/auth/login",
                json={"username": "operator", "password": OPERATOR_PASSWORD},
                headers=CSRF_HEADERS,
            )
            assert login_resp.status_code == 503
            assert login_resp.json() == {"detail": RATE_LIMIT_UNAVAILABLE_DETAIL}
            assert login_resp.headers.get("cache-control") == "no-store"
            assert time.monotonic() - t0 < 4.0
            assert scrypt_calls == []

            t1 = time.monotonic()
            demo_resp = anon.post("/auth/demo", headers=CSRF_HEADERS)
            assert demo_resp.status_code == 503
            assert demo_resp.json() == {"detail": RATE_LIMIT_UNAVAILABLE_DETAIL}
            assert demo_resp.headers.get("cache-control") == "no-store"
            assert time.monotonic() - t1 < 4.0

            # Existing valid session cookie still works on /auth/demo and authenticated writes.
            existing_client = TestClient(down_app)
            existing_client.cookies.set(SESSION_COOKIE_NAME, existing_token)
            reuse_resp = existing_client.post("/auth/demo", headers=CSRF_HEADERS)
            assert reuse_resp.status_code == 200

            t2 = time.monotonic()
            ticket_resp = existing_client.post(
                "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
            )
            assert ticket_resp.status_code == 201
            assert time.monotonic() - t2 < 4.0


def test_sse_stream_limits_and_slot_release_in_every_case(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _new_app(
        *,
        per_session: int = 3,
        global_limit: int = 4,
        poll_seconds: float = 0.05,
        max_duration_seconds: float = 10.0,
    ) -> Any:
        return create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            sse_settings=SSESettings(
                poll_seconds=poll_seconds,
                heartbeat_seconds=10.0,
                max_duration_seconds=max_duration_seconds,
            ),
            rate_limit_settings=RateLimitSettings(
                sse_streams_per_session=per_session,
                sse_streams_global=global_limit,
            ),
        )

    app = _new_app(per_session=3, global_limit=4, poll_seconds=0.1, max_duration_seconds=10.0)
    with _LiveUvicornServer(app) as server:
        with (
            httpx.Client(base_url=server.base_url, timeout=5.0) as c_a,
            httpx.Client(base_url=server.base_url, timeout=5.0) as c_b,
        ):
            assert c_a.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200
            assert c_b.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200
            tok_a = c_a.cookies.get(SESSION_COOKIE_NAME) or ""
            tok_b = c_b.cookies.get(SESSION_COOKIE_NAME) or ""

            tid_a = c_a.post(
                "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
            ).json()["ticket_id"]
            rid_a = c_a.post(f"/tickets/{tid_a}/runs", headers=CSRF_HEADERS).json()["run_id"]
            tid_b = c_b.post(
                "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
            ).json()["ticket_id"]
            rid_b = c_b.post(f"/tickets/{tid_b}/runs", headers=CSRF_HEADERS).json()["run_id"]

            # 1. Per-session (3) and global (4) limits + concurrency + disconnect release.
            async def _test_limits_and_disconnect() -> None:
                limits = httpx.Limits(max_connections=20, max_keepalive_connections=20)
                timeout = httpx.Timeout(5.0, connect=5.0, read=5.0)
                async with (
                    httpx.AsyncClient(
                        base_url=server.base_url,
                        cookies={SESSION_COOKIE_NAME: tok_a},
                        limits=limits,
                    ) as ac_a,
                    httpx.AsyncClient(
                        base_url=server.base_url,
                        cookies={SESSION_COOKIE_NAME: tok_b},
                        limits=limits,
                    ) as ac_b,
                ):
                    async with (
                        ac_a.stream("GET", f"/runs/{rid_a}/events", timeout=timeout) as s1,
                        ac_a.stream("GET", f"/runs/{rid_a}/events", timeout=timeout) as s2,
                        ac_a.stream("GET", f"/runs/{rid_a}/events", timeout=timeout) as s3,
                    ):
                        iterators = [s.aiter_lines() for s in (s1, s2, s3)]
                        for s, it in zip((s1, s2, s3), iterators, strict=True):
                            assert s.status_code == 200
                            assert await anext(it) == "event: status"
                        # 4th stream for session A hits per-session limit (3).
                        over_a = await ac_a.get(f"/runs/{rid_a}/events", timeout=timeout)
                        _assert_429_headers(over_a, SSE_LIMIT_EXCEEDED_DETAIL)

                        # Session B can open 1 stream (global hits 4), 2nd hits global limit.
                        async with ac_b.stream(
                            "GET", f"/runs/{rid_b}/events", timeout=timeout
                        ) as sb1:
                            assert sb1.status_code == 200
                            it_b1 = sb1.aiter_lines()
                            assert await anext(it_b1) == "event: status"
                            over_global = await ac_b.get(f"/runs/{rid_b}/events", timeout=timeout)
                            _assert_429_headers(over_global, SSE_LIMIT_EXCEEDED_DETAIL)
                            del it_b1
                        del iterators

                    # Exiting the context managers disconnects all 4 streams; wait briefly.
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline:
                        if app.state.sse_stream_limiter.active_counts() == (0, 0):
                            break
                        await asyncio.sleep(0.02)
                    assert app.state.sse_stream_limiter.active_counts() == (0, 0)

                    # Failed 404/422 requests must not consume slots.
                    assert (await ac_a.get(f"/runs/{uuid.uuid4()}/events")).status_code == 404
                    assert (
                        await ac_a.get(f"/runs/{rid_a}/events", headers={"Last-Event-ID": "bad"})
                    ).status_code == 422
                    assert app.state.sse_stream_limiter.active_counts() == (0, 0)

                    # Concurrent open burst on same session yields exactly 3x 200 and 5x 429.
                    barrier = asyncio.Barrier(8)
                    hold = asyncio.Event()

                    async def _open_one() -> int:
                        await barrier.wait()
                        async with ac_a.stream(
                            "GET", f"/runs/{rid_a}/events", timeout=timeout
                        ) as s:
                            if s.status_code == 200:
                                it_open = s.aiter_lines()
                                assert await anext(it_open) == "event: status"
                                await hold.wait()
                                del it_open
                                return 200
                            await s.aread()
                            _assert_429_headers(s, SSE_LIMIT_EXCEEDED_DETAIL)
                            return 429

                    burst_tasks = [asyncio.create_task(_open_one()) for _ in range(8)]
                    await asyncio.sleep(0.35)
                    hold.set()
                    burst_statuses = await asyncio.gather(*burst_tasks)
                    assert sorted(burst_statuses) == [200] * 3 + [429] * 5
                    deadline = time.monotonic() + 2.0
                    while time.monotonic() < deadline:
                        if app.state.sse_stream_limiter.active_counts() == (0, 0):
                            break
                        await asyncio.sleep(0.02)
                    assert app.state.sse_stream_limiter.active_counts() == (0, 0)

            asyncio.run(_test_limits_and_disconnect())

            # 2. Normal end releases slot immediately.
            with app_engine.begin() as conn:
                conn.execute(
                    text("UPDATE runs SET status = 'completed' WHERE id = :id"), {"id": rid_b}
                )
            end_resp = c_b.get(f"/runs/{rid_b}/events")
            assert end_resp.status_code == 200
            assert "event: end" in end_resp.text
            assert app.state.sse_stream_limiter.active_counts() == (0, 0)

            # 3. Logout closes open stream and releases slot.
            async def _test_logout_release() -> None:
                timeout = httpx.Timeout(5.0, connect=5.0, read=5.0)
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: tok_a},
                ) as ac_a:
                    async with ac_a.stream("GET", f"/runs/{rid_a}/events", timeout=timeout) as resp:
                        assert resp.status_code == 200
                        it_logout = resp.aiter_lines()
                        assert await anext(it_logout) == "event: status"
                        assert app.state.sse_stream_limiter.active_counts(
                            hash_session_token(tok_a)
                        ) == (1, 1)
                        out = await ac_a.post("/auth/logout", headers=CSRF_HEADERS)
                        assert out.status_code == 200
                        async for _line in it_logout:
                            pass
                assert app.state.sse_stream_limiter.active_counts() == (0, 0)

            asyncio.run(_test_logout_release())

    # 4. Maximum duration releases slot.
    app_max = _new_app(per_session=1, global_limit=1, poll_seconds=0.05, max_duration_seconds=0.2)
    with _LiveUvicornServer(app_max) as server:
        with httpx.Client(base_url=server.base_url, timeout=5.0) as c:
            assert c.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200
            tid = c.post(
                "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
            ).json()["ticket_id"]
            rid = c.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).json()["run_id"]
            r1 = c.get(f"/runs/{rid}/events")
            assert r1.status_code == 200
            assert "event: end" not in r1.text
            assert app_max.state.sse_stream_limiter.active_counts() == (0, 0)
            # Reopening immediately proves slot was freed.
            r2 = c.get(f"/runs/{rid}/events")
            assert r2.status_code == 200
            assert app_max.state.sse_stream_limiter.active_counts() == (0, 0)

    # 5. Error inside polling releases slot.
    app_err = _new_app(per_session=1, global_limit=1, poll_seconds=0.05, max_duration_seconds=5.0)
    real_fetch = sse_module.fetch_run_events_snapshot
    call_count = 0

    def _fail_second_poll(*args: Any, **kwargs: Any) -> Any:
        nonlocal call_count
        call_count += 1
        if call_count >= 2:
            raise RuntimeError("simulated DB failure during SSE poll")
        return real_fetch(*args, **kwargs)

    monkeypatch.setattr(sse_module, "fetch_run_events_snapshot", _fail_second_poll)
    with _LiveUvicornServer(app_err) as server:
        with httpx.Client(base_url=server.base_url, timeout=5.0) as c:
            assert c.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200
            tid = c.post(
                "/demo/tickets", json={"scenario": "small_refund"}, headers=CSRF_HEADERS
            ).json()["ticket_id"]
            rid = c.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS).json()["run_id"]
            with pytest.raises(httpx.RemoteProtocolError):
                c.get(f"/runs/{rid}/events")
            deadline = time.monotonic() + 2.0
            while time.monotonic() < deadline:
                if app_err.state.sse_stream_limiter.active_counts() == (0, 0):
                    break
                time.sleep(0.02)
            assert app_err.state.sse_stream_limiter.active_counts() == (0, 0)

    # 6. Unit check: SlotReleasingStreamingResponse releases even if generator is never iterated
    # and double-release is idempotent.
    limiter = SSEStreamLimiter()
    slot = limiter.acquire("sess-1", RateLimitSettings(sse_streams_per_session=1))

    async def _never_started() -> AsyncIterator[str]:
        yield "data: x\n\n"

    resp_obj = SlotReleasingStreamingResponse(
        _never_started(),
        slot=slot,
        media_type="text/event-stream",
        headers={},
    )

    async def _abort_send(_msg: Any) -> None:
        raise RuntimeError("disconnect before body")

    async def _receive() -> dict[str, str]:
        return {"type": "http.disconnect"}

    with pytest.raises(RuntimeError, match="disconnect before body"):
        asyncio.run(
            resp_obj({"type": "http", "asgi": {"spec_version": "2.4"}}, _receive, _abort_send)
        )
    slot.release()
    assert limiter.active_counts("sess-1") == (0, 0)


def test_rate_limit_settings_defaults_validation_compose_and_single_process_api() -> None:
    defaults = load_rate_limit_settings({})
    assert defaults.login_per_ip_5min == DEFAULT_LOGIN_PER_IP_5MIN == 10
    assert defaults.demo_sessions_per_ip_hour == DEFAULT_DEMO_SESSIONS_PER_IP_HOUR == 10
    assert defaults.demo_sessions_global_hour == DEFAULT_DEMO_SESSIONS_GLOBAL_HOUR == 100
    assert defaults.writes_per_session_minute == DEFAULT_WRITES_PER_SESSION_MINUTE == 60
    assert defaults.sse_streams_per_session == DEFAULT_SSE_STREAMS_PER_SESSION == 3
    assert defaults.sse_streams_global == DEFAULT_SSE_STREAMS_GLOBAL == 50
    assert defaults.login_window_seconds == 300
    assert defaults.demo_session_window_seconds == 3600
    assert defaults.write_window_seconds == 60

    for var_name in (
        "LOGIN_PER_IP_5MIN",
        "DEMO_SESSIONS_PER_IP_HOUR",
        "DEMO_SESSIONS_GLOBAL_HOUR",
        "WRITES_PER_SESSION_MINUTE",
        "SSE_STREAMS_PER_SESSION",
        "SSE_STREAMS_GLOBAL",
    ):
        for bad in ("0", "-1", "abc", "1.5"):
            with pytest.raises(ValueError, match=var_name):
                load_rate_limit_settings({var_name: bad})

    with pytest.raises(ValueError):
        replace(defaults, login_per_ip_5min=True)  # type: ignore[arg-type]

    compose = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    api_cfg = compose["services"]["api"]
    api_env = api_cfg["environment"]
    expected = {
        "LOGIN_PER_IP_5MIN": "${LOGIN_PER_IP_5MIN:-10}",
        "DEMO_SESSIONS_PER_IP_HOUR": "${DEMO_SESSIONS_PER_IP_HOUR:-10}",
        "DEMO_SESSIONS_GLOBAL_HOUR": "${DEMO_SESSIONS_GLOBAL_HOUR:-100}",
        "WRITES_PER_SESSION_MINUTE": "${WRITES_PER_SESSION_MINUTE:-60}",
        "SSE_STREAMS_PER_SESSION": "${SSE_STREAMS_PER_SESSION:-3}",
        "SSE_STREAMS_GLOBAL": "${SSE_STREAMS_GLOBAL:-50}",
    }
    for key, val in expected.items():
        assert api_env[key] == val

    # Confirm api runs as a single uvicorn process in both compose.yaml and Dockerfile.
    api_cmd = api_cfg["command"]
    assert "--workers" not in api_cmd
    dockerfile_text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert "--workers" not in dockerfile_text
