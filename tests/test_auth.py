"""Tests for Step 8A authentication, CSRF protection, cookies, sessions, and CLI helpers."""

from __future__ import annotations

import asyncio
import hashlib
import io
import logging
import os
import pathlib
import re
import stat
import subprocess
import sys
import threading
import time
from collections.abc import Iterator
from typing import Any

import httpx
import psycopg.errors
import pytest
import yaml
from fastapi import Depends, FastAPI
from fastapi.testclient import TestClient
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url
from sqlalchemy.exc import IntegrityError

import saferun.api.auth as auth_module
import saferun.api.passwords as passwords_module
from saferun.api.auth import (
    CSRF_HEADER_NAME,
    CSRF_HEADER_VALUE,
    SESSION_COOKIE_NAME,
    AuthSession,
    AuthSettings,
    LoginRequest,
    load_auth_settings,
    require_operator,
)
from saferun.api.main import app as prod_app
from saferun.api.main import create_app
from saferun.api.passwords import (
    InvalidPasswordHashError,
    PasswordTooShortError,
    hash_password,
    hash_session_token,
    parse_password_hash,
    verify_password,
)
from saferun.devtools import main as devtools_main
from saferun.devtools import read_password_for_hash
from tests.crash.harness import (
    ALEMBIC_INI,
    APP_TEST_DB_NAME,
    REPO_ROOT,
    ensure_and_reset_db,
    flush_redis,
    resolve_app_test_db_url,
    resolve_test_redis_url,
)

CSRF_HEADERS = {CSRF_HEADER_NAME: CSRF_HEADER_VALUE}
TEST_PASSWORD = "correct-horse-battery-staple-99"
WRONG_PASSWORD = "totally-wrong-password-sentinel-42"
UUID4_PATTERN = re.compile(
    r"^visitor:[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
)
HASH_FORMAT_PATTERN = re.compile(r"^scrypt:16384:8:1:[A-Za-z0-9+/=]+:[A-Za-z0-9+/=]+$")


@pytest.fixture(scope="module")
def app_engine() -> Iterator[Engine]:
    parsed = make_url(resolve_app_test_db_url())
    ensure_and_reset_db(parsed, APP_TEST_DB_NAME, ALEMBIC_INI)
    # alembic/env.py calls logging.config.fileConfig() with disable_existing_loggers=True,
    # which disables already-imported module loggers in the same pytest process.
    logging.getLogger("saferun.api.auth").disabled = False
    logging.getLogger("saferun.api").disabled = False
    logging.getLogger("saferun").disabled = False
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
        with engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE auth_sessions"))
        engine.dispose()


@pytest.fixture(autouse=True)
def _clean_auth_sessions(
    app_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> Iterator[None]:
    redis_url = resolve_test_redis_url()
    monkeypatch.setenv("REDIS_URL", redis_url)
    flush_redis(redis_url)
    with app_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE auth_sessions"))
    try:
        yield
    finally:
        with app_engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE auth_sessions"))
        flush_redis(redis_url)


@pytest.fixture(scope="module")
def operator_hash() -> str:
    return hash_password(TEST_PASSWORD)


def _make_settings(
    operator_hash: str | None,
    *,
    operator_username: str = "operator",
    demo_mode: bool = False,
    cookie_secure: bool = False,
    operator_session_seconds: int = 28800,
    visitor_session_seconds: int = 3600,
) -> AuthSettings:
    return AuthSettings(
        operator_username=operator_username,
        operator_password_hash=operator_hash,
        demo_mode=demo_mode,
        cookie_secure=cookie_secure,
        operator_session_seconds=operator_session_seconds,
        visitor_session_seconds=visitor_session_seconds,
    )


def _fetch_sessions(app_engine: Engine) -> list[Any]:
    with app_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT token_hash, subject, role, created_at, expires_at
                    FROM auth_sessions
                    ORDER BY created_at ASC, token_hash ASC
                    """
                )
            ).all()
        )


def _cookie_attributes(set_cookie_header: str) -> tuple[str, str, dict[str, str | bool]]:
    parts = [segment.strip() for segment in set_cookie_header.split(";")]
    name, value = parts[0].split("=", 1)
    attrs: dict[str, str | bool] = {}
    for attr in parts[1:]:
        if "=" in attr:
            k, v = attr.split("=", 1)
            attrs[k.strip().lower()] = v.strip()
        else:
            attrs[attr.strip().lower()] = True
    return name, value, attrs


def _raw_token_from_response(response: httpx.Response) -> str:
    set_cookie = response.headers["set-cookie"]
    name, value, _ = _cookie_attributes(set_cookie)
    assert name == SESSION_COOKIE_NAME
    return value


def _comparable_headers(response: httpx.Response) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in response.headers.items()
        if k.lower() not in {"date", "content-length"}
    }


def test_correct_login_and_session_rotation(app_engine: Engine, operator_hash: str) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash, demo_mode=True))
    client = TestClient(app)

    # Start with a visitor session to verify login rotates and deletes the presented session.
    demo_resp = client.post("/auth/demo", headers=CSRF_HEADERS)
    assert demo_resp.status_code == 200
    old_token = _raw_token_from_response(demo_resp)
    old_hash = hash_session_token(old_token)
    assert [row.token_hash for row in _fetch_sessions(app_engine)] == [old_hash]

    login_resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert login_resp.status_code == 200
    assert login_resp.json() == {"subject": "operator", "role": "operator"}
    new_token = _raw_token_from_response(login_resp)
    assert new_token != old_token

    rows = _fetch_sessions(app_engine)
    assert len(rows) == 1
    assert rows[0].token_hash == hash_session_token(new_token)
    assert rows[0].token_hash != old_hash
    assert rows[0].subject == "operator"
    assert rows[0].role == "operator"

    me_resp = client.get("/auth/me")
    assert me_resp.status_code == 200
    assert me_resp.json() == {"subject": "operator", "role": "operator"}

    # Old rotated token must be rejected immediately.
    stale_client = TestClient(app)
    stale_client.cookies.set(SESSION_COOKIE_NAME, old_token)
    assert stale_client.get("/auth/me").status_code == 401

    # Re-login while presenting an operator session also rotates and deletes the previous row.
    relogin_resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert relogin_resp.status_code == 200
    third_token = _raw_token_from_response(relogin_resp)
    assert third_token != new_token
    rows_after = _fetch_sessions(app_engine)
    assert [row.token_hash for row in rows_after] == [hash_session_token(third_token)]


def test_wrong_password_and_unknown_user_identical_and_both_run_scrypt(
    app_engine: Engine,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    calls: list[str] = []
    real_scrypt = hashlib.scrypt

    def spy_scrypt(*args: Any, **kwargs: Any) -> bytes:
        calls.append("scrypt")
        return real_scrypt(*args, **kwargs)

    monkeypatch.setattr(passwords_module.hashlib, "scrypt", spy_scrypt)

    app = create_app(engine=app_engine, settings=_make_settings(operator_hash))
    client = TestClient(app)

    wrong_pw_resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": WRONG_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert len(calls) == 1

    unknown_user_resp = client.post(
        "/auth/login",
        json={"username": "no-such-user", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert len(calls) == 2

    assert wrong_pw_resp.status_code == 401
    assert unknown_user_resp.status_code == 401
    assert wrong_pw_resp.text == unknown_user_resp.text
    assert wrong_pw_resp.json() == {"detail": "Invalid credentials"}
    assert _comparable_headers(wrong_pw_resp) == _comparable_headers(unknown_user_resp)
    assert "set-cookie" not in wrong_pw_resp.headers
    assert "set-cookie" not in unknown_user_resp.headers
    assert _fetch_sessions(app_engine) == []


@pytest.mark.parametrize(
    "bad_hash",
    [
        None,
        "",
        "   ",
        "not-a-hash",
        "$scrypt$16384$8$1$abc$def",
        "bcrypt:12:abc:def:ghi:jkl",
        "scrypt:16384:8:1:not-valid-base64!!!:AAAA",
        "scrypt:12345:8:1:AAAAAAAAAAAAAAAAAAAAAA==:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        (
            "scrypt:1073741824:8:1:AAAAAAAAAAAAAAAAAAAAAA==:"
            "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA="
        ),
        "scrypt:16384:8:1:AAAA:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt:16384:8:1:AAAAAAAAAAAAAAAAAAAAAA==:AAAA",
        "scrypt:016384:8:1:AAAAAAAAAAAAAAAAAAAAAA==:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=",
        "scrypt:16384:8:1:AAAAAAAAAAAAAAAAAAAAAA==:AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA=:x",
    ],
)
def test_missing_or_malformed_hash_always_401_and_logs_warning_without_value(
    app_engine: Engine,
    bad_hash: str | None,
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(bad_hash))
    client = TestClient(app)

    with caplog.at_level(logging.WARNING):
        resp = client.post(
            "/auth/login",
            json={"username": "operator", "password": TEST_PASSWORD},
            headers=CSRF_HEADERS,
        )

    assert resp.status_code == 401
    assert resp.json() == {"detail": "Invalid credentials"}
    assert "set-cookie" not in resp.headers
    assert _fetch_sessions(app_engine) == []
    assert any(rec.levelno == logging.WARNING for rec in caplog.records)
    assert TEST_PASSWORD not in caplog.text
    if bad_hash and bad_hash.strip():
        assert bad_hash.strip() not in caplog.text


@pytest.mark.parametrize("demo_mode", [False, True])
def test_missing_or_invalid_csrf_header_returns_403_on_each_post_and_no_cors(
    app_engine: Engine,
    operator_hash: str,
    demo_mode: bool,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash, demo_mode=demo_mode))
    client = TestClient(app)

    cases: list[tuple[str, dict[str, Any] | None]] = [
        ("/auth/login", {"username": "operator", "password": TEST_PASSWORD}),
        ("/auth/login", None),
        ("/auth/demo", None),
        ("/auth/logout", None),
    ]
    bad_headers_list: list[list[tuple[str, str]]] = [
        [],
        [(CSRF_HEADER_NAME, "0")],
        [(CSRF_HEADER_NAME, "true")],
        [(CSRF_HEADER_NAME, "")],
        [(CSRF_HEADER_NAME, "1"), (CSRF_HEADER_NAME, "1")],
    ]
    for path, payload in cases:
        for hdrs in bad_headers_list:
            resp = client.post(path, json=payload, headers=hdrs)
            assert resp.status_code == 403, f"{path} with {hdrs!r} returned {resp.status_code}"
            assert "access-control-allow-origin" not in resp.headers
    assert _fetch_sessions(app_engine) == []

    # Invalid JSON without CSRF header is still 403 (not 422).
    raw_resp = client.post(
        "/auth/login",
        content=b'{"username": "operator", "password":',
        headers={"content-type": "application/json"},
    )
    assert raw_resp.status_code == 403

    # No CORS middleware enabled on preflight OPTIONS either.
    preflight = client.options(
        "/auth/login",
        headers={
            "Origin": "https://evil.example",
            "Access-Control-Request-Method": "POST",
        },
    )
    assert "access-control-allow-origin" not in preflight.headers

    # /health stays public with no cookie and no CSRF header.
    health = client.get("/health")
    assert health.status_code == 200
    assert health.json() == {"status": "ok", "service": "api"}


@pytest.mark.parametrize("cookie_secure", [True, False])
def test_cookie_flags_with_secure_on_and_off(
    app_engine: Engine,
    operator_hash: str,
    cookie_secure: bool,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(
            operator_hash,
            demo_mode=True,
            cookie_secure=cookie_secure,
            operator_session_seconds=28800,
            visitor_session_seconds=3600,
        ),
    )
    client = TestClient(app)

    login_resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert login_resp.status_code == 200
    name, _, attrs = _cookie_attributes(login_resp.headers["set-cookie"])
    assert name == SESSION_COOKIE_NAME
    assert attrs.get("httponly") is True
    assert str(attrs.get("samesite", "")).lower() == "strict"
    assert attrs.get("path") == "/"
    assert attrs.get("max-age") == "28800"
    assert ("secure" in attrs) is cookie_secure

    logout_resp = client.post("/auth/logout", headers=CSRF_HEADERS)
    assert logout_resp.status_code == 200
    out_name, out_val, out_attrs = _cookie_attributes(logout_resp.headers["set-cookie"])
    assert out_name == SESSION_COOKIE_NAME
    assert out_val in {"", '""'}
    assert out_attrs.get("httponly") is True
    assert str(out_attrs.get("samesite", "")).lower() == "strict"
    assert out_attrs.get("path") == "/"
    assert out_attrs.get("max-age") == "0"
    assert ("secure" in out_attrs) is cookie_secure

    demo_client = TestClient(app)
    demo_resp = demo_client.post("/auth/demo", headers=CSRF_HEADERS)
    assert demo_resp.status_code == 200
    d_name, _, d_attrs = _cookie_attributes(demo_resp.headers["set-cookie"])
    assert d_name == SESSION_COOKIE_NAME
    assert d_attrs.get("httponly") is True
    assert str(d_attrs.get("samesite", "")).lower() == "strict"
    assert d_attrs.get("path") == "/"
    assert d_attrs.get("max-age") == "3600"
    assert ("secure" in d_attrs) is cookie_secure


def test_only_token_hash_is_stored_and_role_check_enforced(
    app_engine: Engine,
    operator_hash: str,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash))
    client = TestClient(app)

    resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert resp.status_code == 200
    raw_token = _raw_token_from_response(resp)
    expected_hash = hashlib.sha256(raw_token.encode("utf-8")).hexdigest()

    rows = _fetch_sessions(app_engine)
    assert len(rows) == 1
    row = rows[0]
    assert row.token_hash == expected_hash
    for col in row:
        assert raw_token not in str(col)
    assert row.role == "operator"

    # Database CHECK constraint rejects roles outside ('operator', 'visitor').
    with pytest.raises(IntegrityError) as exc_info:
        with app_engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO auth_sessions (token_hash, subject, role, expires_at)
                    VALUES (:th, 'x', 'admin', clock_timestamp() + interval '1 hour')
                    """
                ),
                {"th": "0" * 64},
            )
    orig = exc_info.value.orig
    assert isinstance(orig, psycopg.errors.CheckViolation)
    assert orig.diag.constraint_name == "ck_auth_sessions_role"


def test_expired_session_returns_401_and_demo_replaces_it(
    app_engine: Engine,
    operator_hash: str,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash, demo_mode=True))
    client = TestClient(app)

    login_resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    raw_token = _raw_token_from_response(login_resp)
    token_hash = hash_session_token(raw_token)

    with app_engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE auth_sessions
                SET expires_at = clock_timestamp() - interval '1 second'
                WHERE token_hash = :token_hash
                """
            ),
            {"token_hash": token_hash},
        )

    assert client.get("/auth/me").status_code == 401

    # Expired cookie must NOT be reused by POST /auth/demo; a fresh visitor session is issued.
    demo_resp = client.post("/auth/demo", headers=CSRF_HEADERS)
    assert demo_resp.status_code == 200
    body = demo_resp.json()
    assert body["role"] == "visitor"
    assert UUID4_PATTERN.match(body["subject"])
    assert "set-cookie" in demo_resp.headers
    assert _raw_token_from_response(demo_resp) != raw_token


def test_logged_out_token_replayed_and_random_or_tampered_tokens_return_401(
    app_engine: Engine,
    operator_hash: str,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash))
    client = TestClient(app)

    login_resp = client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    raw_token = _raw_token_from_response(login_resp)
    assert client.get("/auth/me").status_code == 200

    logout_resp = client.post("/auth/logout", headers=CSRF_HEADERS)
    assert logout_resp.status_code == 200
    assert _fetch_sessions(app_engine) == []

    # Replay the logged-out raw token directly.
    replay_client = TestClient(app)
    replay_client.cookies.set(SESSION_COOKIE_NAME, raw_token)
    assert replay_client.get("/auth/me").status_code == 401

    # Random token, tampered token, and missing/empty cookie.
    tampered = ("A" if raw_token[0] != "A" else "B") + raw_token[1:]
    for token in (None, "", "totally-random-nonexistent-token", tampered):
        probe = TestClient(app)
        if token is not None:
            probe.cookies.set(SESSION_COOKIE_NAME, token)
        assert probe.get("/auth/me").status_code == 401


def test_demo_off_returns_404(app_engine: Engine, operator_hash: str) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash, demo_mode=False))
    client = TestClient(app)
    resp = client.post("/auth/demo", headers=CSRF_HEADERS)
    assert resp.status_code == 404
    assert "set-cookie" not in resp.headers
    assert _fetch_sessions(app_engine) == []


def test_demo_on_creates_visitor_and_reuses_existing_session(
    app_engine: Engine,
    operator_hash: str,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash, demo_mode=True))

    # Visitor creation and reuse.
    visitor_client = TestClient(app)
    first = visitor_client.post("/auth/demo", headers=CSRF_HEADERS)
    assert first.status_code == 200
    first_body = first.json()
    assert first_body["role"] == "visitor"
    assert UUID4_PATTERN.match(first_body["subject"])
    assert "set-cookie" in first.headers
    assert len(_fetch_sessions(app_engine)) == 1

    second = visitor_client.post("/auth/demo", headers=CSRF_HEADERS)
    assert second.status_code == 200
    assert second.json() == first_body
    assert "set-cookie" not in second.headers
    assert len(_fetch_sessions(app_engine)) == 1

    # Existing operator session is also returned unchanged.
    operator_client = TestClient(app)
    login_resp = operator_client.post(
        "/auth/login",
        json={"username": "operator", "password": TEST_PASSWORD},
        headers=CSRF_HEADERS,
    )
    assert login_resp.status_code == 200
    assert len(_fetch_sessions(app_engine)) == 2

    demo_as_operator = operator_client.post("/auth/demo", headers=CSRF_HEADERS)
    assert demo_as_operator.status_code == 200
    assert demo_as_operator.json() == {"subject": "operator", "role": "operator"}
    assert "set-cookie" not in demo_as_operator.headers
    assert len(_fetch_sessions(app_engine)) == 2


def test_require_operator_rejects_visitor_on_test_only_app(
    app_engine: Engine,
    operator_hash: str,
) -> None:
    test_app: FastAPI = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
    )

    @test_app.get("/_test/operator-only")
    def operator_only(session: AuthSession = Depends(require_operator)) -> dict[str, str]:  # noqa: B008
        return {"subject": session.subject, "role": session.role}

    # Production app must expose only /health, the /auth routes, and Step 8B routes.
    prod_paths = set(prod_app.openapi()["paths"].keys())
    assert prod_paths == {
        "/health",
        "/auth/login",
        "/auth/demo",
        "/auth/me",
        "/auth/logout",
        "/demo/tickets",
        "/tickets",
        "/tickets/{ticket_id}",
        "/tickets/{ticket_id}/runs",
        "/actions/{action_id}/decision",
        "/runs/{run_id}",
        "/runs/{run_id}/crash",
        "/runs/{run_id}/events",
        "/runs/{run_id}/payments",
        "/ledger",
    }

    anon = TestClient(test_app)
    assert anon.get("/_test/operator-only").status_code == 401

    visitor = TestClient(test_app)
    assert visitor.post("/auth/demo", headers=CSRF_HEADERS).status_code == 200
    visitor_resp = visitor.get("/_test/operator-only")
    assert visitor_resp.status_code == 403
    assert visitor_resp.json() == {"detail": "Operator role required"}

    operator = TestClient(test_app)
    assert (
        operator.post(
            "/auth/login",
            json={"username": "operator", "password": TEST_PASSWORD},
            headers=CSRF_HEADERS,
        ).status_code
        == 200
    )
    op_resp = operator.get("/_test/operator-only")
    assert op_resp.status_code == 200
    assert op_resp.json() == {"subject": "operator", "role": "operator"}


@pytest.mark.parametrize(
    ("content", "content_type"),
    [
        (b'{"username": "operator"}', "application/json"),
        (f'{{"password": "{TEST_PASSWORD}"}}'.encode(), "application/json"),
        (
            f'{{"username": "operator", "password": "{TEST_PASSWORD}", "extra": 1}}'.encode(),
            "application/json",
        ),
        (
            f'{{"username": "operator", "password": ["{TEST_PASSWORD}"]}}'.encode(),
            "application/json",
        ),
        (b'{"username": "operator", "password": ""}', "application/json"),
        (f'{{"username": "operator", "password": "{TEST_PASSWORD}"'.encode(), "application/json"),
        (f"username=operator&password={TEST_PASSWORD}".encode(), "text/plain"),
    ],
)
def test_422_does_not_echo_password(
    app_engine: Engine,
    operator_hash: str,
    content: bytes,
    content_type: str,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash))
    client = TestClient(app)
    headers = {**CSRF_HEADERS, "content-type": content_type}
    resp = client.post("/auth/login", content=content, headers=headers)
    assert resp.status_code == 422
    assert TEST_PASSWORD not in resp.text
    detail = resp.json()["detail"]
    assert isinstance(detail, list)
    assert all("input" not in err and "ctx" not in err and "url" not in err for err in detail)


def test_password_token_and_hash_absent_from_captured_logs(
    app_engine: Engine,
    operator_hash: str,
    caplog: pytest.LogCaptureFixture,
) -> None:
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash, demo_mode=True))
    client = TestClient(app)

    collected_tokens: list[str] = []
    with caplog.at_level(logging.DEBUG):
        r1 = client.post(
            "/auth/login",
            json={"username": "operator", "password": WRONG_PASSWORD},
            headers=CSRF_HEADERS,
        )
        assert r1.status_code == 401

        r2 = client.post(
            "/auth/login",
            json={"username": "unknown", "password": TEST_PASSWORD},
            headers=CSRF_HEADERS,
        )
        assert r2.status_code == 401

        r3 = client.post(
            "/auth/login",
            json={"username": "operator", "password": TEST_PASSWORD},
            headers=CSRF_HEADERS,
        )
        assert r3.status_code == 200
        collected_tokens.append(_raw_token_from_response(r3))

        assert client.get("/auth/me").status_code == 200
        assert client.post("/auth/logout", headers=CSRF_HEADERS).status_code == 200

        r4 = client.post("/auth/demo", headers=CSRF_HEADERS)
        assert r4.status_code == 200
        collected_tokens.append(_raw_token_from_response(r4))

        r5 = client.post(
            "/auth/login",
            content=f'{{"username":"op","password":"{TEST_PASSWORD}"'.encode(),
            headers={**CSRF_HEADERS, "content-type": "application/json"},
        )
        assert r5.status_code == 422

        r6 = client.post(
            "/auth/login",
            json={"username": "operator", "password": TEST_PASSWORD},
        )
        assert r6.status_code == 403

    logs = caplog.text
    for secret in (TEST_PASSWORD, WRONG_PASSWORD, operator_hash, *collected_tokens):
        assert secret not in logs
    assert TEST_PASSWORD not in repr(LoginRequest(username="operator", password=TEST_PASSWORD))
    assert operator_hash not in repr(_make_settings(operator_hash))


def test_scrypt_does_not_block_event_loop(
    app_engine: Engine,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    started = threading.Event()
    release = threading.Event()
    real_verify = auth_module.verify_password_parsed

    def slow_verify(password: str, parsed: Any) -> bool:
        started.set()
        release.wait(timeout=5.0)
        return real_verify(password, parsed)

    monkeypatch.setattr(auth_module, "verify_password_parsed", slow_verify)
    app = create_app(engine=app_engine, settings=_make_settings(operator_hash))

    async def _run() -> tuple[httpx.Response, httpx.Response]:
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as ac:
            login_task = asyncio.create_task(
                ac.post(
                    "/auth/login",
                    json={"username": "operator", "password": TEST_PASSWORD},
                    headers=CSRF_HEADERS,
                )
            )
            await asyncio.to_thread(started.wait, 5.0)
            assert started.is_set()
            t0 = time.monotonic()
            health_resp = await ac.get("/health")
            elapsed = time.monotonic() - t0
            assert elapsed < 1.0
            release.set()
            login_resp = await login_task
            return health_resp, login_resp

    health_resp, login_resp = asyncio.run(_run())
    assert health_resp.status_code == 200
    assert login_resp.status_code == 200


def test_hash_password_round_trip_and_cli_short_password_rejection() -> None:
    h1 = hash_password(TEST_PASSWORD)
    h2 = hash_password(TEST_PASSWORD)
    assert h1 != h2
    assert "$" not in h1
    assert "$" not in h2
    assert HASH_FORMAT_PATTERN.match(h1)
    assert HASH_FORMAT_PATTERN.match(h2)
    assert verify_password(TEST_PASSWORD, h1) is True
    assert verify_password(WRONG_PASSWORD, h1) is False

    parsed = parse_password_hash(h1)
    assert "salt_len=16" in repr(parsed)
    assert h1 not in repr(parsed)

    with pytest.raises(PasswordTooShortError):
        hash_password("short-11-ch")
    with pytest.raises(InvalidPasswordHashError) as exc_info:
        parse_password_hash("bad-secret-hash-value")
    assert "bad-secret-hash-value" not in str(exc_info.value)

    # TTY input uses getpass; non-TTY strips at most one trailing newline and keeps spaces.
    assert (
        read_password_for_hash(isatty=True, getpass_fn=lambda _prompt: "  tty-secret-pw  ")
        == "  tty-secret-pw  "
    )
    assert read_password_for_hash(isatty=False, stdin=io.StringIO("  spaced-pw-123  \n")) == (
        "  spaced-pw-123  "
    )
    assert read_password_for_hash(isatty=False, stdin=io.StringIO("pw-with-crlf-1\r\n")) == (
        "pw-with-crlf-1"
    )
    assert read_password_for_hash(isatty=False, stdin=io.StringIO("no-newline-12")) == (
        "no-newline-12"
    )

    # Subprocess CLI round trip (piped stdin, prints only the hash).
    ok_proc = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "hash-password"],
        input=f"{TEST_PASSWORD}\n",
        text=True,
        capture_output=True,
        env={k: v for k, v in os.environ.items() if k != "DATABASE_URL"},
        timeout=15,
    )
    assert ok_proc.returncode == 0, ok_proc.stderr
    assert ok_proc.stderr == ""
    lines = ok_proc.stdout.splitlines()
    assert len(lines) == 1
    assert "$" not in lines[0]
    assert HASH_FORMAT_PATTERN.match(lines[0])
    assert verify_password(TEST_PASSWORD, lines[0]) is True

    # Short password rejected without echoing password.
    short_pw = "too-short11"
    bad_proc = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "hash-password"],
        input=f"{short_pw}\n",
        text=True,
        capture_output=True,
        env={k: v for k, v in os.environ.items() if k != "DATABASE_URL"},
        timeout=15,
    )
    assert bad_proc.returncode == 1
    assert bad_proc.stdout == ""
    assert short_pw not in bad_proc.stderr
    assert "12" in bad_proc.stderr

    # Extra CLI argument is rejected.
    with pytest.raises(SystemExit):
        devtools_main(["hash-password", "should-not-accept-arg"])


def test_auth_settings_defaults_and_compose_api_only() -> None:
    defaults = load_auth_settings({})
    assert defaults.operator_username == "operator"
    assert defaults.operator_password_hash is None
    assert defaults.demo_mode is False
    assert defaults.cookie_secure is True
    assert defaults.operator_session_seconds == 28800
    assert defaults.visitor_session_seconds == 3600

    with pytest.raises(ValueError, match="COOKIE_SECURE"):
        load_auth_settings({"COOKIE_SECURE": "yes"})
    with pytest.raises(ValueError, match="DEMO_MODE"):
        load_auth_settings({"DEMO_MODE": "maybe"})
    with pytest.raises(ValueError, match="OPERATOR_SESSION_SECONDS"):
        load_auth_settings({"OPERATOR_SESSION_SECONDS": "0"})
    with pytest.raises(ValueError, match="VISITOR_SESSION_SECONDS"):
        load_auth_settings({"VISITOR_SESSION_SECONDS": "-5"})
    with pytest.raises(ValueError, match="OPERATOR_USERNAME"):
        load_auth_settings({"OPERATOR_USERNAME": "   "})

    compose = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text())
    expected_api_only_vars = {
        "OPERATOR_USERNAME": "${OPERATOR_USERNAME:-operator}",
        "OPERATOR_PASSWORD_HASH": "${OPERATOR_PASSWORD_HASH:-}",
        "COOKIE_SECURE": "${COOKIE_SECURE:-false}",
        "OPERATOR_SESSION_SECONDS": "${OPERATOR_SESSION_SECONDS:-28800}",
        "VISITOR_SESSION_SECONDS": "${VISITOR_SESSION_SECONDS:-3600}",
    }
    for service_name, service_cfg in compose["services"].items():
        env = service_cfg.get("environment") or {}
        if service_name in ("api", "worker"):
            assert env["DEMO_MODE"] == "${DEMO_MODE:-false}"
        else:
            assert "DEMO_MODE" not in env, f"{service_name} must not receive DEMO_MODE"
        if service_name == "api":
            for key, expected in expected_api_only_vars.items():
                assert env[key] == expected
        else:
            for key in expected_api_only_vars:
                assert key not in env, f"{service_name} must not receive {key}"


def test_set_operator_password_script(tmp_path: pathlib.Path) -> None:
    script_src = REPO_ROOT / "scripts" / "set_operator_password.sh"
    assert os.access(script_src, os.X_OK)

    # Set up an isolated git repo with .env gitignored and a stub docker binary on PATH.
    repo = tmp_path / "repo"
    scripts_dir = repo / "scripts"
    bin_dir = tmp_path / "bin"
    scripts_dir.mkdir(parents=True)
    bin_dir.mkdir()
    script_copy = scripts_dir / "set_operator_password.sh"
    script_copy.write_text(script_src.read_text())
    script_copy.chmod(0o755)
    (repo / ".gitignore").write_text(".env\n.env.*\n")
    subprocess.run(["git", "init", "-q"], cwd=repo, check=True)

    docker_log = tmp_path / "docker_calls.log"
    docker_stdin_log = tmp_path / "docker_stdin.log"
    stub_docker = bin_dir / "docker"
    stub_docker.write_text(
        f"""#!/usr/bin/env bash
set -euo pipefail
printf '%s\\n' "$*" >> {str(docker_log)!r}
if [[ "$*" == *"hash-password"* ]]; then
  pw="$(cat)"
  printf '%s\\n' "$pw" > {str(docker_stdin_log)!r}
  if [[ "${{FAKE_HASH_FAIL:-0}}" == "1" ]]; then
    echo "error: simulated failure" >&2
    exit 1
  fi
  printf '%s\\n' "$pw" | {sys.executable!r} -m saferun.devtools hash-password
fi
"""
    )
    stub_docker.chmod(0o755)

    env_file = repo / ".env"
    original_content = "DEMO_MODE=false\nPOSTGRES_PASSWORD=keep-me\n"
    env_file.write_text(original_content)
    env_file.chmod(0o644)

    base_env = {**os.environ, "PATH": f"{bin_dir}:{os.environ['PATH']}"}

    # 1. Password mismatch leaves .env untouched.
    mismatch_proc = subprocess.run(
        ["bash", str(script_copy)],
        input=f"{TEST_PASSWORD}\n{WRONG_PASSWORD}\n",
        text=True,
        capture_output=True,
        env=base_env,
        timeout=15,
    )
    assert mismatch_proc.returncode == 1
    assert env_file.read_text() == original_content
    assert TEST_PASSWORD not in mismatch_proc.stdout + mismatch_proc.stderr
    assert WRONG_PASSWORD not in mismatch_proc.stdout + mismatch_proc.stderr

    # 2. Hashing failure leaves .env untouched.
    fail_proc = subprocess.run(
        ["bash", str(script_copy)],
        input=f"{TEST_PASSWORD}\n{TEST_PASSWORD}\n",
        text=True,
        capture_output=True,
        env={**base_env, "FAKE_HASH_FAIL": "1"},
        timeout=15,
    )
    assert fail_proc.returncode == 1
    assert env_file.read_text() == original_content
    assert TEST_PASSWORD not in fail_proc.stdout + fail_proc.stderr

    # 2. First success appends OPERATOR_PASSWORD_HASH, sets mode 600, pipes password, recreates api.
    docker_log.unlink(missing_ok=True)
    ok_proc = subprocess.run(
        ["bash", str(script_copy)],
        input=f"{TEST_PASSWORD}\n{TEST_PASSWORD}\n",
        text=True,
        capture_output=True,
        env=base_env,
        timeout=15,
    )
    assert ok_proc.returncode == 0, ok_proc.stderr
    assert TEST_PASSWORD not in ok_proc.stdout + ok_proc.stderr
    updated = env_file.read_text()
    assert updated.startswith(original_content)
    hash_lines = [ln for ln in updated.splitlines() if ln.startswith("OPERATOR_PASSWORD_HASH=")]
    assert len(hash_lines) == 1
    saved_hash = hash_lines[0].split("=", 1)[1]
    assert saved_hash not in ok_proc.stdout + ok_proc.stderr
    assert verify_password(TEST_PASSWORD, saved_hash) is True
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
    calls_text = docker_log.read_text()
    assert "compose exec -T api python -m saferun.devtools hash-password" in calls_text
    assert TEST_PASSWORD not in calls_text
    assert "compose up -d --force-recreate --wait api" in calls_text
    assert docker_stdin_log.read_text().rstrip("\n") == TEST_PASSWORD

    # 3. Second success replaces OPERATOR_PASSWORD_HASH without touching other lines.
    env_file.write_text(
        "DEMO_MODE=false\n"
        f"OPERATOR_PASSWORD_HASH={saved_hash}\n"
        "POSTGRES_PASSWORD=keep-me\n"
        "EXTRA_LINE=hello=world\n"
    )
    new_pw = "another-very-strong-password-456"
    ok2 = subprocess.run(
        ["bash", str(script_copy)],
        input=f"{new_pw}\n{new_pw}\n",
        text=True,
        capture_output=True,
        env=base_env,
        timeout=15,
    )
    assert ok2.returncode == 0, ok2.stderr
    replaced_lines = env_file.read_text().splitlines()
    assert replaced_lines[0] == "DEMO_MODE=false"
    assert replaced_lines[1].startswith("OPERATOR_PASSWORD_HASH=")
    assert replaced_lines[2] == "POSTGRES_PASSWORD=keep-me"
    assert replaced_lines[3] == "EXTRA_LINE=hello=world"
    assert len(replaced_lines) == 4
    new_hash = replaced_lines[1].split("=", 1)[1]
    assert new_hash != saved_hash
    assert verify_password(new_pw, new_hash) is True
    assert new_pw not in ok2.stdout + ok2.stderr
    assert new_hash not in ok2.stdout + ok2.stderr
    assert stat.S_IMODE(env_file.stat().st_mode) == 0o600
