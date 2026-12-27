"""Tests for Step 8C SSE run event streaming, reconnect, auth, isolation, and shutdown."""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import signal
import socket
import subprocess
import threading
import time
import uuid
from collections.abc import AsyncIterator, Iterator
from dataclasses import dataclass, replace
from typing import Any

import httpx
import pytest
import uvicorn
import yaml
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

import saferun.api.sse as sse_module
from saferun.api.auth import (
    CSRF_HEADER_NAME,
    CSRF_HEADER_VALUE,
    SESSION_COOKIE_NAME,
    AuthSettings,
)
from saferun.api.main import create_app
from saferun.api.passwords import hash_password, hash_session_token
from saferun.api.ratelimit import RateLimitSettings
from saferun.api.sse import (
    DEFAULT_SSE_HEARTBEAT_SECONDS,
    DEFAULT_SSE_MAX_DURATION_SECONDS,
    DEFAULT_SSE_POLL_SECONDS,
    INVALID_LAST_EVENT_ID_DETAIL,
    MAX_EVENT_ID,
    SSESettings,
    load_sse_settings,
    parse_last_event_id,
)
from saferun.leases import _insert_run_event, acquire, record_run_event
from saferun.seed import TICKET_ALICE_2000, seed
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
OPERATOR_PASSWORD = "sse-api-operator-password-99"
SECRET_PAYLOAD_MARKER = "SUPER_SECRET_EVENT_PAYLOAD_SENTINEL_XYZ"
SECRET_IDEMPOTENCY_MARKER = "SUPER_SECRET_IDEM_KEY_SENTINEL_XYZ"


@dataclass(frozen=True)
class SSEFrame:
    event: str | None
    id: str | None
    data: str | None
    comments: tuple[str, ...]

    def json_data(self) -> dict[str, Any]:
        assert self.data is not None
        parsed = json.loads(self.data)
        assert isinstance(parsed, dict)
        return parsed


def _parse_sse_block(lines: list[str]) -> SSEFrame | None:
    event: str | None = None
    event_id: str | None = None
    data_lines: list[str] = []
    comments: list[str] = []
    for line in lines:
        if line.startswith(":"):
            comments.append(line[1:].lstrip(" "))
        elif ":" in line:
            field, value = line.split(":", 1)
            value = value[1:] if value.startswith(" ") else value
            if field == "event":
                event = value
            elif field == "id":
                event_id = value
            elif field == "data":
                data_lines.append(value)
        else:
            if line == "data":
                data_lines.append("")
    if event is None and event_id is None and not data_lines and not comments:
        return None
    return SSEFrame(
        event=event,
        id=event_id,
        data="\n".join(data_lines) if data_lines else None,
        comments=tuple(comments),
    )


async def _iter_sse_frames(response: httpx.Response) -> AsyncIterator[SSEFrame]:
    buffer: list[str] = []
    async for line in response.aiter_lines():
        if line == "":
            frame = _parse_sse_block(buffer)
            buffer = []
            if frame is not None:
                yield frame
        else:
            buffer.append(line)
    if buffer:
        frame = _parse_sse_block(buffer)
        if frame is not None:
            yield frame


async def _read_all_sse_frames(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str] | None = None,
    timeout_s: float = 10.0,
) -> tuple[httpx.Response, list[SSEFrame]]:
    frames: list[SSEFrame] = []
    req_timeout = httpx.Timeout(timeout_s, connect=5.0, read=timeout_s)
    async with asyncio.timeout(timeout_s):
        async with client.stream("GET", url, headers=headers, timeout=req_timeout) as resp:
            if resp.status_code != 200:
                await resp.aread()
                return resp, []
            async for frame in _iter_sse_frames(resp):
                frames.append(frame)
            return resp, frames


class _LiveUvicornServer:
    """Real uvicorn server running on a random loopback port in a background thread."""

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


def _create_ticket_and_run(
    client: httpx.Client,
    scenario: str = "small_refund",
) -> tuple[uuid.UUID, uuid.UUID]:
    t_resp = client.post("/demo/tickets", json={"scenario": scenario}, headers=CSRF_HEADERS)
    assert t_resp.status_code == 201, t_resp.text
    tid = uuid.UUID(t_resp.json()["ticket_id"])
    r_resp = client.post(f"/tickets/{tid}/runs", headers=CSRF_HEADERS)
    assert r_resp.status_code == 202, r_resp.text
    return tid, uuid.UUID(r_resp.json()["run_id"])


@contextlib.contextmanager
def _new_sync_visitor(base_url: str) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=base_url, timeout=5.0) as client:
        resp = client.post("/auth/demo", headers=CSRF_HEADERS)
        assert resp.status_code == 200, resp.text
        yield client


@contextlib.contextmanager
def _new_sync_operator(base_url: str) -> Iterator[httpx.Client]:
    with httpx.Client(base_url=base_url, timeout=5.0) as client:
        resp = client.post(
            "/auth/login",
            json={"username": "operator", "password": OPERATOR_PASSWORD},
            headers=CSRF_HEADERS,
        )
        assert resp.status_code == 200, resp.text
        yield client


def _cookie_token(client: httpx.Client) -> str:
    token = client.cookies.get(SESSION_COOKIE_NAME)
    assert token is not None
    return token


def _comparable_headers(response: httpx.Response) -> dict[str, str]:
    return {
        k.lower(): v
        for k, v in response.headers.items()
        if k.lower() not in {"date", "content-length"}
    }


def _assert_sse_headers(response: httpx.Response) -> None:
    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    assert response.headers["cache-control"] == "no-store"
    assert response.headers["x-accel-buffering"] == "no"
    assert "access-control-allow-origin" not in response.headers


def _assert_frame_contract(frames: list[SSEFrame]) -> list[SSEFrame]:
    run_event_frames: list[SSEFrame] = []
    for frame in frames:
        if frame.event is None:
            assert frame.id is None
            assert frame.data is None
            assert frame.comments == ("ping",)
        elif frame.event == "run_event":
            assert frame.id is not None
            data = frame.json_data()
            assert set(data.keys()) == {"id", "type", "created_at"}
            assert str(data["id"]) == frame.id
            run_event_frames.append(frame)
        elif frame.event in ("status", "end"):
            assert frame.id is None
            data = frame.json_data()
            assert set(data.keys()) == {"status"}
        else:
            raise AssertionError(f"Unexpected SSE event type: {frame.event!r}")
    return run_event_frames


def _insert_synthetic_event(
    engine: Engine,
    run_id: uuid.UUID,
    event_type: str,
    payload: dict[str, Any],
) -> int:
    """Insert an event serialized by FOR UPDATE on the run row (matching prod writers)."""
    with engine.begin() as conn:
        conn.execute(text("SELECT id FROM runs WHERE id = :id FOR UPDATE"), {"id": run_id}).one()
        return _insert_run_event(conn, run_id=run_id, event_type=event_type, payload=payload)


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


def test_full_stream_then_end_and_no_payloads_or_idempotency_keys(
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
        sse_settings=SSESettings(
            poll_seconds=0.05, heartbeat_seconds=10.0, max_duration_seconds=15.0
        ),
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            worker = start_worker(
                name="worker-sse-full",
                app_db_url=app_db_url,
                payments_url=payments_server.base_url,
                redis_url=redis_url,
                wait_for_health=True,
            )
            try:
                _, run_id = _create_ticket_and_run(visitor, "small_refund")

                async def _stream() -> tuple[httpx.Response, list[SSEFrame]]:
                    async with httpx.AsyncClient(
                        base_url=server.base_url,
                        cookies={SESSION_COOKIE_NAME: token},
                    ) as ac:
                        return await _read_all_sse_frames(
                            ac, f"/runs/{run_id}/events", timeout_s=15.0
                        )

                resp, frames = asyncio.run(_stream())
                _assert_sse_headers(resp)
                wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
            finally:
                worker.stop()

            # Insert a secret payload marker on a separate event to prove payloads never leak.
            _, run_id_secret = _create_ticket_and_run(visitor, "small_refund")
            _insert_synthetic_event(
                app_engine,
                run_id_secret,
                "secret.check",
                {
                    "secret": SECRET_PAYLOAD_MARKER,
                    "idempotency_key": SECRET_IDEMPOTENCY_MARKER,
                },
            )
            with app_engine.begin() as conn:
                conn.execute(
                    text("UPDATE runs SET status = 'failed' WHERE id = :id"),
                    {"id": run_id_secret},
                )

            async def _stream_secret() -> list[SSEFrame]:
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    resp2, s_frames = await _read_all_sse_frames(
                        ac, f"/runs/{run_id_secret}/events", timeout_s=5.0
                    )
                    _assert_sse_headers(resp2)
                    return s_frames

            secret_frames = asyncio.run(_stream_secret())

    run_event_frames = _assert_frame_contract(frames)
    assert frames[0].event == "status"
    assert frames[-1].event == "end"
    assert frames[-1].json_data() == {"status": "completed"}

    db_events = fetch_events(app_engine, run_id)
    assert [int(f.id) for f in run_event_frames if f.id is not None] == [e.id for e in db_events]
    assert [f.json_data()["type"] for f in run_event_frames] == [e.type for e in db_events]

    db_actions = fetch_actions(app_engine, run_id)
    assert len(db_actions) == 2
    assert len(fetch_operations(payments_engine)) == 2
    serialized = "\n".join(f.data or "" for f in frames)
    assert "payload" not in serialized
    assert "idempotency_key" not in serialized
    assert "args_hash" not in serialized
    assert "lease_owner" not in serialized
    assert "fencing_token" not in serialized
    for action in db_actions:
        assert action.idempotency_key not in serialized

    secret_serialized = "\n".join(f.data or "" for f in secret_frames)
    assert SECRET_PAYLOAD_MARKER not in secret_serialized
    assert SECRET_IDEMPOTENCY_MARKER not in secret_serialized
    assert "idempotency_key" not in secret_serialized
    assert secret_frames[-1].event == "end"
    assert secret_frames[-1].json_data() == {"status": "failed"}


def test_events_added_while_connected_and_atomic_end_after_final_event(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        sse_settings=SSESettings(
            poll_seconds=0.05, heartbeat_seconds=10.0, max_duration_seconds=10.0
        ),
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            async def _run() -> list[SSEFrame]:
                collected: list[SSEFrame] = []
                timeout = httpx.Timeout(8.0, connect=5.0, read=5.0)
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    async with asyncio.timeout(8.0):
                        async with ac.stream(
                            "GET", f"/runs/{run_id}/events", timeout=timeout
                        ) as resp:
                            _assert_sse_headers(resp)
                            it = _iter_sse_frames(resp)
                            first = await anext(it)
                            collected.append(first)
                            assert first.event == "status"
                            assert first.json_data() == {"status": "queued"}

                            lease = await asyncio.to_thread(
                                acquire, app_engine, run_id, "sse-live-test", 30.0
                            )
                            assert lease is not None
                            id1 = await asyncio.to_thread(
                                record_run_event,
                                app_engine,
                                lease,
                                "plan.saved",
                                {"secret": "hidden-1"},
                            )
                            frame_status = await anext(it)
                            frame_ev1 = await anext(it)
                            collected.extend([frame_status, frame_ev1])

                            # Commit final event AND terminal status in ONE transaction.
                            def _finish_atomically() -> int:
                                with app_engine.begin() as conn:
                                    conn.execute(
                                        text("SELECT id FROM runs WHERE id = :id FOR UPDATE"),
                                        {"id": run_id},
                                    ).one()
                                    final_id = _insert_run_event(
                                        conn,
                                        run_id=run_id,
                                        event_type="final.event",
                                        payload={"ok": True},
                                    )
                                    conn.execute(
                                        text(
                                            """
                                            UPDATE runs
                                            SET status = 'rejected',
                                                lease_owner = NULL,
                                                lease_expires_at = NULL,
                                                updated_at = clock_timestamp()
                                            WHERE id = :id
                                            """
                                        ),
                                        {"id": run_id},
                                    )
                                    return final_id

                            id2 = await asyncio.to_thread(_finish_atomically)
                            assert id2 > id1

                            async for frame in it:
                                collected.append(frame)
                return collected

            frames = asyncio.run(_run())

    ev_frames = _assert_frame_contract(frames)
    db_events = fetch_events(app_engine, run_id)
    assert [int(f.id) for f in ev_frames if f.id is not None] == [e.id for e in db_events]
    assert [f.json_data()["type"] for f in ev_frames] == ["plan.saved", "final.event"]
    assert frames[-1].event == "end"
    assert frames[-1].json_data() == {"status": "rejected"}
    # Ensure final.event appeared strictly before end.
    final_idx = next(
        i
        for i, f in enumerate(frames)
        if f.event == "run_event" and f.json_data()["type"] == "final.event"
    )
    assert final_idx < len(frames) - 1
    assert {"queued", "running", "rejected"}.issubset(
        {f.json_data()["status"] for f in frames if f.event == "status"}
    )


def test_resume_with_last_event_id_no_gaps_or_duplicates_and_reconnect_finished(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        sse_settings=SSESettings(
            poll_seconds=0.05, heartbeat_seconds=10.0, max_duration_seconds=0.25
        ),
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            e1 = _insert_synthetic_event(app_engine, run_id, "step.1", {"n": 1})
            e2 = _insert_synthetic_event(app_engine, run_id, "step.2", {"n": 2})

            async def _fetch_chunk(last_id: str | None) -> list[SSEFrame]:
                hdrs = {"Last-Event-ID": last_id} if last_id is not None else None
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    resp, frames = await _read_all_sse_frames(
                        ac, f"/runs/{run_id}/events", headers=hdrs, timeout_s=5.0
                    )
                    _assert_sse_headers(resp)
                    return frames

            chunk1 = asyncio.run(_fetch_chunk(None))
            ev1 = _assert_frame_contract(chunk1)
            assert [int(f.id) for f in ev1 if f.id is not None] == [e1, e2]
            assert chunk1[-1].event != "end"

            e3 = _insert_synthetic_event(app_engine, run_id, "step.3", {"n": 3})
            e4 = _insert_synthetic_event(app_engine, run_id, "step.4", {"n": 4})

            chunk2 = asyncio.run(_fetch_chunk(str(e2)))
            ev2 = _assert_frame_contract(chunk2)
            assert [int(f.id) for f in ev2 if f.id is not None] == [e3, e4]
            assert chunk2[-1].event != "end"

            e5 = _insert_synthetic_event(app_engine, run_id, "step.5", {"n": 5})
            e6 = _insert_synthetic_event(app_engine, run_id, "step.6", {"n": 6})
            with app_engine.begin() as conn:
                conn.execute(
                    text("UPDATE runs SET status = 'completed' WHERE id = :id"),
                    {"id": run_id},
                )

            chunk3 = asyncio.run(_fetch_chunk(str(e4)))
            ev3 = _assert_frame_contract(chunk3)
            assert [int(f.id) for f in ev3 if f.id is not None] == [e5, e6]
            assert chunk3[-1].event == "end"
            assert chunk3[-1].json_data() == {"status": "completed"}

            # Combined stream matches DB exactly with zero gaps and zero duplicates.
            all_ids = [int(f.id) for f in (*ev1, *ev2, *ev3) if f.id is not None]
            db_events = fetch_events(app_engine, run_id)
            assert all_ids == [e.id for e in db_events]
            assert len(all_ids) == len(set(all_ids)) == 6

            # Reconnect to finished run with Last-Event-ID = last id -> status + end only.
            done_frames = asyncio.run(_fetch_chunk(str(e6)))
            assert _assert_frame_contract(done_frames) == []
            assert [f.event for f in done_frames] == ["status", "end"]
            assert done_frames[0].json_data() == {"status": "completed"}
            assert done_frames[1].json_data() == {"status": "completed"}

            # Reconnect with Last-Event-ID = 0 -> full replay + end.
            zero_frames = asyncio.run(_fetch_chunk("0"))
            assert [int(f.id) for f in _assert_frame_contract(zero_frames) if f.id is not None] == [
                e.id for e in db_events
            ]
            assert zero_frames[-1].event == "end"

            # Reconnect with Last-Event-ID = MAX_EVENT_ID -> status + end only.
            max_frames = asyncio.run(_fetch_chunk(str(MAX_EVENT_ID)))
            assert _assert_frame_contract(max_frames) == []
            assert [f.event for f in max_frames] == ["status", "end"]


def test_approval_moves_waiting_stream_to_end(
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
        sse_settings=SSESettings(
            poll_seconds=0.05, heartbeat_seconds=0.1, max_duration_seconds=15.0
        ),
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            worker = start_worker(
                name="worker-sse-approval",
                app_db_url=app_db_url,
                payments_url=payments_server.base_url,
                redis_url=redis_url,
                wait_for_health=True,
            )
            try:
                _, run_id = _create_ticket_and_run(visitor, "large_refund")
                wait_for_run_status(app_engine, run_id, "waiting_approval", watch_workers=(worker,))

                detail = visitor.get(f"/runs/{run_id}").json()
                pending = detail["pending_approval"]
                assert pending is not None

                async def _stream_across_approval() -> list[SSEFrame]:
                    frames: list[SSEFrame] = []
                    timeout = httpx.Timeout(12.0, connect=5.0, read=5.0)
                    async with httpx.AsyncClient(
                        base_url=server.base_url,
                        cookies={SESSION_COOKIE_NAME: token},
                    ) as ac:
                        async with asyncio.timeout(12.0):
                            async with ac.stream(
                                "GET", f"/runs/{run_id}/events", timeout=timeout
                            ) as resp:
                                _assert_sse_headers(resp)
                                seen_ping = False
                                approved = False
                                async for frame in _iter_sse_frames(resp):
                                    frames.append(frame)
                                    if frame.event == "status" and not approved:
                                        assert frame.json_data() == {"status": "waiting_approval"}
                                    if frame.comments == ("ping",) and not seen_ping:
                                        seen_ping = True
                                        # Confirm waiting_approval was NOT terminal, then approve.
                                        dec_resp = await ac.post(
                                            f"/actions/{pending['action_id']}/decision",
                                            json={
                                                "args_hash": pending["args_hash"],
                                                "decision": "approve",
                                            },
                                            headers=CSRF_HEADERS,
                                        )
                                        assert dec_resp.status_code == 200, dec_resp.text
                                        approved = True
                                assert seen_ping
                                assert approved
                    return frames

                frames = asyncio.run(_stream_across_approval())
                wait_for_run_status(app_engine, run_id, "completed", watch_workers=(worker,))
            finally:
                worker.stop()

    ev_frames = _assert_frame_contract(frames)
    db_events = fetch_events(app_engine, run_id)
    assert [int(f.id) for f in ev_frames if f.id is not None] == [e.id for e in db_events]
    assert frames[0].event == "status"
    assert frames[0].json_data() == {"status": "waiting_approval"}
    assert frames[-1].event == "end"
    assert frames[-1].json_data() == {"status": "completed"}
    assert "approval.approved" in [f.json_data()["type"] for f in ev_frames]
    ops = fetch_operations(payments_engine)
    assert sorted(op.type for op in ops) == ["email", "refund"]


@pytest.mark.parametrize(
    "bad_headers",
    [
        [("Last-Event-ID", "")],
        [("Last-Event-ID", "abc")],
        [("Last-Event-ID", "-1")],
        [("Last-Event-ID", "+1")],
        [("Last-Event-ID", "1.5")],
        [("Last-Event-ID", "1 2")],
        [("Last-Event-ID", str(MAX_EVENT_ID + 1))],
        [("Last-Event-ID", "9" * 100)],
        [("Last-Event-ID", "0" * 20)],
        [("Last-Event-ID", "1"), ("Last-Event-ID", "2")],
    ],
)
def test_invalid_last_event_id_returns_422_without_echoing_input(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
    bad_headers: list[tuple[str, str]],
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            _, run_id = _create_ticket_and_run(visitor, "small_refund")
            resp = visitor.get(f"/runs/{run_id}/events", headers=bad_headers)
            assert resp.status_code == 422
            assert resp.headers["cache-control"] == "no-store"
            assert resp.json() == {"detail": INVALID_LAST_EVENT_ID_DETAIL}
            for _, val in bad_headers:
                if val.strip() and val.strip() not in INVALID_LAST_EVENT_ID_DETAIL:
                    assert val not in resp.text


def test_unauthenticated_401_and_visitor_b_identical_404(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    seed(app_engine)
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        sse_settings=SSESettings(
            poll_seconds=0.05, heartbeat_seconds=10.0, max_duration_seconds=0.2
        ),
    )
    with _LiveUvicornServer(app) as server:
        with (
            httpx.Client(base_url=server.base_url, timeout=5.0) as anon,
            _new_sync_visitor(server.base_url) as visitor_a,
            _new_sync_visitor(server.base_url) as visitor_b,
            _new_sync_operator(server.base_url) as operator,
        ):
            _, rid_a = _create_ticket_and_run(visitor_a, "small_refund")
            _, rid_b = _create_ticket_and_run(visitor_b, "large_refund")
            seeded_resp = operator.post(f"/tickets/{TICKET_ALICE_2000}/runs", headers=CSRF_HEADERS)
            assert seeded_resp.status_code == 202
            rid_seeded = uuid.UUID(seeded_resp.json()["run_id"])
            missing_id = uuid.uuid4()

            # Unauthenticated 401 (even with invalid Last-Event-ID).
            assert anon.get(f"/runs/{rid_a}/events").status_code == 401
            assert (
                anon.get(f"/runs/{rid_a}/events", headers={"Last-Event-ID": "bad"}).status_code
                == 401
            )

            # Random token 401.
            with httpx.Client(
                base_url=server.base_url,
                cookies={SESSION_COOKIE_NAME: "totally-invalid-token"},
                timeout=5.0,
            ) as random_client:
                assert random_client.get(f"/runs/{rid_a}/events").status_code == 401

            # Expired token 401.
            with _new_sync_visitor(server.base_url) as expired_client:
                expired_hash = hash_session_token(_cookie_token(expired_client))
                with app_engine.begin() as conn:
                    conn.execute(
                        text(
                            """
                            UPDATE auth_sessions
                            SET expires_at = clock_timestamp() - interval '1 second'
                            WHERE token_hash = :th
                            """
                        ),
                        {"th": expired_hash},
                    )
                assert expired_client.get(f"/runs/{rid_a}/events").status_code == 401

            # Visitor B gets identical 404 on visitor A's, seeded, and nonexistent runs,
            # matching GET /runs/{run_id} identically.
            detail_404 = visitor_b.get(f"/runs/{missing_id}")
            assert detail_404.status_code == 404
            for target_id in (missing_id, rid_a, rid_seeded):
                ev_404 = visitor_b.get(f"/runs/{target_id}/events")
                assert ev_404.status_code == 404
                assert ev_404.text == detail_404.text
                assert _comparable_headers(ev_404) == _comparable_headers(detail_404)

            # Operator can stream visitor A's, visitor B's, and seeded runs.
            op_token = _cookie_token(operator)

            async def _check_op() -> None:
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: op_token},
                ) as ac:
                    for target_id in (rid_a, rid_b, rid_seeded):
                        resp, frames = await _read_all_sse_frames(
                            ac, f"/runs/{target_id}/events", timeout_s=3.0
                        )
                        _assert_sse_headers(resp)
                        assert frames[0].event == "status"

            asyncio.run(_check_op())

            # Demo mode off rejects visitor sessions with 401 while keeping operator 200.
            app.state.auth_settings = replace(app.state.auth_settings, demo_mode=False)
            assert visitor_a.get(f"/runs/{rid_a}/events").status_code == 401
            assert (
                operator.get(
                    f"/runs/{rid_a}/events",
                    timeout=httpx.Timeout(3.0),
                ).status_code
                == 200
            )


def test_logout_expiry_and_demo_off_close_open_streams(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    def _new_app() -> Any:
        return create_app(
            engine=app_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            sse_settings=SSESettings(
                poll_seconds=0.05, heartbeat_seconds=10.0, max_duration_seconds=10.0
            ),
        )

    # 1) Logout closes stream without event: end.
    app_logout = _new_app()
    with _LiveUvicornServer(app_logout) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            async def _run_logout() -> tuple[list[SSEFrame], float]:
                frames: list[SSEFrame] = []
                timeout = httpx.Timeout(5.0, connect=5.0, read=5.0)
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    async with asyncio.timeout(5.0):
                        async with ac.stream(
                            "GET", f"/runs/{run_id}/events", timeout=timeout
                        ) as resp:
                            _assert_sse_headers(resp)
                            it = _iter_sse_frames(resp)
                            frames.append(await anext(it))
                            t0 = time.monotonic()
                            out = await ac.post("/auth/logout", headers=CSRF_HEADERS)
                            assert out.status_code == 200
                            async for frame in it:
                                frames.append(frame)
                            return frames, time.monotonic() - t0

            frames, closed_in = asyncio.run(_run_logout())
            assert closed_in < 1.5
            assert all(f.event != "end" for f in frames)

    # 2) Session expiry closes stream without event: end.
    app_expiry = _new_app()
    with _LiveUvicornServer(app_expiry) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            token_hash = hash_session_token(token)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            async def _run_expiry() -> tuple[list[SSEFrame], float]:
                frames: list[SSEFrame] = []
                timeout = httpx.Timeout(5.0, connect=5.0, read=5.0)
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    async with asyncio.timeout(5.0):
                        async with ac.stream(
                            "GET", f"/runs/{run_id}/events", timeout=timeout
                        ) as resp:
                            _assert_sse_headers(resp)
                            it = _iter_sse_frames(resp)
                            frames.append(await anext(it))
                            t0 = time.monotonic()
                            await asyncio.to_thread(lambda: _expire_session(app_engine, token_hash))
                            async for frame in it:
                                frames.append(frame)
                            return frames, time.monotonic() - t0

            frames, closed_in = asyncio.run(_run_expiry())
            assert closed_in < 1.5
            assert all(f.event != "end" for f in frames)

    # 3) Disabling demo mode closes visitor stream while operator stream keeps receiving events.
    app_demo = _new_app()
    with _LiveUvicornServer(app_demo) as server:
        with (
            _new_sync_visitor(server.base_url) as visitor,
            _new_sync_operator(server.base_url) as operator,
        ):
            v_token = _cookie_token(visitor)
            o_token = _cookie_token(operator)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            async def _run_demo_off() -> tuple[list[SSEFrame], list[SSEFrame]]:
                v_frames: list[SSEFrame] = []
                o_frames: list[SSEFrame] = []
                timeout = httpx.Timeout(5.0, connect=5.0, read=5.0)
                async with (
                    httpx.AsyncClient(
                        base_url=server.base_url, cookies={SESSION_COOKIE_NAME: v_token}
                    ) as v_ac,
                    httpx.AsyncClient(
                        base_url=server.base_url, cookies={SESSION_COOKIE_NAME: o_token}
                    ) as o_ac,
                ):
                    async with asyncio.timeout(5.0):
                        async with (
                            v_ac.stream("GET", f"/runs/{run_id}/events", timeout=timeout) as v_resp,
                            o_ac.stream("GET", f"/runs/{run_id}/events", timeout=timeout) as o_resp,
                        ):
                            _assert_sse_headers(v_resp)
                            _assert_sse_headers(o_resp)
                            v_it = _iter_sse_frames(v_resp)
                            o_it = _iter_sse_frames(o_resp)
                            v_frames.append(await anext(v_it))
                            o_frames.append(await anext(o_it))

                            app_demo.state.auth_settings = replace(
                                app_demo.state.auth_settings, demo_mode=False
                            )
                            async for f in v_it:
                                v_frames.append(f)

                            await asyncio.to_thread(
                                _insert_synthetic_event,
                                app_engine,
                                run_id,
                                "after.demo.off",
                                {},
                            )
                            o_frames.append(await anext(o_it))
                return v_frames, o_frames

            v_frames, o_frames = asyncio.run(_run_demo_off())
            assert all(f.event != "end" for f in v_frames)
            assert o_frames[-1].event == "run_event"
            assert o_frames[-1].json_data()["type"] == "after.demo.off"


def _expire_session(engine: Engine, token_hash: str) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE auth_sessions
                SET expires_at = clock_timestamp() - interval '1 second'
                WHERE token_hash = :th
                """
            ),
            {"th": token_hash},
        )


def test_heartbeat_and_max_duration_close_without_end(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
) -> None:
    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        sse_settings=SSESettings(
            poll_seconds=5.0,
            heartbeat_seconds=0.08,
            max_duration_seconds=0.45,
        ),
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            _, run_id = _create_ticket_and_run(visitor, "large_refund")
            with app_engine.begin() as conn:
                conn.execute(
                    text("UPDATE runs SET status = 'waiting_approval' WHERE id = :id"),
                    {"id": run_id},
                )

            async def _run() -> tuple[list[SSEFrame], float]:
                t0 = time.monotonic()
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    resp, frames = await _read_all_sse_frames(
                        ac, f"/runs/{run_id}/events", timeout_s=3.0
                    )
                    _assert_sse_headers(resp)
                    return frames, time.monotonic() - t0

            frames, elapsed = asyncio.run(_run())

    _assert_frame_contract(frames)
    assert frames[0].event == "status"
    assert frames[0].json_data() == {"status": "waiting_approval"}
    pings = [f for f in frames if f.comments == ("ping",)]
    assert len(pings) >= 3
    assert all(f.event != "end" for f in frames)
    assert 0.35 <= elapsed < 2.0


def test_client_disconnect_stops_polling(
    app_engine: Engine,
    redis_url: str,
    operator_hash: str,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    poll_lock = threading.Lock()
    poll_count = 0
    real_fetch = sse_module.fetch_run_events_snapshot

    def counting_fetch(*args: Any, **kwargs: Any) -> Any:
        nonlocal poll_count
        with poll_lock:
            poll_count += 1
        return real_fetch(*args, **kwargs)

    monkeypatch.setattr(sse_module, "fetch_run_events_snapshot", counting_fetch)

    app = create_app(
        engine=app_engine,
        settings=_make_settings(operator_hash, demo_mode=True),
        redis_url=redis_url,
        sse_settings=SSESettings(
            poll_seconds=0.05,
            heartbeat_seconds=10.0,
            max_duration_seconds=10.0,
        ),
    )
    with _LiveUvicornServer(app) as server:
        with _new_sync_visitor(server.base_url) as visitor:
            token = _cookie_token(visitor)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            async def _connect_and_disconnect() -> None:
                timeout = httpx.Timeout(5.0, connect=5.0, read=5.0)
                async with httpx.AsyncClient(
                    base_url=server.base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    async with ac.stream("GET", f"/runs/{run_id}/events", timeout=timeout) as resp:
                        _assert_sse_headers(resp)
                        it = _iter_sse_frames(resp)
                        first = await anext(it)
                        assert first.event == "status"
                        await asyncio.sleep(0.2)
                    # Leaving the context closes the TCP stream abruptly.

            asyncio.run(_connect_and_disconnect())
            time.sleep(0.15)
            with poll_lock:
                count_after_disconnect = poll_count
            assert count_after_disconnect >= 2
            time.sleep(0.45)
            with poll_lock:
                count_later = poll_count
            assert count_later == count_after_disconnect


def test_thirty_open_streams_leave_health_and_reads_responsive(
    app_db_url: str,
    redis_url: str,
    operator_hash: str,
) -> None:
    # Default pool_size=5, max_overflow=10 matches saferun.db.make_engine().
    parsed = make_url(app_db_url)
    api_engine = create_engine(parsed, pool_size=5, max_overflow=10)
    try:
        app = create_app(
            engine=api_engine,
            settings=_make_settings(operator_hash, demo_mode=True),
            redis_url=redis_url,
            sse_settings=SSESettings(
                poll_seconds=0.2,
                heartbeat_seconds=15.0,
                max_duration_seconds=30.0,
            ),
            rate_limit_settings=RateLimitSettings(sse_streams_per_session=35),
        )
        with _LiveUvicornServer(app) as server:
            with _new_sync_operator(server.base_url) as operator:
                op_token = _cookie_token(operator)
                seed(api_engine)
                r_resp = operator.post(f"/tickets/{TICKET_ALICE_2000}/runs", headers=CSRF_HEADERS)
                assert r_resp.status_code == 202
                run_id = uuid.UUID(r_resp.json()["run_id"])

                async def _run_thirty() -> None:
                    limits = httpx.Limits(max_connections=60, max_keepalive_connections=60)
                    timeout = httpx.Timeout(10.0, connect=5.0, read=5.0)
                    ready = 0
                    ready_event = asyncio.Event()
                    stop_event = asyncio.Event()
                    ready_lock = asyncio.Lock()

                    async def _hold_stream(ac: httpx.AsyncClient) -> None:
                        nonlocal ready
                        async with ac.stream(
                            "GET", f"/runs/{run_id}/events", timeout=timeout
                        ) as resp:
                            _assert_sse_headers(resp)
                            it = _iter_sse_frames(resp)
                            first = await anext(it)
                            assert first.event == "status"
                            async with ready_lock:
                                ready += 1
                                if ready == 30:
                                    ready_event.set()
                            await stop_event.wait()

                    async with httpx.AsyncClient(
                        base_url=server.base_url,
                        cookies={SESSION_COOKIE_NAME: op_token},
                        limits=limits,
                    ) as ac:
                        tasks = [asyncio.create_task(_hold_stream(ac)) for _ in range(30)]
                        try:
                            await asyncio.wait_for(ready_event.wait(), timeout=8.0)
                            # Allow multiple polling rounds while testing responsiveness.
                            for _ in range(3):
                                t0 = time.monotonic()
                                h_resp, t_resp, r_detail_resp = await asyncio.gather(
                                    ac.get("/health", timeout=timeout),
                                    ac.get("/tickets", timeout=timeout),
                                    ac.get(f"/runs/{run_id}", timeout=timeout),
                                )
                                elapsed = time.monotonic() - t0
                                assert h_resp.status_code == 200
                                assert t_resp.status_code == 200
                                assert r_detail_resp.status_code == 200
                                assert elapsed < 1.0
                                await asyncio.sleep(0.15)

                            with api_engine.connect() as conn:
                                idle_in_tx = int(
                                    conn.execute(
                                        text(
                                            """
                                            SELECT count(*)
                                            FROM pg_stat_activity
                                            WHERE datname = current_database()
                                              AND state = 'idle in transaction'
                                            """
                                        )
                                    ).scalar_one()
                                )
                            assert idle_in_tx == 0
                        finally:
                            stop_event.set()
                            await asyncio.gather(*tasks, return_exceptions=True)

                asyncio.run(_run_thirty())
    finally:
        api_engine.dispose()


def test_uvicorn_subprocess_graceful_shutdown_with_open_stream(
    app_engine: Engine,
    app_db_url: str,
    redis_url: str,
    operator_hash: str,
) -> None:
    port = _find_unused_local_port()
    env = os.environ.copy()
    env.update(
        {
            "DATABASE_URL": app_db_url,
            "REDIS_URL": redis_url,
            "DEMO_MODE": "true",
            "COOKIE_SECURE": "false",
            "OPERATOR_USERNAME": "operator",
            "OPERATOR_PASSWORD_HASH": operator_hash,
            "SSE_POLL_SECONDS": "0.2",
            "SSE_HEARTBEAT_SECONDS": "15.0",
            "SSE_MAX_DURATION_SECONDS": "300.0",
        }
    )
    proc = subprocess.Popen(
        [
            "uvicorn",
            "saferun.api.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "--timeout-graceful-shutdown",
            "5",
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    base_url = f"http://127.0.0.1:{port}"
    try:
        deadline = time.monotonic() + 10.0
        ready = False
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                _, stderr = proc.communicate()
                raise RuntimeError(f"uvicorn exited early with {proc.returncode}: {stderr}")
            try:
                r = httpx.get(f"{base_url}/health", timeout=0.5)
                if r.status_code == 200:
                    ready = True
                    break
            except httpx.HTTPError:
                time.sleep(0.05)
        assert ready, "uvicorn subprocess did not become healthy"

        with _new_sync_visitor(base_url) as visitor:
            token = _cookie_token(visitor)
            _, run_id = _create_ticket_and_run(visitor, "small_refund")

            async def _hold_and_sigterm() -> float:
                timeout = httpx.Timeout(12.0, connect=5.0, read=12.0)
                async with httpx.AsyncClient(
                    base_url=base_url,
                    cookies={SESSION_COOKIE_NAME: token},
                ) as ac:
                    async with ac.stream("GET", f"/runs/{run_id}/events", timeout=timeout) as resp:
                        _assert_sse_headers(resp)
                        it = _iter_sse_frames(resp)
                        first = await anext(it)
                        assert first.event == "status"
                        t0 = time.monotonic()
                        proc.send_signal(signal.SIGTERM)
                        await asyncio.to_thread(proc.wait, 10.0)
                        return time.monotonic() - t0

            shutdown_s = asyncio.run(_hold_and_sigterm())
            assert shutdown_s < 8.0
    finally:
        if proc.poll() is None:
            proc.kill()
            proc.wait(timeout=5)
        if proc.stdout is not None:
            proc.stdout.close()
        if proc.stderr is not None:
            proc.stderr.close()

    # Verify both Dockerfile and compose.yaml configure --timeout-graceful-shutdown 5 for api.
    dockerfile_text = (REPO_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert '"--timeout-graceful-shutdown", "5"' in dockerfile_text

    compose_data = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text(encoding="utf-8"))
    api_cmd = compose_data["services"]["api"]["command"]
    idx = api_cmd.index("--timeout-graceful-shutdown")
    assert api_cmd[idx + 1] == "5"


def test_sse_settings_defaults_and_validation() -> None:
    defaults = load_sse_settings({})
    assert defaults.poll_seconds == DEFAULT_SSE_POLL_SECONDS == 1.0
    assert defaults.heartbeat_seconds == DEFAULT_SSE_HEARTBEAT_SECONDS == 15.0
    assert defaults.max_duration_seconds == DEFAULT_SSE_MAX_DURATION_SECONDS == 300.0

    custom = load_sse_settings(
        {
            "SSE_POLL_SECONDS": "0.1",
            "SSE_HEARTBEAT_SECONDS": "2.5",
            "SSE_MAX_DURATION_SECONDS": "12",
        }
    )
    assert custom == SSESettings(
        poll_seconds=0.1,
        heartbeat_seconds=2.5,
        max_duration_seconds=12.0,
    )

    for bad_value in ("0", "-1", "nan", "inf", "abc"):
        with pytest.raises(ValueError):
            load_sse_settings({"SSE_POLL_SECONDS": bad_value})
        with pytest.raises(ValueError):
            load_sse_settings({"SSE_HEARTBEAT_SECONDS": bad_value})
        with pytest.raises(ValueError):
            load_sse_settings({"SSE_MAX_DURATION_SECONDS": bad_value})

    with pytest.raises(ValueError):
        SSESettings(poll_seconds=True)  # type: ignore[arg-type]


def test_parse_last_event_id_edge_cases() -> None:
    assert parse_last_event_id([]) is None
    assert parse_last_event_id(["0"]) == 0
    assert parse_last_event_id(["42"]) == 42
    assert parse_last_event_id([str(MAX_EVENT_ID)]) == MAX_EVENT_ID
    for raw_values in (
        [""],
        ["   "],
        [" 1"],
        ["1 "],
        ["1\n2"],
        ["٢"],
        ["-1"],
        ["+1"],
        ["1.5"],
        [str(MAX_EVENT_ID + 1)],
        ["0" * 20],
        ["1", "2"],
    ):
        with pytest.raises(ValueError):
            parse_last_event_id(raw_values)
