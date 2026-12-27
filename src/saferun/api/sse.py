"""SSE configuration, cursor parsing, atomic PostgreSQL snapshot polling, and streaming."""

from __future__ import annotations

import asyncio
import json
import math
import os
import time
from collections.abc import AsyncIterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from fastapi import Request
from pydantic import BaseModel
from sqlalchemy import Engine, text

from saferun.api.auth import AuthSession, get_auth_settings
from saferun.api.passwords import hash_session_token

# Derived from ck_runs_status in alembic/versions/0001_initial_schema.py as the
# complement of active statuses in uq_runs_active_ticket ('queued', 'running',
# 'waiting_approval'). waiting_approval is explicitly not terminal.
TERMINAL_RUN_STATUSES = frozenset({"completed", "failed", "rejected"})

MAX_EVENT_ID = 2**63 - 1  # PostgreSQL bigint maximum
MAX_EVENT_ID_DIGITS = len(str(MAX_EVENT_ID))
INVALID_LAST_EVENT_ID_DETAIL = "Invalid Last-Event-ID"

DEFAULT_SSE_POLL_SECONDS = 1.0
DEFAULT_SSE_HEARTBEAT_SECONDS = 15.0
DEFAULT_SSE_MAX_DURATION_SECONDS = 300.0

HEARTBEAT_COMMENT = ": ping\n\n"
SSE_HEADERS = {
    "Cache-Control": "no-store",
    "X-Accel-Buffering": "no",
}


class RunEventResponse(BaseModel):
    id: int
    type: str
    created_at: datetime


@dataclass(frozen=True)
class SSESettings:
    poll_seconds: float = DEFAULT_SSE_POLL_SECONDS
    heartbeat_seconds: float = DEFAULT_SSE_HEARTBEAT_SECONDS
    max_duration_seconds: float = DEFAULT_SSE_MAX_DURATION_SECONDS

    def __post_init__(self) -> None:
        for name, value in (
            ("poll_seconds", self.poll_seconds),
            ("heartbeat_seconds", self.heartbeat_seconds),
            ("max_duration_seconds", self.max_duration_seconds),
        ):
            if isinstance(value, bool) or not math.isfinite(value) or value <= 0:
                raise ValueError(f"{name} must be a finite positive number")


@dataclass(frozen=True)
class SSESnapshot:
    session_active: bool
    run_status: str | None
    events: tuple[RunEventResponse, ...]


def _parse_positive_float_env(env: Mapping[str, str], name: str, default: float) -> float:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    try:
        value = float(raw.strip())
    except ValueError as exc:
        raise ValueError(f"{name} must be a finite positive number") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number")
    return value


def load_sse_settings(env: Mapping[str, str] | None = None) -> SSESettings:
    """Load SSE timing settings from environment variables with safe defaults."""
    source = os.environ if env is None else env
    return SSESettings(
        poll_seconds=_parse_positive_float_env(
            source, "SSE_POLL_SECONDS", DEFAULT_SSE_POLL_SECONDS
        ),
        heartbeat_seconds=_parse_positive_float_env(
            source, "SSE_HEARTBEAT_SECONDS", DEFAULT_SSE_HEARTBEAT_SECONDS
        ),
        max_duration_seconds=_parse_positive_float_env(
            source, "SSE_MAX_DURATION_SECONDS", DEFAULT_SSE_MAX_DURATION_SECONDS
        ),
    )


def get_sse_settings(request: Request) -> SSESettings:
    pinned = getattr(request.app.state, "sse_settings", None)
    if pinned is not None:
        return pinned
    return load_sse_settings()


def parse_last_event_id(values: Sequence[str]) -> int | None:
    """Parse Last-Event-ID header values into a cursor, or raise ValueError.

    A missing header returns None (start from the beginning). Empty, duplicate,
    non-ASCII, non-digit, negative, or oversized (> bigint max) values fail.
    """
    if not values:
        return None
    if len(values) > 1:
        raise ValueError(INVALID_LAST_EVENT_ID_DETAIL)
    raw = values[0]
    if not raw or not raw.isascii() or not raw.isdigit():
        raise ValueError(INVALID_LAST_EVENT_ID_DETAIL)
    if len(raw) > MAX_EVENT_ID_DIGITS:
        raise ValueError(INVALID_LAST_EVENT_ID_DETAIL)
    value = int(raw)
    if value > MAX_EVENT_ID:
        raise ValueError(INVALID_LAST_EVENT_ID_DETAIL)
    return value


_SNAPSHOT_SQL = text(
    """
    WITH sess AS MATERIALIZED (
        SELECT subject, role
        FROM auth_sessions
        WHERE token_hash = :token_hash
          AND expires_at > clock_timestamp()
    ),
    target_run AS MATERIALIZED (
        SELECT r.id, r.status
        FROM runs r
        JOIN tickets t ON t.id = r.ticket_id
        JOIN sess s ON (
            s.role = 'operator'
            OR (s.role = 'visitor' AND t.owner_subject = s.subject)
        )
        WHERE r.id = :run_id
          AND s.subject = :expected_subject
          AND s.role = :expected_role
    )
    SELECT
        s.subject AS session_subject,
        s.role AS session_role,
        tr.status AS run_status,
        e.id AS event_id,
        e.type AS event_type,
        e.created_at AS event_created_at
    FROM (SELECT 1) AS _one
    LEFT JOIN sess s ON true
    LEFT JOIN target_run tr ON true
    LEFT JOIN run_events e
      ON e.run_id = tr.id
     AND (
         CAST(:last_id AS bigint) IS NULL
         OR e.id > CAST(:last_id AS bigint)
     )
    ORDER BY e.id ASC
    """
)


def fetch_run_events_snapshot(
    engine: Engine,
    *,
    raw_token: str,
    session: AuthSession,
    run_id: UUID,
    last_id: int | None,
) -> SSESnapshot:
    """Read session validity, run status, and events after last_id in one snapshot.

    Executing a single SQL statement guarantees PostgreSQL evaluates auth_sessions,
    runs.status, and run_events under the same MVCC snapshot, so a terminal status
    can never be observed without all committed events of that run.
    """
    if not raw_token:
        return SSESnapshot(session_active=False, run_status=None, events=())
    token_hash = hash_session_token(raw_token)
    with engine.connect() as conn:
        rows = conn.execute(
            _SNAPSHOT_SQL,
            {
                "token_hash": token_hash,
                "run_id": run_id,
                "expected_subject": session.subject,
                "expected_role": session.role,
                "last_id": last_id,
            },
        ).all()

    first = rows[0]
    if first.session_role != session.role or first.session_subject != session.subject:
        return SSESnapshot(session_active=False, run_status=None, events=())
    if first.run_status is None:
        return SSESnapshot(session_active=True, run_status=None, events=())

    events = tuple(
        RunEventResponse(
            id=int(row.event_id),
            type=row.event_type,
            created_at=row.event_created_at,
        )
        for row in rows
        if row.event_id is not None
    )
    return SSESnapshot(session_active=True, run_status=str(first.run_status), events=events)


def format_run_event_sse(event: RunEventResponse) -> str:
    return f"event: run_event\nid: {event.id}\ndata: {event.model_dump_json()}\n\n"


def format_status_sse(status: str) -> str:
    return f"event: status\ndata: {json.dumps({'status': status})}\n\n"


def format_end_sse(status: str) -> str:
    return f"event: end\ndata: {json.dumps({'status': status})}\n\n"


async def stream_run_events(
    *,
    request: Request,
    engine: Engine,
    raw_token: str,
    session: AuthSession,
    run_id: UUID,
    last_id: int | None,
    initial_snapshot: SSESnapshot,
    sse_settings: SSESettings,
) -> AsyncIterator[str]:
    """Yield SSE frames for a run while holding no DB connection between polls."""
    assert initial_snapshot.run_status is not None

    started_at = time.monotonic()
    deadline_at = started_at + sse_settings.max_duration_seconds
    next_poll_at = started_at + sse_settings.poll_seconds
    next_ping_at = started_at + sse_settings.heartbeat_seconds

    cursor = last_id
    last_status = initial_snapshot.run_status

    yield format_status_sse(last_status)
    for event in initial_snapshot.events:
        yield format_run_event_sse(event)
        cursor = event.id
    if last_status in TERMINAL_RUN_STATUSES:
        yield format_end_sse(last_status)
        return

    while True:
        now = time.monotonic()
        if now >= deadline_at:
            return
        wake_at = min(next_poll_at, next_ping_at, deadline_at)
        delay = wake_at - now
        if delay > 0:
            await asyncio.sleep(delay)

        now = time.monotonic()
        if now >= deadline_at:
            return

        if now >= next_poll_at:
            if session.role == "visitor" and not get_auth_settings(request).demo_mode:
                return
            snapshot = await asyncio.to_thread(
                fetch_run_events_snapshot,
                engine,
                raw_token=raw_token,
                session=session,
                run_id=run_id,
                last_id=cursor,
            )
            if not snapshot.session_active or snapshot.run_status is None:
                return
            for event in snapshot.events:
                yield format_run_event_sse(event)
                cursor = event.id
            if snapshot.run_status != last_status:
                yield format_status_sse(snapshot.run_status)
                last_status = snapshot.run_status
            if snapshot.run_status in TERMINAL_RUN_STATUSES:
                yield format_end_sse(snapshot.run_status)
                return
            next_poll_at = time.monotonic() + sse_settings.poll_seconds

        now = time.monotonic()
        if now >= deadline_at:
            return

        if now >= next_ping_at:
            yield HEARTBEAT_COMMENT
            next_ping_at = now + sse_settings.heartbeat_seconds
