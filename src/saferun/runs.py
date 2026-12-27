"""Shared run creation and Redis enqueue helpers used by the API and devtools."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import uuid
from collections.abc import Sequence
from dataclasses import dataclass
from uuid import UUID

from arq.connections import create_pool
from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import IntegrityError

from saferun.worker import enqueue_run, get_redis_settings

logger = logging.getLogger(__name__)

ACTIVE_RUN_STATUSES = ("queued", "running", "waiting_approval")
DEFAULT_API_ENQUEUE_TIMEOUT_SECONDS = 2.0


@dataclass(frozen=True)
class SkippedTicket:
    ticket_id: UUID
    run_id: UUID | None
    status: str | None


@dataclass(frozen=True)
class RunStartResult:
    run_id: UUID
    status: str
    created: bool


def create_queued_run_on_conn(
    conn: Connection,
    ticket_id: UUID,
    *,
    run_id: UUID | None = None,
) -> tuple[UUID | None, str | None, bool]:
    """Insert a queued run inside a savepoint, handling uq_runs_active_ticket races.

    Returns ``(run_id, status, created)``. When ``created`` is False, ``run_id`` and
    ``status`` describe the racing active run if visible.
    """
    new_run_id = uuid.uuid4() if run_id is None else run_id
    try:
        with conn.begin_nested():
            conn.execute(
                text(
                    """
                    INSERT INTO runs (id, ticket_id, status)
                    VALUES (:id, :ticket_id, 'queued')
                    """
                ),
                {"id": new_run_id, "ticket_id": ticket_id},
            )
    except IntegrityError as exc:
        cname = getattr(getattr(exc.orig, "diag", None), "constraint_name", None)
        if cname == "uq_runs_active_ticket":
            raced = conn.execute(
                text(
                    """
                    SELECT id, status
                    FROM runs
                    WHERE ticket_id = :ticket_id
                      AND status IN ('queued', 'running', 'waiting_approval')
                    LIMIT 1
                    """
                ),
                {"ticket_id": ticket_id},
            ).fetchone()
            return (
                raced.id if raced is not None else None,
                raced.status if raced is not None else None,
                False,
            )
        raise
    return new_run_id, "queued", True


def create_runs_for_tickets(
    engine: Engine,
    ticket_ids: Sequence[UUID],
    *,
    unowned_only: bool = True,
) -> tuple[list[UUID], list[SkippedTicket]]:
    """Create queued agent runs for tickets, skipping owned (optional) or active ones."""
    run_ids: list[UUID] = []
    skipped: list[SkippedTicket] = []
    with engine.begin() as conn:
        for ticket_id in ticket_ids:
            row = conn.execute(
                text("SELECT owner_subject FROM tickets WHERE id = :ticket_id"),
                {"ticket_id": ticket_id},
            ).fetchone()
            if row is None:
                raise RuntimeError(
                    f"Seeded ticket {ticket_id} not found. Run `python -m saferun.seed` first."
                )
            if unowned_only and row.owner_subject is not None:
                skipped.append(SkippedTicket(ticket_id=ticket_id, run_id=None, status=None))
                continue
            active = conn.execute(
                text(
                    """
                    SELECT id, status
                    FROM runs
                    WHERE ticket_id = :ticket_id
                      AND status IN ('queued', 'running', 'waiting_approval')
                    LIMIT 1
                    """
                ),
                {"ticket_id": ticket_id},
            ).fetchone()
            if active is not None:
                skipped.append(
                    SkippedTicket(
                        ticket_id=ticket_id,
                        run_id=active.id,
                        status=active.status,
                    )
                )
                continue
            run_id, status, created = create_queued_run_on_conn(conn, ticket_id)
            if not created:
                skipped.append(
                    SkippedTicket(
                        ticket_id=ticket_id,
                        run_id=run_id,
                        status=status,
                    )
                )
                continue
            assert run_id is not None
            run_ids.append(run_id)
    return run_ids, skipped


def start_or_get_ticket_run(
    engine: Engine,
    ticket_id: UUID,
    *,
    owner_subject: str | None = None,
    is_operator: bool = False,
) -> RunStartResult | None:
    """Lock the ticket row FOR NO KEY UPDATE and return its existing run or create one.

    Ownership is enforced directly in the SQL query. Returns ``None`` when the ticket
    does not exist or is not visible to the caller. Commits before returning.
    """
    if not is_operator and not owner_subject:
        raise ValueError("owner_subject is required when is_operator is False")

    with engine.begin() as conn:
        if is_operator:
            ticket_row = conn.execute(
                text("SELECT id FROM tickets WHERE id = :ticket_id FOR NO KEY UPDATE"),
                {"ticket_id": ticket_id},
            ).fetchone()
        else:
            ticket_row = conn.execute(
                text(
                    """
                    SELECT id
                    FROM tickets
                    WHERE id = :ticket_id
                      AND owner_subject = :owner_subject
                    FOR NO KEY UPDATE
                    """
                ),
                {"ticket_id": ticket_id, "owner_subject": owner_subject},
            ).fetchone()
        if ticket_row is None:
            return None

        existing = conn.execute(
            text(
                """
                SELECT id, status
                FROM runs
                WHERE ticket_id = :ticket_id
                ORDER BY created_at DESC, id DESC
                LIMIT 1
                """
            ),
            {"ticket_id": ticket_id},
        ).fetchone()
        if existing is not None:
            return RunStartResult(run_id=existing.id, status=existing.status, created=False)

        run_id, status, created = create_queued_run_on_conn(conn, ticket_id)
        if run_id is None or status is None:
            raise RuntimeError(f"Concurrent run conflict for ticket {ticket_id}")
        return RunStartResult(run_id=run_id, status=status, created=created)


async def enqueue_runs(
    run_ids: Sequence[UUID],
    *,
    redis_url: str | None = None,
    raise_if_already_queued: bool = True,
    conn_timeout_s: int = 1,
    conn_retries: int = 5,
    conn_retry_delay_s: int = 1,
) -> tuple[UUID, ...]:
    """Enqueue one or more committed runs in Redis via ARQ."""
    settings = get_redis_settings(redis_url)
    settings.conn_timeout = conn_timeout_s
    settings.conn_retries = conn_retries
    settings.conn_retry_delay = conn_retry_delay_s
    enqueued: list[UUID] = []
    redis = await create_pool(settings)
    try:
        for run_id in run_ids:
            job = await enqueue_run(redis, run_id)
            if job is None:
                if raise_if_already_queued:
                    raise RuntimeError(f"Run {run_id} is already queued in Redis")
            else:
                enqueued.append(run_id)
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(redis.aclose(), timeout=0.5)
    return tuple(enqueued)


async def try_enqueue_run(
    run_id: UUID,
    *,
    redis_url: str | None = None,
    timeout_s: float = DEFAULT_API_ENQUEUE_TIMEOUT_SECONDS,
) -> bool:
    """Best-effort fast enqueue after DB commit; leaves recovery to the reconciler."""
    try:
        enqueued = await asyncio.wait_for(
            enqueue_runs(
                (run_id,),
                redis_url=redis_url,
                raise_if_already_queued=False,
                conn_timeout_s=1,
                conn_retries=0,
                conn_retry_delay_s=0,
            ),
            timeout=timeout_s,
        )
        return bool(enqueued)
    except Exception as exc:
        logger.warning(
            "Failed to enqueue run %s (%s); reconciler will pick it up",
            run_id,
            type(exc).__name__,
        )
        return False
