import asyncio
import logging
import math
import os
from collections.abc import Awaitable, Callable
from dataclasses import dataclass
from uuid import UUID

from arq.connections import ArqRedis
from arq.jobs import Job
from sqlalchemy import Engine, text

from saferun.worker import enqueue_run

logger = logging.getLogger(__name__)

DEFAULT_RECONCILE_STALE_SECONDS = 60.0
DEFAULT_RECONCILE_INTERVAL_SECONDS = 15.0
DEFAULT_RECONCILE_BATCH_LIMIT = 100

EnqueueFn = Callable[[ArqRedis, UUID], Awaitable[Job | None]]


@dataclass(frozen=True)
class ReconcileResult:
    selected: tuple[UUID, ...]
    enqueued: tuple[UUID, ...]


def _parse_positive_float(raw: str, name: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number, got {raw!r}")
    return value


def _validate_positive_float(value: float, name: str) -> float:
    parsed = float(value)
    if not math.isfinite(parsed) or parsed <= 0:
        raise ValueError(f"{name} must be a finite positive number, got {value!r}")
    return parsed


def _validate_batch_limit(batch_limit: int) -> int:
    if isinstance(batch_limit, bool) or not isinstance(batch_limit, int) or batch_limit <= 0:
        raise ValueError(f"batch_limit must be a positive integer, got {batch_limit!r}")
    return batch_limit


def get_reconcile_config(
    *,
    stale_seconds: float | None = None,
    interval_seconds: float | None = None,
) -> tuple[float, float]:
    stale_s = (
        _parse_positive_float(
            os.environ.get("RECONCILE_STALE_SECONDS", str(DEFAULT_RECONCILE_STALE_SECONDS)),
            "RECONCILE_STALE_SECONDS",
        )
        if stale_seconds is None
        else _validate_positive_float(stale_seconds, "stale_seconds")
    )
    interval_s = (
        _parse_positive_float(
            os.environ.get("RECONCILE_INTERVAL_SECONDS", str(DEFAULT_RECONCILE_INTERVAL_SECONDS)),
            "RECONCILE_INTERVAL_SECONDS",
        )
        if interval_seconds is None
        else _validate_positive_float(interval_seconds, "interval_seconds")
    )
    return stale_s, interval_s


def find_stuck_runs(
    engine: Engine,
    *,
    stale_seconds: float = DEFAULT_RECONCILE_STALE_SECONDS,
    batch_limit: int = DEFAULT_RECONCILE_BATCH_LIMIT,
) -> list[UUID]:
    """Read-only query for stuck runs ordered oldest first using the database clock."""
    stale_s = _validate_positive_float(stale_seconds, "stale_seconds")
    limit = _validate_batch_limit(batch_limit)
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT id
                FROM runs
                WHERE (
                    status = 'running'
                    AND lease_expires_at IS NOT NULL
                    AND lease_expires_at <= clock_timestamp()
                )
                OR (
                    status = 'queued'
                    AND updated_at <= clock_timestamp() - make_interval(secs => :stale_seconds)
                )
                ORDER BY updated_at ASC, id ASC
                LIMIT :batch_limit
                """
            ),
            {"stale_seconds": stale_s, "batch_limit": limit},
        ).all()
    return [row.id for row in rows]


async def reconcile_once(
    engine: Engine,
    redis: ArqRedis,
    *,
    stale_seconds: float | None = None,
    batch_limit: int = DEFAULT_RECONCILE_BATCH_LIMIT,
    enqueue_fn: EnqueueFn = enqueue_run,
) -> ReconcileResult:
    """Select stuck runs from PostgreSQL and enqueue them without modifying database state."""
    stale_s = (
        _parse_positive_float(
            os.environ.get("RECONCILE_STALE_SECONDS", str(DEFAULT_RECONCILE_STALE_SECONDS)),
            "RECONCILE_STALE_SECONDS",
        )
        if stale_seconds is None
        else _validate_positive_float(stale_seconds, "stale_seconds")
    )
    run_ids = await asyncio.to_thread(
        find_stuck_runs,
        engine,
        stale_seconds=stale_s,
        batch_limit=batch_limit,
    )
    enqueued: list[UUID] = []
    for run_id in run_ids:
        job = await enqueue_fn(redis, run_id)
        if job is not None:
            enqueued.append(run_id)
    if enqueued:
        logger.info("Reconciler enqueued %d stuck run(s): %s", len(enqueued), enqueued)
    return ReconcileResult(selected=tuple(run_ids), enqueued=tuple(enqueued))


async def reconcile_loop(
    engine: Engine,
    redis: ArqRedis,
    *,
    stale_seconds: float | None = None,
    interval_seconds: float | None = None,
    batch_limit: int = DEFAULT_RECONCILE_BATCH_LIMIT,
    enqueue_fn: EnqueueFn = enqueue_run,
) -> None:
    """Run reconcile_once immediately, then every interval_seconds, surviving errors."""
    stale_s, interval_s = get_reconcile_config(
        stale_seconds=stale_seconds,
        interval_seconds=interval_seconds,
    )
    while True:
        try:
            await reconcile_once(
                engine,
                redis,
                stale_seconds=stale_s,
                batch_limit=batch_limit,
                enqueue_fn=enqueue_fn,
            )
        except Exception:
            logger.exception("Reconciler pass failed; retrying in %s seconds", interval_s)
        await asyncio.sleep(interval_s)
