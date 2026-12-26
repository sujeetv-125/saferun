import asyncio
import contextlib
import os
import socket
from typing import Any
from uuid import UUID, uuid4

from arq.connections import ArqRedis, RedisSettings
from arq.jobs import Job
from arq.worker import Retry, func

from saferun.db import make_engine
from saferun.executor import process_run

DEFAULT_REDIS_URL = "redis://127.0.0.1:6379/0"
JOB_NAME = "process_run_job"
MAX_TRIES = 10
RETRY_BASE_SECONDS = 5
RETRY_CAP_SECONDS = 30
HEALTH_CHECK_INTERVAL_SECONDS = 10
HEALTH_CHECK_KEY = "arq:queue:health-check"


def job_id_for_run(run_id: UUID) -> str:
    return f"run:{run_id}"


def retry_delay_seconds(attempt: int) -> int:
    if attempt < 1:
        attempt = 1
    return min(RETRY_BASE_SECONDS * attempt, RETRY_CAP_SECONDS)


def owner_for_attempt(job_id: str, attempt: int) -> str:
    return f"arq:{socket.gethostname()}:{os.getpid()}:{job_id}:try{attempt}:{uuid4().hex[:8]}"


def get_redis_settings(redis_url: str | None = None) -> RedisSettings:
    dsn = redis_url if redis_url is not None else os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)
    return RedisSettings.from_dsn(dsn)


async def enqueue_run(redis: ArqRedis, run_id: UUID) -> Job | None:
    return await redis.enqueue_job(
        JOB_NAME,
        str(run_id),
        _job_id=job_id_for_run(run_id),
    )


async def startup(ctx: dict[str, Any]) -> None:
    if "engine" not in ctx:
        ctx["engine"] = await asyncio.to_thread(make_engine)
        ctx["_owns_engine"] = True
    redis: ArqRedis | None = ctx.get("redis")
    if redis is not None:
        from saferun.reconciler import reconcile_loop

        ctx["reconciler_task"] = asyncio.create_task(reconcile_loop(ctx["engine"], redis))


async def shutdown(ctx: dict[str, Any]) -> None:
    task: asyncio.Task[None] | None = ctx.pop("reconciler_task", None)
    if task is not None:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
    engine = ctx.get("engine")
    if engine is not None and ctx.get("_owns_engine"):
        await asyncio.to_thread(engine.dispose)


async def process_run_job(ctx: dict[str, Any], run_id_str: str) -> None:
    run_id = UUID(run_id_str)
    attempt = int(ctx.get("job_try", 1))
    job_id = str(ctx.get("job_id") or job_id_for_run(run_id))
    owner = owner_for_attempt(job_id, attempt)
    result = await process_run(
        run_id,
        owner,
        engine=ctx.get("engine"),
        payments_url=ctx.get("payments_url"),
        lease_ttl_s=ctx.get("lease_ttl_s"),
        http_timeout_s=ctx.get("http_timeout_s"),
        renew_interval_s=ctx.get("renew_interval_s"),
    )
    if result.should_retry:
        raise Retry(defer=retry_delay_seconds(attempt))


class WorkerSettings:
    functions = [
        func(
            process_run_job,
            name=JOB_NAME,
            keep_result=0,
            max_tries=MAX_TRIES,
        )
    ]
    redis_settings = get_redis_settings()
    keep_result = 0
    max_tries = MAX_TRIES
    health_check_interval = HEALTH_CHECK_INTERVAL_SECONDS
    health_check_key = HEALTH_CHECK_KEY
    on_startup = startup
    on_shutdown = shutdown
