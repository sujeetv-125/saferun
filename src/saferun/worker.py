import asyncio
import contextlib
import math
import os
import socket
from typing import Any
from uuid import UUID, uuid4

from arq.connections import ArqRedis, RedisSettings
from arq.jobs import Job
from arq.worker import Retry, func

from saferun.agent import plan_run
from saferun.db import make_engine
from saferun.executor import (
    DEFAULT_LEASE_TTL_SECONDS,
    _parse_positive_float,
    get_timeouts,
    process_run,
)
from saferun.llm import DEFAULT_LLM_PROVIDER, get_llm_config, get_llm_provider

DEFAULT_REDIS_URL = "redis://127.0.0.1:6379/0"
DEFAULT_JOB_TIMEOUT_SECONDS = 60.0
JOB_NAME = "process_run_job"
MAX_TRIES = 10
RETRY_BASE_SECONDS = 5
RETRY_CAP_SECONDS = 30
HEALTH_CHECK_INTERVAL_SECONDS = 10
HEALTH_CHECK_KEY = "arq:queue:health-check"


def get_job_timeout_seconds(
    *,
    job_timeout_s: float | None = None,
    lease_ttl_s: float | None = None,
) -> float:
    ttl = (
        _parse_positive_float(
            os.environ.get("LEASE_TTL_SECONDS", str(DEFAULT_LEASE_TTL_SECONDS)),
            "LEASE_TTL_SECONDS",
        )
        if lease_ttl_s is None
        else float(lease_ttl_s)
    )
    job_timeout = (
        _parse_positive_float(
            os.environ.get("JOB_TIMEOUT_SECONDS", str(DEFAULT_JOB_TIMEOUT_SECONDS)),
            "JOB_TIMEOUT_SECONDS",
        )
        if job_timeout_s is None
        else float(job_timeout_s)
    )
    if not math.isfinite(ttl) or ttl <= 0:
        raise ValueError(f"LEASE_TTL_SECONDS must be finite and positive, got {ttl!r}")
    if not math.isfinite(job_timeout) or job_timeout <= 0:
        raise ValueError(f"JOB_TIMEOUT_SECONDS must be finite and positive, got {job_timeout!r}")
    if job_timeout <= ttl:
        raise ValueError(
            f"JOB_TIMEOUT_SECONDS ({job_timeout}) must be longer than LEASE_TTL_SECONDS ({ttl})"
        )
    return job_timeout


def validate_worker_timers(
    *,
    lease_ttl_s: float | None = None,
    http_timeout_s: float | None = None,
    job_timeout_s: float | None = None,
    llm_provider: str | None = None,
    llm_timeout_s: float | None = None,
    reconcile_stale_s: float | None = None,
    reconcile_interval_s: float | None = None,
) -> tuple[float, float, float, float, float]:
    """Validate worker timer combinations and refuse unsafe configurations."""
    ttl, http_timeout, _renew_interval = get_timeouts(
        lease_ttl_s=lease_ttl_s,
        http_timeout_s=http_timeout_s,
    )
    job_timeout = get_job_timeout_seconds(
        job_timeout_s=job_timeout_s,
        lease_ttl_s=ttl,
    )
    payment_budget = 2.0 * http_timeout
    if job_timeout <= payment_budget:
        raise ValueError(
            f"JOB_TIMEOUT_SECONDS ({job_timeout}) must be longer than "
            f"2 * HTTP_TIMEOUT_SECONDS ({payment_budget})"
        )

    provider = (
        os.environ.get("LLM_PROVIDER", DEFAULT_LLM_PROVIDER)
        if llm_provider is None
        else llm_provider
    ).strip()
    if provider == "gemini":
        effective_llm_timeout = (
            get_llm_config(provider="gemini", job_timeout_s=job_timeout).timeout_s
            if llm_timeout_s is None
            else float(llm_timeout_s)
        )
        if not math.isfinite(effective_llm_timeout) or effective_llm_timeout <= 0:
            raise ValueError(
                f"LLM_TIMEOUT_SECONDS must be finite and positive, got {effective_llm_timeout!r}"
            )
        worst_case_job = effective_llm_timeout + payment_budget
        if job_timeout <= worst_case_job:
            raise ValueError(
                f"JOB_TIMEOUT_SECONDS ({job_timeout}) must be longer than "
                f"LLM_TIMEOUT_SECONDS ({effective_llm_timeout}) + "
                f"2 * HTTP_TIMEOUT_SECONDS ({payment_budget}) = {worst_case_job}"
            )

    from saferun.reconciler import get_reconcile_config

    stale_s, interval_s = get_reconcile_config(
        stale_seconds=reconcile_stale_s,
        interval_seconds=reconcile_interval_s,
    )
    return ttl, http_timeout, job_timeout, stale_s, interval_s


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
    if "planner" not in ctx and "llm" not in ctx:
        ctx["llm"] = await asyncio.to_thread(
            get_llm_provider,
            job_timeout_s=get_job_timeout_seconds(),
        )
        ctx["_owns_llm"] = True
    validate_worker_timers()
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
    llm = ctx.get("llm")
    if llm is not None and ctx.get("_owns_llm"):
        close_fn = getattr(llm, "close", None)
        if callable(close_fn):
            await asyncio.to_thread(close_fn)
    engine = ctx.get("engine")
    if engine is not None and ctx.get("_owns_engine"):
        await asyncio.to_thread(engine.dispose)


async def process_run_job(ctx: dict[str, Any], run_id_str: str) -> None:
    run_id = UUID(run_id_str)
    attempt = int(ctx.get("job_try", 1))
    job_id = str(ctx.get("job_id") or job_id_for_run(run_id))
    owner = owner_for_attempt(job_id, attempt)
    planner = ctx.get("planner")
    if planner is None:
        llm = ctx.get("llm")

        def _default_planner(eng: Any, lease: Any) -> Any:
            return plan_run(eng, lease, llm=llm)

        planner = _default_planner
    result = await process_run(
        run_id,
        owner,
        engine=ctx.get("engine"),
        payments_url=ctx.get("payments_url"),
        lease_ttl_s=ctx.get("lease_ttl_s"),
        http_timeout_s=ctx.get("http_timeout_s"),
        renew_interval_s=ctx.get("renew_interval_s"),
        planner=planner,
    )
    if result.should_retry:
        defer = (
            result.retry_defer_s
            if result.retry_defer_s is not None
            else retry_delay_seconds(attempt)
        )
        raise Retry(defer=defer)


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
    job_timeout = get_job_timeout_seconds()
    keep_result = 0
    max_tries = MAX_TRIES
    health_check_interval = HEALTH_CHECK_INTERVAL_SECONDS
    health_check_key = HEALTH_CHECK_KEY
    on_startup = startup
    on_shutdown = shutdown
