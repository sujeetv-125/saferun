import asyncio
import contextlib
import logging
import math
import os
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any, Literal
from uuid import UUID

import httpx
from sqlalchemy import Engine, text

from saferun import crashpoints
from saferun.db import make_engine
from saferun.demo_crash import maybe_crash_after_refund
from saferun.leases import Lease, StaleLease, acquire, record_run_event, release, renew
from saferun.ledger import (
    ActionRecord,
    ExecutionTicket,
    _row_to_action,
    finish_execution,
    start_execution,
)

logger = logging.getLogger(__name__)

DEFAULT_LEASE_TTL_SECONDS = 30.0
DEFAULT_HTTP_TIMEOUT_SECONDS = 10.0

ACTION_ENDPOINTS: dict[str, str] = {
    "refund": "/refunds",
    "replacement": "/replacements",
    "email": "/emails",
}

EMAIL_REQUIRED_ACTION: dict[str, str] = {
    "refund_issued": "refund",
    "replacement_sent": "replacement",
}

RUNNABLE_ACTION_STATUSES = frozenset({"proposed", "approved", "executing", "unknown"})
FAILED_HTTP_STATUSES = frozenset({400, 404, 422})


@dataclass(frozen=True)
class PlannerResult:
    status: Literal["ready", "no_action", "failed", "retry"]
    retry_defer_s: float | None = None


Planner = Callable[[Engine, Lease], PlannerResult]


@dataclass(frozen=True)
class RunProcessResult:
    acquired: bool
    status: str | None = None
    should_retry: bool = False
    needs_attention: bool = False
    stale_lease: bool = False
    retry_defer_s: float | None = None


def _parse_positive_float(raw: str, name: str) -> float:
    try:
        value = float(raw)
    except ValueError as exc:
        raise ValueError(f"{name} must be a positive number, got {raw!r}") from exc
    if not math.isfinite(value) or value <= 0:
        raise ValueError(f"{name} must be a finite positive number, got {raw!r}")
    return value


def get_payments_url() -> str:
    url = os.environ.get("PAYMENTS_URL")
    if not url or not url.strip():
        raise RuntimeError("PAYMENTS_URL environment variable must be set")
    return url.rstrip("/")


def get_timeouts(
    *,
    lease_ttl_s: float | None = None,
    http_timeout_s: float | None = None,
    renew_interval_s: float | None = None,
) -> tuple[float, float, float]:
    ttl = (
        _parse_positive_float(
            os.environ.get("LEASE_TTL_SECONDS", str(DEFAULT_LEASE_TTL_SECONDS)),
            "LEASE_TTL_SECONDS",
        )
        if lease_ttl_s is None
        else float(lease_ttl_s)
    )
    http_timeout = (
        _parse_positive_float(
            os.environ.get("HTTP_TIMEOUT_SECONDS", str(DEFAULT_HTTP_TIMEOUT_SECONDS)),
            "HTTP_TIMEOUT_SECONDS",
        )
        if http_timeout_s is None
        else float(http_timeout_s)
    )
    if not math.isfinite(ttl) or ttl <= 0:
        raise ValueError(f"lease_ttl_s must be finite and positive, got {ttl!r}")
    if not math.isfinite(http_timeout) or http_timeout <= 0:
        raise ValueError(f"http_timeout_s must be finite and positive, got {http_timeout!r}")
    if http_timeout >= ttl:
        raise ValueError(
            f"HTTP_TIMEOUT_SECONDS ({http_timeout}) must be shorter than LEASE_TTL_SECONDS ({ttl})"
        )
    renew_interval = ttl / 3.0 if renew_interval_s is None else float(renew_interval_s)
    if not math.isfinite(renew_interval) or renew_interval <= 0 or renew_interval >= ttl:
        raise ValueError(
            f"renew_interval_s ({renew_interval}) must be > 0 and < lease_ttl_s ({ttl})"
        )
    return ttl, http_timeout, renew_interval


def _load_run_actions(engine: Engine, run_id: UUID) -> list[ActionRecord]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT id, run_id, type, customer_id, order_id, order_price_cents,
                       amount_cents, args, args_hash, idempotency_key,
                       is_auto, status, result, created_at, updated_at
                FROM actions
                WHERE run_id = :run_id
                ORDER BY
                    CASE WHEN type IN ('refund', 'replacement') THEN 0 ELSE 1 END,
                    type,
                    created_at,
                    id
                """
            ),
            {"run_id": run_id},
        ).all()
    return [_row_to_action(row) for row in rows]


def _has_run_event(engine: Engine, run_id: UUID, event_type: str) -> bool:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT 1
                FROM run_events
                WHERE run_id = :run_id AND type = :type
                LIMIT 1
                """
            ),
            {"run_id": run_id, "type": event_type},
        ).fetchone()
    return row is not None


def _safe_response_body(response: httpx.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return response.text


def _map_http_status(status_code: int) -> str:
    if status_code in (200, 201):
        return "succeeded"
    if status_code in FAILED_HTTP_STATUSES:
        return "failed"
    if status_code == 409:
        return "unknown"
    if 500 <= status_code <= 599:
        return "unknown"
    return "unknown"


def _classify_response(
    response: httpx.Response,
    *,
    is_retry: bool = False,
) -> tuple[str, dict[str, Any], bool]:
    status_code = response.status_code
    outcome = _map_http_status(status_code)
    body = _safe_response_body(response)
    if outcome == "succeeded":
        result = body if isinstance(body, dict) else {"status_code": status_code, "body": body}
        return "succeeded", result, False
    if status_code == 409:
        return "unknown", {"status_code": 409, "body": body, "conflict": True}, True
    if is_retry:
        if status_code in FAILED_HTTP_STATUSES:
            return (
                "unknown",
                {"status_code": status_code, "body": body, "needs_attention": True},
                True,
            )
        return "unknown", {"status_code": status_code, "body": body}, False
    return outcome, {"status_code": status_code, "body": body}, False


async def _call_payments(
    client: httpx.AsyncClient,
    base_url: str,
    ticket: ExecutionTicket,
    http_timeout_s: float,
    *,
    is_retry: bool = False,
) -> tuple[str, dict[str, Any], bool]:
    endpoint = ACTION_ENDPOINTS.get(ticket.type)
    if endpoint is None:
        return "unknown", {"error": f"unsupported_action_type:{ticket.type}"}, False
    url = f"{base_url}{endpoint}"
    try:
        response = await client.post(
            url,
            json=ticket.args,
            headers={"Idempotency-Key": ticket.idempotency_key},
            timeout=http_timeout_s,
        )
    except httpx.TimeoutException as exc:
        return "unknown", {"error": type(exc).__name__, "detail": str(exc)}, False
    except httpx.RequestError as exc:
        return "unknown", {"error": type(exc).__name__, "detail": str(exc)}, False
    except Exception as exc:
        return "unknown", {"error": type(exc).__name__, "detail": str(exc)}, False
    return _classify_response(response, is_retry=is_retry)


async def _renew_loop(
    engine: Engine,
    lease: Lease,
    lease_ttl_s: float,
    renew_interval_s: float,
    stop_event: asyncio.Event,
    stale_event: asyncio.Event,
) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=renew_interval_s)
            return
        except TimeoutError:
            pass
        try:
            await asyncio.to_thread(renew, engine, lease, lease_ttl_s)
        except StaleLease:
            logger.warning("Lease lost during renewal for run %s", lease.run_id)
            stale_event.set()
            return
        except Exception:
            logger.exception("Unexpected error renewing lease for run %s", lease.run_id)


async def _stop_renewer(stop_event: asyncio.Event, task: asyncio.Task[None]) -> None:
    stop_event.set()
    with contextlib.suppress(asyncio.CancelledError):
        await task


async def process_run(
    run_id: UUID,
    owner: str,
    *,
    engine: Engine | None = None,
    payments_url: str | None = None,
    lease_ttl_s: float | None = None,
    http_timeout_s: float | None = None,
    renew_interval_s: float | None = None,
    http_client: httpx.AsyncClient | None = None,
    planner: Planner | None = None,
) -> RunProcessResult:
    """Acquire a run lease, execute saved actions safely, and release the run."""
    base_url = (payments_url if payments_url is not None else get_payments_url()).rstrip("/")
    ttl_s, timeout_s, interval_s = get_timeouts(
        lease_ttl_s=lease_ttl_s,
        http_timeout_s=http_timeout_s,
        renew_interval_s=renew_interval_s,
    )

    owns_engine = engine is None
    db_engine = make_engine() if engine is None else engine
    owns_client = http_client is None

    try:
        lease = await asyncio.to_thread(acquire, db_engine, run_id, owner, ttl_s)
        if lease is None:
            return RunProcessResult(acquired=False)

        crashpoints.hit("after_acquire")

        stop_event = asyncio.Event()
        stale_event = asyncio.Event()
        renew_task = asyncio.create_task(
            _renew_loop(db_engine, lease, ttl_s, interval_s, stop_event, stale_event)
        )

        client = http_client if http_client is not None else httpx.AsyncClient()
        try:
            if planner is not None:
                plan_result = await asyncio.to_thread(planner, db_engine, lease)
                if stale_event.is_set():
                    return RunProcessResult(acquired=True, stale_lease=True)
                if plan_result.status == "retry":
                    await _stop_renewer(stop_event, renew_task)
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    crashpoints.hit("before_release")
                    await asyncio.to_thread(release, db_engine, lease, "queued")
                    return RunProcessResult(
                        acquired=True,
                        status="queued",
                        should_retry=True,
                        retry_defer_s=plan_result.retry_defer_s,
                    )
                if plan_result.status == "failed":
                    await _stop_renewer(stop_event, renew_task)
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    crashpoints.hit("before_release")
                    await asyncio.to_thread(release, db_engine, lease, "failed")
                    return RunProcessResult(acquired=True, status="failed")
                if plan_result.status == "no_action":
                    await _stop_renewer(stop_event, renew_task)
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    crashpoints.hit("before_release")
                    await asyncio.to_thread(release, db_engine, lease, "completed")
                    return RunProcessResult(acquired=True, status="completed")

            actions = await asyncio.to_thread(_load_run_actions, db_engine, lease.run_id)
            plan_rejected = await asyncio.to_thread(
                _has_run_event, db_engine, lease.run_id, "plan.rejected"
            )
            if stale_event.is_set():
                return RunProcessResult(acquired=True, stale_lease=True)

            if not actions:
                if plan_rejected:
                    await _stop_renewer(stop_event, renew_task)
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    crashpoints.hit("before_release")
                    await asyncio.to_thread(release, db_engine, lease, "rejected")
                    return RunProcessResult(acquired=True, status="rejected")
                await asyncio.to_thread(
                    record_run_event,
                    db_engine,
                    lease,
                    "run.failed",
                    {"reason": "no_actions"},
                )
                await _stop_renewer(stop_event, renew_task)
                if stale_event.is_set():
                    return RunProcessResult(acquired=True, stale_lease=True)
                crashpoints.hit("before_release")
                await asyncio.to_thread(release, db_engine, lease, "failed")
                return RunProcessResult(acquired=True, status="failed")

            statuses: dict[UUID, str] = {a.id: a.status for a in actions}
            statuses_by_type: dict[str, str] = {a.type: a.status for a in actions}
            unmet_email_ids: list[str] = []

            for action in actions:
                if stale_event.is_set():
                    return RunProcessResult(acquired=True, stale_lease=True)

                if action.status not in RUNNABLE_ACTION_STATUSES:
                    continue

                if action.status == "proposed" and not action.is_auto:
                    continue

                if action.type == "email":
                    template = action.args.get("template")
                    required_type = (
                        EMAIL_REQUIRED_ACTION.get(template) if isinstance(template, str) else None
                    )
                    if (
                        required_type is not None
                        and statuses_by_type.get(required_type) != "succeeded"
                    ):
                        unmet_email_ids.append(str(action.id))
                        continue

                is_retry = action.status in ("executing", "unknown")
                ticket = await asyncio.to_thread(start_execution, db_engine, lease, action.id)
                crashpoints.hit(f"after_start:{action.type}")
                outcome, result_payload, needs_attention = await _call_payments(
                    client, base_url, ticket, timeout_s, is_retry=is_retry
                )
                crashpoints.hit(f"after_response:{action.type}")

                if stale_event.is_set():
                    return RunProcessResult(acquired=True, stale_lease=True)

                if action.type == "refund" and outcome == "succeeded":
                    await asyncio.to_thread(
                        maybe_crash_after_refund,
                        db_engine,
                        lease,
                        action_id=action.id,
                    )

                finished = await asyncio.to_thread(
                    finish_execution,
                    db_engine,
                    lease,
                    action.id,
                    outcome,
                    result_payload,
                )
                crashpoints.hit(f"after_finish:{action.type}")
                statuses[action.id] = finished.status
                statuses_by_type[action.type] = finished.status

                if needs_attention:
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    status_code = result_payload.get("status_code")
                    reason = (
                        "idempotency_conflict" if status_code == 409 else "retry_non_2xx_response"
                    )
                    await asyncio.to_thread(
                        record_run_event,
                        db_engine,
                        lease,
                        "action.conflict_needs_attention",
                        {
                            "action_id": str(action.id),
                            "type": action.type,
                            "idempotency_key": ticket.idempotency_key,
                            "needs_attention": True,
                            "status_code": status_code,
                            "reason": reason,
                        },
                    )
                    await _stop_renewer(stop_event, renew_task)
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    crashpoints.hit("before_release")
                    await asyncio.to_thread(release, db_engine, lease, "failed")
                    return RunProcessResult(
                        acquired=True,
                        status="failed",
                        should_retry=False,
                        needs_attention=True,
                    )

                if outcome == "unknown":
                    await _stop_renewer(stop_event, renew_task)
                    if stale_event.is_set():
                        return RunProcessResult(acquired=True, stale_lease=True)
                    crashpoints.hit("before_release")
                    await asyncio.to_thread(release, db_engine, lease, "queued")
                    return RunProcessResult(
                        acquired=True,
                        status="queued",
                        should_retry=True,
                    )

            final_statuses = set(statuses.values())
            has_rejected_money = any(
                a.type in ("refund", "replacement") and statuses[a.id] == "rejected"
                for a in actions
            )
            non_money_all_succeeded = all(
                statuses[a.id] == "succeeded"
                for a in actions
                if a.type not in ("refund", "replacement")
            )
            if "failed" in final_statuses:
                target_status = "failed"
            elif "awaiting_approval" in final_statuses:
                target_status = "waiting_approval"
            elif final_statuses == {"succeeded"}:
                target_status = "rejected" if plan_rejected else "completed"
            elif (
                has_rejected_money
                and non_money_all_succeeded
                and final_statuses <= {"rejected", "succeeded"}
            ):
                target_status = "rejected"
            else:
                if stale_event.is_set():
                    return RunProcessResult(acquired=True, stale_lease=True)
                await asyncio.to_thread(
                    record_run_event,
                    db_engine,
                    lease,
                    "run.failed",
                    {
                        "reason": "actions_not_completed",
                        "statuses": {str(aid): st for aid, st in statuses.items()},
                        "unmet_email_action_ids": unmet_email_ids,
                    },
                )
                target_status = "failed"

            await _stop_renewer(stop_event, renew_task)
            if stale_event.is_set():
                return RunProcessResult(acquired=True, stale_lease=True)
            crashpoints.hit("before_release")
            await asyncio.to_thread(release, db_engine, lease, target_status)
            return RunProcessResult(acquired=True, status=target_status)

        except StaleLease:
            stale_event.set()
            logger.warning("Lease became stale during processing for run %s", lease.run_id)
            return RunProcessResult(acquired=True, stale_lease=True)
        finally:
            await _stop_renewer(stop_event, renew_task)
            if owns_client:
                await client.aclose()
    finally:
        if owns_engine:
            await asyncio.to_thread(db_engine.dispose)
