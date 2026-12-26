"""Human approval decisions bound to (action_id, args_hash) (S10).

``decide()`` is the ONLY write to ``runs`` that runs without holding a lease.
Why that is safe:
- It locks the ``runs`` row ``FOR UPDATE`` and requires ``runs.status = 'waiting_approval'``.
- While a run is in ``waiting_approval``, no worker holds a lease: ``release()`` clears
  ``lease_owner`` and ``lease_expires_at``, ``acquire()`` only claims ``queued`` or expired
  ``running`` rows, and ``assert_lease()`` requires ``status = 'running'``, matching owner,
  matching ``fencing_token``, and an unexpired lease.
- The ``FOR UPDATE`` row lock serializes concurrent ``decide()`` calls against each other
  and against workers, and ``fencing_token`` is left untouched so the next worker's
  ``acquire()`` still strictly increments it.
- Step 8 will supply ``decided_by`` from authenticated identity.
"""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Callable
from dataclasses import dataclass
from datetime import datetime
from uuid import UUID

from arq.connections import create_pool
from sqlalchemy import Engine, text

from saferun.db import make_engine
from saferun.leases import _insert_run_event
from saferun.ledger import ActionProposal, _load_run_context, _save_single_action_on_conn
from saferun.policy import PolicyRejected
from saferun.worker import enqueue_run, get_redis_settings

logger = logging.getLogger(__name__)

ALLOWED_DECISIONS = frozenset({"approved", "rejected"})
MONEY_ACTION_TYPES = frozenset({"refund", "replacement"})
APPROVED_EMAIL_TEMPLATES: dict[str, str] = {
    "refund": "refund_issued",
    "replacement": "replacement_sent",
}


class ApprovalError(Exception):
    """Base error for approval refusals."""


class ActionNotFoundError(ApprovalError, LookupError):
    """Raised when the target action id does not exist."""


class InvalidDecisionError(ApprovalError, ValueError):
    """Raised when decision is not 'approved' or 'rejected'."""


class InvalidApproverError(ApprovalError, ValueError):
    """Raised when decided_by is missing or blank."""


class ActionAlreadyDecidedError(ApprovalError):
    """Raised when an approval row already exists or the action was already decided."""


class RunNotWaitingApprovalError(ApprovalError):
    """Raised when the action's run is not in 'waiting_approval' status."""


class ActionNotAwaitingApprovalError(ApprovalError):
    """Raised when the target action is not a money action awaiting approval."""


class ArgsHashMismatchError(ApprovalError):
    """Raised when the supplied args_hash does not match the saved action's args_hash."""


@dataclass(frozen=True)
class ApprovalDecisionResult:
    approval_id: UUID
    run_id: UUID
    action_id: UUID
    action_type: str
    args_hash: str
    decision: str
    decided_by: str
    decided_at: datetime
    email_action_id: UUID
    email_template: str
    enqueued: bool


def _choose_email_template(action_type: str, decision: str) -> str:
    if decision == "rejected":
        return "request_rejected"
    if action_type not in APPROVED_EMAIL_TEMPLATES:
        raise ActionNotAwaitingApprovalError(f"Action type {action_type!r} cannot be approved")
    return APPROVED_EMAIL_TEMPLATES[action_type]


def _enqueue_after_commit(run_id: UUID, redis_url: str | None = None) -> None:
    async def _enqueue() -> None:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            await enqueue_run(pool, run_id)
        finally:
            await pool.aclose()

    asyncio.run(_enqueue())


def decide(
    action_id: UUID,
    args_hash: str,
    decision: str,
    decided_by: str,
    *,
    engine: Engine | None = None,
    redis_url: str | None = None,
    enqueue_fn: Callable[[UUID], None] | None = None,
) -> ApprovalDecisionResult:
    """Record a human approval or rejection for an action awaiting approval.

    All database mutations happen in a single transaction locked on the ``runs``
    row ``FOR UPDATE``. The run is enqueued only after commit; if enqueue fails,
    the committed decision stands and the reconciler picks up the queued run.
    """
    if decision not in ALLOWED_DECISIONS:
        raise InvalidDecisionError(
            f"Invalid decision {decision!r}; expected 'approved' or 'rejected'"
        )
    if not isinstance(decided_by, str) or not decided_by.strip():
        raise InvalidApproverError("decided_by must be a non-blank string")
    approver = decided_by.strip()

    owns_engine = engine is None
    db_engine = make_engine() if engine is None else engine
    try:
        with db_engine.begin() as conn:
            run_id = conn.execute(
                text("SELECT run_id FROM actions WHERE id = :action_id"),
                {"action_id": action_id},
            ).scalar_one_or_none()
            if run_id is None:
                raise ActionNotFoundError(f"Action {action_id} not found")

            # Lease-less run write: safe because we hold FOR UPDATE on runs and require
            # status = 'waiting_approval', where no worker can hold an active lease.
            run_row = conn.execute(
                text("SELECT id, status FROM runs WHERE id = :run_id FOR UPDATE"),
                {"run_id": run_id},
            ).fetchone()
            if run_row is None:
                raise ActionNotFoundError(f"Run {run_id} for action {action_id} not found")

            action_row = conn.execute(
                text(
                    """
                    SELECT id, run_id, type, order_id, args_hash, status
                    FROM actions
                    WHERE id = :action_id
                    FOR UPDATE
                    """
                ),
                {"action_id": action_id},
            ).fetchone()
            if action_row is None:
                raise ActionNotFoundError(f"Action {action_id} not found")

            existing_approval = conn.execute(
                text("SELECT 1 FROM approvals WHERE action_id = :action_id"),
                {"action_id": action_id},
            ).fetchone()
            if existing_approval is not None or action_row.status in ("approved", "rejected"):
                raise ActionAlreadyDecidedError(
                    f"Action {action_id} has already been decided (status={action_row.status!r})"
                )

            if run_row.status != "waiting_approval":
                raise RunNotWaitingApprovalError(
                    f"Run {run_id} is in status {run_row.status!r}, expected 'waiting_approval'"
                )

            if (
                action_row.type not in MONEY_ACTION_TYPES
                or action_row.status != "awaiting_approval"
            ):
                raise ActionNotAwaitingApprovalError(
                    f"Action {action_id} (type={action_row.type!r}, status={action_row.status!r}) "
                    "is not awaiting approval"
                )

            if action_row.args_hash != args_hash:
                raise ArgsHashMismatchError(f"args_hash mismatch for action {action_id}")

            email_template = _choose_email_template(action_row.type, decision)
            approval_row = conn.execute(
                text(
                    """
                    INSERT INTO approvals (action_id, args_hash, decision, decided_by, decided_at)
                    VALUES (:action_id, :args_hash, :decision, :decided_by, clock_timestamp())
                    RETURNING id, decided_at
                    """
                ),
                {
                    "action_id": action_row.id,
                    "args_hash": args_hash,
                    "decision": decision,
                    "decided_by": approver,
                },
            ).one()

            conn.execute(
                text(
                    """
                    UPDATE actions
                    SET status = :decision,
                        updated_at = clock_timestamp()
                    WHERE id = :action_id
                    """
                ),
                {"action_id": action_row.id, "decision": decision},
            )

            customer_id, customer_email = _load_run_context(conn, run_id)
            email_action, email_rejected_reason = _save_single_action_on_conn(
                conn,
                run_id=run_id,
                customer_id=customer_id,
                customer_email=customer_email,
                proposal=ActionProposal(
                    action_type="email",
                    order_id=action_row.order_id,
                    template=email_template,
                ),
                record_rejection=False,
            )
            if email_action is None:
                raise PolicyRejected(email_rejected_reason or "email_policy_rejected")
            if email_action.args.get("template") != email_template:
                raise RuntimeError(
                    f"Run {run_id} already has an email action with template "
                    f"{email_action.args.get('template')!r}, expected {email_template!r}"
                )

            conn.execute(
                text(
                    """
                    UPDATE runs
                    SET status = 'queued',
                        lease_owner = NULL,
                        lease_expires_at = NULL,
                        updated_at = clock_timestamp()
                    WHERE id = :run_id
                    """
                ),
                {"run_id": run_id},
            )

            _insert_run_event(
                conn,
                run_id=run_id,
                event_type=f"approval.{decision}",
                payload={
                    "approval_id": str(approval_row.id),
                    "action_id": str(action_row.id),
                    "action_type": action_row.type,
                    "args_hash": action_row.args_hash,
                    "decision": decision,
                    "decided_by": approver,
                    "email_action_id": str(email_action.id),
                    "email_template": email_template,
                },
            )

            result_meta = (
                approval_row.id,
                run_id,
                action_row.id,
                action_row.type,
                action_row.args_hash,
                approval_row.decided_at,
                email_action.id,
            )
    finally:
        if owns_engine:
            db_engine.dispose()

    (
        approval_id,
        committed_run_id,
        committed_action_id,
        action_type,
        committed_args_hash,
        decided_at,
        email_action_id,
    ) = result_meta

    enqueued = False
    try:
        if enqueue_fn is not None:
            enqueue_fn(committed_run_id)
        else:
            _enqueue_after_commit(committed_run_id, redis_url=redis_url)
        enqueued = True
    except Exception:
        logger.warning(
            "Failed to enqueue run %s after approval decision %s; reconciler will pick it up",
            committed_run_id,
            approval_id,
            exc_info=True,
        )

    return ApprovalDecisionResult(
        approval_id=approval_id,
        run_id=committed_run_id,
        action_id=committed_action_id,
        action_type=action_type,
        args_hash=committed_args_hash,
        decision=decision,
        decided_by=approver,
        decided_at=decided_at,
        email_action_id=email_action_id,
        email_template=email_template,
        enqueued=enqueued,
    )
