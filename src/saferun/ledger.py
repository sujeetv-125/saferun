import json
from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, Engine, text
from sqlalchemy.exc import IntegrityError

from saferun.leases import Lease, _insert_run_event, assert_lease
from saferun.policy import PolicyOrder, PolicyRejected, evaluate_action_policy

ALLOWED_FINISH_OUTCOMES = frozenset({"succeeded", "failed", "unknown"})


class ActionNotFound(LookupError):
    """Raised when an action id does not exist."""


class InvalidActionTransition(ValueError):
    """Raised when an action execution transition or ownership check fails."""


@dataclass(frozen=True)
class ActionRecord:
    id: UUID
    run_id: UUID
    type: str
    customer_id: UUID
    order_id: UUID | None
    order_price_cents: int | None
    amount_cents: int | None
    args: dict[str, Any]
    args_hash: str
    idempotency_key: str
    is_auto: bool
    status: str
    result: dict[str, Any] | None
    created_at: datetime
    updated_at: datetime


@dataclass(frozen=True)
class ExecutionTicket:
    action_id: UUID
    type: str
    args: dict[str, Any]
    args_hash: str
    idempotency_key: str


def _row_to_action(row: Any) -> ActionRecord:
    return ActionRecord(
        id=row.id,
        run_id=row.run_id,
        type=row.type,
        customer_id=row.customer_id,
        order_id=row.order_id,
        order_price_cents=row.order_price_cents,
        amount_cents=row.amount_cents,
        args=row.args,
        args_hash=row.args_hash,
        idempotency_key=row.idempotency_key,
        is_auto=row.is_auto,
        status=row.status,
        result=row.result,
        created_at=row.created_at,
        updated_at=row.updated_at,
    )


def _get_action_by_run_and_type(
    conn: Connection,
    run_id: UUID,
    action_type: str,
) -> ActionRecord | None:
    row = conn.execute(
        text(
            """
            SELECT id, run_id, type, customer_id, order_id, order_price_cents,
                   amount_cents, args, args_hash, idempotency_key,
                   is_auto, status, result, created_at, updated_at
            FROM actions
            WHERE run_id = :run_id AND type = :type
            """
        ),
        {"run_id": run_id, "type": action_type},
    ).fetchone()
    if row is None:
        return None
    return _row_to_action(row)


def _lock_customer(conn: Connection, customer_id: UUID) -> None:
    conn.execute(
        text("SELECT id FROM customers WHERE id = :customer_id FOR NO KEY UPDATE"),
        {"customer_id": customer_id},
    ).one()


def _get_order(conn: Connection, order_id: UUID) -> PolicyOrder | None:
    row = conn.execute(
        text(
            """
            SELECT id, customer_id, price_cents, status, delivered_at
            FROM orders
            WHERE id = :order_id
            """
        ),
        {"order_id": order_id},
    ).fetchone()
    if row is None:
        return None
    return PolicyOrder(
        id=row.id,
        customer_id=row.customer_id,
        price_cents=int(row.price_cents),
        status=row.status,
        delivered_at=row.delivered_at,
    )


def _has_active_order_action(conn: Connection, order_id: UUID) -> bool:
    row = conn.execute(
        text(
            """
            SELECT 1
            FROM actions
            WHERE order_id = :order_id
              AND type IN ('refund', 'replacement')
              AND status NOT IN ('rejected', 'failed')
            LIMIT 1
            """
        ),
        {"order_id": order_id},
    ).fetchone()
    return row is not None


def _sum_auto_refunds(conn: Connection, customer_id: UUID) -> int:
    total = conn.execute(
        text(
            """
            SELECT COALESCE(SUM(amount_cents), 0)
            FROM actions
            WHERE customer_id = :customer_id
              AND type = 'refund'
              AND is_auto = true
              AND status NOT IN ('rejected', 'failed')
            """
        ),
        {"customer_id": customer_id},
    ).scalar_one()
    return int(total)


def _has_matching_approval(conn: Connection, action_id: UUID, args_hash: str) -> bool:
    row = conn.execute(
        text(
            """
            SELECT 1
            FROM approvals
            WHERE action_id = :action_id
              AND args_hash = :args_hash
              AND decision = 'approved'
            """
        ),
        {"action_id": action_id, "args_hash": args_hash},
    ).fetchone()
    return row is not None


def save_action(
    engine: Engine,
    lease: Lease,
    action_type: str,
    order_id: UUID | None = None,
    amount_cents: int | None = None,
    template: str | None = None,
) -> ActionRecord:
    """Validate and persist a proposed action in one fenced transaction."""
    rejected_reason: str | None = None
    with engine.begin() as conn:
        assert_lease(conn, lease)

        existing = _get_action_by_run_and_type(conn, lease.run_id, action_type)
        if existing is not None:
            return existing

        ctx = conn.execute(
            text(
                """
                SELECT t.customer_id, c.email
                FROM runs r
                JOIN tickets t ON t.id = r.ticket_id
                JOIN customers c ON c.id = t.customer_id
                WHERE r.id = :run_id
                """
            ),
            {"run_id": lease.run_id},
        ).one()
        customer_id: UUID = ctx.customer_id
        customer_email: str = ctx.email

        try:
            if action_type == "refund":
                # S4: serialize auto-cap checks per customer.
                _lock_customer(conn, customer_id)

            db_now: datetime = conn.execute(text("SELECT clock_timestamp()")).scalar_one()

            order: PolicyOrder | None = None
            if order_id is not None:
                if not isinstance(order_id, UUID):
                    raise PolicyRejected("invalid_order_id")
                order = _get_order(conn, order_id)

            has_active_order_action = False
            if action_type in ("refund", "replacement") and order is not None:
                if order.customer_id == customer_id:
                    has_active_order_action = _has_active_order_action(conn, order.id)

            existing_auto_refunds_cents = 0
            if action_type == "refund":
                existing_auto_refunds_cents = _sum_auto_refunds(conn, customer_id)

            decision = evaluate_action_policy(
                action_type=action_type,
                customer_id=customer_id,
                customer_email=customer_email,
                order=order,
                order_id=order_id,
                amount_cents=amount_cents,
                template=template,
                now=db_now,
                has_active_order_action=has_active_order_action,
                existing_auto_refunds_cents=existing_auto_refunds_cents,
            )
        except PolicyRejected as exc:
            rejected_reason = exc.reason
            _insert_run_event(
                conn,
                run_id=lease.run_id,
                event_type="action.rejected",
                payload={
                    "type": action_type,
                    "order_id": str(order_id) if isinstance(order_id, UUID) else None,
                    "amount_cents": amount_cents if type(amount_cents) is int else None,
                    "template": template,
                    "reason": exc.reason,
                },
            )
        else:
            idempotency_key = f"{lease.run_id}:{decision.action_type}"
            try:
                with conn.begin_nested():
                    row = conn.execute(
                        text(
                            """
                            INSERT INTO actions (
                                run_id, type, customer_id, order_id, order_price_cents,
                                amount_cents, args, args_hash, idempotency_key,
                                is_auto, status
                            )
                            VALUES (
                                :run_id, :type, :customer_id, :order_id, :order_price_cents,
                                :amount_cents, CAST(:args AS jsonb), :args_hash, :idempotency_key,
                                :is_auto, :status
                            )
                            RETURNING id, run_id, type, customer_id, order_id, order_price_cents,
                                      amount_cents, args, args_hash, idempotency_key,
                                      is_auto, status, result, created_at, updated_at
                            """
                        ),
                        {
                            "run_id": lease.run_id,
                            "type": decision.action_type,
                            "customer_id": decision.customer_id,
                            "order_id": decision.order_id,
                            "order_price_cents": decision.order_price_cents,
                            "amount_cents": decision.amount_cents,
                            "args": json.dumps(decision.args),
                            "args_hash": decision.args_hash,
                            "idempotency_key": idempotency_key,
                            "is_auto": decision.is_auto,
                            "status": decision.status,
                        },
                    ).one()
            except IntegrityError as exc:
                cname = getattr(getattr(exc.orig, "diag", None), "constraint_name", None)
                if cname == "uq_actions_one_per_order":
                    rejected_reason = "order_already_actioned"
                    _insert_run_event(
                        conn,
                        run_id=lease.run_id,
                        event_type="action.rejected",
                        payload={
                            "type": decision.action_type,
                            "order_id": str(decision.order_id),
                            "amount_cents": decision.amount_cents,
                            "template": None,
                            "reason": rejected_reason,
                        },
                    )
                elif cname == "uq_actions_run_id_type":
                    existing = _get_action_by_run_and_type(
                        conn,
                        lease.run_id,
                        decision.action_type,
                    )
                    if existing is not None:
                        return existing
                    raise
                else:
                    raise
            else:
                action = _row_to_action(row)
                _insert_run_event(
                    conn,
                    run_id=lease.run_id,
                    event_type="action.saved",
                    payload={
                        "action_id": str(action.id),
                        "type": action.type,
                        "status": action.status,
                        "is_auto": action.is_auto,
                        "idempotency_key": action.idempotency_key,
                        "args_hash": action.args_hash,
                        "reason": decision.auto_downgrade_reason,
                    },
                )
                return action

    assert rejected_reason is not None
    raise PolicyRejected(rejected_reason)


def start_execution(engine: Engine, lease: Lease, action_id: UUID) -> ExecutionTicket:
    """Transition an eligible action to executing and return its saved args and key."""
    with engine.begin() as conn:
        assert_lease(conn, lease)

        row = conn.execute(
            text(
                """
                SELECT id, run_id, type, args, args_hash, idempotency_key, is_auto, status
                FROM actions
                WHERE id = :action_id
                FOR UPDATE
                """
            ),
            {"action_id": action_id},
        ).fetchone()
        if row is None:
            raise ActionNotFound(f"Action {action_id} not found")
        if row.run_id != lease.run_id:
            raise InvalidActionTransition(
                f"Action {action_id} does not belong to run {lease.run_id}"
            )

        prev_status: str = row.status
        allowed = (
            (prev_status == "proposed" and row.is_auto)
            or (prev_status == "approved" and _has_matching_approval(conn, row.id, row.args_hash))
            or prev_status in ("executing", "unknown")
        )
        if not allowed:
            raise InvalidActionTransition(
                f"Cannot start execution from status {prev_status!r} (is_auto={row.is_auto})"
            )

        conn.execute(
            text(
                """
                UPDATE actions
                SET status = 'executing',
                    updated_at = clock_timestamp()
                WHERE id = :action_id
                """
            ),
            {"action_id": row.id},
        )
        _insert_run_event(
            conn,
            run_id=lease.run_id,
            event_type="action.execution_started",
            payload={
                "action_id": str(row.id),
                "type": row.type,
                "from_status": prev_status,
                "to_status": "executing",
                "retry": prev_status in ("executing", "unknown"),
            },
        )
        return ExecutionTicket(
            action_id=row.id,
            type=row.type,
            args=row.args,
            args_hash=row.args_hash,
            idempotency_key=row.idempotency_key,
        )


def finish_execution(
    engine: Engine,
    lease: Lease,
    action_id: UUID,
    outcome: str,
    result: dict[str, Any] | None = None,
) -> ActionRecord:
    """Transition an executing action to succeeded, failed, or unknown."""
    with engine.begin() as conn:
        assert_lease(conn, lease)

        if outcome not in ALLOWED_FINISH_OUTCOMES:
            raise InvalidActionTransition(f"Invalid execution outcome: {outcome!r}")

        row = conn.execute(
            text(
                """
                SELECT id, run_id, type, status
                FROM actions
                WHERE id = :action_id
                FOR UPDATE
                """
            ),
            {"action_id": action_id},
        ).fetchone()
        if row is None:
            raise ActionNotFound(f"Action {action_id} not found")
        if row.run_id != lease.run_id:
            raise InvalidActionTransition(
                f"Action {action_id} does not belong to run {lease.run_id}"
            )
        if row.status != "executing":
            raise InvalidActionTransition(f"Cannot finish execution from status {row.status!r}")

        updated = conn.execute(
            text(
                """
                UPDATE actions
                SET status = :outcome,
                    result = CAST(:result AS jsonb),
                    updated_at = clock_timestamp()
                WHERE id = :action_id
                RETURNING id, run_id, type, customer_id, order_id, order_price_cents,
                          amount_cents, args, args_hash, idempotency_key,
                          is_auto, status, result, created_at, updated_at
                """
            ),
            {
                "action_id": row.id,
                "outcome": outcome,
                "result": json.dumps(result) if result is not None else None,
            },
        ).one()
        action = _row_to_action(updated)
        _insert_run_event(
            conn,
            run_id=lease.run_id,
            event_type="action.execution_finished",
            payload={
                "action_id": str(action.id),
                "type": action.type,
                "from_status": "executing",
                "to_status": outcome,
                "result": result,
            },
        )
        return action
