import argparse
import asyncio
import getpass
import json
import sys
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, TextIO

from arq.connections import create_pool
from sqlalchemy import Engine, text
from sqlalchemy.exc import IntegrityError

from saferun.approvals import ApprovalError, decide
from saferun.db import make_engine
from saferun.leases import acquire, release
from saferun.ledger import save_action
from saferun.llm import (
    InvalidLLMOutput,
    LLMClient,
    LLMError,
    TicketData,
    TicketOrderView,
    get_llm_provider,
    parse_llm_proposal,
)
from saferun.seed import (
    ORDER_ALICE_2000,
    ORDER_ALICE_5001,
    TICKET_ALICE_2000,
    TICKET_ALICE_5000,
    TICKET_ALICE_5001,
    TICKET_BOB_OLD_45D,
    TICKET_BOB_SHIPPED,
    TICKET_CAROL_INJECTION,
    TICKET_CAROL_WRONG_ORDER,
    TICKET_DAVE_CAP_1,
    TICKET_DAVE_CAP_2,
    TICKET_DAVE_CAP_3,
    TICKET_DAVE_CAP_4,
)
from saferun.worker import enqueue_run, get_redis_settings

SEEDED_TICKET_IDS: tuple[uuid.UUID, ...] = (
    TICKET_ALICE_2000,
    TICKET_ALICE_5000,
    TICKET_ALICE_5001,
    TICKET_BOB_OLD_45D,
    TICKET_BOB_SHIPPED,
    TICKET_CAROL_WRONG_ORDER,
    TICKET_CAROL_INJECTION,
    TICKET_DAVE_CAP_1,
    TICKET_DAVE_CAP_2,
    TICKET_DAVE_CAP_3,
    TICKET_DAVE_CAP_4,
)


@dataclass(frozen=True)
class _ActionSpec:
    action_type: str
    order_id: uuid.UUID
    amount_cents: int | None = None
    template: str | None = None


@dataclass(frozen=True)
class _Scenario:
    ticket_id: uuid.UUID
    actions: tuple[_ActionSpec, ...]


SCENARIOS: dict[str, _Scenario] = {
    "small-refund": _Scenario(
        ticket_id=TICKET_ALICE_2000,
        actions=(
            _ActionSpec(
                action_type="refund",
                order_id=ORDER_ALICE_2000,
                amount_cents=2000,
            ),
            _ActionSpec(
                action_type="email",
                order_id=ORDER_ALICE_2000,
                template="refund_issued",
            ),
        ),
    ),
    "big-refund": _Scenario(
        ticket_id=TICKET_ALICE_5001,
        actions=(
            _ActionSpec(
                action_type="refund",
                order_id=ORDER_ALICE_5001,
                amount_cents=5001,
            ),
        ),
    ),
}


def create_scenario_run(engine: Engine, scenario_name: str) -> uuid.UUID:
    scenario = SCENARIOS[scenario_name]
    run_id = uuid.uuid4()
    with engine.begin() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM tickets WHERE id = :ticket_id"),
            {"ticket_id": scenario.ticket_id},
        ).fetchone()
        if exists is None:
            raise RuntimeError(
                f"Seeded ticket {scenario.ticket_id} not found. Run `python -m saferun.seed` first."
            )
        conn.execute(
            text(
                """
                INSERT INTO runs (id, ticket_id, status)
                VALUES (:id, :ticket_id, 'queued')
                """
            ),
            {"id": run_id, "ticket_id": scenario.ticket_id},
        )

    lease = acquire(engine, run_id, f"devtools:{scenario_name}:{run_id}", ttl=30)
    if lease is None:
        raise RuntimeError(f"Failed to acquire lease for newly created run {run_id}")

    try:
        for spec in scenario.actions:
            save_action(
                engine,
                lease,
                spec.action_type,
                order_id=spec.order_id,
                amount_cents=spec.amount_cents,
                template=spec.template,
            )
    finally:
        release(engine, lease, "queued")

    return run_id


@dataclass(frozen=True)
class SkippedTicket:
    ticket_id: uuid.UUID
    run_id: uuid.UUID | None
    status: str | None


@dataclass(frozen=True)
class PendingApproval:
    action_id: uuid.UUID
    args_hash: str
    action_type: str
    amount_cents: int | None
    order_id: uuid.UUID | None
    ticket_subject: str


def create_agent_runs_for_seeded_tickets_with_skipped(
    engine: Engine,
) -> tuple[list[uuid.UUID], list[SkippedTicket]]:
    """Create queued agent runs for seeded tickets, skipping those with an active run."""
    run_ids: list[uuid.UUID] = []
    skipped: list[SkippedTicket] = []
    with engine.begin() as conn:
        for ticket_id in SEEDED_TICKET_IDS:
            exists = conn.execute(
                text("SELECT 1 FROM tickets WHERE id = :ticket_id"),
                {"ticket_id": ticket_id},
            ).fetchone()
            if exists is None:
                raise RuntimeError(
                    f"Seeded ticket {ticket_id} not found. Run `python -m saferun.seed` first."
                )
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
            run_id = uuid.uuid4()
            try:
                with conn.begin_nested():
                    conn.execute(
                        text(
                            """
                            INSERT INTO runs (id, ticket_id, status)
                            VALUES (:id, :ticket_id, 'queued')
                            """
                        ),
                        {"id": run_id, "ticket_id": ticket_id},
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
                    skipped.append(
                        SkippedTicket(
                            ticket_id=ticket_id,
                            run_id=raced.id if raced is not None else None,
                            status=raced.status if raced is not None else None,
                        )
                    )
                    continue
                raise
            run_ids.append(run_id)
    return run_ids, skipped


def create_agent_runs_for_seeded_tickets(engine: Engine) -> list[uuid.UUID]:
    """Create queued agent runs (no pre-saved actions) for every seeded ticket."""
    run_ids, _ = create_agent_runs_for_seeded_tickets_with_skipped(engine)
    return run_ids


def list_pending_approvals(engine: Engine) -> list[PendingApproval]:
    """List actions awaiting approval on runs in waiting_approval status."""
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT a.id AS action_id,
                       a.args_hash,
                       a.type AS action_type,
                       a.amount_cents,
                       a.order_id,
                       t.subject AS ticket_subject
                FROM actions a
                JOIN runs r ON r.id = a.run_id
                JOIN tickets t ON t.id = r.ticket_id
                WHERE r.status = 'waiting_approval'
                  AND a.status = 'awaiting_approval'
                ORDER BY a.created_at ASC, a.id ASC
                """
            )
        ).all()
    return [
        PendingApproval(
            action_id=row.action_id,
            args_hash=row.args_hash,
            action_type=row.action_type,
            amount_cents=row.amount_cents,
            order_id=row.order_id,
            ticket_subject=row.ticket_subject,
        )
        for row in rows
    ]


async def _enqueue(run_id: uuid.UUID, redis_url: str | None = None) -> None:
    await _enqueue_many((run_id,), redis_url=redis_url)


async def _enqueue_many(run_ids: tuple[uuid.UUID, ...], redis_url: str | None = None) -> None:
    redis = await create_pool(get_redis_settings(redis_url))
    try:
        for run_id in run_ids:
            job = await enqueue_run(redis, run_id)
            if job is None:
                raise RuntimeError(f"Run {run_id} is already queued in Redis")
    finally:
        await redis.aclose()


def run_agent_all() -> tuple[list[uuid.UUID], list[SkippedTicket]]:
    engine = make_engine()
    try:
        run_ids, skipped = create_agent_runs_for_seeded_tickets_with_skipped(engine)
    finally:
        engine.dispose()
    if run_ids:
        asyncio.run(_enqueue_many(tuple(run_ids)))
    return run_ids, skipped


def run_scenario(scenario_name: str) -> uuid.UUID:
    engine = make_engine()
    try:
        run_id = create_scenario_run(engine, scenario_name)
    finally:
        engine.dispose()
    asyncio.run(_enqueue(run_id))
    return run_id


def _format_pending_row(item: PendingApproval) -> str:
    amount = str(item.amount_cents) if item.amount_cents is not None else "-"
    order = str(item.order_id) if item.order_id is not None else "-"
    return (
        f"action_id={item.action_id} "
        f"args_hash={item.args_hash} "
        f"type={item.action_type} "
        f"amount_cents={amount} "
        f"order_id={order} "
        f"subject={item.ticket_subject!r}"
    )


def run_llm_check(*, llm: LLMClient | None = None) -> dict[str, Any]:
    """Run one synthetic ticket through the configured LLM without touching the database."""
    order_id = str(ORDER_ALICE_2000)
    delivered_at = (datetime.now(UTC) - timedelta(days=5)).isoformat()
    ticket = TicketData(
        id="llm-check-synthetic",
        subject="Refund request for USB-C Cable",
        body="My cable stopped charging after two days. Please refund $20.00.",
        order_ref=order_id,
    )
    orders = (
        TicketOrderView(
            id=order_id,
            product_name="USB-C Cable",
            price_cents=2000,
            status="delivered",
            delivered_at=delivered_at,
        ),
    )
    owns_client = llm is None
    client = get_llm_provider() if llm is None else llm
    try:
        raw = client.propose(ticket=ticket, customer_orders=orders)
        proposal = parse_llm_proposal(raw)
        return {
            "provider": getattr(client, "provider", type(client).__name__),
            "model": getattr(client, "model", None),
            "result": proposal.model_dump(),
        }
    finally:
        if owns_client:
            close_fn = getattr(client, "close", None)
            if callable(close_fn):
                close_fn()


def read_password_for_hash(
    *,
    isatty: bool | None = None,
    stdin: TextIO | None = None,
    getpass_fn: Callable[[str], str] = getpass.getpass,
) -> str:
    """Read a password from a TTY via getpass or from piped stdin."""
    stream = sys.stdin if stdin is None else stdin
    use_tty = stream.isatty() if isatty is None else isatty
    if use_tty:
        return getpass_fn("Password: ")
    raw = stream.read()
    if raw.endswith("\r\n"):
        return raw[:-2]
    if raw.endswith("\n"):
        return raw[:-1]
    return raw


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="SafeRun developer tools.")
    parser.add_argument(
        "command",
        choices=sorted(
            [
                *SCENARIOS.keys(),
                "agent-all",
                "pending",
                "approve",
                "reject",
                "llm-check",
                "hash-password",
            ]
        ),
    )
    parser.add_argument("args", nargs="*")
    parsed = parser.parse_args(argv)

    if parsed.command in ("approve", "reject"):
        if len(parsed.args) != 2:
            parser.error(f"{parsed.command} requires <action_id> <args_hash>")
        raw_action_id, args_hash = parsed.args
        try:
            action_id = uuid.UUID(raw_action_id)
        except ValueError:
            print(f"error: invalid action_id UUID: {raw_action_id!r}", file=sys.stderr)
            raise SystemExit(1) from None
        decision = "approved" if parsed.command == "approve" else "rejected"
        try:
            result = decide(action_id, args_hash, decision, decided_by="devtools")
        except ApprovalError as exc:
            print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
            raise SystemExit(1) from None
        print(
            f"{result.decision} action_id={result.action_id} run_id={result.run_id} "
            f"email_template={result.email_template} enqueued={result.enqueued}"
        )
        return

    if parsed.args:
        parser.error(f"{parsed.command} takes no extra arguments")

    if parsed.command == "hash-password":
        from saferun.api.passwords import PasswordTooShortError, hash_password

        password = read_password_for_hash()
        try:
            print(hash_password(password))
        except PasswordTooShortError as exc:
            print(f"error: {exc}", file=sys.stderr)
            raise SystemExit(1) from None
        return

    if parsed.command == "llm-check":
        try:
            report = run_llm_check()
        except (ValueError, LLMError, InvalidLLMOutput) as exc:
            print(f"error: {type(exc).__name__}: {exc}", file=sys.stderr)
            raise SystemExit(1) from None
        print(json.dumps(report, indent=2))
        return

    if parsed.command == "pending":
        engine = make_engine()
        try:
            items = list_pending_approvals(engine)
        finally:
            engine.dispose()
        if not items:
            print("No pending approvals.")
            return
        for item in items:
            print(_format_pending_row(item))
        return

    if parsed.command == "agent-all":
        run_ids, skipped = run_agent_all()
        for run_id in run_ids:
            print(run_id)
        for item in skipped:
            print(
                f"skipped ticket_id={item.ticket_id} "
                f"active_run_id={item.run_id} status={item.status}"
            )
        return

    run_id = run_scenario(parsed.command)
    print(run_id)


if __name__ == "__main__":
    main()
