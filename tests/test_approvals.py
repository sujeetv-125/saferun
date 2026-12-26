"""Tests for human approval (S10), LangGraph interrupt/resume (S9), and related fixes."""

from __future__ import annotations

import asyncio
import os
import subprocess
import sys
import threading
import uuid
from collections.abc import Iterator, Sequence
from typing import Any

import pytest
from arq.connections import create_pool
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

from saferun.agent import plan_run
from saferun.approvals import (
    ActionAlreadyDecidedError,
    ActionNotAwaitingApprovalError,
    ActionNotFoundError,
    ArgsHashMismatchError,
    InvalidApproverError,
    InvalidDecisionError,
    RunNotWaitingApprovalError,
    decide,
)
from saferun.devtools import (
    create_agent_runs_for_seeded_tickets_with_skipped,
    list_pending_approvals,
)
from saferun.executor import process_run
from saferun.leases import acquire, release
from saferun.ledger import save_action
from saferun.llm import FakeLLM, TicketData, TicketOrderView
from saferun.seed import (
    ORDER_ALICE_2000,
    TICKET_ALICE_2000,
    TICKET_ALICE_5000,
    TICKET_ALICE_5001,
    seed,
)
from saferun.worker import get_redis_settings
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REPO_ROOT,
    PaymentsServer,
    enqueue,
    ensure_and_reset_db,
    fetch_actions,
    fetch_events,
    fetch_operations,
    fetch_run,
    flush_redis,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    resolve_test_redis_url,
    start_worker,
    truncate_app_tables,
    truncate_payments_tables,
    wait_for_run_status,
)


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
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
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


@pytest.fixture(autouse=True)
def _clean_state(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> Iterator[None]:
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    payments_server.clear_faults()
    try:
        yield
    finally:
        payments_server.clear_faults()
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


class CountingLLM:
    def __init__(self) -> None:
        self._inner = FakeLLM()
        self.call_count = 0

    def propose(
        self,
        *,
        ticket: TicketData,
        customer_orders: Sequence[TicketOrderView],
    ) -> Any:
        self.call_count += 1
        return self._inner.propose(ticket=ticket, customer_orders=customer_orders)


def _create_ticket_run(
    app_engine: Engine,
    *,
    subject: str,
    body: str,
    price_cents: int = 5001,
    order_status: str = "delivered",
    delivered_days_ago: int | None = 3,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]:
    cid = uuid.uuid4()
    email = f"{cid}@example.com"
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Approver Test')"),
            {"id": cid, "email": email},
        )
        delivered_expr = (
            "clock_timestamp() - make_interval(days => :days)"
            if order_status == "delivered" and delivered_days_ago is not None
            else "NULL"
        )
        conn.execute(
            text(
                f"""
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Expensive Widget', :price, :status, {delivered_expr})
                """
            ),
            {
                "id": oid,
                "cid": cid,
                "price": price_cents,
                "status": order_status,
                "days": delivered_days_ago,
            },
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, :subject, :body, :order_ref)
                """
            ),
            {
                "id": tid,
                "cid": cid,
                "subject": subject,
                "body": body,
                "order_ref": str(oid),
            },
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return rid, cid, oid, email


def _fetch_approvals(app_engine: Engine) -> list[Any]:
    with app_engine.connect() as conn:
        return list(
            conn.execute(
                text(
                    """
                    SELECT id, action_id, args_hash, decision, decided_by, decided_at
                    FROM approvals
                    ORDER BY decided_at ASC, id ASC
                    """
                )
            ).all()
        )


def _snapshot_db(app_engine: Engine) -> tuple[list[Any], list[Any], list[Any], list[Any]]:
    with app_engine.connect() as conn:
        runs = [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT id, status, lease_owner, lease_expires_at, fencing_token, updated_at "
                    "FROM runs ORDER BY id"
                )
            ).all()
        ]
        actions = [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT id, run_id, type, status, args, args_hash, updated_at "
                    "FROM actions ORDER BY id"
                )
            ).all()
        ]
        approvals = [
            tuple(r)
            for r in conn.execute(
                text(
                    "SELECT id, action_id, args_hash, decision, decided_by, decided_at "
                    "FROM approvals ORDER BY id"
                )
            ).all()
        ]
        events = [
            tuple(r)
            for r in conn.execute(
                text("SELECT id, run_id, type, payload FROM run_events ORDER BY id")
            ).all()
        ]
    return runs, actions, approvals, events


def _has_pending_interrupt(app_engine: Engine, run_id: uuid.UUID) -> bool:
    with app_engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT 1
                FROM checkpoint_writes
                WHERE thread_id = :tid AND channel = '__interrupt__'
                LIMIT 1
                """
            ),
            {"tid": str(run_id)},
        ).fetchone()
    return row is not None


@pytest.mark.parametrize("action_type", ["refund", "replacement"])
@pytest.mark.parametrize("decision", ["approved", "rejected"])
def test_approve_and_reject_end_to_end_for_refund_and_replacement(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
    action_type: str,
    decision: str,
) -> None:
    if action_type == "refund":
        subject = "Refund expensive item"
        body = "Please refund $50.01."
        expected_approved_template = "refund_issued"
    else:
        subject = "Replacement expensive item"
        body = "Please send a replacement for this broken item."
        expected_approved_template = "replacement_sent"

    rid, _, oid, customer_email = _create_ticket_run(
        app_engine,
        subject=subject,
        body=body,
        price_cents=5001,
    )

    worker = start_worker(
        name=f"worker-{action_type}-{decision}",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        enqueue(redis_url, rid)
        wait_for_run_status(app_engine, rid, "waiting_approval", watch_workers=(worker,))

        pending_actions = fetch_actions(app_engine, rid)
        assert [(a.type, a.status) for a in pending_actions] == [(action_type, "awaiting_approval")]
        assert fetch_operations(payments_engine) == []
        assert _has_pending_interrupt(app_engine, rid)

        money_action = pending_actions[0]
        result = decide(
            money_action.id,
            money_action.args_hash,
            decision,
            "reviewer-1",
            engine=app_engine,
            redis_url=redis_url,
        )
        assert result.enqueued is True
        assert result.decision == decision
        expected_template = (
            expected_approved_template if decision == "approved" else "request_rejected"
        )
        assert result.email_template == expected_template

        expected_run_status = "completed" if decision == "approved" else "rejected"
        wait_for_run_status(app_engine, rid, expected_run_status, watch_workers=(worker,))
    finally:
        worker.stop()

    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].action_id == money_action.id
    assert approvals[0].args_hash == money_action.args_hash
    assert approvals[0].decision == decision
    assert approvals[0].decided_by == "reviewer-1"

    actions = {a.type: a for a in fetch_actions(app_engine, rid)}
    assert set(actions) == {action_type, "email"}
    assert actions["email"].status == "succeeded"
    assert actions["email"].args["template"] == expected_template
    assert actions["email"].args["to"] == customer_email

    ops = fetch_operations(payments_engine)
    if decision == "approved":
        assert actions[action_type].status == "succeeded"
        assert len(ops) == 2
        ops_by_type = {op.type: op for op in ops}
        assert set(ops_by_type) == {action_type, "email"}
        assert ops_by_type[action_type].order_id == oid
        if action_type == "refund":
            assert ops_by_type["refund"].amount_cents == 5001
        else:
            assert ops_by_type["replacement"].amount_cents is None
        assert ops_by_type["email"].template == expected_approved_template
        assert ops_by_type["email"].recipient == customer_email
    else:
        assert actions[action_type].status == "rejected"
        assert len(ops) == 1
        assert ops[0].type == "email"
        assert ops[0].template == "request_rejected"
        assert ops[0].recipient == customer_email

    events = [e.type for e in fetch_events(app_engine, rid)]
    assert f"approval.{decision}" in events
    assert "run.failed" not in events


def test_decide_refusals_raise_specific_errors_and_change_nothing(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, oid, _ = _create_ticket_run(
        app_engine,
        subject="Refund expensive item",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    res = asyncio.run(
        process_run(
            rid,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res.status == "waiting_approval"
    money_action = fetch_actions(app_engine, rid)[0]
    before = _snapshot_db(app_engine)

    # Wrong args_hash -> ArgsHashMismatchError (application error, not DB IntegrityError).
    with pytest.raises(ArgsHashMismatchError):
        decide(
            money_action.id,
            "0" * 64,
            "approved",
            "admin",
            engine=app_engine,
            enqueue_fn=lambda _: None,
        )
    assert _snapshot_db(app_engine) == before

    # Unknown action id -> ActionNotFoundError.
    with pytest.raises(ActionNotFoundError):
        decide(
            uuid.uuid4(),
            money_action.args_hash,
            "approved",
            "admin",
            engine=app_engine,
            enqueue_fn=lambda _: None,
        )
    assert _snapshot_db(app_engine) == before

    # Blank decided_by -> InvalidApproverError.
    for blank in ("", "   ", "\t\n"):
        with pytest.raises(InvalidApproverError):
            decide(
                money_action.id,
                money_action.args_hash,
                "approved",
                blank,
                engine=app_engine,
                enqueue_fn=lambda _: None,
            )
        assert _snapshot_db(app_engine) == before

    # Invalid decision -> InvalidDecisionError.
    with pytest.raises(InvalidDecisionError):
        decide(
            money_action.id,
            money_action.args_hash,
            "maybe",
            "admin",
            engine=app_engine,
            enqueue_fn=lambda _: None,
        )
    assert _snapshot_db(app_engine) == before

    # Run not waiting_approval -> RunNotWaitingApprovalError.
    with app_engine.begin() as conn:
        conn.execute(
            text("UPDATE runs SET status = 'queued' WHERE id = :rid"),
            {"rid": rid},
        )
    before_not_waiting = _snapshot_db(app_engine)
    with pytest.raises(RunNotWaitingApprovalError):
        decide(
            money_action.id,
            money_action.args_hash,
            "approved",
            "admin",
            engine=app_engine,
            enqueue_fn=lambda _: None,
        )
    assert _snapshot_db(app_engine) == before_not_waiting

    # Restore run to waiting_approval, verify non-awaiting action refuses.
    with app_engine.begin() as conn:
        conn.execute(
            text("UPDATE runs SET status = 'waiting_approval' WHERE id = :rid"),
            {"rid": rid},
        )
    rid_auto, _, oid_auto, _ = _create_ticket_run(
        app_engine,
        subject="Small refund",
        body="Refund $20.",
        price_cents=2000,
    )
    lease_auto = acquire(app_engine, rid_auto, "setup", ttl=30)
    assert lease_auto is not None
    auto_action = save_action(
        app_engine, lease_auto, "refund", order_id=oid_auto, amount_cents=2000
    )
    release(app_engine, lease_auto, "waiting_approval")
    before_auto = _snapshot_db(app_engine)
    with pytest.raises(ActionNotAwaitingApprovalError):
        decide(
            auto_action.id,
            auto_action.args_hash,
            "approved",
            "admin",
            engine=app_engine,
            enqueue_fn=lambda _: None,
        )
    assert _snapshot_db(app_engine) == before_auto

    # Valid approval succeeds, then second decision (approve or reject) fails as already decided.
    enqueued_runs: list[uuid.UUID] = []
    decide(
        money_action.id,
        money_action.args_hash,
        "approved",
        "admin",
        engine=app_engine,
        enqueue_fn=enqueued_runs.append,
    )
    assert enqueued_runs == [rid]
    after_first = _snapshot_db(app_engine)
    for second_decision in ("approved", "rejected"):
        with pytest.raises(ActionAlreadyDecidedError):
            decide(
                money_action.id,
                money_action.args_hash,
                second_decision,
                "other-admin",
                engine=app_engine,
                enqueue_fn=enqueued_runs.append,
            )
        assert _snapshot_db(app_engine) == after_first
    assert enqueued_runs == [rid]
    assert fetch_operations(payments_engine) == []
    assert oid is not None


def test_two_concurrent_conflicting_decisions_exactly_one_wins(
    app_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund expensive item",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    res = asyncio.run(
        process_run(
            rid,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res.status == "waiting_approval"
    money_action = fetch_actions(app_engine, rid)[0]

    barrier = threading.Barrier(2)
    outcomes: list[tuple[str, str, Any]] = []
    lock = threading.Lock()

    def worker(decision: str, actor: str) -> None:
        barrier.wait()
        try:
            out = decide(
                money_action.id,
                money_action.args_hash,
                decision,
                actor,
                engine=app_engine,
                enqueue_fn=lambda _: None,
            )
            with lock:
                outcomes.append(("ok", decision, out))
        except Exception as exc:
            with lock:
                outcomes.append(("err", decision, exc))

    t1 = threading.Thread(target=worker, args=("approved", "alice"))
    t2 = threading.Thread(target=worker, args=("rejected", "bob"))
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)

    wins = [item for item in outcomes if item[0] == "ok"]
    losses = [item for item in outcomes if item[0] == "err"]
    assert len(wins) == 1
    assert len(losses) == 1
    assert isinstance(losses[0][2], ActionAlreadyDecidedError)

    winning_decision = wins[0][1]
    approvals = _fetch_approvals(app_engine)
    assert len(approvals) == 1
    assert approvals[0].decision == winning_decision

    actions = {a.type: a for a in fetch_actions(app_engine, rid)}
    assert actions["refund"].status == winning_decision
    expected_template = "refund_issued" if winning_decision == "approved" else "request_rejected"
    assert actions["email"].args["template"] == expected_template
    assert fetch_run(app_engine, rid).status == "queued"

    approval_events = [
        e
        for e in fetch_events(app_engine, rid)
        if e.type in ("approval.approved", "approval.rejected")
    ]
    assert [e.type for e in approval_events] == [f"approval.{winning_decision}"]


def test_lost_enqueue_is_recovered_by_reconciler(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    rid, _, oid, _ = _create_ticket_run(
        app_engine,
        subject="Refund expensive item",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    res = asyncio.run(
        process_run(
            rid,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res.status == "waiting_approval"
    money_action = fetch_actions(app_engine, rid)[0]

    def fail_enqueue(_run_id: uuid.UUID) -> None:
        raise RuntimeError("simulated redis outage")

    result = decide(
        money_action.id,
        money_action.args_hash,
        "approved",
        "admin",
        engine=app_engine,
        enqueue_fn=fail_enqueue,
    )
    assert result.enqueued is False
    assert fetch_run(app_engine, rid).status == "queued"
    assert len(_fetch_approvals(app_engine)) == 1

    async def _check_queue_empty() -> int:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            return len(await pool.queued_jobs())
        finally:
            await pool.aclose()

    assert asyncio.run(_check_queue_empty()) == 0

    with app_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE runs SET updated_at = clock_timestamp() - interval '61 seconds' "
                "WHERE id = :rid"
            ),
            {"rid": rid},
        )

    worker = start_worker(
        name="worker-reconcile",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        reconcile_interval_s=1.0,
        reconcile_stale_s=2.0,
        wait_for_health=True,
    )
    try:
        wait_for_run_status(app_engine, rid, "completed", watch_workers=(worker,))
    finally:
        worker.stop()

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert ops_by_type["refund"].order_id == oid
    assert ops_by_type["refund"].amount_cents == 5001
    assert ops_by_type["email"].template == "refund_issued"


def test_llm_call_count_stays_one_across_pause_resume_and_missing_or_finished_checkpoints(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    # 1. Normal pause -> approve -> resume: LLM count stays 1.
    rid1, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund expensive item",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    llm1 = CountingLLM()
    res1_pause = asyncio.run(
        process_run(
            rid1,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm1),
        )
    )
    assert res1_pause.status == "waiting_approval"
    assert llm1.call_count == 1
    assert _has_pending_interrupt(app_engine, rid1)

    action1 = fetch_actions(app_engine, rid1)[0]
    decide(
        action1.id,
        action1.args_hash,
        "approved",
        "admin",
        engine=app_engine,
        enqueue_fn=lambda _: None,
    )

    res1_resume = asyncio.run(
        process_run(
            rid1,
            "worker-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm1),
        )
    )
    assert res1_resume.status == "completed"
    assert llm1.call_count == 1
    assert len(fetch_operations(payments_engine)) == 2

    # Already-finished checkpoint: calling plan_run + process_run again skips LLM and execution.
    with app_engine.begin() as conn:
        conn.execute(text("UPDATE runs SET status = 'queued' WHERE id = :rid"), {"rid": rid1})
    res1_again = asyncio.run(
        process_run(
            rid1,
            "worker-3",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm1),
        )
    )
    assert res1_again.status == "completed"
    assert llm1.call_count == 1
    assert len(fetch_operations(payments_engine)) == 2

    # 2. Missing checkpoint after decide(): PostgreSQL is source of truth; executes without LLM.
    rid2, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund expensive item",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    llm2 = CountingLLM()
    res2_pause = asyncio.run(
        process_run(
            rid2,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm2),
        )
    )
    assert res2_pause.status == "waiting_approval"
    assert llm2.call_count == 1
    action2 = fetch_actions(app_engine, rid2)[0]
    decide(
        action2.id,
        action2.args_hash,
        "approved",
        "admin",
        engine=app_engine,
        enqueue_fn=lambda _: None,
    )

    with app_engine.begin() as conn:
        conn.execute(
            text("DELETE FROM checkpoint_writes WHERE thread_id = :tid"), {"tid": str(rid2)}
        )
        conn.execute(
            text("DELETE FROM checkpoint_blobs WHERE thread_id = :tid"), {"tid": str(rid2)}
        )
        conn.execute(text("DELETE FROM checkpoints WHERE thread_id = :tid"), {"tid": str(rid2)})

    res2_resume = asyncio.run(
        process_run(
            rid2,
            "worker-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm2),
        )
    )
    assert res2_resume.status == "completed"
    assert llm2.call_count == 1
    assert len(fetch_operations(payments_engine)) == 4


def test_resume_value_approved_without_approvals_row_executes_nothing(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund expensive item",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    llm = CountingLLM()
    paused = asyncio.run(
        process_run(
            rid,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert paused.status == "waiting_approval"
    assert llm.call_count == 1
    assert _has_pending_interrupt(app_engine, rid)

    # Force run back to queued with no approvals row, then pass resume_value="approved".
    with app_engine.begin() as conn:
        conn.execute(text("UPDATE runs SET status = 'queued' WHERE id = :rid"), {"rid": rid})

    res = asyncio.run(
        process_run(
            rid,
            "worker-spoof",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm, resume_value="approved"),
        )
    )
    assert res.status == "waiting_approval"
    assert llm.call_count == 1
    assert _fetch_approvals(app_engine) == []
    assert [(a.type, a.status) for a in fetch_actions(app_engine, rid)] == [
        ("refund", "awaiting_approval")
    ]
    assert fetch_operations(payments_engine) == []

    # Also prove resume_value="approved" cannot override a committed "rejected" row.
    money_action = fetch_actions(app_engine, rid)[0]
    decide(
        money_action.id,
        money_action.args_hash,
        "rejected",
        "admin",
        engine=app_engine,
        enqueue_fn=lambda _: None,
    )
    res_rejected = asyncio.run(
        process_run(
            rid,
            "worker-spoof-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm, resume_value="approved"),
        )
    )
    assert res_rejected.status == "rejected"
    assert llm.call_count == 1
    ops = fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].type == "email"
    assert ops[0].template == "request_rejected"


def test_order_already_actioned_sends_no_rejection_email_and_ends_rejected(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    seed(app_engine)
    first_run = uuid.uuid4()
    second_run = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": first_run, "tid": TICKET_ALICE_2000},
        )
    lease_first = acquire(app_engine, first_run, "setup", ttl=30)
    assert lease_first is not None
    save_action(app_engine, lease_first, "refund", order_id=ORDER_ALICE_2000, amount_cents=2000)
    release(app_engine, lease_first, "completed")

    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": second_run, "tid": TICKET_ALICE_2000},
        )

    res = asyncio.run(
        process_run(
            second_run,
            "worker-dup",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res.status == "rejected"
    assert fetch_actions(app_engine, second_run) == []
    assert fetch_operations(payments_engine) == []

    plan_rejected_events = [
        e for e in fetch_events(app_engine, second_run) if e.type == "plan.rejected"
    ]
    assert len(plan_rejected_events) == 1
    assert plan_rejected_events[0].payload["reason"] == "order_already_actioned"
    assert plan_rejected_events[0].payload["rejection_email_saved"] is False


def test_devtools_agent_all_skips_active_runs_and_pending_approve_reject_cli(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    seed(app_engine)
    # Create active runs in all three active statuses plus one completed run (should NOT skip).
    queued_id = uuid.uuid4()
    running_id = uuid.uuid4()
    waiting_id = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": queued_id, "tid": TICKET_ALICE_2000},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'running')"),
            {"id": running_id, "tid": TICKET_ALICE_5000},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'waiting_approval')"),
            {"id": waiting_id, "tid": TICKET_ALICE_5001},
        )

    created, skipped = create_agent_runs_for_seeded_tickets_with_skipped(app_engine)
    assert len(created) == 8
    assert {s.ticket_id for s in skipped} == {
        TICKET_ALICE_2000,
        TICKET_ALICE_5000,
        TICKET_ALICE_5001,
    }

    # Test CLI agent-all output prints skipped tickets and creates 0 new runs when all active.
    env = os.environ.copy()
    env["DATABASE_URL"] = app_db_url
    env["REDIS_URL"] = redis_url
    proc_all = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "agent-all"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert str(TICKET_ALICE_2000) in proc_all.stdout
    assert str(TICKET_ALICE_5000) in proc_all.stdout
    assert str(TICKET_ALICE_5001) in proc_all.stdout
    assert "skipped" in proc_all.stdout

    # Create waiting_approval refund and replacement runs to test pending/approve/reject.
    refund_rid, _, refund_oid, _ = _create_ticket_run(
        app_engine,
        subject="Lamp refund over cap",
        body="Please refund $50.01.",
        price_cents=5001,
    )
    repl_rid, _, repl_oid, _ = _create_ticket_run(
        app_engine,
        subject="Chair replacement over cap",
        body="Please send a replacement.",
        price_cents=5001,
    )
    for rid in (refund_rid, repl_rid):
        res = asyncio.run(
            process_run(
                rid,
                "worker-cli",
                engine=app_engine,
                payments_url=payments_server.base_url,
                planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
            )
        )
        assert res.status == "waiting_approval"

    refund_action = fetch_actions(app_engine, refund_rid)[0]
    repl_action = fetch_actions(app_engine, repl_rid)[0]
    pending = list_pending_approvals(app_engine)
    assert {p.action_id for p in pending} == {refund_action.id, repl_action.id}

    proc_pending = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "pending"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    for expected in (
        str(refund_action.id),
        refund_action.args_hash,
        "refund",
        "5001",
        str(refund_oid),
        "Lamp refund over cap",
        str(repl_action.id),
        repl_action.args_hash,
        "replacement",
        str(repl_oid),
        "Chair replacement over cap",
    ):
        assert expected in proc_pending.stdout

    # Wrong hash exits non-zero.
    proc_bad = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "approve", str(refund_action.id), "f" * 64],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
    )
    assert proc_bad.returncode != 0
    assert "ArgsHashMismatchError" in proc_bad.stderr

    # Approve refund and reject replacement via CLI.
    proc_approve = subprocess.run(
        [
            sys.executable,
            "-m",
            "saferun.devtools",
            "approve",
            str(refund_action.id),
            refund_action.args_hash,
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "approved" in proc_approve.stdout
    assert "refund_issued" in proc_approve.stdout

    proc_reject = subprocess.run(
        [
            sys.executable,
            "-m",
            "saferun.devtools",
            "reject",
            str(repl_action.id),
            repl_action.args_hash,
        ],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        check=True,
    )
    assert "rejected" in proc_reject.stdout
    assert "request_rejected" in proc_reject.stdout

    assert fetch_run(app_engine, refund_rid).status == "queued"
    assert fetch_run(app_engine, repl_rid).status == "queued"
    assert fetch_operations(payments_engine) == []
