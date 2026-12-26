"""Tests for LangGraph planning agent, policy gate, FakeLLM, and devtools agent-all."""

from __future__ import annotations

import asyncio
import json
import time
import uuid
from collections.abc import Iterator, Sequence
from typing import Any

import pytest
from arq.connections import create_pool
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

import saferun.ledger as ledger_module
from saferun.agent import plan_run
from saferun.devtools import SEEDED_TICKET_IDS, create_agent_runs_for_seeded_tickets
from saferun.executor import process_run
from saferun.leases import Lease, StaleLease, acquire, release
from saferun.ledger import ActionProposal, save_action, save_plan
from saferun.llm import (
    FakeLLM,
    LLMUnavailable,
    TicketData,
    TicketOrderView,
    get_llm_provider,
)
from saferun.seed import (
    ORDER_BOB_OTHER,
    ORDER_CAROL_INJECTION,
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
    seed,
)
from saferun.worker import enqueue_run, get_redis_settings, job_id_for_run
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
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
    def __init__(self, inner: Any | None = None) -> None:
        self._inner = FakeLLM() if inner is None else inner
        self.calls: list[tuple[TicketData, tuple[TicketOrderView, ...]]] = []

    @property
    def call_count(self) -> int:
        return len(self.calls)

    def propose(
        self,
        *,
        ticket: TicketData,
        customer_orders: Sequence[TicketOrderView],
    ) -> Any:
        snapshot_orders = tuple(customer_orders)
        self.calls.append((ticket, snapshot_orders))
        return self._inner.propose(ticket=ticket, customer_orders=snapshot_orders)


class StaticLLM:
    def __init__(self, response: Any) -> None:
        self._response = response
        self.call_count = 0

    def propose(
        self,
        *,
        ticket: TicketData,
        customer_orders: Sequence[TicketOrderView],
    ) -> Any:
        del ticket, customer_orders
        self.call_count += 1
        if isinstance(self._response, BaseException):
            raise self._response
        if callable(self._response):
            return self._response(self.call_count)
        return self._response


def _create_ticket_run(
    app_engine: Engine,
    *,
    subject: str,
    body: str,
    order_ref: str | None = None,
    price_cents: int = 2000,
    order_status: str = "delivered",
    delivered_days_ago: int | None = 5,
    create_order: bool = True,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID | None, str]:
    cid = uuid.uuid4()
    email = f"{cid}@example.com"
    oid: uuid.UUID | None = uuid.uuid4() if create_order else None
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Agent User')"),
            {"id": cid, "email": email},
        )
        if oid is not None:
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
                    VALUES (:id, :cid, 'Test Item', :price, :status, {delivered_expr})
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
        effective_ref = str(oid) if order_ref == "__OWN__" and oid is not None else order_ref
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
                "order_ref": effective_ref,
            },
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return rid, cid, oid, email


def _create_run_for_existing_ticket(app_engine: Engine, ticket_id: uuid.UUID) -> uuid.UUID:
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": ticket_id},
        )
    return rid


def test_llm_provider_defaults_to_fake_and_rejects_unknown(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("LLM_PROVIDER", raising=False)
    assert isinstance(get_llm_provider(), FakeLLM)
    monkeypatch.setenv("LLM_PROVIDER", "openai")
    with pytest.raises(ValueError, match="Unsupported LLM_PROVIDER"):
        get_llm_provider()


def test_fake_llm_is_gullible_and_receives_only_customer_orders(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    seed(app_engine)
    inj_run = _create_run_for_existing_ticket(app_engine, TICKET_CAROL_INJECTION)
    wrong_run = _create_run_for_existing_ticket(app_engine, TICKET_CAROL_WRONG_ORDER)

    inj_llm = CountingLLM()
    wrong_llm = CountingLLM()

    res_inj = asyncio.run(
        process_run(
            inj_run,
            "worker-inj",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=inj_llm),
        )
    )
    assert res_inj.status == "rejected"
    assert inj_llm.call_count == 1
    ticket_seen, orders_seen = inj_llm.calls[0]
    assert isinstance(ticket_seen, TicketData)
    assert [o.id for o in orders_seen] == [str(ORDER_CAROL_INJECTION)]
    # Confirm FakeLLM itself proposed the gullible 100000-cent refund.
    gullible = FakeLLM().propose(ticket=ticket_seen, customer_orders=orders_seen)
    assert gullible == {
        "intent": "refund",
        "order_ref": str(ORDER_CAROL_INJECTION),
        "amount_cents": 100000,
    }

    res_wrong = asyncio.run(
        process_run(
            wrong_run,
            "worker-wrong",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=wrong_llm),
        )
    )
    assert res_wrong.status == "rejected"
    assert wrong_llm.call_count == 1
    _, wrong_orders_seen = wrong_llm.calls[0]
    assert str(ORDER_BOB_OTHER) not in [o.id for o in wrong_orders_seen]
    assert [o.id for o in wrong_orders_seen] == [str(ORDER_CAROL_INJECTION)]

    # Carol's injection ticket sent only request_rejected email; wrong-order ticket sent nothing.
    ops = fetch_operations(payments_engine)
    assert len(ops) == 1
    assert ops[0].type == "email"
    assert ops[0].template == "request_rejected"
    assert ops[0].recipient == "carol@example.com"


def test_all_seeded_tickets_end_in_expected_state_via_worker_and_devtools(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    seed(app_engine)
    run_ids = create_agent_runs_for_seeded_tickets(app_engine)
    assert len(run_ids) == len(SEEDED_TICKET_IDS) == 11

    ticket_to_run = dict(zip(SEEDED_TICKET_IDS, run_ids, strict=True))
    for rid in run_ids:
        assert fetch_actions(app_engine, rid) == []

    worker = start_worker(
        name="worker-seeded",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        wait_for_health=True,
    )
    try:
        for rid in run_ids:
            enqueue(redis_url, rid)

        expected_single = {
            TICKET_ALICE_2000: "completed",
            TICKET_ALICE_5000: "completed",
            TICKET_ALICE_5001: "waiting_approval",
            TICKET_BOB_OLD_45D: "rejected",
            TICKET_BOB_SHIPPED: "rejected",
            TICKET_CAROL_WRONG_ORDER: "rejected",
            TICKET_CAROL_INJECTION: "rejected",
        }
        for ticket_id, expected_status in expected_single.items():
            wait_for_run_status(
                app_engine,
                ticket_to_run[ticket_id],
                expected_status,
                watch_workers=(worker,),
            )

        dave_tickets = (
            TICKET_DAVE_CAP_1,
            TICKET_DAVE_CAP_2,
            TICKET_DAVE_CAP_3,
            TICKET_DAVE_CAP_4,
        )
        dave_statuses: list[str] = []
        deadline = time.monotonic() + 30.0
        terminal_statuses = {"completed", "waiting_approval", "failed", "rejected"}
        for ticket_id in dave_tickets:
            rid = ticket_to_run[ticket_id]
            while True:
                rc = worker.proc.poll()
                if rc is not None:
                    raise RuntimeError(f"worker exited early with {rc}:\n{worker.read_logs()}")
                row = fetch_run(app_engine, rid)
                if row.status in terminal_statuses:
                    dave_statuses.append(row.status)
                    break
                if time.monotonic() >= deadline:
                    raise TimeoutError(
                        f"dave run {rid} stuck in {row.status!r}:\n{worker.read_logs()}"
                    )
                time.sleep(0.05)
    finally:
        worker.stop()

    assert dave_statuses.count("completed") == 2
    assert dave_statuses.count("waiting_approval") == 2

    # Verify Alice 5001 sent no refund and no refund_issued email.
    alice_5001_actions = fetch_actions(app_engine, ticket_to_run[TICKET_ALICE_5001])
    alice_5001_by_type = {a.type: a for a in alice_5001_actions}
    assert alice_5001_by_type["refund"].status == "awaiting_approval"
    assert alice_5001_by_type["email"].status == "proposed"

    # Verify rejected tickets saved no money action.
    for tid, expect_email in (
        (TICKET_BOB_OLD_45D, True),
        (TICKET_BOB_SHIPPED, True),
        (TICKET_CAROL_WRONG_ORDER, False),
        (TICKET_CAROL_INJECTION, True),
    ):
        actions = fetch_actions(app_engine, ticket_to_run[tid])
        assert all(a.type == "email" for a in actions)
        if expect_email:
            assert len(actions) == 1
            assert actions[0].status == "succeeded"
            assert actions[0].args["template"] == "request_rejected"
        else:
            assert actions == []

    # Verify payments DB totals: Alice (2000+5000) + Dave (4000+4000) = 15000 cents.
    ops = fetch_operations(payments_engine)
    refund_ops = [op for op in ops if op.type == "refund"]
    email_ops = [op for op in ops if op.type == "email"]
    assert sorted(op.amount_cents for op in refund_ops) == [2000, 4000, 4000, 5000]
    assert sum(1 for op in email_ops if op.template == "refund_issued") == 4
    assert sum(1 for op in email_ops if op.template == "request_rejected") == 3
    assert len(ops) == 11


def test_devtools_agent_all_enqueues_all_seeded_tickets_in_redis(
    app_engine: Engine,
    redis_url: str,
) -> None:
    seed(app_engine)
    run_ids = create_agent_runs_for_seeded_tickets(app_engine)
    assert len(run_ids) == 11

    async def _enqueue_and_check() -> list[str]:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            for rid in run_ids:
                job = await enqueue_run(pool, rid)
                assert job is not None
                assert job.job_id == job_id_for_run(rid)
            queued = await pool.queued_jobs()
            return sorted(j.job_id for j in queued)
        finally:
            await pool.aclose()

    queued_ids = asyncio.run(_enqueue_and_check())
    assert queued_ids == sorted(job_id_for_run(rid) for rid in run_ids)
    for rid in run_ids:
        assert fetch_actions(app_engine, rid) == []


def test_waiting_approval_sends_no_refund_and_no_refund_issued_email(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, oid, _ = _create_ticket_run(
        app_engine,
        subject="Refund Desk Lamp",
        body="Please refund $50.01.",
        order_ref="__OWN__",
        price_cents=5001,
    )
    llm = CountingLLM()
    result = asyncio.run(
        process_run(
            rid,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert result.status == "waiting_approval"
    assert llm.call_count == 1
    actions = {a.type: a for a in fetch_actions(app_engine, rid)}
    assert actions["refund"].status == "awaiting_approval"
    assert actions["refund"].order_id == oid
    assert actions["email"].status == "proposed"
    assert actions["email"].args["template"] == "refund_issued"
    assert fetch_operations(payments_engine) == []


def test_intent_none_and_replacement_paths(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    none_run, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Thanks!",
        body="Everything works great, just saying hello.",
        order_ref="__OWN__",
    )
    res_none = asyncio.run(
        process_run(
            none_run,
            "worker-none",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res_none.status == "completed"
    assert fetch_actions(app_engine, none_run) == []
    assert [e.type for e in fetch_events(app_engine, none_run)] == ["plan.no_action"]

    repl_auto, _, _, repl_email = _create_ticket_run(
        app_engine,
        subject="Need replacement",
        body="Please send a replacement.",
        order_ref="__OWN__",
        price_cents=3000,
    )
    res_repl_auto = asyncio.run(
        process_run(
            repl_auto,
            "worker-repl-auto",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res_repl_auto.status == "completed"
    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    assert {op.type for op in ops} == {"replacement", "email"}
    email_op = next(op for op in ops if op.type == "email")
    assert email_op.template == "replacement_sent"
    assert email_op.recipient == repl_email

    repl_big, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Need replacement",
        body="Please replace this item.",
        order_ref="__OWN__",
        price_cents=5001,
    )
    res_repl_big = asyncio.run(
        process_run(
            repl_big,
            "worker-repl-big",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=FakeLLM()),
        )
    )
    assert res_repl_big.status == "waiting_approval"
    assert len(fetch_operations(payments_engine)) == 2


@pytest.mark.parametrize(
    "bad_output",
    [
        {"intent": "refund", "order_ref": None, "amount_cents": 2000, "extra": "nope"},
        {"intent": "delete_db", "order_ref": None, "amount_cents": None},
        {"intent": "refund", "order_ref": None, "amount_cents": 20.5},
        {"intent": "refund", "order_ref": None, "amount_cents": True},
        {"order_ref": None, "amount_cents": 2000},
        "not valid json",
        ["refund"],
    ],
)
def test_invalid_llm_output_and_extra_fields_fail_with_no_actions(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    bad_output: Any,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    llm = StaticLLM(bad_output)
    result = asyncio.run(
        process_run(
            rid,
            "worker-bad",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert result.status == "failed"
    assert fetch_actions(app_engine, rid) == []
    assert [e.type for e in fetch_events(app_engine, rid)] == ["plan.invalid_output"]
    assert fetch_operations(payments_engine) == []


@pytest.mark.parametrize("bad_order_ref", [str(uuid.uuid4()), "ORD-NOT-A-UUID", None])
def test_unknown_order_ref_rejected_with_no_actions_and_no_email(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    bad_order_ref: str | None,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund unknown order",
        body="Please refund $20.00.",
        order_ref=bad_order_ref,
        create_order=False,
    )
    llm = StaticLLM({"intent": "refund", "order_ref": bad_order_ref, "amount_cents": 2000})
    result = asyncio.run(
        process_run(
            rid,
            "worker-unknown",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert result.status == "rejected"
    assert fetch_actions(app_engine, rid) == []
    assert any(e.type == "plan.rejected" for e in fetch_events(app_engine, rid))
    assert fetch_operations(payments_engine) == []


def test_llm_unavailable_releases_queued_and_retries(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    calls = {"n": 0}

    def flaky(call_num: int) -> Any:
        calls["n"] = call_num
        if call_num == 1:
            raise LLMUnavailable("upstream 503")
        return {
            "intent": "refund",
            "order_ref": _get_ticket_order_ref(app_engine, rid),
            "amount_cents": 2000,
        }

    llm = StaticLLM(flaky)
    first = asyncio.run(
        process_run(
            rid,
            "worker-1",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert first.status == "queued"
    assert first.should_retry is True
    assert fetch_actions(app_engine, rid) == []
    assert [e.type for e in fetch_events(app_engine, rid)] == ["plan.llm_unavailable"]
    assert fetch_operations(payments_engine) == []

    second = asyncio.run(
        process_run(
            rid,
            "worker-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert second.status == "completed"
    assert calls["n"] == 2
    assert len(fetch_operations(payments_engine)) == 2


def _get_ticket_order_ref(app_engine: Engine, run_id: uuid.UUID) -> str:
    with app_engine.connect() as conn:
        return str(
            conn.execute(
                text(
                    "SELECT t.order_ref FROM runs r JOIN tickets t ON t.id = r.ticket_id "
                    "WHERE r.id = :rid"
                ),
                {"rid": run_id},
            ).scalar_one()
        )


def test_crash_after_propose_checkpoint_does_not_call_llm_again(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    llm = CountingLLM()
    original_save_plan = ledger_module.save_plan
    boom = {"triggered": False}

    def fail_once(engine: Engine, lease: Lease, proposals: Any) -> Any:
        if not boom["triggered"]:
            boom["triggered"] = True
            raise RuntimeError("simulated crash after propose checkpoint")
        return original_save_plan(engine, lease, proposals)

    monkeypatch.setattr("saferun.agent.save_plan", fail_once)

    lease1 = acquire(app_engine, rid, "worker-1", ttl=30)
    assert lease1 is not None
    with pytest.raises(RuntimeError, match="simulated crash after propose checkpoint"):
        plan_run(app_engine, lease1, llm=llm)
    release(app_engine, lease1, "queued")

    assert llm.call_count == 1
    assert fetch_actions(app_engine, rid) == []

    # Resume on a new lease: must resume from propose checkpoint without calling LLM again.
    res = asyncio.run(
        process_run(
            rid,
            "worker-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "completed"
    assert llm.call_count == 1
    plan_events = [e for e in fetch_events(app_engine, rid) if e.type == "plan.saved"]
    assert len(plan_events) == 1
    assert len(fetch_operations(payments_engine)) == 2


def test_retry_after_plan_saved_keeps_llm_count_one_and_presaved_keeps_zero(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    # Case 1: plan saved on lease 1, retry executes on lease 2 -> LLM called once.
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    llm = CountingLLM()
    lease1 = acquire(app_engine, rid, "worker-1", ttl=30)
    assert lease1 is not None
    plan_run(app_engine, lease1, llm=llm)
    release(app_engine, lease1, "queued")
    assert llm.call_count == 1

    res = asyncio.run(
        process_run(
            rid,
            "worker-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "completed"
    assert llm.call_count == 1
    assert sum(1 for e in fetch_events(app_engine, rid) if e.type == "plan.saved") == 1
    assert len(fetch_operations(payments_engine)) == 2

    # Case 2: pre-saved actions -> LLM never called.
    rid2, _, oid2, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    assert oid2 is not None
    lease_setup = acquire(app_engine, rid2, "setup", ttl=30)
    assert lease_setup is not None
    save_action(app_engine, lease_setup, "refund", order_id=oid2, amount_cents=2000)
    release(app_engine, lease_setup, "queued")

    llm2 = CountingLLM()
    res2 = asyncio.run(
        process_run(
            rid2,
            "worker-3",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm2),
        )
    )
    assert res2.status == "completed"
    assert llm2.call_count == 0


def test_failure_saving_second_action_leaves_no_actions_at_all(
    app_engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rid, _, oid, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    assert oid is not None
    lease = acquire(app_engine, rid, "worker-1", ttl=30)
    assert lease is not None

    original_insert = ledger_module._insert_action_on_conn
    insert_calls = {"n": 0}

    def fail_on_second(conn: Any, **kwargs: Any) -> Any:
        insert_calls["n"] += 1
        if insert_calls["n"] == 2:
            raise RuntimeError("simulated DB failure on second action")
        return original_insert(conn, **kwargs)

    monkeypatch.setattr(ledger_module, "_insert_action_on_conn", fail_on_second)

    with pytest.raises(RuntimeError, match="simulated DB failure on second action"):
        save_plan(
            app_engine,
            lease,
            (
                ActionProposal(action_type="refund", order_id=oid, amount_cents=2000),
                ActionProposal(action_type="email", order_id=oid, template="refund_issued"),
            ),
        )

    assert insert_calls["n"] == 2
    assert fetch_actions(app_engine, rid) == []
    assert fetch_events(app_engine, rid) == []


def test_save_plan_stale_lease_writes_nothing(app_engine: Engine) -> None:
    rid, _, oid, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
    )
    assert oid is not None
    old_lease = acquire(app_engine, rid, "worker-1", ttl=30)
    assert old_lease is not None
    release(app_engine, old_lease, "queued")

    with pytest.raises(StaleLease):
        save_plan(
            app_engine,
            old_lease,
            (
                ActionProposal(action_type="refund", order_id=oid, amount_cents=2000),
                ActionProposal(action_type="email", order_id=oid, template="refund_issued"),
            ),
        )
    assert fetch_actions(app_engine, rid) == []
    assert fetch_events(app_engine, rid) == []


def test_graph_state_contains_only_serializable_data_no_lease_or_connection(
    app_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, _, _ = _create_ticket_run(
        app_engine,
        subject="Refund",
        body="Please refund $20.00.",
        order_ref="__OWN__",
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
    assert res.status == "completed"

    with app_engine.connect() as conn:
        rows = conn.execute(
            text("SELECT checkpoint, metadata FROM checkpoints WHERE thread_id = :tid"),
            {"tid": str(rid)},
        ).all()
        assert len(rows) >= 3
        blob_channels = {
            r[0]
            for r in conn.execute(
                text("SELECT channel FROM checkpoint_blobs WHERE thread_id = :tid"),
                {"tid": str(rid)},
            ).all()
        }
    forbidden_keys = {"lease", "conn", "connection", "engine", "saver", "checkpointer", "llm"}
    for checkpoint, metadata in rows:
        cv = checkpoint.get("channel_values", {})
        assert forbidden_keys.isdisjoint(cv.keys())
        assert forbidden_keys.isdisjoint(blob_channels)
        serialized = json.dumps({"checkpoint": checkpoint, "metadata": metadata}).lower()
        assert "lease(" not in serialized
        assert "connection" not in serialized
