"""Worker crash-recovery suite using real ARQ workers, Postgres, Redis, and payments."""

from __future__ import annotations

import os
import signal
import time
from collections.abc import Iterator

import pytest
from sqlalchemy import Engine, create_engine
from sqlalchemy.engine import make_url

from saferun.approvals import decide
from saferun.worker import job_id_for_run
from tests.crash.harness import (
    AGENT_CRASH_POINTS,
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REFUND_EMAIL_CRASH_POINTS,
    REPLACEMENT_EMAIL_CRASH_POINTS,
    PaymentsServer,
    Scenario,
    assert_agent_refund_invariants,
    assert_run_invariants,
    enqueue,
    ensure_and_reset_db,
    fetch_actions,
    fetch_events,
    fetch_operations,
    fetch_run,
    flush_redis,
    prepare_agent_run,
    prepare_run,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    resolve_test_redis_url,
    snapshot_app_state,
    start_worker,
    truncate_app_tables,
    truncate_payments_tables,
    wait_for_log_match,
    wait_for_operation_committed,
    wait_for_run_status,
    wait_for_sigkill,
    wait_for_worker_stopped,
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


def _run_sigkill_crash_point_case(
    *,
    scenario: Scenario,
    crash_point: str,
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    prepared = prepare_run(app_engine, scenario=scenario, amount_cents=2000, price_cents=2000)
    worker_a = start_worker(
        name=f"worker-a-{crash_point}",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        crash_point=crash_point,
        crash_mode="kill",
        wait_for_health=True,
    )
    worker_b = None
    try:
        enqueue(redis_url, prepared.run_id)
        wait_for_sigkill(worker_a)
        token_after_a = int(fetch_run(app_engine, prepared.run_id).fencing_token)
        assert token_after_a == 2

        worker_b = start_worker(
            name=f"worker-b-{crash_point}",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            crash_point=None,
            wait_for_health=False,
        )
        completed_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "completed",
            watch_workers=(worker_b,),
        )
        assert int(completed_run.fencing_token) == token_after_a + 1
        assert_run_invariants(app_engine, payments_engine, prepared)
    finally:
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()


@pytest.mark.parametrize("crash_point", REFUND_EMAIL_CRASH_POINTS)
def test_refund_email_recovers_from_sigkill_at_crash_point(
    crash_point: str,
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    _run_sigkill_crash_point_case(
        scenario="refund_email",
        crash_point=crash_point,
        app_engine=app_engine,
        app_db_url=app_db_url,
        payments_engine=payments_engine,
        payments_server=payments_server,
        redis_url=redis_url,
    )


@pytest.mark.parametrize("crash_point", REPLACEMENT_EMAIL_CRASH_POINTS)
def test_replacement_email_recovers_from_sigkill_at_crash_point(
    crash_point: str,
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    _run_sigkill_crash_point_case(
        scenario="replacement_email",
        crash_point=crash_point,
        app_engine=app_engine,
        app_db_url=app_db_url,
        payments_engine=payments_engine,
        payments_server=payments_server,
        redis_url=redis_url,
    )


def test_external_sigkill_during_delay_after_commit(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    prepared = prepare_run(app_engine, scenario="refund_email", amount_cents=2000, price_cents=2000)
    refund_action = prepared.actions[0]
    payments_server.add_fault(
        mode="delay_after_commit",
        operation="refund",
        times=1,
        delay_ms=1500,
    )

    worker_a = start_worker(
        name="worker-a-external-kill",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        lease_ttl_s=3.0,
        http_timeout_s=2.5,
        job_timeout_s=4.0,
        crash_point=None,
        wait_for_health=True,
    )
    worker_b = None
    try:
        enqueue(redis_url, prepared.run_id)
        wait_for_operation_committed(
            payments_engine,
            refund_action.idempotency_key,
            watch_workers=(worker_a,),
        )
        # Confirm worker A is still waiting on delay_after_commit before killing it.
        assert worker_a.proc.poll() is None
        actions_mid_flight = fetch_actions(app_engine, prepared.run_id)
        assert actions_mid_flight[0].status == "executing"
        token_after_a = int(fetch_run(app_engine, prepared.run_id).fencing_token)
        assert token_after_a == 2

        worker_a.proc.kill()
        wait_for_sigkill(worker_a)

        worker_b = start_worker(
            name="worker-b-external-kill",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            lease_ttl_s=3.0,
            http_timeout_s=2.5,
            job_timeout_s=4.0,
            crash_point=None,
            wait_for_health=False,
        )
        completed_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "completed",
            watch_workers=(worker_b,),
        )
        assert int(completed_run.fencing_token) == token_after_a + 1
        assert_run_invariants(app_engine, payments_engine, prepared)
    finally:
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()


def test_stale_worker_stopped_after_response_writes_nothing_after_sigcont(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    prepared = prepare_run(app_engine, scenario="refund_email", amount_cents=2000, price_cents=2000)
    worker_a = start_worker(
        name="worker-a-stale",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        crash_point="after_response:refund",
        crash_mode="stop",
        wait_for_health=True,
    )
    worker_b = None
    try:
        enqueue(redis_url, prepared.run_id)
        wait_for_worker_stopped(worker_a)

        run_while_stopped = fetch_run(app_engine, prepared.run_id)
        assert run_while_stopped.status == "running"
        token_a = int(run_while_stopped.fencing_token)
        assert token_a == 2
        actions_while_stopped = fetch_actions(app_engine, prepared.run_id)
        assert actions_while_stopped[0].status == "executing"
        assert actions_while_stopped[1].status == "proposed"
        assert len(fetch_operations(payments_engine)) == 1

        worker_b = start_worker(
            name="worker-b-takeover",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            crash_point=None,
            wait_for_health=False,
        )
        wait_for_run_status(
            app_engine,
            prepared.run_id,
            "completed",
            watch_workers=(worker_b,),
        )
        assert_run_invariants(app_engine, payments_engine, prepared)

        before_cont = snapshot_app_state(app_engine, prepared.run_id)
        assert before_cont.fencing_token == token_a + 1

        os.kill(worker_a.pid, signal.SIGCONT)
        jid = job_id_for_run(prepared.run_id)
        wait_for_log_match(
            worker_a,
            (
                "Lease became stale",
                f"! {jid}:process_run_job",
                f"← {jid}:process_run_job",
            ),
            timeout_s=10.0,
        )
        # Allow any in-flight executor thread triggered during wake-up to settle.
        time.sleep(0.5)

        after_cont = snapshot_app_state(app_engine, prepared.run_id)
        assert after_cont.actions == before_cont.actions
        assert after_cont.run == before_cont.run
        assert after_cont.events == before_cont.events
        assert after_cont.fencing_token == token_a + 1
        assert after_cont.fencing_token > token_a
        assert_run_invariants(app_engine, payments_engine, prepared)
    finally:
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()


@pytest.mark.parametrize("crash_point", AGENT_CRASH_POINTS)
def test_agent_run_recovers_from_sigkill_at_crash_point(
    crash_point: str,
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    prepared = prepare_agent_run(app_engine, amount_cents=2000, price_cents=2000)
    assert fetch_actions(app_engine, prepared.run_id) == []

    worker_a = start_worker(
        name=f"worker-a-agent-{crash_point}",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        crash_point=crash_point,
        crash_mode="kill",
        wait_for_health=True,
    )
    worker_b = None
    try:
        enqueue(redis_url, prepared.run_id)
        wait_for_sigkill(worker_a)
        token_after_a = int(fetch_run(app_engine, prepared.run_id).fencing_token)
        # No pre-saved actions, so setup takes no lease and worker A gets token 1.
        assert token_after_a == 1

        if crash_point == "after_llm":
            assert fetch_actions(app_engine, prepared.run_id) == []
        elif crash_point == "after_plan_saved":
            assert [a.type for a in fetch_actions(app_engine, prepared.run_id)] == [
                "refund",
                "email",
            ]
            assert fetch_operations(payments_engine) == []

        worker_b = start_worker(
            name=f"worker-b-agent-{crash_point}",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            crash_point=None,
            wait_for_health=False,
        )
        completed_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "completed",
            watch_workers=(worker_b,),
        )
        assert int(completed_run.fencing_token) == token_after_a + 1
        assert_agent_refund_invariants(app_engine, payments_engine, prepared, amount_cents=2000)
    finally:
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()


def test_agent_approval_recovers_from_sigkill_after_interrupt_saved(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    prepared = prepare_agent_run(app_engine, amount_cents=5001, price_cents=5001)
    assert fetch_actions(app_engine, prepared.run_id) == []

    worker_a = start_worker(
        name="worker-a-after-interrupt-saved",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        crash_point="after_interrupt_saved",
        crash_mode="kill",
        wait_for_health=True,
    )
    worker_b = None
    try:
        enqueue(redis_url, prepared.run_id)
        wait_for_sigkill(worker_a)

        run_after_a = fetch_run(app_engine, prepared.run_id)
        assert run_after_a.status == "running"
        token_after_a = int(run_after_a.fencing_token)
        assert token_after_a == 1
        actions_after_a = fetch_actions(app_engine, prepared.run_id)
        assert [(a.type, a.status, a.amount_cents) for a in actions_after_a] == [
            ("refund", "awaiting_approval", 5001)
        ]
        assert fetch_operations(payments_engine) == []

        worker_b = start_worker(
            name="worker-b-recover-interrupt",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            crash_point=None,
            wait_for_health=False,
        )
        waiting_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "waiting_approval",
            watch_workers=(worker_b,),
        )
        assert int(waiting_run.fencing_token) == token_after_a + 1
        assert fetch_operations(payments_engine) == []

        refund_action = actions_after_a[0]
        decision_result = decide(
            refund_action.id,
            refund_action.args_hash,
            "approved",
            "crash-approver",
            engine=app_engine,
            redis_url=redis_url,
        )
        assert decision_result.enqueued is True

        completed_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "completed",
            watch_workers=(worker_b,),
        )
        assert int(completed_run.fencing_token) == token_after_a + 2
        assert_agent_refund_invariants(app_engine, payments_engine, prepared, amount_cents=5001)
        approval_events = [
            e for e in fetch_events(app_engine, prepared.run_id) if e.type == "approval.approved"
        ]
        assert len(approval_events) == 1
    finally:
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()


def test_agent_approval_recovers_from_sigkill_after_resume(
    app_engine: Engine,
    app_db_url: str,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    prepared = prepare_agent_run(app_engine, amount_cents=5001, price_cents=5001)

    worker_a = start_worker(
        name="worker-a-pause",
        app_db_url=app_db_url,
        payments_url=payments_server.base_url,
        redis_url=redis_url,
        crash_point=None,
        wait_for_health=True,
    )
    worker_b = None
    worker_c = None
    try:
        enqueue(redis_url, prepared.run_id)
        waiting_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "waiting_approval",
            watch_workers=(worker_a,),
        )
        assert int(waiting_run.fencing_token) == 1
        worker_a.stop()

        refund_actions = fetch_actions(app_engine, prepared.run_id)
        assert [(a.type, a.status, a.amount_cents) for a in refund_actions] == [
            ("refund", "awaiting_approval", 5001)
        ]
        assert fetch_operations(payments_engine) == []

        decision_result = decide(
            refund_actions[0].id,
            refund_actions[0].args_hash,
            "approved",
            "crash-approver",
            engine=app_engine,
            redis_url=redis_url,
            enqueue_fn=lambda _: None,
        )
        assert decision_result.enqueued is True

        worker_b = start_worker(
            name="worker-b-after-resume",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            crash_point="after_resume",
            crash_mode="kill",
            wait_for_health=True,
        )
        enqueue(redis_url, prepared.run_id)
        wait_for_sigkill(worker_b)

        run_after_b = fetch_run(app_engine, prepared.run_id)
        assert run_after_b.status == "running"
        token_after_b = int(run_after_b.fencing_token)
        assert token_after_b == 2
        assert fetch_operations(payments_engine) == []

        worker_c = start_worker(
            name="worker-c-recover-resume",
            app_db_url=app_db_url,
            payments_url=payments_server.base_url,
            redis_url=redis_url,
            crash_point=None,
            wait_for_health=False,
        )
        completed_run = wait_for_run_status(
            app_engine,
            prepared.run_id,
            "completed",
            watch_workers=(worker_c,),
        )
        assert int(completed_run.fencing_token) == token_after_b + 1
        assert_agent_refund_invariants(app_engine, payments_engine, prepared, amount_cents=5001)
    finally:
        if worker_c is not None:
            worker_c.stop()
        if worker_b is not None:
            worker_b.stop()
        worker_a.stop()
