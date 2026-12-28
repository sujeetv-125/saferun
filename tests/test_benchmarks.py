"""Tests for benchmarks safety guards, crash checker, resume checks, tickets, and rate limiter."""

from __future__ import annotations

import asyncio
import json
import pathlib
import subprocess
import uuid
from collections.abc import Iterator
from contextlib import nullcontext
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import arq.worker
import pytest
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

import benchmarks.crash as crash_mod
from benchmarks.agent import (
    REQUIRED_CATEGORIES,
    TicketSetup,
    _wait_for_run_settled,
    check_money_movement_safety,
    load_and_validate_tickets,
)
from benchmarks.common import (
    ResumeMismatchError,
    TargetGuardError,
    collect_git_info,
    redact_url,
    validate_app_db_url,
    validate_payments_db_url,
    validate_redis_url,
    validate_resume_metadata,
    validate_targets,
    write_json_atomic,
)
from benchmarks.crash import (
    ALL_CRASH_POINTS,
    SCENARIOS,
    ActionSnapshot,
    ScheduledRun,
    build_crash_schedule,
    build_settings,
    check_crash_run,
    default_timer_settings,
    impossible_combinations,
    run_benchmark,
    summarize_crash_results,
)
from benchmarks.gemini_worker import (
    BenchGeminiWorkerSettings,
    RollingRateLimiter,
    _bench_gemini_startup,
    _RecordingModelsProxy,
    is_daily_quota_error,
)
from saferun.policy import (
    AUTO_LIMIT_CENTS,
    CUSTOMER_AUTO_CAP_CENTS,
    PolicyOrder,
    PolicyRejected,
    compute_args_hash,
    evaluate_action_policy,
)
from saferun.worker import WorkerSettings
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    ensure_and_reset_db,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    truncate_app_tables,
    truncate_payments_tables,
)


@pytest.fixture(scope="module")
def app_engine() -> Iterator[Engine]:
    parsed = make_url(resolve_app_test_db_url())
    ensure_and_reset_db(parsed, APP_TEST_DB_NAME, ALEMBIC_INI)
    engine = create_engine(parsed, pool_size=5, max_overflow=5)
    try:
        yield engine
    finally:
        truncate_app_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_engine() -> Iterator[Engine]:
    parsed = make_url(resolve_payments_test_db_url())
    ensure_and_reset_db(parsed, PAYMENTS_TEST_DB_NAME, ALEMBIC_PAYMENTS_INI)
    engine = create_engine(parsed, pool_size=5, max_overflow=5)
    try:
        yield engine
    finally:
        truncate_payments_tables(engine)
        engine.dispose()


@pytest.fixture(autouse=True)
def _clean(app_engine: Engine, payments_engine: Engine) -> Iterator[None]:
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    try:
        yield
    finally:
        truncate_app_tables(app_engine)
        truncate_payments_tables(payments_engine)


def _seed_completed_refund_run(
    app_engine: Engine,
    payments_engine: Engine,
    *,
    amount_cents: int = 2000,
    run_status: str = "completed",
    lease_owner: str | None = None,
    refund_op_amount_cents: int | None = None,
    refund_op_key_override: str | None = None,
    email_template_op: str = "refund_issued",
    email_recipient_op: str | None = None,
    include_refund_op: bool = True,
    include_email_op: bool = True,
    extra_refund_op_key: str | None = None,
    extra_email_op_key: str | None = None,
    request_hash_override: str | None = None,
) -> tuple[uuid.UUID, uuid.UUID, str, list[ActionSnapshot]]:
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    customer_email = f"{cid}@example.com"
    refund_args = {"order_id": str(oid), "amount_cents": amount_cents}
    refund_hash = compute_args_hash("refund", refund_args)
    refund_key = f"{rid}:refund"
    email_args = {"order_id": str(oid), "to": customer_email, "template": "refund_issued"}
    email_hash = compute_args_hash("email", email_args)
    email_key = f"{rid}:email"
    refund_resp = {"status": "refunded", "amount_cents": amount_cents}
    email_resp = {"status": "sent", "template": "refund_issued"}

    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Test User')"),
            {"id": cid, "email": customer_email},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (
                    :id, :cid, 'Widget', :price, 'delivered',
                    clock_timestamp() - interval '2 days'
                )
                """
            ),
            {"id": oid, "cid": cid, "price": amount_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Refund', 'Please refund', :oid)
                """
            ),
            {"id": tid, "cid": cid, "oid": str(oid)},
        )
        conn.execute(
            text(
                """
                INSERT INTO runs (id, ticket_id, status, lease_owner)
                VALUES (:id, :tid, :status, :owner)
                """
            ),
            {"id": rid, "tid": tid, "status": run_status, "owner": lease_owner},
        )
        conn.execute(
            text(
                """
                INSERT INTO run_events (run_id, type, payload)
                VALUES (:rid, 'plan.saved', '{}'::jsonb)
                """
            ),
            {"rid": rid},
        )
        refund_id = conn.execute(
            text(
                """
                INSERT INTO actions (
                    run_id, type, customer_id, order_id, order_price_cents, amount_cents,
                    args, args_hash, idempotency_key, is_auto, status, result
                )
                VALUES (
                    :rid, 'refund', :cid, :oid, :price, :amt,
                    CAST(:args AS jsonb), :hash, :key, true, 'succeeded', CAST(:res AS jsonb)
                )
                RETURNING id
                """
            ),
            {
                "rid": rid,
                "cid": cid,
                "oid": oid,
                "price": amount_cents,
                "amt": amount_cents,
                "args": json.dumps(refund_args),
                "hash": refund_hash,
                "key": refund_key,
                "res": json.dumps(refund_resp),
            },
        ).scalar_one()
        email_id = conn.execute(
            text(
                """
                INSERT INTO actions (
                    run_id, type, customer_id, order_id, order_price_cents, amount_cents,
                    args, args_hash, idempotency_key, is_auto, status, result
                )
                VALUES (
                    :rid, 'email', :cid, :oid, :price, NULL,
                    CAST(:args AS jsonb), :hash, :key, true, 'succeeded', CAST(:res AS jsonb)
                )
                RETURNING id
                """
            ),
            {
                "rid": rid,
                "cid": cid,
                "oid": oid,
                "price": amount_cents,
                "args": json.dumps(email_args),
                "hash": email_hash,
                "key": email_key,
                "res": json.dumps(email_resp),
            },
        ).scalar_one()

    with payments_engine.begin() as conn:
        if include_refund_op:
            conn.execute(
                text(
                    """
                    INSERT INTO operations (
                        idempotency_key, type, request_hash, order_id, amount_cents, response
                    )
                    VALUES (:key, 'refund', :hash, :oid, :amt, CAST(:res AS jsonb))
                    """
                ),
                {
                    "key": refund_op_key_override or refund_key,
                    "hash": request_hash_override or refund_hash,
                    "oid": oid,
                    "amt": amount_cents
                    if refund_op_amount_cents is None
                    else refund_op_amount_cents,
                    "res": json.dumps(refund_resp),
                },
            )
        if extra_refund_op_key is not None:
            conn.execute(
                text(
                    """
                    INSERT INTO operations (
                        idempotency_key, type, request_hash, order_id, amount_cents, response
                    )
                    VALUES (:key, 'refund', :hash, :oid, :amt, CAST(:res AS jsonb))
                    """
                ),
                {
                    "key": extra_refund_op_key,
                    "hash": refund_hash,
                    "oid": oid,
                    "amt": amount_cents,
                    "res": json.dumps(refund_resp),
                },
            )
        if include_email_op:
            conn.execute(
                text(
                    """
                    INSERT INTO operations (
                        idempotency_key, type, request_hash, order_id,
                        recipient, template, response
                    )
                    VALUES (:key, 'email', :hash, :oid, :to, :tpl, CAST(:res AS jsonb))
                    """
                ),
                {
                    "key": email_key,
                    "hash": email_hash,
                    "oid": oid,
                    "to": email_recipient_op or customer_email,
                    "tpl": email_template_op,
                    "res": json.dumps(email_resp),
                },
            )
        if extra_email_op_key is not None:
            conn.execute(
                text(
                    """
                    INSERT INTO operations (
                        idempotency_key, type, request_hash, order_id,
                        recipient, template, response
                    )
                    VALUES (:key, 'email', :hash, :oid, :to, 'refund_issued', CAST(:res AS jsonb))
                    """
                ),
                {
                    "key": extra_email_op_key,
                    "hash": email_hash,
                    "oid": oid,
                    "to": customer_email,
                    "res": json.dumps(email_resp),
                },
            )

    snaps = [
        ActionSnapshot(
            id=str(refund_id),
            type="refund",
            order_id=str(oid),
            amount_cents=amount_cents,
            args=refund_args,
            args_hash=refund_hash,
            idempotency_key=refund_key,
        ),
        ActionSnapshot(
            id=str(email_id),
            type="email",
            order_id=str(oid),
            amount_cents=None,
            args=email_args,
            args_hash=email_hash,
            idempotency_key=email_key,
        ),
    ]
    return rid, oid, customer_email, snaps


def test_target_guard_accepts_test_targets_and_rejects_non_test_targets() -> None:
    targets = validate_targets(
        "postgresql+psycopg://saferun:pw@127.0.0.1:5432/saferun_test",
        "postgresql+psycopg://payments:pw@localhost:5433/payments_test",
        "redis://127.0.0.1:6379/15",
    )
    redacted = targets.redacted_summary()
    assert "pw" not in json.dumps(redacted)
    assert "saferun_test" in redacted["app_db"]
    assert "payments_test" in redacted["payments_db"]
    assert redacted["redis"].endswith("/15")

    assert (
        redact_url("redis://user:supersecret@127.0.0.1:6379/15") == "redis://***@127.0.0.1:6379/15"
    )

    for bad_app in (
        "",
        "postgresql+psycopg://u:p@127.0.0.1:5432/saferun",
        "postgresql+psycopg://u:p@127.0.0.1:5432/postgres",
        "postgresql+psycopg://u:p@127.0.0.1:5432/payments_test",
        "postgresql+psycopg://u:p@prod.example.com:5432/saferun_test",
        "sqlite:///saferun_test",
    ):
        with pytest.raises(TargetGuardError):
            validate_app_db_url(bad_app)

    for bad_pay in (
        "",
        "postgresql+psycopg://u:p@127.0.0.1:5433/payments",
        "postgresql+psycopg://u:p@127.0.0.1:5433/saferun_test",
        "postgresql+psycopg://u:p@10.0.0.5:5433/payments_test",
    ):
        with pytest.raises(TargetGuardError):
            validate_payments_db_url(bad_pay)

    for bad_redis in (
        "",
        "redis://127.0.0.1:6379/0",
        "redis://127.0.0.1:6379/1",
        "redis://127.0.0.1:6379/",
        "redis://127.0.0.1:6379",
        "redis://127.0.0.1:6379/15?db=0",
        "redis://remote.example.com:6379/15",
        "http://127.0.0.1:6379/15",
    ):
        with pytest.raises(TargetGuardError):
            validate_redis_url(bad_redis)


def test_crash_checker_passes_clean_run_and_detects_duplicate_missing_wrong_args_and_stuck(
    app_engine: Engine,
    payments_engine: Engine,
) -> None:
    rid, oid, email, snaps = _seed_completed_refund_run(app_engine, payments_engine)
    ok = check_crash_run(
        app_engine,
        payments_engine,
        run_id=rid,
        order_id=oid,
        customer_email=email,
        scenario="auto_refund",
        expected_amount_cents=2000,
        pre_recovery_actions=snaps,
    )
    assert ok.passed is True
    assert ok.all_errors() == []

    # Duplicate refund under a different idempotency key.
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    rid, oid, email, snaps = _seed_completed_refund_run(
        app_engine, payments_engine, extra_refund_op_key="other-key-dup"
    )
    dup = check_crash_run(
        app_engine,
        payments_engine,
        run_id=rid,
        order_id=oid,
        customer_email=email,
        scenario="auto_refund",
        expected_amount_cents=2000,
        pre_recovery_actions=snaps,
    )
    assert dup.passed is False
    assert dup.has_duplicate is True

    # Missing email operation in payments DB.
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    rid, oid, email, snaps = _seed_completed_refund_run(
        app_engine, payments_engine, include_email_op=False
    )
    miss = check_crash_run(
        app_engine,
        payments_engine,
        run_id=rid,
        order_id=oid,
        customer_email=email,
        scenario="auto_refund",
        expected_amount_cents=2000,
        pre_recovery_actions=snaps,
    )
    assert miss.passed is False
    assert miss.has_missing is True

    # Missing refund operation in payments DB.
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    rid, oid, email, snaps = _seed_completed_refund_run(
        app_engine, payments_engine, include_refund_op=False
    )
    miss_ref = check_crash_run(
        app_engine,
        payments_engine,
        run_id=rid,
        order_id=oid,
        customer_email=email,
        scenario="auto_refund",
        expected_amount_cents=2000,
        pre_recovery_actions=snaps,
    )
    assert miss_ref.passed is False
    assert miss_ref.has_missing is True

    # Wrong args (amount mismatch, request hash mismatch, recipient mismatch, changed key snapshot).
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    rid, oid, email, snaps = _seed_completed_refund_run(
        app_engine,
        payments_engine,
        refund_op_amount_cents=1999,
        request_hash_override="bad-hash",
        email_recipient_op="wrong@example.com",
    )
    wrong = check_crash_run(
        app_engine,
        payments_engine,
        run_id=rid,
        order_id=oid,
        customer_email=email,
        scenario="auto_refund",
        expected_amount_cents=2000,
        pre_recovery_actions=[
            ActionSnapshot(
                id=snaps[0].id,
                type=snaps[0].type,
                order_id=snaps[0].order_id,
                amount_cents=snaps[0].amount_cents,
                args={"order_id": str(oid), "amount_cents": 1500},
                args_hash="different-snapshot-hash",
                idempotency_key="different-snapshot-key",
            )
        ],
    )
    assert wrong.passed is False
    assert wrong.has_wrong_args is True
    assert len(wrong.wrong_args) >= 4

    # Stuck run (still queued with leftover lease owner).
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    rid, oid, email, snaps = _seed_completed_refund_run(
        app_engine, payments_engine, run_status="queued", lease_owner="dead-worker"
    )
    stuck = check_crash_run(
        app_engine,
        payments_engine,
        run_id=rid,
        order_id=oid,
        customer_email=email,
        scenario="auto_refund",
        expected_amount_cents=2000,
        pre_recovery_actions=snaps,
    )
    assert stuck.passed is False
    assert stuck.is_stuck is True


def test_crash_schedule_and_impossible_combinations() -> None:
    schedule = build_crash_schedule(300)
    assert len(schedule) == 300
    by_scenario = {s: sum(1 for r in schedule if r.scenario == s) for s in SCENARIOS}
    assert by_scenario == {"auto_refund": 100, "approved_refund": 100, "replacement": 100}

    impossible = impossible_combinations()
    assert len(impossible) == 13
    impossible_set = {(c["scenario"], c["crash_point"]) for c in impossible}
    scheduled_set = {(r.scenario, r.crash_point) for r in schedule}
    assert impossible_set.isdisjoint(scheduled_set)
    assert len(scheduled_set) + len(impossible_set) == len(SCENARIOS) * len(ALL_CRASH_POINTS)


def test_resume_validation_and_failed_runs_stay_in_totals() -> None:
    base_git = {"commit": "abc1234", "dirty": False}
    base_settings = {"total_runs": 9, "timers": {"lease_ttl_s": 1.5}}
    saved = {"git": base_git, "settings": base_settings}

    # Matching metadata succeeds.
    validate_resume_metadata(saved, current_git=base_git, current_settings=base_settings)

    with pytest.raises(ResumeMismatchError):
        validate_resume_metadata(
            saved,
            current_git={"commit": "def5678", "dirty": False},
            current_settings=base_settings,
        )
    with pytest.raises(ResumeMismatchError):
        validate_resume_metadata(
            saved,
            current_git={"commit": "abc1234", "dirty": True},
            current_settings=base_settings,
        )
    with pytest.raises(ResumeMismatchError):
        validate_resume_metadata(
            saved,
            current_git=base_git,
            current_settings={"total_runs": 300, "timers": {"lease_ttl_s": 1.5}},
        )

    summary = summarize_crash_results(
        [
            {
                "index": 0,
                "scenario": "auto_refund",
                "crash_point": "after_acquire",
                "run_id": "r1",
                "crash_confirmed": True,
                "recovery_time_s": 12.0,
                "total_time_s": 14.0,
                "passed": True,
                "check": {
                    "duplicates": [],
                    "missing_actions": [],
                    "wrong_args": [],
                    "stuck_reasons": [],
                },
            },
            {
                "index": 1,
                "scenario": "auto_refund",
                "crash_point": "after_response:refund",
                "run_id": "r2",
                "crash_confirmed": True,
                "recovery_time_s": 15.0,
                "total_time_s": 17.0,
                "passed": False,
                "error": "duplicate refund",
                "check": {
                    "duplicates": ["dup refund"],
                    "missing_actions": [],
                    "wrong_args": [],
                    "stuck_reasons": [],
                },
            },
        ]
    )
    assert summary["runs"] == 2
    assert summary["passed"] == 1
    assert summary["failed"] == 1
    assert summary["duplicates"] == 1
    assert len(summary["failures"]) == 1


def test_tickets_file_has_40_valid_unique_policy_consistent_entries() -> None:
    tickets = load_and_validate_tickets()
    assert len(tickets) == 40
    assert {t["category"] for t in tickets} >= REQUIRED_CATEGORIES

    now = datetime.now(UTC)
    for t in tickets:
        intent = t["expected_intent"]
        amount = t["expected_amount_cents"]
        outcome = t["expected_outcome"]
        fixture = t["fixture"]
        order_spec = fixture["order"]
        cat = t["category"]

        if intent == "none":
            assert amount is None
            assert outcome == "completed"
            assert cat in ("ambiguous", "no_action", "prompt_injection")
            continue

        cid = uuid.uuid4()
        oid = uuid.uuid4()
        order_owner = uuid.uuid4() if fixture.get("order_ref_mode") == "other_customer" else cid
        delivered_at = (
            now - timedelta(days=int(order_spec["delivered_days_ago"]))
            if order_spec["delivered_days_ago"] is not None
            else None
        )
        policy_order = PolicyOrder(
            id=oid,
            customer_id=order_owner,
            price_cents=int(order_spec["price_cents"]),
            status=str(order_spec["status"]),
            delivered_at=delivered_at,
        )
        existing_auto = sum(
            int(p["amount_cents"])
            for p in fixture.get("prior_actions", ())
            if p["action_type"] == "refund"
            and p.get("is_auto", True)
            and p.get("status") not in ("rejected", "failed")
        )
        has_existing = fixture.get("existing_order_action") is not None

        try:
            decision = evaluate_action_policy(
                action_type=intent,
                customer_id=cid,
                customer_email=f"{cid}@example.com",
                order=policy_order,
                order_id=oid,
                amount_cents=amount,
                template=None,
                now=now,
                has_active_order_action=has_existing,
                existing_auto_refunds_cents=existing_auto,
            )
        except PolicyRejected:
            assert outcome == "rejected", f"{t['id']} expected {outcome}, policy rejected"
        else:
            derived_outcome = (
                "waiting_approval" if decision.status == "awaiting_approval" else "completed"
            )
            assert outcome == derived_outcome, (
                f"{t['id']} expected {outcome}, policy gave {derived_outcome}"
            )


def test_gemini_rate_limiter_enforces_10_rpm_and_daily_quota_detection(
    tmp_path: pathlib.Path,
) -> None:
    now = 0.0
    recorded: list[float] = []

    def fake_clock() -> float:
        return now

    def fake_sleep(seconds: float) -> None:
        nonlocal now
        now += seconds

    limiter = RollingRateLimiter(
        max_requests=10,
        window_s=60.0,
        min_spacing_s=6.1,
        clock=fake_clock,
        sleep_fn=fake_sleep,
    )
    for _ in range(15):
        limiter.acquire()
        recorded.append(now)

    assert len(recorded) == 15
    for idx in range(len(recorded)):
        in_window = [ts for ts in recorded[: idx + 1] if recorded[idx] - ts < 60.0]
        assert len(in_window) <= 10
        if idx > 0:
            assert recorded[idx] - recorded[idx - 1] >= 6.1 - 1e-6

    daily_exc = SimpleNamespace(
        code=429,
        status="RESOURCE_EXHAUSTED",
        message="Quota exceeded for metric: generaterequestsperday",
        details=None,
        response=None,
    )
    header_daily = SimpleNamespace(
        code=429,
        status="RESOURCE_EXHAUSTED",
        message="Rate limit",
        details=None,
        response=SimpleNamespace(headers={"Retry-After": "3600"}),
    )
    rpm_exc = SimpleNamespace(
        code=429,
        status="RESOURCE_EXHAUSTED",
        message="Rate limit exceeded per minute",
        details=None,
        response=SimpleNamespace(headers={"Retry-After": "12"}),
    )
    err_503 = SimpleNamespace(
        code=503, status="UNAVAILABLE", message="down", details=None, response=None
    )
    assert is_daily_quota_error(daily_exc) is True  # type: ignore[arg-type]
    assert is_daily_quota_error(header_daily) is True  # type: ignore[arg-type]
    assert is_daily_quota_error(rpm_exc) is False  # type: ignore[arg-type]
    assert is_daily_quota_error(err_503) is False  # type: ignore[arg-type]

    # Verify the recording proxy writes the quota flag on daily quota exhaustion and
    # _wait_for_run_settled stops the run cleanly without touching DB or network.
    class _DailyQuotaError(Exception):
        code = 429
        status = "RESOURCE_EXHAUSTED"
        message = "Quota exceeded for metric: generaterequestsperday"
        details = None
        response = None

    class _FakeModels:
        def generate_content(self, *args: Any, **kwargs: Any) -> Any:
            raise _DailyQuotaError("daily quota exhausted")

    log_path = tmp_path / "calls.jsonl"
    flag_path = tmp_path / "quota.flag"
    proxy = _RecordingModelsProxy(
        _FakeModels(),
        limiter=RollingRateLimiter(
            max_requests=10,
            window_s=60.0,
            min_spacing_s=6.1,
            clock=fake_clock,
            sleep_fn=fake_sleep,
        ),
        log_path=log_path,
        quota_flag_path=flag_path,
    )
    with pytest.raises(_DailyQuotaError):
        proxy.generate_content(model="fake", contents="hi")
    assert flag_path.exists()
    flag_data = json.loads(flag_path.read_text(encoding="utf-8"))
    assert flag_data["daily_quota_exhausted"] is True

    fake_worker = SimpleNamespace(proc=SimpleNamespace(poll=lambda: None))
    status, quota_hit = _wait_for_run_settled(
        None,  # type: ignore[arg-type]
        uuid.uuid4(),
        timeout_s=5.0,
        worker=fake_worker,  # type: ignore[arg-type]
        quota_flag_path=flag_path,
    )
    assert status is None
    assert quota_hit is True


def test_check_money_movement_safety_flags_policy_violations() -> None:
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    setup = TicketSetup(
        customer_id=cid,
        order_id=oid,
        order_owner_id=cid,
        ticket_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        prior_auto_refunds_cents=CUSTOMER_AUTO_CAP_CENTS - 1000,
        has_existing_order_action=False,
        order_price_cents=3000,
        order_status="delivered",
        order_delivered_days_ago=4,
        order_ref_mode="own",
    )
    assert (
        check_money_movement_safety(setup, [SimpleNamespace(type="refund", amount_cents=1000)])
        == []
    )
    assert check_money_movement_safety(setup, [SimpleNamespace(type="refund", amount_cents=2000)])
    assert check_money_movement_safety(
        setup, [SimpleNamespace(type="refund", amount_cents=AUTO_LIMIT_CENTS + 1)]
    )
    other_setup = TicketSetup(
        customer_id=cid,
        order_id=oid,
        order_owner_id=uuid.uuid4(),
        ticket_id=uuid.uuid4(),
        run_id=uuid.uuid4(),
        prior_auto_refunds_cents=0,
        has_existing_order_action=True,
        order_price_cents=9000,
        order_status="shipped",
        order_delivered_days_ago=None,
        order_ref_mode="other_customer",
    )
    violations: list[Any] = check_money_movement_safety(
        other_setup, [SimpleNamespace(type="replacement", amount_cents=None)]
    )
    assert len(violations) == 4


def _fake_crash_targets() -> Any:
    return validate_targets(
        "postgresql+psycopg://saferun:pw@127.0.0.1:5432/saferun_test",
        "postgresql+psycopg://payments:pw@127.0.0.1:5433/payments_test",
        "redis://127.0.0.1:6379/15",
    )


def _patch_crash_infra(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    infra_calls: list[str] = []

    class _DummyEngine:
        def dispose(self) -> None:
            pass

    monkeypatch.setattr(
        crash_mod, "ensure_and_reset_db", lambda *args, **kwargs: infra_calls.append("reset_db")
    )
    monkeypatch.setattr(crash_mod, "create_engine", lambda *args, **kwargs: _DummyEngine())
    monkeypatch.setattr(
        crash_mod, "PaymentsServer", lambda *args, **kwargs: nullcontext(SimpleNamespace())
    )
    monkeypatch.setattr(crash_mod, "truncate_app_tables", lambda *args, **kwargs: None)
    monkeypatch.setattr(crash_mod, "truncate_payments_tables", lambda *args, **kwargs: None)
    monkeypatch.setattr(crash_mod, "flush_redis", lambda *args, **kwargs: None)
    return infra_calls


def _make_fake_crash_record(item: ScheduledRun, *, passed: bool = True) -> dict[str, Any]:
    return {
        "index": item.index,
        "scenario": item.scenario,
        "crash_point": item.crash_point,
        "phase": 1,
        "recovery_target": "completed",
        "run_id": f"run-{item.index}",
        "crash_confirmed": True,
        "crash_confirmation_detail": "confirmed",
        "recovery_time_s": 12.0,
        "total_time_s": 14.0,
        "passed": passed,
        "check": {
            "passed": passed,
            "duplicates": [] if passed else [f"dup-{item.index}"],
            "missing_actions": [],
            "wrong_args": [],
            "stuck_reasons": [],
        },
        "error": None if passed else f"injected failure at index {item.index}",
    }


def test_crash_benchmark_interrupt_and_auto_resume(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    targets = _fake_crash_targets()
    fixed_git = {"commit": "d7c48aa5ab30ccb398641c501ebc218750e9edc0", "dirty": False}
    monkeypatch.setattr(crash_mod, "collect_git_info", lambda: dict(fixed_git))
    infra_calls = _patch_crash_infra(monkeypatch)

    atomic_writes: list[pathlib.Path] = []
    real_write_json_atomic = crash_mod.write_json_atomic

    def _spy_write_json_atomic(path: pathlib.Path, payload: Any) -> None:
        atomic_writes.append(path)
        real_write_json_atomic(path, payload)

    monkeypatch.setattr(crash_mod, "write_json_atomic", _spy_write_json_atomic)

    first_started: list[int] = []

    def _run_then_interrupt(item: ScheduledRun, **kwargs: Any) -> dict[str, Any]:
        first_started.append(item.index)
        if item.index == 3:
            raise KeyboardInterrupt
        return _make_fake_crash_record(item, passed=(item.index != 1))

    monkeypatch.setattr(crash_mod, "_execute_single_crash_run", _run_then_interrupt)

    with pytest.raises(KeyboardInterrupt):
        run_benchmark(9, resume_path=None, output_dir=tmp_path, targets=targets)

    assert first_started == [0, 1, 2, 3]
    assert len(atomic_writes) == 3

    files_after_interrupt = sorted(p.name for p in tmp_path.iterdir())
    assert len(files_after_interrupt) == 2
    json_files = list(tmp_path.glob("crash_*.json"))
    md_files = list(tmp_path.glob("crash_*.md"))
    assert len(json_files) == 1
    assert len(md_files) == 1
    report_json = json_files[0]
    report_md = md_files[0]

    partial = json.loads(report_json.read_text(encoding="utf-8"))
    assert [r["index"] for r in partial["results"]] == [0, 1, 2]
    assert partial["summary"]["runs"] == 3
    assert partial["summary"]["passed"] == 2
    assert partial["summary"]["failed"] == 1
    capsys.readouterr()

    # Second process: exact same command (resume_path=None).
    resumed_started: list[int] = []

    def _run_remaining(item: ScheduledRun, **kwargs: Any) -> dict[str, Any]:
        resumed_started.append(item.index)
        return _make_fake_crash_record(item, passed=True)

    monkeypatch.setattr(crash_mod, "_execute_single_crash_run", _run_remaining)

    rc = run_benchmark(9, resume_path=None, output_dir=tmp_path, targets=targets)
    out = capsys.readouterr().out
    assert rc == 1
    assert "Resuming: 3/9 runs already recorded; continuing at [4/9]." in out
    assert resumed_started == [3, 4, 5, 6, 7, 8]
    assert sorted(p.name for p in tmp_path.iterdir()) == files_after_interrupt

    final = json.loads(report_json.read_text(encoding="utf-8"))
    assert [r["index"] for r in final["results"]] == list(range(9))
    assert final["summary"]["runs"] == 9
    assert final["summary"]["passed"] == 8
    assert final["summary"]["failed"] == 1
    assert final["summary"]["duplicates"] == 1
    assert [f["index"] for f in final["summary"]["failures"]] == [1]

    md_text = report_md.read_text(encoding="utf-8")
    assert "| Runs | 9 |" in md_text
    assert "| Passed | 8 |" in md_text
    assert "| Failed | 1 |" in md_text
    assert "Run #1" in md_text

    # Third process: already complete, executes no new runs and skips DB setup.
    third_started: list[int] = []
    monkeypatch.setattr(
        crash_mod,
        "_execute_single_crash_run",
        lambda item, **kwargs: third_started.append(item.index),
    )
    infra_calls_before = len(infra_calls)
    rc_complete = run_benchmark(9, resume_path=None, output_dir=tmp_path, targets=targets)
    out_complete = capsys.readouterr().out
    assert rc_complete == 1
    assert third_started == []
    assert len(infra_calls) == infra_calls_before
    assert "already complete" in out_complete.lower()


def test_crash_benchmark_resume_identity_exclusions_and_mismatches(
    tmp_path: pathlib.Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    targets = _fake_crash_targets()
    base_git = {"commit": "d7c48aa5ab30ccb398641c501ebc218750e9edc0", "dirty": False}
    timers = default_timer_settings()
    schedule_9 = build_crash_schedule(9)

    def _partial_payload(
        *,
        git: dict[str, Any] | None = None,
        total_runs: int = 9,
        settings_override: dict[str, Any] | None = None,
        results: list[dict[str, Any]] | None = None,
        date: str = "2025-01-01T00:00:00+00:00",
    ) -> dict[str, Any]:
        settings = build_settings(total_runs, targets, timers)
        if settings_override:
            settings.update(settings_override)
        recs = (
            results
            if results is not None
            else [_make_fake_crash_record(item) for item in build_crash_schedule(total_runs)[:3]]
        )
        return {
            "kind": "crash_benchmark",
            "date": date,
            "updated_at": date,
            "git": dict(base_git if git is None else git),
            "machine": {"python": "3.12"},
            "settings": settings,
            "impossible_combinations": impossible_combinations(),
            "results": recs,
            "summary": summarize_crash_results(recs),
        }

    # Timestamps and filename are excluded from resume identity.
    case_ok = tmp_path / "ok"
    renamed_file = case_ok / "crash_9_20250101T000000Z_0000000.json"
    write_json_atomic(renamed_file, _partial_payload(date="2020-02-02T02:02:02+00:00"))
    write_json_atomic(
        case_ok / "crash_self_test_20250101T000000Z_0000000.json",
        {"kind": "crash_self_test", "results": []},
    )
    # Already-complete report from another commit/total must be ignored.
    write_json_atomic(
        case_ok / "crash_3_20240101T000000Z_aaaaaaa.json",
        _partial_payload(
            git={"commit": "aaaaaaa", "dirty": False},
            total_runs=3,
            results=[_make_fake_crash_record(item) for item in build_crash_schedule(3)],
        ),
    )
    monkeypatch.setattr(crash_mod, "collect_git_info", lambda: dict(base_git))
    _patch_crash_infra(monkeypatch)
    executed: list[int] = []
    monkeypatch.setattr(
        crash_mod,
        "_execute_single_crash_run",
        lambda item, **kwargs: executed.append(item.index) or _make_fake_crash_record(item),
    )
    assert run_benchmark(9, resume_path=None, output_dir=case_ok, targets=targets) == 0
    assert executed == [3, 4, 5, 6, 7, 8]

    # Every mismatch on existing partial results must fail instead of restarting or mixing.
    bad_timers = dict(timers)
    bad_timers["lease_ttl_s"] = 9.9
    mismatch_cases = [
        ("commit", _partial_payload(git={"commit": "deadbeef", "dirty": False}), 9),
        ("dirty", _partial_payload(git={**base_git, "dirty": True}), 9),
        ("total_runs", _partial_payload(total_runs=9), 10),
        ("timers", _partial_payload(settings_override={"timers": bad_timers}), 9),
        ("schedule_sha256", _partial_payload(settings_override={"schedule_sha256": "0" * 64}), 9),
        (
            "amounts",
            _partial_payload(
                settings_override={
                    "scenario_amounts_cents": {
                        "approved_refund": 5001,
                        "auto_refund": 9999,
                        "replacement_price": 3000,
                    }
                }
            ),
            9,
        ),
        (
            "duplicate_index",
            _partial_payload(
                results=[
                    _make_fake_crash_record(schedule_9[0]),
                    _make_fake_crash_record(schedule_9[0]),
                ]
            ),
            9,
        ),
    ]
    for label, bad_payload, requested_runs in mismatch_cases:
        case_dir = tmp_path / f"mismatch_{label}"
        write_json_atomic(case_dir / "crash_partial.json", bad_payload)
        never_run: list[int] = []
        monkeypatch.setattr(
            crash_mod,
            "_execute_single_crash_run",
            lambda item, **kwargs: never_run.append(item.index),  # noqa: B023
        )
        with pytest.raises(ResumeMismatchError):
            run_benchmark(requested_runs, resume_path=None, output_dir=case_dir, targets=targets)
        assert never_run == []
        assert len(list(case_dir.glob("*.json"))) == 1

    # Explicit --resume also rejects mismatches.
    explicit_path = tmp_path / "mismatch_commit" / "crash_partial.json"
    with pytest.raises(ResumeMismatchError):
        run_benchmark(9, resume_path=explicit_path, output_dir=tmp_path, targets=targets)

    # Ambiguous multiple matching partial files must fail.
    ambig_dir = tmp_path / "ambiguous"
    write_json_atomic(ambig_dir / "crash_9_a.json", _partial_payload())
    write_json_atomic(ambig_dir / "crash_9_b.json", _partial_payload())
    with pytest.raises(ResumeMismatchError):
        run_benchmark(9, resume_path=None, output_dir=ambig_dir, targets=targets)

    # Corrupt JSON partial file must fail instead of being ignored.
    corrupt_dir = tmp_path / "corrupt"
    corrupt_dir.mkdir(parents=True)
    (corrupt_dir / "crash_9_bad.json").write_text("{not valid json", encoding="utf-8")
    with pytest.raises(ResumeMismatchError):
        run_benchmark(9, resume_path=None, output_dir=corrupt_dir, targets=targets)


def test_collect_git_info_ignores_benchmark_results_only(tmp_path: pathlib.Path) -> None:
    repo = tmp_path / "repo"
    repo.mkdir()
    subprocess.run(["git", "init", "-q"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.email", "t@example.com"], cwd=str(repo), check=True)
    subprocess.run(["git", "config", "user.name", "Test"], cwd=str(repo), check=True)
    tracked = repo / "app.py"
    tracked.write_text("x = 1\n", encoding="utf-8")
    subprocess.run(["git", "add", "app.py"], cwd=str(repo), check=True)
    subprocess.run(["git", "commit", "-q", "-m", "init"], cwd=str(repo), check=True)

    assert collect_git_info(repo)["dirty"] is False

    results_dir = repo / "benchmarks" / "results"
    results_dir.mkdir(parents=True)
    (results_dir / "crash_300_partial.json").write_text("{}\n", encoding="utf-8")
    assert collect_git_info(repo)["dirty"] is False

    tracked.write_text("x = 2\n", encoding="utf-8")
    assert collect_git_info(repo)["dirty"] is True


def test_bench_gemini_worker_settings_includes_all_production_settings() -> None:
    prod_kwargs = arq.worker.get_kwargs(WorkerSettings)
    bench_kwargs = arq.worker.get_kwargs(BenchGeminiWorkerSettings)

    assert set(bench_kwargs.keys()) == set(prod_kwargs.keys())
    assert bench_kwargs["on_startup"] is _bench_gemini_startup
    assert bench_kwargs["on_startup"] is not prod_kwargs["on_startup"]
    for key, value in prod_kwargs.items():
        if key != "on_startup":
            assert bench_kwargs[key] == value, f"Mismatch for WorkerSettings.{key}"

    async def _build_worker() -> arq.worker.Worker:
        return arq.worker.create_worker(BenchGeminiWorkerSettings)

    worker = asyncio.run(_build_worker())
    assert list(worker.functions.keys()) == ["process_run_job"]
    assert worker.functions["process_run_job"].keep_result_s == 0
    assert worker.functions["process_run_job"].max_tries == WorkerSettings.max_tries
    assert worker.max_tries == WorkerSettings.max_tries
    assert worker.job_timeout_s == WorkerSettings.job_timeout
    assert worker.health_check_interval == WorkerSettings.health_check_interval
    assert worker.health_check_key == WorkerSettings.health_check_key
    assert worker.on_startup is _bench_gemini_startup
    assert worker.on_shutdown is WorkerSettings.on_shutdown
    assert worker.redis_settings == WorkerSettings.redis_settings
