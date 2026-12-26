import os
import pathlib
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg.errors
import pytest
from alembic.config import Config
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import DBAPIError, IntegrityError, OperationalError

from alembic import command
from saferun import ledger
from saferun.leases import (
    Lease,
    StaleLease,
    acquire,
    assert_lease,
    record_run_event,
    release,
    renew,
)
from saferun.ledger import (
    ActionNotFound,
    InvalidActionTransition,
    finish_execution,
    save_action,
    start_execution,
)
from saferun.policy import (
    PolicyOrder,
    PolicyRejected,
    compute_args_hash,
    evaluate_action_policy,
)

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
ALEMBIC_INI = REPO_ROOT / "alembic.ini"
TEST_DB_NAME = "saferun_test"


def _load_dotenv_values() -> dict[str, str]:
    env_path = REPO_ROOT / ".env"
    if not env_path.exists():
        return {}
    values: dict[str, str] = {}
    for raw_line in env_path.read_text().splitlines():
        line = raw_line.strip()
        if not line or line.startswith("#") or "=" not in line:
            continue
        key, value = line.split("=", 1)
        values[key.strip()] = value.strip()
    return values


def _resolve_test_database_url() -> str:
    env_url = os.environ.get("TEST_DATABASE_URL")
    if env_url:
        parsed = make_url(env_url)
        if parsed.database != TEST_DB_NAME:
            raise RuntimeError(
                f"TEST_DATABASE_URL must target database {TEST_DB_NAME!r}, got {parsed.database!r}"
            )
        return env_url

    dotenv = _load_dotenv_values()
    user = os.environ.get("POSTGRES_USER") or dotenv.get("POSTGRES_USER") or "saferun"
    password = os.environ.get("POSTGRES_PASSWORD") or dotenv.get("POSTGRES_PASSWORD")
    if not password:
        raise RuntimeError(
            "TEST_DATABASE_URL is not set and POSTGRES_PASSWORD was not found "
            "in environment or .env"
        )
    return f"postgresql+psycopg://{user}:{password}@127.0.0.1:5432/{TEST_DB_NAME}"


def _alembic_config() -> Config:
    return Config(str(ALEMBIC_INI))


def _ensure_and_reset_test_db(test_url: URL) -> None:
    assert test_url.database == TEST_DB_NAME

    try:
        probe = create_engine(test_url, connect_args={"connect_timeout": 5})
        try:
            with probe.connect() as conn:
                conn.execute(text("SELECT 1"))
        finally:
            probe.dispose()
    except OperationalError as exc:
        if f'database "{TEST_DB_NAME}" does not exist' not in str(exc):
            raise RuntimeError(
                f"Test PostgreSQL database at {test_url.host}:{test_url.port}/{TEST_DB_NAME} "
                f"is unreachable: {exc}"
            ) from exc

        admin_url = test_url.set(database="postgres")
        admin_engine = create_engine(
            admin_url,
            isolation_level="AUTOCOMMIT",
            connect_args={"connect_timeout": 5},
        )
        try:
            with admin_engine.connect() as conn:
                exists = conn.execute(
                    text("SELECT 1 FROM pg_database WHERE datname = :name"),
                    {"name": TEST_DB_NAME},
                ).scalar()
                if not exists:
                    conn.execute(text(f'CREATE DATABASE "{TEST_DB_NAME}"'))
        finally:
            admin_engine.dispose()

    reset_engine = create_engine(test_url, connect_args={"connect_timeout": 5})
    try:
        with reset_engine.begin() as conn:
            conn.execute(text("DROP SCHEMA IF EXISTS public CASCADE"))
            conn.execute(text("CREATE SCHEMA public"))
    finally:
        reset_engine.dispose()


def _truncate_app_tables(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                TRUNCATE TABLE
                    run_events,
                    approvals,
                    actions,
                    runs,
                    tickets,
                    orders,
                    customers
                RESTART IDENTITY
                """
            )
        )


@pytest.fixture(scope="module")
def ledger_db_url() -> Iterator[URL]:
    raw_url = _resolve_test_database_url()
    parsed = make_url(raw_url)
    _ensure_and_reset_test_db(parsed)

    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = raw_url
    try:
        command.upgrade(_alembic_config(), "head")
        yield parsed
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


@pytest.fixture(scope="module")
def engine(ledger_db_url: URL) -> Iterator[Engine]:
    db_engine = create_engine(ledger_db_url, pool_size=15, max_overflow=15)
    try:
        yield db_engine
    finally:
        _truncate_app_tables(db_engine)
        db_engine.dispose()


@pytest.fixture(autouse=True)
def _clean_tables(engine: Engine) -> Iterator[None]:
    _truncate_app_tables(engine)
    try:
        yield
    finally:
        _truncate_app_tables(engine)


def _create_customer(engine: Engine, *, email: str | None = None, name: str = "Cust") -> uuid.UUID:
    cid = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, :name)"),
            {"id": cid, "email": email or f"{cid}@example.com", "name": name},
        )
    return cid


def _create_order(
    engine: Engine,
    customer_id: uuid.UUID,
    *,
    price_cents: int = 2000,
    status: str = "delivered",
    delivered_sql: str | None = "clock_timestamp() - interval '2 days'",
) -> uuid.UUID:
    oid = uuid.uuid4()
    with engine.begin() as conn:
        if status == "delivered":
            assert delivered_sql is not None
            conn.execute(
                text(
                    f"""
                    INSERT INTO orders (id, customer_id, product_name, price_cents, status,
                                        delivered_at)
                    VALUES (:id, :customer_id, 'Widget', :price_cents, :status, {delivered_sql})
                    """
                ),
                {
                    "id": oid,
                    "customer_id": customer_id,
                    "price_cents": price_cents,
                    "status": status,
                },
            )
        else:
            conn.execute(
                text(
                    """
                    INSERT INTO orders (id, customer_id, product_name, price_cents, status,
                                        delivered_at)
                    VALUES (:id, :customer_id, 'Widget', :price_cents, :status, NULL)
                    """
                ),
                {
                    "id": oid,
                    "customer_id": customer_id,
                    "price_cents": price_cents,
                    "status": status,
                },
            )
    return oid


def _create_ticket_and_run(
    engine: Engine,
    customer_id: uuid.UUID,
    *,
    order_ref: str | None = None,
    status: str = "queued",
) -> tuple[uuid.UUID, uuid.UUID]:
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :customer_id, 'Help', 'Body', :order_ref)
                """
            ),
            {"id": tid, "customer_id": customer_id, "order_ref": order_ref},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :ticket_id, :status)"),
            {"id": rid, "ticket_id": tid, "status": status},
        )
    return tid, rid


def _insert_raw_action(
    engine: Engine,
    *,
    run_id: uuid.UUID,
    customer_id: uuid.UUID,
    order_id: uuid.UUID | None,
    order_price_cents: int | None,
    amount_cents: int | None,
    action_type: str = "refund",
    is_auto: bool = True,
    status: str = "proposed",
    args_hash: str | None = None,
    result: str | None = None,
) -> uuid.UUID:
    aid = uuid.uuid4()
    digest = args_hash or f"hash-{aid}"
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO actions (
                    id, run_id, type, customer_id, order_id, order_price_cents,
                    amount_cents, args, args_hash, idempotency_key, is_auto, status, result
                )
                VALUES (
                    :id, :run_id, :type, :customer_id, :order_id, :order_price_cents,
                    :amount_cents, CAST('{}' AS jsonb), :args_hash, :key, :is_auto, :status,
                    CAST(:result AS jsonb)
                )
                """
            ),
            {
                "id": aid,
                "run_id": run_id,
                "type": action_type,
                "customer_id": customer_id,
                "order_id": order_id,
                "order_price_cents": order_price_cents,
                "amount_cents": amount_cents,
                "args_hash": digest,
                "key": f"{run_id}:{action_type}:{aid}",
                "is_auto": is_auto,
                "status": status,
                "result": result,
            },
        )
    return aid


def _insert_approval(
    engine: Engine,
    *,
    action_id: uuid.UUID,
    args_hash: str,
    decision: str = "approved",
    decided_by: str = "reviewer@example.com",
) -> uuid.UUID:
    apid = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                INSERT INTO approvals (id, action_id, args_hash, decision, decided_by)
                VALUES (:id, :action_id, :args_hash, :decision, :decided_by)
                """
            ),
            {
                "id": apid,
                "action_id": action_id,
                "args_hash": args_hash,
                "decision": decision,
                "decided_by": decided_by,
            },
        )
    return apid


def _expire_run_lease(engine: Engine, run_id: uuid.UUID) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                UPDATE runs
                SET lease_expires_at = clock_timestamp() - interval '1 second'
                WHERE id = :run_id
                """
            ),
            {"run_id": run_id},
        )


def _snapshot_run(engine: Engine, run_id: uuid.UUID) -> dict[str, Any]:
    with engine.connect() as conn:
        run_row = conn.execute(
            text(
                """
                SELECT status, lease_owner, lease_expires_at, fencing_token, updated_at
                FROM runs
                WHERE id = :run_id
                """
            ),
            {"run_id": run_id},
        ).one()
        actions = list(
            conn.execute(
                text(
                    """
                    SELECT id, type, status, is_auto, args, args_hash, idempotency_key,
                           result, updated_at
                    FROM actions
                    WHERE run_id = :run_id
                    ORDER BY id
                    """
                ),
                {"run_id": run_id},
            ).mappings()
        )
        events = list(
            conn.execute(
                text(
                    """
                    SELECT id, type, payload
                    FROM run_events
                    WHERE run_id = :run_id
                    ORDER BY id
                    """
                ),
                {"run_id": run_id},
            ).mappings()
        )
    return {
        "run": dict(run_row._mapping),
        "actions": [dict(a) for a in actions],
        "events": [dict(e) for e in events],
    }


def _fetch_run_events(engine: Engine, run_id: uuid.UUID) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT type, payload
                FROM run_events
                WHERE run_id = :run_id
                ORDER BY id ASC
                """
            ),
            {"run_id": run_id},
        ).mappings()
        return [dict(r) for r in rows]


def _assert_all_writes_stale(
    engine: Engine,
    stale_lease: Lease,
    *,
    order_id: uuid.UUID,
    other_order_id: uuid.UUID,
    action_id: uuid.UUID,
) -> None:
    before = _snapshot_run(engine, stale_lease.run_id)

    with pytest.raises(StaleLease):
        with engine.begin() as conn:
            assert_lease(conn, stale_lease)

    with pytest.raises(StaleLease):
        renew(engine, stale_lease, timedelta(seconds=30))

    with pytest.raises(StaleLease):
        release(engine, stale_lease, "completed")

    with pytest.raises(StaleLease):
        record_run_event(engine, stale_lease, "test.stale", {"x": 1})

    with pytest.raises(StaleLease):
        save_action(engine, stale_lease, "refund", order_id=other_order_id, amount_cents=2000)

    with pytest.raises(StaleLease):
        save_action(engine, stale_lease, "email", order_id=order_id, template="refund_issued")

    # Even a policy-invalid save must fail with StaleLease and write no rejection event.
    with pytest.raises(StaleLease):
        save_action(engine, stale_lease, "replacement", order_id=uuid.uuid4())

    with pytest.raises(StaleLease):
        start_execution(engine, stale_lease, action_id)

    with pytest.raises(StaleLease):
        finish_execution(engine, stale_lease, action_id, "succeeded", {"ok": True})

    after = _snapshot_run(engine, stale_lease.run_id)
    assert after == before


# --- lease concurrency, fencing, expiry, and locking ---


def test_ten_concurrent_acquires_only_one_wins(engine: Engine) -> None:
    cid = _create_customer(engine)
    _, rid = _create_ticket_and_run(engine, cid, status="queued")

    barrier = threading.Barrier(10)
    results: list[Lease | None] = []
    lock = threading.Lock()

    def worker(idx: int) -> None:
        barrier.wait(timeout=5)
        lease = acquire(engine, rid, f"worker-{idx}", ttl=timedelta(seconds=30))
        with lock:
            results.append(lease)

    threads = [threading.Thread(target=worker, args=(i,)) for i in range(10)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=10)
        assert not t.is_alive()

    winners = [r for r in results if r is not None]
    assert len(winners) == 1
    winner = winners[0]
    assert winner.run_id == rid
    assert winner.token == 1

    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT status, lease_owner, fencing_token,
                       lease_expires_at > clock_timestamp() AS valid
                FROM runs
                WHERE id = :rid
                """
            ),
            {"rid": rid},
        ).one()
    assert row.status == "running"
    assert row.lease_owner == winner.owner
    assert row.fencing_token == 1
    assert row.valid is True


@pytest.mark.parametrize("new_owner", ["worker-2", "worker-1"])
def test_after_takeover_old_lease_rejected_by_all_writes(
    engine: Engine,
    new_owner: str,
) -> None:
    cid = _create_customer(engine)
    oid1 = _create_order(engine, cid, price_cents=2000)
    oid2 = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid, order_ref=str(oid1))

    old_lease = acquire(engine, rid, "worker-1", ttl=30)
    assert old_lease is not None
    action = save_action(engine, old_lease, "refund", order_id=oid1, amount_cents=2000)
    start_execution(engine, old_lease, action.id)

    # Unexpired lease cannot be taken over.
    assert acquire(engine, rid, new_owner, ttl=30) is None

    _expire_run_lease(engine, rid)
    new_lease = acquire(engine, rid, new_owner, ttl=30)
    assert new_lease is not None
    assert new_lease.token == old_lease.token + 1
    assert new_lease.owner == new_owner

    _assert_all_writes_stale(
        engine,
        old_lease,
        order_id=oid1,
        other_order_id=oid2,
        action_id=action.id,
    )

    # New lease still works and can finish execution.
    finished = finish_execution(engine, new_lease, action.id, "succeeded", {"id": "op_1"})
    assert finished.status == "succeeded"


def test_expired_lease_not_yet_taken_over_is_rejected(engine: Engine) -> None:
    cid = _create_customer(engine)
    oid1 = _create_order(engine, cid, price_cents=2000)
    oid2 = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid, order_ref=str(oid1))

    lease = acquire(engine, rid, "worker-1", ttl=0.25)
    assert lease is not None
    action = save_action(engine, lease, "refund", order_id=oid1, amount_cents=2000)
    start_execution(engine, lease, action.id)

    # Open a transaction BEFORE expiry, sleep past expiry inside it, then check assert_lease.
    # This proves clock_timestamp() is used rather than now().
    with engine.connect() as conn:
        tx = conn.begin()
        conn.execute(text("SELECT now()"))
        time.sleep(0.35)
        with pytest.raises(StaleLease):
            assert_lease(conn, lease)
        tx.rollback()

    _assert_all_writes_stale(
        engine,
        lease,
        order_id=oid1,
        other_order_id=oid2,
        action_id=action.id,
    )


def test_acquire_disallowed_for_non_acquirable_statuses(engine: Engine) -> None:
    cid = _create_customer(engine)
    for status in ("waiting_approval", "completed", "failed", "rejected"):
        _, rid = _create_ticket_and_run(engine, cid, status=status)
        assert acquire(engine, rid, "worker-1", ttl=30) is None


def test_release_clears_lease_and_keeps_fencing_token(engine: Engine) -> None:
    cid = _create_customer(engine)
    _, rid = _create_ticket_and_run(engine, cid)
    lease = acquire(engine, rid, "worker-1", ttl=30)
    assert lease is not None
    assert lease.token == 1

    renewed = renew(engine, lease, ttl=60)
    assert renewed == lease

    release(engine, lease, "queued")
    with pytest.raises(StaleLease):
        with engine.begin() as conn:
            assert_lease(conn, lease)

    lease2 = acquire(engine, rid, "worker-2", ttl=30)
    assert lease2 is not None
    assert lease2.token == 2
    release(engine, lease2, "completed")
    assert acquire(engine, rid, "worker-3", ttl=30) is None


def test_assert_lease_locks_run_row_for_update(engine: Engine) -> None:
    cid = _create_customer(engine)
    _, rid = _create_ticket_and_run(engine, cid)
    lease = acquire(engine, rid, "worker-1", ttl=30)
    assert lease is not None

    with engine.connect() as conn1:
        tx1 = conn1.begin()
        assert_lease(conn1, lease)

        with engine.connect() as conn2:
            with pytest.raises(DBAPIError) as exc_info:
                conn2.execute(
                    text("SELECT id FROM runs WHERE id = :rid FOR UPDATE NOWAIT"),
                    {"rid": rid},
                )
            assert isinstance(exc_info.value.orig, psycopg.errors.LockNotAvailable)
            conn2.rollback()

        tx1.rollback()

    # After lock release, a second connection can lock the row.
    with engine.connect() as conn2:
        row_id = conn2.execute(
            text("SELECT id FROM runs WHERE id = :rid FOR UPDATE NOWAIT"),
            {"rid": rid},
        ).scalar_one()
        conn2.rollback()
    assert row_id == rid


# --- save_action idempotency and policy rules ---


def test_save_action_repeat_with_different_args_returns_original(engine: Engine) -> None:
    cid = _create_customer(engine, email="alice-ledger@example.com")
    other_cid = _create_customer(engine)
    oid1 = _create_order(engine, cid, price_cents=3000)
    oid2 = _create_order(engine, cid, price_cents=4000)
    other_oid = _create_order(engine, other_cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid, order_ref=str(oid1))
    lease = acquire(engine, rid, "worker-1", ttl=30)
    assert lease is not None

    first = save_action(engine, lease, "refund", order_id=oid1, amount_cents=2000)
    expected_args = {"order_id": str(oid1), "amount_cents": 2000}
    assert first.customer_id == cid
    assert first.order_id == oid1
    assert first.order_price_cents == 3000
    assert first.amount_cents == 2000
    assert first.args == expected_args
    assert first.args_hash == compute_args_hash("refund", expected_args)
    assert first.idempotency_key == f"{rid}:refund"
    assert first.is_auto is True
    assert first.status == "proposed"

    events_before = _fetch_run_events(engine, rid)
    assert len(events_before) == 1
    assert events_before[0]["type"] == "action.saved"

    second = save_action(engine, lease, "refund", order_id=oid2, amount_cents=4000)
    third = save_action(engine, lease, "refund", order_id=other_oid, amount_cents=999999)
    assert second == first
    assert third == first
    assert _fetch_run_events(engine, rid) == events_before

    # Different type on the same run succeeds with its own idempotency key.
    email_action = save_action(engine, lease, "email", order_id=oid1, template="refund_issued")
    assert email_action.idempotency_key == f"{rid}:email"
    assert email_action.args == {
        "order_id": str(oid1),
        "to": "alice-ledger@example.com",
        "template": "refund_issued",
    }
    assert email_action.args_hash == compute_args_hash("email", email_action.args)


def test_policy_auto_limit_5000_and_5001_refund_and_replacement(engine: Engine) -> None:
    cid = _create_customer(engine)
    oid_5000 = _create_order(engine, cid, price_cents=5000)
    oid_5001 = _create_order(engine, cid, price_cents=5001)
    oid_rep_5000 = _create_order(engine, cid, price_cents=5000)
    oid_rep_5001 = _create_order(engine, cid, price_cents=5001)

    _, r1 = _create_ticket_and_run(engine, cid, order_ref=str(oid_5000))
    l1 = acquire(engine, r1, "w", ttl=30)
    assert l1 is not None
    a1 = save_action(engine, l1, "refund", order_id=oid_5000, amount_cents=5000)
    assert a1.is_auto is True
    assert a1.status == "proposed"

    _, r2 = _create_ticket_and_run(engine, cid, order_ref=str(oid_5001))
    l2 = acquire(engine, r2, "w", ttl=30)
    assert l2 is not None
    a2 = save_action(engine, l2, "refund", order_id=oid_5001, amount_cents=5001)
    assert a2.is_auto is False
    assert a2.status == "awaiting_approval"
    assert _fetch_run_events(engine, r2)[-1]["payload"]["reason"] == "exceeds_auto_limit"

    _, r3 = _create_ticket_and_run(engine, cid, order_ref=str(oid_rep_5000))
    l3 = acquire(engine, r3, "w", ttl=30)
    assert l3 is not None
    a3 = save_action(engine, l3, "replacement", order_id=oid_rep_5000)
    assert a3.is_auto is True
    assert a3.status == "proposed"
    assert a3.amount_cents is None
    assert a3.args == {"order_id": str(oid_rep_5000)}
    assert a3.args_hash == compute_args_hash("replacement", a3.args)

    _, r4 = _create_ticket_and_run(engine, cid, order_ref=str(oid_rep_5001))
    l4 = acquire(engine, r4, "w", ttl=30)
    assert l4 is not None
    a4 = save_action(engine, l4, "replacement", order_id=oid_rep_5001)
    assert a4.is_auto is False
    assert a4.status == "awaiting_approval"
    assert _fetch_run_events(engine, r4)[-1]["payload"]["reason"] == "exceeds_auto_limit"


def test_policy_customer_cap_exact_10000_and_10001_and_status_accounting(engine: Engine) -> None:
    cid = _create_customer(engine)
    other_cid = _create_customer(engine)

    # Other customer auto refund does not affect cid.
    other_oid = _create_order(engine, other_cid, price_cents=5000)
    _, r_other = _create_ticket_and_run(engine, other_cid, order_ref=str(other_oid))
    l_other = acquire(engine, r_other, "w", ttl=30)
    assert l_other is not None
    save_action(engine, l_other, "refund", order_id=other_oid, amount_cents=5000)

    # Rejected, failed, and non-auto refunds for cid do NOT count toward the cap.
    o_rej = _create_order(engine, cid, price_cents=5000)
    _, r_rej = _create_ticket_and_run(engine, cid)
    _insert_raw_action(
        engine,
        run_id=r_rej,
        customer_id=cid,
        order_id=o_rej,
        order_price_cents=5000,
        amount_cents=5000,
        is_auto=True,
        status="rejected",
    )
    o_fail = _create_order(engine, cid, price_cents=5000)
    _, r_fail = _create_ticket_and_run(engine, cid)
    _insert_raw_action(
        engine,
        run_id=r_fail,
        customer_id=cid,
        order_id=o_fail,
        order_price_cents=5000,
        amount_cents=5000,
        is_auto=True,
        status="failed",
    )
    o_manual = _create_order(engine, cid, price_cents=6000)
    _, r_manual = _create_ticket_and_run(engine, cid)
    _insert_raw_action(
        engine,
        run_id=r_manual,
        customer_id=cid,
        order_id=o_manual,
        order_price_cents=6000,
        amount_cents=6000,
        is_auto=False,
        status="succeeded",
    )

    # Pending (proposed) 4000 + unknown 4000 + new 2000 = exactly 10000 -> auto.
    o_prop = _create_order(engine, cid, price_cents=4000)
    _, r_prop = _create_ticket_and_run(engine, cid)
    l_prop = acquire(engine, r_prop, "w", ttl=30)
    assert l_prop is not None
    a_prop = save_action(engine, l_prop, "refund", order_id=o_prop, amount_cents=4000)
    assert a_prop.is_auto is True

    o_unk = _create_order(engine, cid, price_cents=4000)
    _, r_unk = _create_ticket_and_run(engine, cid)
    l_unk = acquire(engine, r_unk, "w", ttl=30)
    assert l_unk is not None
    a_unk = save_action(engine, l_unk, "refund", order_id=o_unk, amount_cents=4000)
    start_execution(engine, l_unk, a_unk.id)
    finish_execution(engine, l_unk, a_unk.id, "unknown", None)

    o_exact = _create_order(engine, cid, price_cents=2000)
    _, r_exact = _create_ticket_and_run(engine, cid)
    l_exact = acquire(engine, r_exact, "w", ttl=30)
    assert l_exact is not None
    a_exact = save_action(engine, l_exact, "refund", order_id=o_exact, amount_cents=2000)
    assert a_exact.is_auto is True
    assert a_exact.status == "proposed"

    # Now total auto = 10000; adding 1 cent -> 10001 -> awaiting_approval.
    o_over = _create_order(engine, cid, price_cents=1)
    _, r_over = _create_ticket_and_run(engine, cid)
    l_over = acquire(engine, r_over, "w", ttl=30)
    assert l_over is not None
    a_over = save_action(engine, l_over, "refund", order_id=o_over, amount_cents=1)
    assert a_over.is_auto is False
    assert a_over.status == "awaiting_approval"
    assert _fetch_run_events(engine, r_over)[-1]["payload"]["reason"] == "exceeds_customer_auto_cap"


def test_policy_delivery_window_exact_boundary() -> None:
    cid = uuid.uuid4()
    now = datetime(2026, 12, 26, 12, 0, 0, tzinfo=UTC)

    order_inside = PolicyOrder(
        id=uuid.uuid4(),
        customer_id=cid,
        price_cents=2000,
        status="delivered",
        delivered_at=now - timedelta(days=30),
    )
    decision = evaluate_action_policy(
        action_type="refund",
        customer_id=cid,
        customer_email="a@example.com",
        order=order_inside,
        order_id=order_inside.id,
        amount_cents=2000,
        template=None,
        now=now,
    )
    assert decision.is_auto is True
    assert decision.status == "proposed"

    order_outside = PolicyOrder(
        id=uuid.uuid4(),
        customer_id=cid,
        price_cents=2000,
        status="delivered",
        delivered_at=now - timedelta(days=30, microseconds=1),
    )
    with pytest.raises(PolicyRejected) as exc_info:
        evaluate_action_policy(
            action_type="refund",
            customer_id=cid,
            customer_email="a@example.com",
            order=order_outside,
            order_id=order_outside.id,
            amount_cents=2000,
            template=None,
            now=now,
        )
    assert exc_info.value.reason == "delivery_window_expired"


def test_policy_rejections_commit_run_event_and_save_no_action(engine: Engine) -> None:
    cid = _create_customer(engine, email="alice-pol@example.com")
    other_cid = _create_customer(engine)
    oid_ok = _create_order(engine, cid, price_cents=2000)
    oid_other = _create_order(engine, other_cid, price_cents=2000)
    oid_shipped = _create_order(engine, cid, price_cents=2000, status="shipped")
    oid_processing = _create_order(engine, cid, price_cents=2000, status="processing")
    oid_inside_30d = _create_order(
        engine,
        cid,
        price_cents=2000,
        delivered_sql="clock_timestamp() - interval '30 days' + interval '5 seconds'",
    )
    oid_outside_30d = _create_order(
        engine,
        cid,
        price_cents=2000,
        delivered_sql="clock_timestamp() - interval '30 days' - interval '1 second'",
    )
    oid_already = _create_order(engine, cid, price_cents=2000)
    _, r_prior = _create_ticket_and_run(engine, cid)
    _insert_raw_action(
        engine,
        run_id=r_prior,
        customer_id=cid,
        order_id=oid_already,
        order_price_cents=2000,
        amount_cents=2000,
        action_type="refund",
        status="succeeded",
    )

    def _assert_rejected(
        action_type: str,
        *,
        order_id: uuid.UUID | None = None,
        amount_cents: Any = None,
        template: str | None = None,
        expected_reason: str,
    ) -> None:
        _, rid = _create_ticket_and_run(engine, cid)
        lease = acquire(engine, rid, "w", ttl=30)
        assert lease is not None
        with pytest.raises(PolicyRejected) as exc_info:
            save_action(
                engine,
                lease,
                action_type,
                order_id=order_id,
                amount_cents=amount_cents,
                template=template,
            )
        assert exc_info.value.reason == expected_reason
        with engine.connect() as conn:
            action_count = conn.execute(
                text("SELECT count(*) FROM actions WHERE run_id = :rid"),
                {"rid": rid},
            ).scalar_one()
        assert action_count == 0
        events = _fetch_run_events(engine, rid)
        assert len(events) == 1
        assert events[0]["type"] == "action.rejected"
        assert events[0]["payload"]["reason"] == expected_reason

    # Refund rejections
    _assert_rejected("credit", order_id=oid_ok, expected_reason="unsupported_action_type")
    _assert_rejected("refund", order_id=None, amount_cents=100, expected_reason="order_id_required")
    _assert_rejected(
        "refund", order_id=uuid.uuid4(), amount_cents=100, expected_reason="order_not_found"
    )
    _assert_rejected(
        "refund", order_id=oid_other, amount_cents=100, expected_reason="order_wrong_customer"
    )
    _assert_rejected(
        "refund", order_id=oid_shipped, amount_cents=100, expected_reason="order_not_delivered"
    )
    _assert_rejected(
        "refund", order_id=oid_processing, amount_cents=100, expected_reason="order_not_delivered"
    )
    _assert_rejected(
        "refund",
        order_id=oid_outside_30d,
        amount_cents=100,
        expected_reason="delivery_window_expired",
    )
    _assert_rejected(
        "refund", order_id=oid_already, amount_cents=100, expected_reason="order_already_actioned"
    )
    _assert_rejected("refund", order_id=oid_ok, amount_cents=0, expected_reason="invalid_amount")
    _assert_rejected("refund", order_id=oid_ok, amount_cents=-10, expected_reason="invalid_amount")
    _assert_rejected("refund", order_id=oid_ok, amount_cents=True, expected_reason="invalid_amount")
    _assert_rejected("refund", order_id=oid_ok, amount_cents=10.5, expected_reason="invalid_amount")
    _assert_rejected(
        "refund",
        order_id=oid_ok,
        amount_cents=2001,
        expected_reason="amount_exceeds_order_price",
    )
    _assert_rejected(
        "refund",
        order_id=oid_ok,
        amount_cents=100,
        template="refund_issued",
        expected_reason="template_not_allowed",
    )

    # Replacement rejections
    _assert_rejected(
        "replacement",
        order_id=oid_ok,
        amount_cents=100,
        expected_reason="amount_not_allowed",
    )
    _assert_rejected(
        "replacement",
        order_id=oid_other,
        expected_reason="order_wrong_customer",
    )
    _assert_rejected(
        "replacement",
        order_id=oid_outside_30d,
        expected_reason="delivery_window_expired",
    )
    _assert_rejected(
        "replacement",
        order_id=oid_already,
        expected_reason="order_already_actioned",
    )

    # Email rejections
    _assert_rejected(
        "email",
        order_id=oid_ok,
        amount_cents=100,
        template="refund_issued",
        expected_reason="amount_not_allowed",
    )
    _assert_rejected(
        "email",
        order_id=oid_ok,
        template="custom_template",
        expected_reason="invalid_email_template",
    )
    _assert_rejected(
        "email",
        order_id=oid_other,
        template="request_rejected",
        expected_reason="order_wrong_customer",
    )
    _assert_rejected(
        "email",
        order_id=None,
        template="request_rejected",
        expected_reason="order_id_required",
    )

    # Delivery inside 30 days passes via DB clock_timestamp().
    _, r_in = _create_ticket_and_run(engine, cid)
    l_in = acquire(engine, r_in, "w", ttl=30)
    assert l_in is not None
    a_in = save_action(engine, l_in, "refund", order_id=oid_inside_30d, amount_cents=2000)
    assert a_in.is_auto is True
    assert a_in.status == "proposed"

    # Email succeeds on undelivered, old, and already-refunded orders with stored address.
    for target_oid, tmpl in (
        (oid_shipped, "request_rejected"),
        (oid_outside_30d, "request_rejected"),
        (oid_already, "refund_issued"),
        (oid_ok, "replacement_sent"),
    ):
        _, r_em = _create_ticket_and_run(engine, cid)
        l_em = acquire(engine, r_em, "w", ttl=30)
        assert l_em is not None
        a_em = save_action(engine, l_em, "email", order_id=target_oid, template=tmpl)
        assert a_em.is_auto is True
        assert a_em.status == "proposed"
        assert a_em.args == {
            "order_id": str(target_oid),
            "to": "alice-pol@example.com",
            "template": tmpl,
        }


def test_refund_allowed_after_rejected_or_failed_action(engine: Engine) -> None:
    cid = _create_customer(engine)
    oid_rej = _create_order(engine, cid, price_cents=2000)
    oid_fail = _create_order(engine, cid, price_cents=2000)

    _, r_rej = _create_ticket_and_run(engine, cid)
    _insert_raw_action(
        engine,
        run_id=r_rej,
        customer_id=cid,
        order_id=oid_rej,
        order_price_cents=2000,
        amount_cents=2000,
        status="rejected",
    )
    _, r_fail = _create_ticket_and_run(engine, cid)
    _insert_raw_action(
        engine,
        run_id=r_fail,
        customer_id=cid,
        order_id=oid_fail,
        order_price_cents=2000,
        amount_cents=2000,
        status="failed",
    )

    _, r_new1 = _create_ticket_and_run(engine, cid)
    l1 = acquire(engine, r_new1, "w", ttl=30)
    assert l1 is not None
    assert save_action(engine, l1, "refund", order_id=oid_rej, amount_cents=2000).is_auto is True

    _, r_new2 = _create_ticket_and_run(engine, cid)
    l2 = acquire(engine, r_new2, "w", ttl=30)
    assert l2 is not None
    assert save_action(engine, l2, "replacement", order_id=oid_fail).is_auto is True


def test_concurrent_one_per_order_raises_policy_rejected_with_event(
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, r1 = _create_ticket_and_run(engine, cid, order_ref=str(oid))
    _, r2 = _create_ticket_and_run(engine, cid, order_ref=str(oid))
    l1 = acquire(engine, r1, "w1", ttl=30)
    l2 = acquire(engine, r2, "w2", ttl=30)
    assert l1 is not None and l2 is not None

    # Force both transactions past _has_active_order_action so the loser hits
    # uq_actions_one_per_order.
    real_check = ledger._has_active_order_action
    barrier = threading.Barrier(2)

    def synced_check(conn: Connection, order_id: uuid.UUID) -> bool:
        result = real_check(conn, order_id)
        try:
            barrier.wait(timeout=1.0)
        except threading.BrokenBarrierError:
            pass
        return result

    monkeypatch.setattr(ledger, "_has_active_order_action", synced_check)

    outcomes: list[tuple[str, uuid.UUID, str | None]] = []
    lock = threading.Lock()

    def worker(lease: Lease) -> None:
        try:
            save_action(engine, lease, "refund", order_id=oid, amount_cents=2000)
            entry = ("saved", lease.run_id, None)
        except PolicyRejected as exc:
            entry = ("rejected", lease.run_id, exc.reason)
        with lock:
            outcomes.append(entry)

    t1 = threading.Thread(target=worker, args=(l1,))
    t2 = threading.Thread(target=worker, args=(l2,))
    t1.start()
    t2.start()
    t1.join(timeout=10)
    t2.join(timeout=10)
    assert not t1.is_alive() and not t2.is_alive()

    saved = [o for o in outcomes if o[0] == "saved"]
    rejected = [o for o in outcomes if o[0] == "rejected"]
    assert len(saved) == 1, outcomes
    assert len(rejected) == 1, outcomes
    assert rejected[0][2] == "order_already_actioned"

    events = _fetch_run_events(engine, rejected[0][1])
    assert len(events) == 1
    assert events[0]["type"] == "action.rejected"
    assert events[0]["payload"]["reason"] == "order_already_actioned"


def test_concurrent_refund_and_replacement_on_same_order_no_deadlock(
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, r_refund = _create_ticket_and_run(engine, cid, order_ref=str(oid))
    _, r_replacement = _create_ticket_and_run(engine, cid, order_ref=str(oid))
    l_refund = acquire(engine, r_refund, "w-refund", ttl=30)
    l_replacement = acquire(engine, r_replacement, "w-replacement", ttl=30)
    assert l_refund is not None and l_replacement is not None

    # Force overlap: refund holds the customer lock and pauses after
    # _has_active_order_action; replacement runs _has_active_order_action and
    # inserts into actions for the same order while refund still holds the lock.
    real_check = ledger._has_active_order_action
    real_sum = ledger._sum_auto_refunds
    refund_holds_lock = threading.Event()
    replacement_entering_insert = threading.Event()
    replacement_done = threading.Event()

    def synced_check(conn: Connection, order_id: uuid.UUID) -> bool:
        result = real_check(conn, order_id)
        if threading.current_thread().name == "refund-thread":
            refund_holds_lock.set()
        else:
            assert refund_holds_lock.wait(timeout=5.0)
            replacement_entering_insert.set()
        return result

    def synced_sum(conn: Connection, customer_id: uuid.UUID) -> int:
        total = real_sum(conn, customer_id)
        assert replacement_entering_insert.wait(timeout=5.0)
        deadline = time.monotonic() + 5.0
        while time.monotonic() < deadline and not replacement_done.is_set():
            with engine.connect() as probe:
                waiting = probe.execute(
                    text(
                        """
                        SELECT 1
                        FROM pg_stat_activity
                        WHERE datname = current_database()
                          AND pid <> pg_backend_pid()
                          AND wait_event_type = 'Lock'
                          AND query LIKE '%INSERT INTO actions%'
                        LIMIT 1
                        """
                    )
                ).fetchone()
            if waiting is not None:
                break
            time.sleep(0.01)
        return total

    monkeypatch.setattr(ledger, "_has_active_order_action", synced_check)
    monkeypatch.setattr(ledger, "_sum_auto_refunds", synced_sum)

    outcomes: list[tuple[str, str, uuid.UUID, Any]] = []
    lock = threading.Lock()

    def run_refund() -> None:
        try:
            save_action(engine, l_refund, "refund", order_id=oid, amount_cents=2000)
            entry: tuple[str, str, uuid.UUID, Any] = ("refund", "saved", r_refund, None)
        except PolicyRejected as exc:
            entry = ("refund", "rejected", r_refund, exc.reason)
        except BaseException as exc:
            entry = ("refund", "error", r_refund, exc)
        with lock:
            outcomes.append(entry)

    def run_replacement() -> None:
        try:
            save_action(engine, l_replacement, "replacement", order_id=oid)
            entry: tuple[str, str, uuid.UUID, Any] = ("replacement", "saved", r_replacement, None)
        except PolicyRejected as exc:
            entry = ("replacement", "rejected", r_replacement, exc.reason)
        except BaseException as exc:
            entry = ("replacement", "error", r_replacement, exc)
        finally:
            replacement_done.set()
        with lock:
            outcomes.append(entry)

    t_refund = threading.Thread(target=run_refund, name="refund-thread")
    t_replacement = threading.Thread(target=run_replacement, name="replacement-thread")
    t_refund.start()
    t_replacement.start()
    t_refund.join(timeout=15)
    t_replacement.join(timeout=15)
    assert not t_refund.is_alive() and not t_replacement.is_alive()

    errors = [o for o in outcomes if o[1] == "error"]
    assert errors == [], f"Unexpected error(s): {errors!r}"
    saved = [o for o in outcomes if o[1] == "saved"]
    rejected = [o for o in outcomes if o[1] == "rejected"]
    assert len(saved) == 1, outcomes
    assert len(rejected) == 1, outcomes
    assert rejected[0][3] == "order_already_actioned"

    events = _fetch_run_events(engine, rejected[0][2])
    assert len(events) == 1
    assert events[0]["type"] == "action.rejected"
    assert events[0]["payload"]["reason"] == "order_already_actioned"


# --- S4 concurrent cap test ---


def test_four_concurrent_4000_cent_refunds_enforce_customer_cap(
    engine: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cid = _create_customer(engine)
    orders = [_create_order(engine, cid, price_cents=4000) for _ in range(4)]
    leases: list[Lease] = []
    for oid in orders:
        _, rid = _create_ticket_and_run(engine, cid, order_ref=str(oid))
        lease = acquire(engine, rid, f"worker-{rid}", ttl=30)
        assert lease is not None
        leases.append(lease)

    # Synchronize right after _sum_auto_refunds so that without the customer FOR UPDATE lock,
    # all four workers observe total=0 before any inserts and all four become auto.
    real_sum = ledger._sum_auto_refunds
    barrier = threading.Barrier(4)

    def overlapping_sum(conn: Connection, customer_id: uuid.UUID) -> int:
        total = real_sum(conn, customer_id)
        try:
            barrier.wait(timeout=1.0)
        except threading.BrokenBarrierError:
            pass
        return total

    monkeypatch.setattr(ledger, "_sum_auto_refunds", overlapping_sum)

    results: list[Any] = []
    errors: list[BaseException] = []
    lock = threading.Lock()

    def worker(lease: Lease, oid: uuid.UUID) -> None:
        try:
            action = save_action(engine, lease, "refund", order_id=oid, amount_cents=4000)
            with lock:
                results.append(action)
        except BaseException as exc:  # pragma: no cover
            with lock:
                errors.append(exc)

    threads = [
        threading.Thread(target=worker, args=(lease, oid))
        for lease, oid in zip(leases, orders, strict=True)
    ]
    for t in threads:
        t.start()
    for t in threads:
        t.join(timeout=15)
        assert not t.is_alive()

    assert errors == []
    assert len(results) == 4
    auto_actions = [a for a in results if a.is_auto]
    approval_actions = [a for a in results if not a.is_auto]
    assert len(auto_actions) == 2
    assert len(approval_actions) == 2
    assert all(a.status == "proposed" for a in auto_actions)
    assert all(a.status == "awaiting_approval" for a in approval_actions)

    with engine.connect() as conn:
        auto_sum = conn.execute(
            text(
                """
                SELECT COALESCE(SUM(amount_cents), 0)
                FROM actions
                WHERE customer_id = :cid AND type = 'refund' AND is_auto = true
                """
            ),
            {"cid": cid},
        ).scalar_one()
    assert auto_sum == 8000


# --- start_execution and finish_execution transitions ---


def test_start_execution_allowed_transitions(engine: Engine) -> None:
    cid = _create_customer(engine)

    # 1. proposed + is_auto=True -> executing
    o1 = _create_order(engine, cid, price_cents=2000)
    _, r1 = _create_ticket_and_run(engine, cid)
    l1 = acquire(engine, r1, "w", ttl=30)
    assert l1 is not None
    a1 = save_action(engine, l1, "refund", order_id=o1, amount_cents=2000)
    t1 = start_execution(engine, l1, a1.id)
    assert t1.action_id == a1.id
    assert t1.args == a1.args
    assert t1.args_hash == a1.args_hash
    assert t1.idempotency_key == a1.idempotency_key
    assert _fetch_run_events(engine, r1)[-1]["type"] == "action.execution_started"

    # 2. executing -> executing (retry)
    t1_retry = start_execution(engine, l1, a1.id)
    assert t1_retry == t1
    assert _fetch_run_events(engine, r1)[-1]["payload"]["retry"] is True

    # 3. unknown -> executing (retry)
    finish_execution(engine, l1, a1.id, "unknown", None)
    t1_from_unknown = start_execution(engine, l1, a1.id)
    assert t1_from_unknown == t1
    assert _fetch_run_events(engine, r1)[-1]["payload"]["from_status"] == "unknown"
    assert _fetch_run_events(engine, r1)[-1]["payload"]["retry"] is True

    # 4. approved with matching approved approvals row -> executing
    o2 = _create_order(engine, cid, price_cents=5001)
    _, r2 = _create_ticket_and_run(engine, cid)
    l2 = acquire(engine, r2, "w", ttl=30)
    assert l2 is not None
    a2 = save_action(engine, l2, "refund", order_id=o2, amount_cents=5001)
    assert a2.status == "awaiting_approval"
    with engine.begin() as conn:
        conn.execute(text("UPDATE actions SET status = 'approved' WHERE id = :id"), {"id": a2.id})
    _insert_approval(engine, action_id=a2.id, args_hash=a2.args_hash, decision="approved")
    t2 = start_execution(engine, l2, a2.id)
    assert t2.action_id == a2.id
    assert t2.idempotency_key == a2.idempotency_key
    assert _fetch_run_events(engine, r2)[-1]["payload"]["from_status"] == "approved"


@pytest.mark.parametrize(
    ("status", "is_auto", "approval_decision"),
    [
        ("proposed", False, None),
        ("awaiting_approval", False, None),
        ("approved", False, None),
        ("approved", False, "rejected"),
        ("succeeded", True, None),
        ("rejected", False, None),
        ("failed", True, None),
    ],
)
def test_start_execution_forbidden_transitions(
    engine: Engine,
    status: str,
    is_auto: bool,
    approval_decision: str | None,
) -> None:
    cid = _create_customer(engine)
    price = 5001 if not is_auto else 2000
    oid = _create_order(engine, cid, price_cents=price)
    _, rid = _create_ticket_and_run(engine, cid)
    lease = acquire(engine, rid, "w", ttl=30)
    assert lease is not None
    aid = _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        order_price_cents=price,
        amount_cents=price,
        is_auto=is_auto,
        status=status,
    )
    if approval_decision is not None:
        _insert_approval(engine, action_id=aid, args_hash=f"hash-{aid}", decision=approval_decision)

    before = _snapshot_run(engine, rid)
    with pytest.raises(InvalidActionTransition):
        start_execution(engine, lease, aid)
    assert _snapshot_run(engine, rid) == before


def test_start_and_finish_execution_check_ownership_and_existence(engine: Engine) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, r1 = _create_ticket_and_run(engine, cid)
    _, r2 = _create_ticket_and_run(engine, cid)
    l1 = acquire(engine, r1, "w1", ttl=30)
    l2 = acquire(engine, r2, "w2", ttl=30)
    assert l1 is not None and l2 is not None

    action = save_action(engine, l1, "refund", order_id=oid, amount_cents=2000)
    with pytest.raises(InvalidActionTransition):
        start_execution(engine, l2, action.id)

    start_execution(engine, l1, action.id)
    with pytest.raises(InvalidActionTransition):
        finish_execution(engine, l2, action.id, "succeeded", {"ok": True})

    with pytest.raises(ActionNotFound):
        start_execution(engine, l1, uuid.uuid4())
    with pytest.raises(ActionNotFound):
        finish_execution(engine, l1, uuid.uuid4(), "succeeded", {"ok": True})


@pytest.mark.parametrize(
    ("outcome", "result"),
    [
        ("succeeded", {"id": "op_123"}),
        ("failed", {"error": "declined"}),
        ("unknown", None),
    ],
)
def test_finish_execution_allowed_outcomes(
    engine: Engine,
    outcome: str,
    result: dict[str, Any] | None,
) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    lease = acquire(engine, rid, "w", ttl=30)
    assert lease is not None
    action = save_action(engine, lease, "refund", order_id=oid, amount_cents=2000)
    start_execution(engine, lease, action.id)

    finished = finish_execution(engine, lease, action.id, outcome, result)
    assert finished.status == outcome
    assert finished.result == result
    event = _fetch_run_events(engine, rid)[-1]
    assert event["type"] == "action.execution_finished"
    assert event["payload"]["to_status"] == outcome
    assert event["payload"]["result"] == result


@pytest.mark.parametrize(
    "start_status",
    ["proposed", "awaiting_approval", "approved", "succeeded", "rejected", "failed", "unknown"],
)
def test_finish_execution_forbidden_from_non_executing(
    engine: Engine,
    start_status: str,
) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    lease = acquire(engine, rid, "w", ttl=30)
    assert lease is not None
    aid = _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        order_price_cents=2000,
        amount_cents=2000,
        is_auto=start_status not in ("awaiting_approval", "approved"),
        status=start_status,
    )

    before = _snapshot_run(engine, rid)
    with pytest.raises(InvalidActionTransition):
        finish_execution(engine, lease, aid, "succeeded", {"id": "op_1"})
    assert _snapshot_run(engine, rid) == before


@pytest.mark.parametrize(
    "bad_outcome",
    ["proposed", "awaiting_approval", "approved", "executing", "rejected", "cancelled"],
)
def test_finish_execution_rejects_invalid_outcome(engine: Engine, bad_outcome: str) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    lease = acquire(engine, rid, "w", ttl=30)
    assert lease is not None
    action = save_action(engine, lease, "refund", order_id=oid, amount_cents=2000)
    start_execution(engine, lease, action.id)

    before = _snapshot_run(engine, rid)
    with pytest.raises(InvalidActionTransition):
        finish_execution(engine, lease, action.id, bad_outcome, None)
    assert _snapshot_run(engine, rid) == before


# --- migration 0003 database rules via direct SQL ---


@pytest.mark.parametrize("action_type", ["refund", "replacement", "email"])
def test_db_rule_uq_actions_run_id_type(engine: Engine, action_type: str) -> None:
    cid = _create_customer(engine)
    o1 = _create_order(engine, cid, price_cents=2000)
    o2 = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    amount = 2000 if action_type == "refund" else None
    price = None if action_type == "email" else 2000
    first_oid = None if action_type == "email" else o1
    second_oid = None if action_type == "email" else o2

    _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=first_oid,
        order_price_cents=price,
        amount_cents=amount,
        action_type=action_type,
    )
    with pytest.raises(IntegrityError) as exc_info:
        _insert_raw_action(
            engine,
            run_id=rid,
            customer_id=cid,
            order_id=second_oid,
            order_price_cents=price,
            amount_cents=amount,
            action_type=action_type,
        )
    assert isinstance(exc_info.value.orig, psycopg.errors.UniqueViolation)
    assert exc_info.value.orig.diag.constraint_name == "uq_actions_run_id_type"


@pytest.mark.parametrize(
    "forbidden_next",
    ["proposed", "awaiting_approval", "approved", "rejected", "failed"],
)
def test_db_rule_unknown_cannot_transition_to_forbidden_status(
    engine: Engine,
    forbidden_next: str,
) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    aid = _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        order_price_cents=2000,
        amount_cents=2000,
        status="unknown",
    )
    with pytest.raises(DBAPIError) as exc_info:
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE actions SET status = :status WHERE id = :id"),
                {"status": forbidden_next, "id": aid},
            )
    assert isinstance(exc_info.value.orig, psycopg.errors.RaiseException)
    assert "trg_actions_final_status" in str(exc_info.value.orig)


@pytest.mark.parametrize("allowed_next", ["unknown", "executing", "succeeded"])
def test_db_rule_unknown_allows_valid_transitions(engine: Engine, allowed_next: str) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    aid = _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        order_price_cents=2000,
        amount_cents=2000,
        status="unknown",
    )
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE actions SET status = :status, updated_at = clock_timestamp() WHERE id = :id"
            ),
            {"status": allowed_next, "id": aid},
        )


@pytest.mark.parametrize("forbidden_next", ["proposed", "awaiting_approval", "approved"])
def test_db_rule_executing_cannot_return_to_earlier_status(
    engine: Engine,
    forbidden_next: str,
) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    aid = _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        order_price_cents=2000,
        amount_cents=2000,
        status="executing",
    )
    with pytest.raises(DBAPIError) as exc_info:
        with engine.begin() as conn:
            conn.execute(
                text("UPDATE actions SET status = :status WHERE id = :id"),
                {"status": forbidden_next, "id": aid},
            )
    assert isinstance(exc_info.value.orig, psycopg.errors.RaiseException)
    assert "trg_actions_final_status" in str(exc_info.value.orig)


@pytest.mark.parametrize("allowed_next", ["executing", "succeeded", "failed", "unknown"])
def test_db_rule_executing_allows_valid_transitions(engine: Engine, allowed_next: str) -> None:
    cid = _create_customer(engine)
    oid = _create_order(engine, cid, price_cents=2000)
    _, rid = _create_ticket_and_run(engine, cid)
    aid = _insert_raw_action(
        engine,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        order_price_cents=2000,
        amount_cents=2000,
        status="executing",
    )
    with engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE actions SET status = :status, updated_at = clock_timestamp() WHERE id = :id"
            ),
            {"status": allowed_next, "id": aid},
        )
