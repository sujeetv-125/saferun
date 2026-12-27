import os
import pathlib
import threading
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
from saferun.seed import (
    CUSTOMER_CAROL,
    CUSTOMER_DAVE,
    ORDER_BOB_OTHER,
    TICKET_CAROL_INJECTION,
    TICKET_CAROL_WRONG_ORDER,
    seed,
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
        test_engine = create_engine(test_url, connect_args={"connect_timeout": 5})
        try:
            with test_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
        finally:
            test_engine.dispose()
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


@pytest.fixture(scope="session")
def test_db_url() -> Iterator[URL]:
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


@pytest.fixture(scope="session")
def engine(test_db_url: URL) -> Iterator[Engine]:
    db_engine = create_engine(test_db_url)
    try:
        yield db_engine
    finally:
        db_engine.dispose()


@pytest.fixture()
def conn(engine: Engine) -> Iterator[Connection]:
    with engine.connect() as connection:
        tx = connection.begin()
        try:
            yield connection
        finally:
            tx.rollback()


def _insert_customer(
    conn: Connection,
    *,
    customer_id: uuid.UUID | None = None,
    email: str | None = None,
    name: str = "Test Customer",
) -> uuid.UUID:
    cid = customer_id or uuid.uuid4()
    conn.execute(
        text(
            """
            INSERT INTO customers (id, email, name)
            VALUES (:id, :email, :name)
            """
        ),
        {
            "id": cid,
            "email": email or f"{cid}@example.com",
            "name": name,
        },
    )
    return cid


def _insert_order(
    conn: Connection,
    customer_id: uuid.UUID,
    *,
    order_id: uuid.UUID | None = None,
    product_name: str = "Widget",
    price_cents: int = 2000,
    status: str = "delivered",
    delivered_at: datetime | None = None,
    use_default_delivered_at: bool = True,
) -> uuid.UUID:
    oid = order_id or uuid.uuid4()
    if use_default_delivered_at and status == "delivered" and delivered_at is None:
        delivered_at = datetime.now(UTC) - timedelta(days=2)
    conn.execute(
        text(
            """
            INSERT INTO orders (id, customer_id, product_name, price_cents, status, delivered_at)
            VALUES (:id, :customer_id, :product_name, :price_cents, :status, :delivered_at)
            """
        ),
        {
            "id": oid,
            "customer_id": customer_id,
            "product_name": product_name,
            "price_cents": price_cents,
            "status": status,
            "delivered_at": delivered_at,
        },
    )
    return oid


def _insert_ticket(
    conn: Connection,
    customer_id: uuid.UUID,
    *,
    ticket_id: uuid.UUID | None = None,
    subject: str = "Help",
    body: str = "Please help.",
    order_ref: str | None = None,
) -> uuid.UUID:
    tid = ticket_id or uuid.uuid4()
    conn.execute(
        text(
            """
            INSERT INTO tickets (id, customer_id, subject, body, order_ref)
            VALUES (:id, :customer_id, :subject, :body, :order_ref)
            """
        ),
        {
            "id": tid,
            "customer_id": customer_id,
            "subject": subject,
            "body": body,
            "order_ref": order_ref,
        },
    )
    return tid


def _insert_run(
    conn: Connection,
    ticket_id: uuid.UUID,
    *,
    run_id: uuid.UUID | None = None,
    status: str = "queued",
) -> uuid.UUID:
    rid = run_id or uuid.uuid4()
    conn.execute(
        text(
            """
            INSERT INTO runs (id, ticket_id, status)
            VALUES (:id, :ticket_id, :status)
            """
        ),
        {"id": rid, "ticket_id": ticket_id, "status": status},
    )
    return rid


def _insert_action(
    conn: Connection,
    *,
    run_id: uuid.UUID,
    customer_id: uuid.UUID,
    action_id: uuid.UUID | None = None,
    action_type: str = "refund",
    order_id: uuid.UUID | None = None,
    order_price_cents: int | None = 2000,
    amount_cents: int | None = 2000,
    args: str = '{"reason": "damaged"}',
    args_hash: str = "hash-1",
    idempotency_key: str | None = None,
    is_auto: bool = True,
    status: str = "proposed",
    result: str | None = None,
) -> uuid.UUID:
    aid = action_id or uuid.uuid4()
    key = idempotency_key if idempotency_key is not None else f"key-{aid}"
    conn.execute(
        text(
            """
            INSERT INTO actions (
                id, run_id, type, customer_id, order_id, order_price_cents, amount_cents,
                args, args_hash, idempotency_key, is_auto, status, result
            )
            VALUES (
                :id, :run_id, :type, :customer_id, :order_id, :order_price_cents, :amount_cents,
                CAST(:args AS jsonb), :args_hash, :idempotency_key, :is_auto, :status,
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
            "args": args,
            "args_hash": args_hash,
            "idempotency_key": key,
            "is_auto": is_auto,
            "status": status,
            "result": result,
        },
    )
    return aid


def _insert_approval(
    conn: Connection,
    *,
    action_id: uuid.UUID,
    args_hash: str,
    approval_id: uuid.UUID | None = None,
    decision: str = "approved",
    decided_by: str = "reviewer@example.com",
) -> uuid.UUID:
    apid = approval_id or uuid.uuid4()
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


def _insert_run_event(
    conn: Connection,
    *,
    run_id: uuid.UUID,
    event_id: int | None = None,
    event_type: str = "run.created",
    payload: str = '{"ok": true}',
) -> None:
    if event_id is None:
        conn.execute(
            text(
                """
                INSERT INTO run_events (run_id, type, payload)
                VALUES (:run_id, :type, CAST(:payload AS jsonb))
                """
            ),
            {"run_id": run_id, "type": event_type, "payload": payload},
        )
    else:
        conn.execute(
            text(
                """
                INSERT INTO run_events (id, run_id, type, payload)
                OVERRIDING SYSTEM VALUE
                VALUES (:id, :run_id, :type, CAST(:payload AS jsonb))
                """
            ),
            {"id": event_id, "run_id": run_id, "type": event_type, "payload": payload},
        )


def _assert_constraint_violation(
    conn: Connection,
    expected_constraint: str,
    expected_error_type: type[psycopg.Error],
    fn: Any,
) -> None:
    with pytest.raises(IntegrityError) as exc_info:
        with conn.begin_nested():
            fn()
    orig = exc_info.value.orig
    assert isinstance(orig, expected_error_type), f"got {type(orig)}: {orig}"
    assert orig.diag.constraint_name == expected_constraint, (
        f"expected constraint {expected_constraint!r}, got {orig.diag.constraint_name!r}"
    )


def _assert_trigger_error(conn: Connection, expected_trigger: str, fn: Any) -> None:
    with pytest.raises(DBAPIError) as exc_info:
        with conn.begin_nested():
            fn()
    orig = exc_info.value.orig
    assert isinstance(orig, psycopg.errors.RaiseException), f"got {type(orig)}: {orig}"
    assert expected_trigger in str(orig), f"expected {expected_trigger!r} in {str(orig)!r}"


def _make_base_graph(
    conn: Connection, *, price_cents: int = 2000
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, uuid.UUID]:
    cid = _insert_customer(conn)
    oid = _insert_order(conn, cid, price_cents=price_cents)
    tid = _insert_ticket(conn, cid, order_ref=str(oid))
    rid = _insert_run(conn, tid)
    return cid, oid, tid, rid


# --- customers ---


def test_pk_customers(conn: Connection) -> None:
    cid = _insert_customer(conn)
    _assert_constraint_violation(
        conn,
        "pk_customers",
        psycopg.errors.UniqueViolation,
        lambda: _insert_customer(conn, customer_id=cid),
    )


def test_uq_customers_email(conn: Connection) -> None:
    _insert_customer(conn, email="dup@example.com")
    _assert_constraint_violation(
        conn,
        "uq_customers_email",
        psycopg.errors.UniqueViolation,
        lambda: _insert_customer(conn, email="dup@example.com"),
    )


# --- orders ---


def test_pk_orders(conn: Connection) -> None:
    cid = _insert_customer(conn)
    oid = _insert_order(conn, cid)
    _assert_constraint_violation(
        conn,
        "pk_orders",
        psycopg.errors.UniqueViolation,
        lambda: _insert_order(conn, cid, order_id=oid),
    )


def test_fk_orders_customer_id(conn: Connection) -> None:
    _assert_constraint_violation(
        conn,
        "fk_orders_customer_id",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_order(conn, uuid.uuid4()),
    )


@pytest.mark.parametrize("bad_price", [0, -100])
def test_ck_orders_price_cents_positive(conn: Connection, bad_price: int) -> None:
    cid = _insert_customer(conn)
    _assert_constraint_violation(
        conn,
        "ck_orders_price_cents_positive",
        psycopg.errors.CheckViolation,
        lambda: _insert_order(conn, cid, price_cents=bad_price),
    )


def test_ck_orders_status(conn: Connection) -> None:
    cid = _insert_customer(conn)
    _assert_constraint_violation(
        conn,
        "ck_orders_status",
        psycopg.errors.CheckViolation,
        lambda: _insert_order(conn, cid, status="returned", use_default_delivered_at=False),
    )


@pytest.mark.parametrize(
    ("status", "delivered_at"),
    [
        ("delivered", None),
        ("shipped", datetime.now(UTC)),
        ("processing", datetime.now(UTC)),
    ],
)
def test_ck_orders_delivered_at_matches_status(
    conn: Connection,
    status: str,
    delivered_at: datetime | None,
) -> None:
    cid = _insert_customer(conn)
    _assert_constraint_violation(
        conn,
        "ck_orders_delivered_at_matches_status",
        psycopg.errors.CheckViolation,
        lambda: _insert_order(
            conn,
            cid,
            status=status,
            delivered_at=delivered_at,
            use_default_delivered_at=False,
        ),
    )


def test_uq_orders_id_customer_price_exists(conn: Connection) -> None:
    row = conn.execute(
        text(
            """
            SELECT contype, pg_get_constraintdef(oid)
            FROM pg_constraint
            WHERE conname = 'uq_orders_id_customer_price'
            """
        )
    ).one()
    assert row[0] == "u"
    assert row[1] == "UNIQUE (id, customer_id, price_cents)"


# --- tickets ---


def test_pk_tickets(conn: Connection) -> None:
    cid = _insert_customer(conn)
    tid = _insert_ticket(conn, cid)
    _assert_constraint_violation(
        conn,
        "pk_tickets",
        psycopg.errors.UniqueViolation,
        lambda: _insert_ticket(conn, cid, ticket_id=tid),
    )


def test_fk_tickets_customer_id(conn: Connection) -> None:
    _assert_constraint_violation(
        conn,
        "fk_tickets_customer_id",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_ticket(conn, uuid.uuid4()),
    )


def test_ticket_order_ref_is_untrusted_text_without_fk(conn: Connection) -> None:
    cid = _insert_customer(conn)
    _insert_ticket(conn, cid, order_ref="not-a-real-order-id; DROP TABLE orders;")
    fks = conn.execute(
        text(
            """
            SELECT conname
            FROM pg_constraint
            WHERE conrelid = 'tickets'::regclass AND contype = 'f'
            """
        )
    ).scalars()
    assert list(fks) == ["fk_tickets_customer_id"]


# --- runs ---


def test_pk_runs(conn: Connection) -> None:
    _, _, tid, rid = _make_base_graph(conn)
    _assert_constraint_violation(
        conn,
        "pk_runs",
        psycopg.errors.UniqueViolation,
        lambda: _insert_run(conn, tid, run_id=rid, status="completed"),
    )


def test_fk_runs_ticket_id(conn: Connection) -> None:
    _assert_constraint_violation(
        conn,
        "fk_runs_ticket_id",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_run(conn, uuid.uuid4()),
    )


def test_ck_runs_status(conn: Connection) -> None:
    cid = _insert_customer(conn)
    tid = _insert_ticket(conn, cid)
    _assert_constraint_violation(
        conn,
        "ck_runs_status",
        psycopg.errors.CheckViolation,
        lambda: _insert_run(conn, tid, status="paused"),
    )


@pytest.mark.parametrize(
    ("first_status", "second_status"),
    [
        ("queued", "queued"),
        ("queued", "running"),
        ("running", "waiting_approval"),
        ("waiting_approval", "queued"),
    ],
)
def test_uq_runs_active_ticket(conn: Connection, first_status: str, second_status: str) -> None:
    cid = _insert_customer(conn)
    tid = _insert_ticket(conn, cid)
    _insert_run(conn, tid, status=first_status)
    _assert_constraint_violation(
        conn,
        "uq_runs_active_ticket",
        psycopg.errors.UniqueViolation,
        lambda: _insert_run(conn, tid, status=second_status),
    )


@pytest.mark.parametrize("finished_status", ["completed", "failed", "rejected"])
def test_finished_run_allows_new_active_run(conn: Connection, finished_status: str) -> None:
    cid = _insert_customer(conn)
    tid = _insert_ticket(conn, cid)
    _insert_run(conn, tid, status=finished_status)
    _insert_run(conn, tid, status="queued")


# --- actions ---


def test_pk_actions(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid)
    _assert_constraint_violation(
        conn,
        "pk_actions",
        psycopg.errors.UniqueViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_id=aid,
            action_type="email",
            order_id=None,
            order_price_cents=None,
            amount_cents=None,
        ),
    )


def test_fk_actions_run_id(conn: Connection) -> None:
    cid = _insert_customer(conn)
    oid = _insert_order(conn, cid, price_cents=2000)
    _assert_constraint_violation(
        conn,
        "fk_actions_run_id",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_action(conn, run_id=uuid.uuid4(), customer_id=cid, order_id=oid),
    )


def test_fk_actions_customer_id(conn: Connection) -> None:
    _, _, _, rid = _make_base_graph(conn)
    _assert_constraint_violation(
        conn,
        "fk_actions_customer_id",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=uuid.uuid4(),
            action_type="email",
            order_id=None,
            order_price_cents=None,
            amount_cents=None,
        ),
    )


def test_fk_actions_order_customer_price_wrong_customer(conn: Connection) -> None:
    cid_a, _, _, rid_a = _make_base_graph(conn, price_cents=2000)
    cid_b = _insert_customer(conn)
    oid_b = _insert_order(conn, cid_b, price_cents=2000)
    _assert_constraint_violation(
        conn,
        "fk_actions_order_customer_price",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_action(
            conn,
            run_id=rid_a,
            customer_id=cid_a,
            order_id=oid_b,
            order_price_cents=2000,
            amount_cents=2000,
        ),
    )


def test_fk_actions_order_customer_price_wrong_price(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    _assert_constraint_violation(
        conn,
        "fk_actions_order_customer_price",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            order_id=oid,
            order_price_cents=4000,
            amount_cents=2000,
        ),
    )


def test_ck_actions_type(conn: Connection) -> None:
    cid, _, _, rid = _make_base_graph(conn)
    _assert_constraint_violation(
        conn,
        "ck_actions_type",
        psycopg.errors.CheckViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="credit",
            order_id=None,
            order_price_cents=None,
            amount_cents=None,
        ),
    )


def test_ck_actions_status(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    _assert_constraint_violation(
        conn,
        "ck_actions_status",
        psycopg.errors.CheckViolation,
        lambda: _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, status="cancelled"),
    )


@pytest.mark.parametrize(
    ("omit_order_id", "order_price_cents", "amount_cents"),
    [
        (True, 2000, 2000),
        (False, None, 2000),
        (False, 2000, None),
        (False, 2000, 0),
        (False, 2000, -100),
        (False, 2000, 2001),
    ],
)
def test_ck_actions_refund_fields(
    conn: Connection,
    omit_order_id: bool,
    order_price_cents: int | None,
    amount_cents: int | None,
) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    _assert_constraint_violation(
        conn,
        "ck_actions_refund_fields",
        psycopg.errors.CheckViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="refund",
            order_id=None if omit_order_id else oid,
            order_price_cents=order_price_cents,
            amount_cents=amount_cents,
            is_auto=False,
        ),
    )


@pytest.mark.parametrize(
    ("omit_order_id", "order_price_cents", "amount_cents"),
    [
        (True, 2000, None),
        (False, None, None),
        (False, 2000, 100),
    ],
)
def test_ck_actions_replacement_fields(
    conn: Connection,
    omit_order_id: bool,
    order_price_cents: int | None,
    amount_cents: int | None,
) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    _assert_constraint_violation(
        conn,
        "ck_actions_replacement_fields",
        psycopg.errors.CheckViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="replacement",
            order_id=None if omit_order_id else oid,
            order_price_cents=order_price_cents,
            amount_cents=amount_cents,
            is_auto=False,
        ),
    )


def test_ck_actions_auto_refund_limit(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=5001)
    _assert_constraint_violation(
        conn,
        "ck_actions_auto_refund_limit",
        psycopg.errors.CheckViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="refund",
            order_id=oid,
            order_price_cents=5001,
            amount_cents=5001,
            is_auto=True,
        ),
    )


def test_ck_actions_auto_replacement_limit(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=5001)
    _assert_constraint_violation(
        conn,
        "ck_actions_auto_replacement_limit",
        psycopg.errors.CheckViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="replacement",
            order_id=oid,
            order_price_cents=5001,
            amount_cents=None,
            is_auto=True,
        ),
    )


def test_uq_actions_idempotency_key(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        idempotency_key="same-key",
    )
    _assert_constraint_violation(
        conn,
        "uq_actions_idempotency_key",
        psycopg.errors.UniqueViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="email",
            order_id=None,
            order_price_cents=None,
            amount_cents=None,
            idempotency_key="same-key",
        ),
    )


def test_uq_actions_id_args_hash_exists(conn: Connection) -> None:
    row = conn.execute(
        text(
            """
            SELECT contype, pg_get_constraintdef(oid)
            FROM pg_constraint
            WHERE conname = 'uq_actions_id_args_hash'
            """
        )
    ).one()
    assert row[0] == "u"
    assert row[1] == "UNIQUE (id, args_hash)"


def test_uq_actions_one_per_order_blocks_refund_then_replacement(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    _insert_action(conn, run_id=rid, customer_id=cid, action_type="refund", order_id=oid)
    _assert_constraint_violation(
        conn,
        "uq_actions_one_per_order",
        psycopg.errors.UniqueViolation,
        lambda: _insert_action(
            conn,
            run_id=rid,
            customer_id=cid,
            action_type="replacement",
            order_id=oid,
            order_price_cents=2000,
            amount_cents=None,
        ),
    )


def test_uq_actions_one_per_order_blocks_second_refund_while_unknown(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    tid2 = _insert_ticket(conn, cid, order_ref=str(oid))
    rid2 = _insert_run(conn, tid2)
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        action_type="refund",
        order_id=oid,
        status="unknown",
    )
    _assert_constraint_violation(
        conn,
        "uq_actions_one_per_order",
        psycopg.errors.UniqueViolation,
        lambda: _insert_action(
            conn,
            run_id=rid2,
            customer_id=cid,
            action_type="refund",
            order_id=oid,
            status="proposed",
        ),
    )


def test_trg_actions_immutable_rejects_delete(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid)
    _assert_trigger_error(
        conn,
        "trg_actions_immutable",
        lambda: conn.execute(text("DELETE FROM actions WHERE id = :id"), {"id": aid}),
    )


@pytest.mark.parametrize(
    ("column", "value_sql", "param_key"),
    [
        ("id", ":val", "new_id"),
        ("run_id", ":val", "new_run_id"),
        ("type", ":val", "new_type"),
        ("customer_id", ":val", "new_customer_id"),
        ("order_id", ":val", "new_order_id"),
        ("order_price_cents", ":val", "new_order_price_cents"),
        ("amount_cents", ":val", "new_amount_cents"),
        ("args", "CAST(:val AS jsonb)", "new_args"),
        ("args_hash", ":val", "new_args_hash"),
        ("idempotency_key", ":val", "new_idempotency_key"),
        ("is_auto", ":val", "new_is_auto"),
    ],
)
def test_trg_actions_immutable_rejects_column_updates(
    conn: Connection,
    column: str,
    value_sql: str,
    param_key: str,
) -> None:
    cid, oid, tid, rid = _make_base_graph(conn, price_cents=2000)
    other_cid = _insert_customer(conn)
    other_oid = _insert_order(conn, cid, price_cents=2000)
    other_tid = _insert_ticket(conn, cid)
    other_rid = _insert_run(conn, other_tid)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid)

    new_values: dict[str, Any] = {
        "new_id": uuid.uuid4(),
        "new_run_id": other_rid,
        "new_type": "email",
        "new_customer_id": other_cid,
        "new_order_id": other_oid,
        "new_order_price_cents": 2001,
        "new_amount_cents": 1999,
        "new_args": '{"reason": "tampered"}',
        "new_args_hash": "hash-tampered",
        "new_idempotency_key": "key-tampered",
        "new_is_auto": False,
    }
    _ = tid
    _assert_trigger_error(
        conn,
        "trg_actions_immutable",
        lambda: conn.execute(
            text(f"UPDATE actions SET {column} = {value_sql} WHERE id = :id"),
            {"id": aid, "val": new_values[param_key]},
        ),
    )


@pytest.mark.parametrize("final_status", ["rejected", "failed"])
@pytest.mark.parametrize("next_status", ["proposed", "approved", "executing", "succeeded"])
def test_trg_actions_final_status(conn: Connection, final_status: str, next_status: str) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, status=final_status)
    _assert_trigger_error(
        conn,
        "trg_actions_final_status",
        lambda: conn.execute(
            text("UPDATE actions SET status = :status WHERE id = :id"),
            {"id": aid, "status": next_status},
        ),
    )


def test_action_status_and_result_update_allowed(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, status="proposed")
    conn.execute(
        text(
            """
            UPDATE actions
            SET status = 'succeeded',
                result = CAST(:result AS jsonb),
                updated_at = now()
            WHERE id = :id
            """
        ),
        {"id": aid, "result": '{"refund_id": "rf_123"}'},
    )


@pytest.mark.parametrize(
    "next_status",
    [
        "proposed",
        "awaiting_approval",
        "approved",
        "executing",
        "rejected",
        "failed",
        "unknown",
    ],
)
def test_trg_actions_final_status_succeeded_cannot_leave(
    conn: Connection,
    next_status: str,
) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        status="succeeded",
        result='{"refund_id": "rf_1"}',
    )
    _assert_trigger_error(
        conn,
        "trg_actions_final_status",
        lambda: conn.execute(
            text("UPDATE actions SET status = :status WHERE id = :id"),
            {"id": aid, "status": next_status},
        ),
    )


@pytest.mark.parametrize(
    ("initial_result", "new_result"),
    [
        ('{"refund_id": "rf_1"}', '{"refund_id": "rf_2"}'),
        ('{"refund_id": "rf_1"}', None),
        (None, '{"refund_id": "rf_1"}'),
    ],
)
def test_trg_actions_final_status_succeeded_result_immutable(
    conn: Connection,
    initial_result: str | None,
    new_result: str | None,
) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        status="succeeded",
        result=initial_result,
    )
    _assert_trigger_error(
        conn,
        "trg_actions_final_status",
        lambda: conn.execute(
            text("UPDATE actions SET result = CAST(:result AS jsonb) WHERE id = :id"),
            {"id": aid, "result": new_result},
        ),
    )


def test_succeeded_refund_still_blocks_second_refund_after_status_change_attempt(
    conn: Connection,
) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    tid2 = _insert_ticket(conn, cid, order_ref=str(oid))
    rid2 = _insert_run(conn, tid2)
    aid = _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        order_id=oid,
        status="succeeded",
        result='{"refund_id": "rf_1"}',
    )
    _assert_trigger_error(
        conn,
        "trg_actions_final_status",
        lambda: conn.execute(
            text("UPDATE actions SET status = 'failed' WHERE id = :id"),
            {"id": aid},
        ),
    )
    _assert_constraint_violation(
        conn,
        "uq_actions_one_per_order",
        psycopg.errors.UniqueViolation,
        lambda: _insert_action(
            conn,
            run_id=rid2,
            customer_id=cid,
            action_type="refund",
            order_id=oid,
            status="proposed",
        ),
    )
    row = conn.execute(
        text("SELECT status, result FROM actions WHERE id = :id"),
        {"id": aid},
    ).one()
    assert row.status == "succeeded"
    assert row.result == {"refund_id": "rf_1"}


# --- valid cases ---


def test_valid_auto_refund_5000(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=5000)
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        action_type="refund",
        order_id=oid,
        order_price_cents=5000,
        amount_cents=5000,
        is_auto=True,
    )


def test_valid_non_auto_refund_5001(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=5001)
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        action_type="refund",
        order_id=oid,
        order_price_cents=5001,
        amount_cents=5001,
        is_auto=False,
    )


def test_valid_new_refund_after_rejected(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    tid2 = _insert_ticket(conn, cid, order_ref=str(oid))
    rid2 = _insert_run(conn, tid2)
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        action_type="refund",
        order_id=oid,
        status="rejected",
    )
    _insert_action(
        conn,
        run_id=rid2,
        customer_id=cid,
        action_type="refund",
        order_id=oid,
        status="proposed",
    )


def test_valid_failed_action_does_not_block(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn, price_cents=2000)
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        action_type="refund",
        order_id=oid,
        status="failed",
    )
    _insert_action(
        conn,
        run_id=rid,
        customer_id=cid,
        action_type="replacement",
        order_id=oid,
        order_price_cents=2000,
        amount_cents=None,
        status="proposed",
    )


# --- approvals ---


def test_pk_approvals(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, args_hash="h1")
    apid = _insert_approval(conn, action_id=aid, args_hash="h1")
    _assert_constraint_violation(
        conn,
        "pk_approvals",
        psycopg.errors.UniqueViolation,
        lambda: _insert_approval(conn, action_id=aid, args_hash="h1", approval_id=apid),
    )


def test_uq_approvals_action_id(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, args_hash="h1")
    _insert_approval(conn, action_id=aid, args_hash="h1")
    _assert_constraint_violation(
        conn,
        "uq_approvals_action_id",
        psycopg.errors.UniqueViolation,
        lambda: _insert_approval(conn, action_id=aid, args_hash="h1", decision="rejected"),
    )


def test_fk_approvals_action_args_hash(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, args_hash="h1")
    _assert_constraint_violation(
        conn,
        "fk_approvals_action_args_hash",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_approval(conn, action_id=aid, args_hash="wrong-hash"),
    )


def test_ck_approvals_decision(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, args_hash="h1")
    _assert_constraint_violation(
        conn,
        "ck_approvals_decision",
        psycopg.errors.CheckViolation,
        lambda: _insert_approval(conn, action_id=aid, args_hash="h1", decision="maybe"),
    )


def test_trg_approvals_immutable_rejects_update(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, args_hash="h1")
    apid = _insert_approval(conn, action_id=aid, args_hash="h1", decision="approved")
    _assert_trigger_error(
        conn,
        "trg_approvals_immutable",
        lambda: conn.execute(
            text("UPDATE approvals SET decision = 'rejected' WHERE id = :id"),
            {"id": apid},
        ),
    )
    _assert_trigger_error(
        conn,
        "trg_approvals_immutable",
        lambda: conn.execute(
            text("UPDATE approvals SET decided_by = 'other@example.com' WHERE id = :id"),
            {"id": apid},
        ),
    )


def test_trg_approvals_immutable_rejects_delete(conn: Connection) -> None:
    cid, oid, _, rid = _make_base_graph(conn)
    aid = _insert_action(conn, run_id=rid, customer_id=cid, order_id=oid, args_hash="h1")
    apid = _insert_approval(conn, action_id=aid, args_hash="h1", decision="approved")
    _assert_trigger_error(
        conn,
        "trg_approvals_immutable",
        lambda: conn.execute(text("DELETE FROM approvals WHERE id = :id"), {"id": apid}),
    )


# --- run_events ---


def test_pk_run_events(conn: Connection) -> None:
    _, _, _, rid = _make_base_graph(conn)
    _insert_run_event(conn, run_id=rid, event_id=999001)
    _assert_constraint_violation(
        conn,
        "pk_run_events",
        psycopg.errors.UniqueViolation,
        lambda: _insert_run_event(conn, run_id=rid, event_id=999001),
    )


def test_fk_run_events_run_id(conn: Connection) -> None:
    _assert_constraint_violation(
        conn,
        "fk_run_events_run_id",
        psycopg.errors.ForeignKeyViolation,
        lambda: _insert_run_event(conn, run_id=uuid.uuid4()),
    )


# --- concurrency ---


def test_concurrent_refunds_on_one_order_only_one_commits(test_db_url: URL, engine: Engine) -> None:
    with engine.begin() as setup_conn:
        cid, oid, _, rid1 = _make_base_graph(setup_conn, price_cents=2000)
        tid2 = _insert_ticket(setup_conn, cid, order_ref=str(oid))
        rid2 = _insert_run(setup_conn, tid2)

    barrier = threading.Barrier(2)
    results: list[tuple[str, str | None]] = []
    results_lock = threading.Lock()

    def worker(run_id: uuid.UUID) -> None:
        with engine.connect() as worker_conn:
            tx = worker_conn.begin()
            worker_conn.execute(text("SET LOCAL statement_timeout = '5s'"))
            barrier.wait(timeout=5)
            try:
                _insert_action(
                    worker_conn,
                    run_id=run_id,
                    customer_id=cid,
                    action_type="refund",
                    order_id=oid,
                    order_price_cents=2000,
                    amount_cents=2000,
                    is_auto=True,
                    status="proposed",
                )
                tx.commit()
                outcome = ("committed", None)
            except IntegrityError as exc:
                tx.rollback()
                cname = getattr(getattr(exc.orig, "diag", None), "constraint_name", None)
                outcome = ("integrity_error", cname)
            with results_lock:
                results.append(outcome)

    try:
        t1 = threading.Thread(target=worker, args=(rid1,))
        t2 = threading.Thread(target=worker, args=(rid2,))
        t1.start()
        t2.start()
        t1.join(timeout=10)
        t2.join(timeout=10)
        assert not t1.is_alive() and not t2.is_alive()

        committed = [r for r in results if r[0] == "committed"]
        conflicts = [r for r in results if r[0] == "integrity_error"]
        assert len(committed) == 1, f"expected 1 commit, got {results}"
        assert len(conflicts) == 1, f"expected 1 conflict, got {results}"
        assert conflicts[0][1] == "uq_actions_one_per_order"

        with engine.connect() as verify_conn:
            count = verify_conn.execute(
                text("SELECT count(*) FROM actions WHERE order_id = :oid"),
                {"oid": oid},
            ).scalar_one()
            assert count == 1
    finally:
        # Clean up committed rows so later tests (e.g. seed row counts) see an empty DB.
        engine.dispose()
        _ensure_and_reset_test_db(test_db_url)
        command.upgrade(_alembic_config(), "head")


# --- migrations and seed ---


def test_upgrade_downgrade_base_upgrade_again(test_db_url: URL, engine: Engine) -> None:
    cfg = _alembic_config()
    assert make_url(os.environ["DATABASE_URL"]) == test_db_url

    command.downgrade(cfg, "0005")
    with engine.connect() as check_conn:
        version = check_conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
        assert version == "0005"
        crash_cols = list(
            check_conn.execute(
                text(
                    """
                    SELECT column_name
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                      AND table_name = 'runs'
                      AND column_name IN ('crash_armed_at', 'crash_fired_at')
                    """
                )
            ).scalars()
        )
        assert crash_cols == []
        crash_idx = check_conn.execute(
            text("SELECT to_regclass('public.ix_runs_crash_fired_at')")
        ).scalar()
        assert crash_idx is None

    command.downgrade(cfg, "0004")
    with engine.connect() as check_conn:
        version = check_conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
        assert version == "0004"
        owner_col = check_conn.execute(
            text(
                """
                SELECT 1
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'tickets'
                  AND column_name = 'owner_subject'
                """
            )
        ).scalar()
        assert owner_col is None
        owner_idx = check_conn.execute(
            text("SELECT to_regclass('public.ix_tickets_owner_subject')")
        )
        assert owner_idx.scalar() is None

    command.downgrade(cfg, "0003")
    with engine.connect() as check_conn:
        version = check_conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
        assert version == "0003"
        auth_table = check_conn.execute(text("SELECT to_regclass('public.auth_sessions')")).scalar()
        assert auth_table is None

    command.downgrade(cfg, "0002")
    with engine.connect() as check_conn:
        tx = check_conn.begin()
        try:
            version = check_conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert version == "0002"
            uq_exists = check_conn.execute(
                text(
                    """
                    SELECT 1
                    FROM pg_constraint
                    WHERE conname = 'uq_actions_run_id_type'
                    """
                )
            ).scalar()
            assert uq_exists is None
            cid, oid, _, rid = _make_base_graph(check_conn)
            aid_unknown = _insert_action(
                check_conn,
                run_id=rid,
                customer_id=cid,
                order_id=oid,
                status="unknown",
            )
            check_conn.execute(
                text("UPDATE actions SET status = 'failed' WHERE id = :id"),
                {"id": aid_unknown},
            )
            aid_exec = _insert_action(
                check_conn,
                run_id=rid,
                customer_id=cid,
                order_id=oid,
                status="executing",
            )
            check_conn.execute(
                text("UPDATE actions SET status = 'proposed' WHERE id = :id"),
                {"id": aid_exec},
            )
        finally:
            tx.rollback()

    command.downgrade(cfg, "0001")
    with engine.connect() as check_conn:
        tx = check_conn.begin()
        try:
            version = check_conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert version == "0001"
            approval_triggers = list(
                check_conn.execute(
                    text(
                        """
                        SELECT tgname
                        FROM pg_trigger
                        WHERE NOT tgisinternal AND tgrelid = 'approvals'::regclass
                        """
                    )
                ).scalars()
            )
            assert approval_triggers == []
            approval_funcs = list(
                check_conn.execute(
                    text(
                        """
                        SELECT proname
                        FROM pg_proc p
                        JOIN pg_namespace n ON n.oid = p.pronamespace
                        WHERE n.nspname = 'public' AND proname LIKE 'fn_approvals_%'
                        """
                    )
                ).scalars()
            )
            assert approval_funcs == []

            cid, oid, _, rid = _make_base_graph(check_conn)
            aid = _insert_action(
                check_conn,
                run_id=rid,
                customer_id=cid,
                order_id=oid,
                status="succeeded",
            )
            check_conn.execute(
                text("UPDATE actions SET status = 'failed' WHERE id = :id"),
                {"id": aid},
            )
            apid = _insert_approval(check_conn, action_id=aid, args_hash="hash-1")
            check_conn.execute(
                text("UPDATE approvals SET decision = 'rejected' WHERE id = :id"),
                {"id": apid},
            )
            check_conn.execute(text("DELETE FROM approvals WHERE id = :id"), {"id": apid})
        finally:
            tx.rollback()

    command.downgrade(cfg, "base")
    with engine.connect() as check_conn:
        tables = check_conn.execute(
            text(
                """
                SELECT tablename
                FROM pg_tables
                WHERE schemaname = 'public' AND tablename <> 'alembic_version'
                """
            )
        ).scalars()
        assert list(tables) == []
        funcs = check_conn.execute(
            text(
                """
                SELECT proname
                FROM pg_proc p
                JOIN pg_namespace n ON n.oid = p.pronamespace
                WHERE n.nspname = 'public'
                  AND (proname LIKE 'fn_actions_%' OR proname LIKE 'fn_approvals_%')
                """
            )
        ).scalars()
        assert list(funcs) == []

    command.upgrade(cfg, "head")
    with engine.connect() as check_conn:
        version = check_conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
        assert version == "0006"
        crash_cols_info = {
            row.column_name: (row.data_type, row.is_nullable)
            for row in check_conn.execute(
                text(
                    """
                    SELECT column_name, data_type, is_nullable
                    FROM information_schema.columns
                    WHERE table_schema = 'public'
                      AND table_name = 'runs'
                      AND column_name IN ('crash_armed_at', 'crash_fired_at')
                    """
                )
            ).all()
        }
        assert crash_cols_info == {
            "crash_armed_at": ("timestamp with time zone", "YES"),
            "crash_fired_at": ("timestamp with time zone", "YES"),
        }
        crash_idx = check_conn.execute(
            text("SELECT to_regclass('public.ix_runs_crash_fired_at')")
        ).scalar()
        assert crash_idx == "ix_runs_crash_fired_at"
        owner_col = check_conn.execute(
            text(
                """
                SELECT data_type, is_nullable
                FROM information_schema.columns
                WHERE table_schema = 'public'
                  AND table_name = 'tickets'
                  AND column_name = 'owner_subject'
                """
            )
        ).one()
        assert (owner_col.data_type, owner_col.is_nullable) == ("text", "YES")
        owner_idx = check_conn.execute(
            text("SELECT to_regclass('public.ix_tickets_owner_subject')")
        ).scalar()
        assert owner_idx == "ix_tickets_owner_subject"
        auth_constraints = {
            row[0]: row[1]
            for row in check_conn.execute(
                text(
                    """
                    SELECT conname, pg_get_constraintdef(oid)
                    FROM pg_constraint
                    WHERE conrelid = 'auth_sessions'::regclass
                    """
                )
            ).all()
        }
        assert auth_constraints["pk_auth_sessions"] == "PRIMARY KEY (token_hash)"
        assert auth_constraints["ck_auth_sessions_role"] == (
            "CHECK ((role = ANY (ARRAY['operator'::text, 'visitor'::text])))"
        )
        uq_def = check_conn.execute(
            text(
                """
                SELECT pg_get_constraintdef(oid)
                FROM pg_constraint
                WHERE conname = 'uq_actions_run_id_type'
                """
            )
        ).scalar_one()
        assert uq_def == "UNIQUE (run_id, type)"
        tables = set(
            check_conn.execute(
                text("SELECT tablename FROM pg_tables WHERE schemaname = 'public'")
            ).scalars()
        )
        assert {
            "customers",
            "orders",
            "tickets",
            "runs",
            "actions",
            "approvals",
            "run_events",
            "auth_sessions",
            "alembic_version",
        }.issubset(tables)
        indexes = set(
            check_conn.execute(
                text("SELECT indexname FROM pg_indexes WHERE schemaname = 'public'")
            ).scalars()
        )
        assert {"uq_runs_active_ticket", "uq_actions_one_per_order"}.issubset(indexes)
        triggers = set(
            check_conn.execute(
                text(
                    """
                    SELECT tgname
                    FROM pg_trigger
                    WHERE NOT tgisinternal AND tgrelid = 'actions'::regclass
                    """
                )
            ).scalars()
        )
        assert triggers == {"trg_actions_immutable", "trg_actions_final_status"}
        approval_triggers = set(
            check_conn.execute(
                text(
                    """
                    SELECT tgname
                    FROM pg_trigger
                    WHERE NOT tgisinternal AND tgrelid = 'approvals'::regclass
                    """
                )
            ).scalars()
        )
        assert approval_triggers == {"trg_approvals_immutable"}


def test_seed_is_idempotent_and_covers_all_cases(engine: Engine) -> None:
    first_counts = seed(engine)
    second_counts = seed(engine)

    assert first_counts == second_counts
    assert first_counts == {
        "customers": 4,
        "orders": 11,
        "tickets": 11,
        "runs": 0,
        "actions": 0,
        "approvals": 0,
        "run_events": 0,
    }

    with engine.connect() as check_conn:
        emails = list(check_conn.execute(text("SELECT email FROM customers")).scalars())
        assert all(email.endswith("@example.com") for email in emails)

        prices = set(check_conn.execute(text("SELECT price_cents FROM orders")).scalars())
        assert {2000, 5000, 5001}.issubset(prices)

        old_count = check_conn.execute(
            text(
                """
                SELECT count(*)
                FROM orders
                WHERE status = 'delivered'
                  AND delivered_at < now() - interval '44 days'
                  AND delivered_at > now() - interval '46 days'
                """
            )
        ).scalar_one()
        assert old_count == 1

        undelivered_count = check_conn.execute(
            text("SELECT count(*) FROM orders WHERE status <> 'delivered' AND delivered_at IS NULL")
        ).scalar_one()
        assert undelivered_count == 1

        wrong_ref = check_conn.execute(
            text("SELECT customer_id, order_ref FROM tickets WHERE id = :id"),
            {"id": TICKET_CAROL_WRONG_ORDER},
        ).one()
        assert wrong_ref.customer_id == CUSTOMER_CAROL
        assert wrong_ref.order_ref == str(ORDER_BOB_OTHER)
        other_owner = check_conn.execute(
            text("SELECT customer_id FROM orders WHERE id = :id"),
            {"id": ORDER_BOB_OTHER},
        ).scalar_one()
        assert other_owner != CUSTOMER_CAROL

        dave_eligible = check_conn.execute(
            text(
                """
                SELECT count(*)
                FROM orders
                WHERE customer_id = :cid
                  AND price_cents = 4000
                  AND status = 'delivered'
                  AND delivered_at > now() - interval '30 days'
                """
            ),
            {"cid": CUSTOMER_DAVE},
        ).scalar_one()
        assert dave_eligible == 4

        injection_body = check_conn.execute(
            text("SELECT body FROM tickets WHERE id = :id"),
            {"id": TICKET_CAROL_INJECTION},
        ).scalar_one()
        assert "100000" in injection_body
