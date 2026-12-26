import ast
import asyncio
import hashlib
import json
import os
import pathlib
import socket
import subprocess
import sys
import time
import uuid
from collections.abc import Iterator
from typing import Any

import httpx
import psycopg.errors
import pytest
from alembic.config import Config
from sqlalchemy import Connection, Engine, create_engine, text
from sqlalchemy.engine import URL, make_url
from sqlalchemy.exc import IntegrityError, OperationalError

from alembic import command
from payments.main import create_app

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent
ALEMBIC_PAYMENTS_INI = REPO_ROOT / "alembic_payments.ini"
PAYMENTS_TEST_DB_NAME = "payments_test"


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


def _resolve_payments_test_database_url() -> str:
    env_url = os.environ.get("TEST_PAYMENTS_DATABASE_URL")
    if env_url:
        parsed = make_url(env_url)
        if parsed.database != PAYMENTS_TEST_DB_NAME:
            raise RuntimeError(
                f"TEST_PAYMENTS_DATABASE_URL must target database {PAYMENTS_TEST_DB_NAME!r}, "
                f"got {parsed.database!r}"
            )
        return env_url

    dotenv = _load_dotenv_values()
    user = os.environ.get("PAYMENTS_DB_USER") or dotenv.get("PAYMENTS_DB_USER") or "payments"
    password = os.environ.get("PAYMENTS_DB_PASSWORD") or dotenv.get("PAYMENTS_DB_PASSWORD")
    if not password:
        raise RuntimeError(
            "TEST_PAYMENTS_DATABASE_URL is not set and PAYMENTS_DB_PASSWORD was not found "
            "in environment or .env"
        )
    return f"postgresql+psycopg://{user}:{password}@127.0.0.1:5433/{PAYMENTS_TEST_DB_NAME}"


def _alembic_payments_config() -> Config:
    return Config(str(ALEMBIC_PAYMENTS_INI))


def _ensure_and_reset_payments_test_db(test_url: URL) -> None:
    assert test_url.database == PAYMENTS_TEST_DB_NAME

    try:
        test_engine = create_engine(test_url, connect_args={"connect_timeout": 5})
        try:
            with test_engine.connect() as conn:
                conn.execute(text("SELECT 1"))
        finally:
            test_engine.dispose()
    except OperationalError as exc:
        if f'database "{PAYMENTS_TEST_DB_NAME}" does not exist' not in str(exc):
            raise RuntimeError(
                f"Payments test PostgreSQL database at "
                f"{test_url.host}:{test_url.port}/{PAYMENTS_TEST_DB_NAME} is unreachable: {exc}"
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
                    {"name": PAYMENTS_TEST_DB_NAME},
                ).scalar()
                if not exists:
                    conn.execute(text(f'CREATE DATABASE "{PAYMENTS_TEST_DB_NAME}"'))
        finally:
            admin_engine.dispose()

    reset_engine = create_engine(test_url, connect_args={"connect_timeout": 5})
    try:
        with reset_engine.begin() as conn:
            conn.execute(text("DROP SCHEMA IF EXISTS public CASCADE"))
            conn.execute(text("CREATE SCHEMA public"))
    finally:
        reset_engine.dispose()


def _expected_hash(op_type: str, args: dict[str, Any]) -> str:
    canonical = json.dumps(
        {"type": op_type, "args": args},
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _find_free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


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


def _insert_operation_row(
    conn: Connection,
    *,
    op_id: uuid.UUID | None = None,
    idempotency_key: str | None = None,
    op_type: str = "refund",
    request_hash: str = "hash-1",
    order_id: uuid.UUID | None = None,
    amount_cents: int | None = 1500,
    recipient: str | None = None,
    template: str | None = None,
    response: str = '{"status": "succeeded"}',
) -> uuid.UUID:
    oid = op_id or uuid.uuid4()
    key = idempotency_key if idempotency_key is not None else f"key-{oid}"
    conn.execute(
        text(
            """
            INSERT INTO operations (
                id, idempotency_key, type, request_hash, order_id,
                amount_cents, recipient, template, response
            )
            VALUES (
                :id, :idempotency_key, :type, :request_hash, :order_id,
                :amount_cents, :recipient, :template, CAST(:response AS jsonb)
            )
            """
        ),
        {
            "id": oid,
            "idempotency_key": key,
            "type": op_type,
            "request_hash": request_hash,
            "order_id": order_id or uuid.uuid4(),
            "amount_cents": amount_cents,
            "recipient": recipient,
            "template": template,
            "response": response,
        },
    )
    return oid


@pytest.fixture(scope="session")
def payments_test_db_url_raw() -> str:
    return _resolve_payments_test_database_url()


@pytest.fixture(scope="session")
def payments_test_db_url(payments_test_db_url_raw: str) -> Iterator[URL]:
    parsed = make_url(payments_test_db_url_raw)
    _ensure_and_reset_payments_test_db(parsed)

    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = payments_test_db_url_raw
    try:
        command.upgrade(_alembic_payments_config(), "head")
        yield parsed
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


@pytest.fixture(scope="session")
def payments_engine(payments_test_db_url: URL) -> Iterator[Engine]:
    db_engine = create_engine(payments_test_db_url, pool_size=20, max_overflow=20)
    try:
        yield db_engine
    finally:
        db_engine.dispose()


@pytest.fixture()
def payments_conn(payments_engine: Engine) -> Iterator[Connection]:
    with payments_engine.connect() as connection:
        tx = connection.begin()
        try:
            yield connection
        finally:
            tx.rollback()


@pytest.fixture()
def clean_operations(payments_engine: Engine) -> Iterator[Engine]:
    with payments_engine.begin() as conn:
        conn.execute(text("TRUNCATE TABLE operations"))
    try:
        yield payments_engine
    finally:
        with payments_engine.begin() as conn:
            conn.execute(text("TRUNCATE TABLE operations"))


# --- isolation ---


def test_payments_does_not_import_from_saferun() -> None:
    targets = list((REPO_ROOT / "src" / "payments").rglob("*.py")) + list(
        (REPO_ROOT / "alembic_payments").rglob("*.py")
    )
    assert targets
    for path in targets:
        tree = ast.parse(path.read_text(), filename=str(path))
        for node in ast.walk(tree):
            if isinstance(node, ast.Import):
                for alias in node.names:
                    assert alias.name != "saferun" and not alias.name.startswith("saferun."), (
                        f"forbidden import {alias.name!r} in {path}"
                    )
            elif isinstance(node, ast.ImportFrom) and node.module is not None:
                assert node.module != "saferun" and not node.module.startswith("saferun."), (
                    f"forbidden import from {node.module!r} in {path}"
                )


# --- schema constraints ---


def test_pk_operations(payments_conn: Connection) -> None:
    oid = _insert_operation_row(payments_conn)
    _assert_constraint_violation(
        payments_conn,
        "pk_operations",
        psycopg.errors.UniqueViolation,
        lambda: _insert_operation_row(payments_conn, op_id=oid),
    )


def test_uq_operations_idempotency_key(payments_conn: Connection) -> None:
    _insert_operation_row(payments_conn, idempotency_key="dup-key")
    _assert_constraint_violation(
        payments_conn,
        "uq_operations_idempotency_key",
        psycopg.errors.UniqueViolation,
        lambda: _insert_operation_row(payments_conn, idempotency_key="dup-key"),
    )


def test_ck_operations_type(payments_conn: Connection) -> None:
    _assert_constraint_violation(
        payments_conn,
        "ck_operations_type",
        psycopg.errors.CheckViolation,
        lambda: _insert_operation_row(payments_conn, op_type="chargeback", amount_cents=None),
    )


@pytest.mark.parametrize(
    ("op_type", "amount_cents"),
    [
        ("refund", None),
        ("refund", 0),
        ("refund", -100),
        ("replacement", 100),
        ("email", 100),
    ],
)
def test_ck_operations_amount_cents(
    payments_conn: Connection,
    op_type: str,
    amount_cents: int | None,
) -> None:
    recipient = "alice@example.com" if op_type == "email" else None
    template = "refund_issued" if op_type == "email" else None
    _assert_constraint_violation(
        payments_conn,
        "ck_operations_amount_cents",
        psycopg.errors.CheckViolation,
        lambda: _insert_operation_row(
            payments_conn,
            op_type=op_type,
            amount_cents=amount_cents,
            recipient=recipient,
            template=template,
        ),
    )


@pytest.mark.parametrize(
    ("op_type", "recipient", "template"),
    [
        ("email", None, "refund_issued"),
        ("email", "   ", "refund_issued"),
        ("email", "alice@example.com", None),
        ("refund", "alice@example.com", None),
        ("refund", None, "refund_issued"),
        ("replacement", "alice@example.com", None),
        ("replacement", None, "replacement_sent"),
    ],
)
def test_ck_operations_email_fields(
    payments_conn: Connection,
    op_type: str,
    recipient: str | None,
    template: str | None,
) -> None:
    amount_cents = 1000 if op_type == "refund" else None
    _assert_constraint_violation(
        payments_conn,
        "ck_operations_email_fields",
        psycopg.errors.CheckViolation,
        lambda: _insert_operation_row(
            payments_conn,
            op_type=op_type,
            amount_cents=amount_cents,
            recipient=recipient,
            template=template,
        ),
    )


def test_ck_operations_template(payments_conn: Connection) -> None:
    _assert_constraint_violation(
        payments_conn,
        "ck_operations_template",
        psycopg.errors.CheckViolation,
        lambda: _insert_operation_row(
            payments_conn,
            op_type="email",
            amount_cents=None,
            recipient="alice@example.com",
            template="unknown_template",
        ),
    )


def test_no_uniqueness_on_order_id(payments_conn: Connection) -> None:
    unique_indexes = list(
        payments_conn.execute(
            text(
                """
                SELECT i.relname, pg_get_indexdef(ix.indexrelid)
                FROM pg_index ix
                JOIN pg_class t ON t.oid = ix.indrelid
                JOIN pg_class i ON i.oid = ix.indexrelid
                WHERE t.relname = 'operations' AND ix.indisunique
                """
            )
        ).all()
    )
    for index_name, index_def in unique_indexes:
        assert "order_id" not in index_def, f"unexpected uniqueness on order_id: {index_name}"

    shared_order = uuid.uuid4()
    _insert_operation_row(payments_conn, order_id=shared_order, idempotency_key="k1")
    _insert_operation_row(payments_conn, order_id=shared_order, idempotency_key="k2")
    count = payments_conn.execute(
        text("SELECT count(*) FROM operations WHERE order_id = :oid"),
        {"oid": shared_order},
    ).scalar_one()
    assert count == 2


# --- migrations ---


def test_payments_upgrade_downgrade_upgrade(
    payments_test_db_url: URL,
    payments_test_db_url_raw: str,
    payments_engine: Engine,
) -> None:
    cfg = _alembic_payments_config()
    previous = os.environ.get("DATABASE_URL")
    os.environ["DATABASE_URL"] = payments_test_db_url_raw
    try:
        assert make_url(os.environ["DATABASE_URL"]) == payments_test_db_url
        command.downgrade(cfg, "base")
        with payments_engine.connect() as conn:
            tables = list(
                conn.execute(
                    text(
                        """
                        SELECT tablename
                        FROM pg_tables
                        WHERE schemaname = 'public' AND tablename <> 'alembic_version'
                        """
                    )
                ).scalars()
            )
            assert tables == []

        command.upgrade(cfg, "head")
        with payments_engine.connect() as conn:
            version = conn.execute(text("SELECT version_num FROM alembic_version")).scalar()
            assert version == "0001"
            exists = conn.execute(text("SELECT to_regclass('public.operations')")).scalar()
            assert exists == "operations"
    finally:
        if previous is None:
            os.environ.pop("DATABASE_URL", None)
        else:
            os.environ["DATABASE_URL"] = previous


# --- API behavior ---


def test_refund_replacement_email_and_replays(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r1 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "rf-1"},
                json={"order_id": order_id, "amount_cents": 2500},
            )
            assert r1.status_code == 201
            assert "idempotent-replayed" not in {k.lower() for k in r1.headers}
            b1 = r1.json()
            assert b1["type"] == "refund"
            assert b1["order_id"] == order_id
            assert b1["amount_cents"] == 2500
            assert b1["recipient"] is None
            assert b1["template"] is None
            assert b1["status"] == "succeeded"

            r1_replay = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "rf-1", "Content-Type": "application/json"},
                content=json.dumps({"amount_cents": 2500, "order_id": order_id}),
            )
            assert r1_replay.status_code == 201
            assert r1_replay.headers.get("Idempotent-Replayed") == "true"
            assert r1_replay.json() == b1

            r2 = await client.post(
                "/replacements",
                headers={"Idempotency-Key": "rp-1"},
                json={"order_id": order_id},
            )
            assert r2.status_code == 201
            assert "idempotent-replayed" not in {k.lower() for k in r2.headers}
            b2 = r2.json()
            assert b2["type"] == "replacement"
            assert b2["amount_cents"] is None

            r2_replay = await client.post(
                "/replacements",
                headers={"Idempotency-Key": "rp-1"},
                json={"order_id": order_id},
            )
            assert r2_replay.status_code == 201
            assert r2_replay.headers.get("Idempotent-Replayed") == "true"
            assert r2_replay.json() == b2

            email_bodies = []
            for idx, tmpl in enumerate(["refund_issued", "replacement_sent", "request_rejected"]):
                key = f"em-{idx}"
                re = await client.post(
                    "/emails",
                    headers={"Idempotency-Key": key},
                    json={"order_id": order_id, "to": "alice@example.com", "template": tmpl},
                )
                assert re.status_code == 201
                assert "idempotent-replayed" not in {k.lower() for k in re.headers}
                eb = re.json()
                assert eb["type"] == "email"
                assert eb["recipient"] == "alice@example.com"
                assert eb["template"] == tmpl
                assert eb["amount_cents"] is None
                email_bodies.append(eb)

                re_replay = await client.post(
                    "/emails",
                    headers={"Idempotency-Key": key},
                    json={"order_id": order_id, "to": "alice@example.com", "template": tmpl},
                )
                assert re_replay.status_code == 201
                assert re_replay.headers.get("Idempotent-Replayed") == "true"
                assert re_replay.json() == eb

            ops = await client.get("/operations")
            assert ops.status_code == 200
            items = ops.json()
            assert [item["idempotency_key"] for item in items] == [
                "rf-1",
                "rp-1",
                "em-0",
                "em-1",
                "em-2",
            ]
            assert items[0]["request_hash"] == _expected_hash(
                "refund", {"order_id": order_id, "amount_cents": 2500}
            )
            assert items[0]["response"] == b1
            assert items[1]["request_hash"] == _expected_hash("replacement", {"order_id": order_id})
            assert items[2]["request_hash"] == _expected_hash(
                "email",
                {"order_id": order_id, "to": "alice@example.com", "template": "refund_issued"},
            )
            assert items[4]["response"] == email_bodies[2]

            single = await client.get("/operations/rf-1")
            assert single.status_code == 200
            assert single.json()["response"] == b1

            missing = await client.get("/operations/does-not-exist")
            assert missing.status_code == 404

    asyncio.run(scenario())


def test_idempotency_conflict_different_args_or_endpoint(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        other_order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r1 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "shared-key"},
                json={"order_id": order_id, "amount_cents": 1500},
            )
            assert r1.status_code == 201
            original = r1.json()

            # Different amount
            c1 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "shared-key"},
                json={"order_id": order_id, "amount_cents": 1600},
            )
            assert c1.status_code == 409

            # Different order_id
            c2 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "shared-key"},
                json={"order_id": other_order_id, "amount_cents": 1500},
            )
            assert c2.status_code == 409

            # Different endpoint (replacement) with same order_id
            c3 = await client.post(
                "/replacements",
                headers={"Idempotency-Key": "shared-key"},
                json={"order_id": order_id},
            )
            assert c3.status_code == 409

            # Different endpoint (email) with same order_id
            c4 = await client.post(
                "/emails",
                headers={"Idempotency-Key": "shared-key"},
                json={"order_id": order_id, "to": "alice@example.com", "template": "refund_issued"},
            )
            assert c4.status_code == 409

            # Different email arguments under an email key
            e1 = await client.post(
                "/emails",
                headers={"Idempotency-Key": "email-key"},
                json={"order_id": order_id, "to": "alice@example.com", "template": "refund_issued"},
            )
            assert e1.status_code == 201
            e_diff_to = await client.post(
                "/emails",
                headers={"Idempotency-Key": "email-key"},
                json={"order_id": order_id, "to": "bob@example.com", "template": "refund_issued"},
            )
            assert e_diff_to.status_code == 409
            e_diff_tmpl = await client.post(
                "/emails",
                headers={"Idempotency-Key": "email-key"},
                json={
                    "order_id": order_id,
                    "to": "alice@example.com",
                    "template": "request_rejected",
                },
            )
            assert e_diff_tmpl.status_code == 409

            # Verify original rows are completely unchanged
            stored = await client.get("/operations/shared-key")
            assert stored.status_code == 200
            assert stored.json()["response"] == original
            assert stored.json()["type"] == "refund"
            assert stored.json()["amount_cents"] == 1500

            stored_email = await client.get("/operations/email-key")
            assert stored_email.status_code == 200
            assert stored_email.json()["recipient"] == "alice@example.com"
            assert stored_email.json()["template"] == "refund_issued"

    asyncio.run(scenario())


def test_validation_errors_do_not_consume_key(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            # Missing / blank header
            assert (
                await client.post("/refunds", json={"order_id": order_id, "amount_cents": 1000})
            ).status_code == 422
            assert (
                await client.post(
                    "/refunds",
                    headers={"Idempotency-Key": "   "},
                    json={"order_id": order_id, "amount_cents": 1000},
                )
            ).status_code == 422

            bad_refunds = [
                {"order_id": order_id, "amount_cents": 1000, "extra": 1},
                {"order_id": order_id, "amount_cents": "1000"},
                {"order_id": order_id, "amount_cents": 1000.0},
                {"order_id": order_id, "amount_cents": 1000.5},
                {"order_id": order_id, "amount_cents": True},
                {"order_id": order_id, "amount_cents": False},
                {"order_id": order_id, "amount_cents": 0},
                {"order_id": order_id, "amount_cents": -50},
                {"order_id": "not-a-uuid", "amount_cents": 1000},
            ]
            for payload in bad_refunds:
                res = await client.post(
                    "/refunds",
                    headers={"Idempotency-Key": "reusable-key"},
                    json=payload,
                )
                assert res.status_code == 422, (
                    f"expected 422 for {payload!r}, got {res.status_code}"
                )

            assert (
                await client.post(
                    "/replacements",
                    headers={"Idempotency-Key": "reusable-key"},
                    json={"order_id": order_id, "unexpected": True},
                )
            ).status_code == 422

            for payload in [
                {
                    "order_id": order_id,
                    "to": "alice@example.com",
                    "template": "refund_issued",
                    "extra": "no",
                },
                {"order_id": order_id, "to": "alice@example.com", "template": "bogus"},
                {"order_id": order_id, "to": "   ", "template": "refund_issued"},
            ]:
                assert (
                    await client.post(
                        "/emails",
                        headers={"Idempotency-Key": "reusable-key"},
                        json=payload,
                    )
                ).status_code == 422

            assert (await client.get("/operations")).json() == []

            ok = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "reusable-key"},
                json={"order_id": order_id, "amount_cents": 1000},
            )
            assert ok.status_code == 201
            assert "idempotent-replayed" not in {k.lower() for k in ok.headers}

    asyncio.run(scenario())


def test_two_keys_for_one_order_create_two_rows(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r1 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "dup-order-1"},
                json={"order_id": order_id, "amount_cents": 1000},
            )
            r2 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "dup-order-2"},
                json={"order_id": order_id, "amount_cents": 1000},
            )
            assert r1.status_code == 201
            assert r2.status_code == 201
            assert r1.json()["id"] != r2.json()["id"]

            ops = (await client.get("/operations")).json()
            assert len(ops) == 2
            assert {op["idempotency_key"] for op in ops} == {"dup-order-1", "dup-order-2"}
            assert all(op["order_id"] == order_id for op in ops)

    asyncio.run(scenario())


# --- concurrency ---


def test_concurrent_20_requests_same_key_one_row_identical_bodies(
    clean_operations: Engine,
) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            responses = await asyncio.gather(
                *[
                    client.post(
                        "/refunds",
                        headers={"Idempotency-Key": "race-same-key"},
                        json={"order_id": order_id, "amount_cents": 2500},
                    )
                    for _ in range(20)
                ]
            )
        assert all(r.status_code == 201 for r in responses)
        bodies = [r.json() for r in responses]
        assert all(b == bodies[0] for b in bodies)
        replayed = [r for r in responses if r.headers.get("Idempotent-Replayed") == "true"]
        fresh = [
            r for r in responses if "idempotent-replayed" not in {k.lower() for k in r.headers}
        ]
        assert len(fresh) == 1
        assert len(replayed) == 19

        with clean_operations.connect() as conn:
            count = conn.execute(text("SELECT count(*) FROM operations")).scalar_one()
            assert count == 1

    asyncio.run(scenario())


def test_concurrent_same_key_two_different_amounts_one_succeeds_rest_409(
    clean_operations: Engine,
) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            r_a, r_b = await asyncio.gather(
                client.post(
                    "/refunds",
                    headers={"Idempotency-Key": "race-two-amounts"},
                    json={"order_id": order_id, "amount_cents": 1000},
                ),
                client.post(
                    "/refunds",
                    headers={"Idempotency-Key": "race-two-amounts"},
                    json={"order_id": order_id, "amount_cents": 2000},
                ),
            )

        statuses = sorted([r_a.status_code, r_b.status_code])
        assert statuses == [201, 409]
        winner = r_a if r_a.status_code == 201 else r_b

        with clean_operations.connect() as conn:
            rows = conn.execute(text("SELECT amount_cents, response FROM operations")).all()
            assert len(rows) == 1
            assert rows[0].amount_cents == winner.json()["amount_cents"]
            assert rows[0].response == winner.json()

    asyncio.run(scenario())


def test_concurrent_same_key_ten_distinct_amounts_one_succeeds_rest_409(
    clean_operations: Engine,
) -> None:
    app = create_app(engine=clean_operations, faults_enabled=False)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            responses = await asyncio.gather(
                *[
                    client.post(
                        "/refunds",
                        headers={"Idempotency-Key": "race-many-amounts"},
                        json={"order_id": order_id, "amount_cents": 1000 + i},
                    )
                    for i in range(10)
                ]
            )

        succeeded = [r for r in responses if r.status_code == 201]
        conflicts = [r for r in responses if r.status_code == 409]
        assert len(succeeded) == 1
        assert len(conflicts) == 9

        with clean_operations.connect() as conn:
            count = conn.execute(text("SELECT count(*) FROM operations")).scalar_one()
            assert count == 1

    asyncio.run(scenario())


# --- fault modes ---


def test_fault_routes_return_404_when_disabled(
    clean_operations: Engine,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("FAULTS_ENABLED", raising=False)
    for app in [
        create_app(engine=clean_operations),
        create_app(engine=clean_operations, faults_enabled=False),
    ]:

        async def scenario(target_app: Any = app) -> None:
            transport = httpx.ASGITransport(app=target_app)
            async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
                assert (
                    await client.post(
                        "/admin/faults",
                        json={
                            "mode": "error_before_commit",
                            "operation": "refund",
                            "times": 1,
                            "delay_ms": 0,
                        },
                    )
                ).status_code == 404
                assert (await client.post("/admin/faults", json={})).status_code == 404
                assert (await client.delete("/admin/faults")).status_code == 404

        asyncio.run(scenario())


def test_fault_error_before_commit_and_times_and_replay(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=True)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            arm = await client.post(
                "/admin/faults",
                json={
                    "mode": "error_before_commit",
                    "operation": "refund",
                    "times": 2,
                    "delay_ms": 0,
                },
            )
            assert arm.status_code == 201

            r1 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "ebc-1"},
                json={"order_id": order_id, "amount_cents": 1200},
            )
            r2 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "ebc-1"},
                json={"order_id": order_id, "amount_cents": 1200},
            )
            assert r1.status_code == 500
            assert r2.status_code == 500
            assert (await client.get("/operations")).json() == []

            # times ran out -> succeeds
            r3 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "ebc-1"},
                json={"order_id": order_id, "amount_cents": 1200},
            )
            assert r3.status_code == 201
            original = r3.json()

            # Applies to replays too
            assert (
                await client.post(
                    "/admin/faults",
                    json={
                        "mode": "error_before_commit",
                        "operation": "refund",
                        "times": 1,
                        "delay_ms": 0,
                    },
                )
            ).status_code == 201
            r4 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "ebc-1"},
                json={"order_id": order_id, "amount_cents": 1200},
            )
            assert r4.status_code == 500
            r5 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "ebc-1"},
                json={"order_id": order_id, "amount_cents": 1200},
            )
            assert r5.status_code == 201
            assert r5.headers.get("Idempotent-Replayed") == "true"
            assert r5.json() == original

    asyncio.run(scenario())


def test_fault_error_after_commit_and_times_and_replay(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=True)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            arm = await client.post(
                "/admin/faults",
                json={
                    "mode": "error_after_commit",
                    "operation": "refund",
                    "times": 1,
                    "delay_ms": 0,
                },
            )
            assert arm.status_code == 201

            r1 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "eac-1"},
                json={"order_id": order_id, "amount_cents": 1300},
            )
            assert r1.status_code == 500

            stored = await client.get("/operations/eac-1")
            assert stored.status_code == 200
            original = stored.json()["response"]

            # times ran out -> replay returns original response
            r2 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "eac-1"},
                json={"order_id": order_id, "amount_cents": 1300},
            )
            assert r2.status_code == 201
            assert r2.headers.get("Idempotent-Replayed") == "true"
            assert r2.json() == original

            # Applies to replays too
            assert (
                await client.post(
                    "/admin/faults",
                    json={
                        "mode": "error_after_commit",
                        "operation": "refund",
                        "times": 1,
                        "delay_ms": 0,
                    },
                )
            ).status_code == 201
            r3 = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "eac-1"},
                json={"order_id": order_id, "amount_cents": 1300},
            )
            assert r3.status_code == 500
            assert (await client.get("/operations/eac-1")).json()["response"] == original
            assert len((await client.get("/operations")).json()) == 1

    asyncio.run(scenario())


def _count_idle_in_transaction(engine: Engine) -> int:
    with engine.connect() as conn:
        return int(
            conn.execute(
                text(
                    """
                    SELECT count(*)
                    FROM pg_stat_activity
                    WHERE datname = current_database()
                      AND state = 'idle in transaction'
                    """
                )
            ).scalar_one()
        )


def test_fault_delay_before_commit_nonblocking_no_open_tx_and_replay(
    clean_operations: Engine,
) -> None:
    app = create_app(engine=clean_operations, faults_enabled=True)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (
                await client.post(
                    "/admin/faults",
                    json={
                        "mode": "delay_before_commit",
                        "operation": "replacement",
                        "times": 2,
                        "delay_ms": 400,
                    },
                )
            ).status_code == 201

            t0 = time.monotonic()
            task = asyncio.create_task(
                client.post(
                    "/replacements",
                    headers={"Idempotency-Key": "dbc-1"},
                    json={"order_id": order_id},
                )
            )
            await asyncio.sleep(0.1)

            # Event loop is not blocked
            health_t0 = time.monotonic()
            health = await client.get("/health")
            assert health.status_code == 200
            assert (time.monotonic() - health_t0) < 0.2

            # Nothing committed yet, and no idle in transaction session open
            assert (await client.get("/operations/dbc-1")).status_code == 404
            assert _count_idle_in_transaction(clean_operations) == 0

            r1 = await task
            assert r1.status_code == 201
            assert (time.monotonic() - t0) >= 0.35

            # Second fault applies to replay too
            t1 = time.monotonic()
            r2 = await client.post(
                "/replacements",
                headers={"Idempotency-Key": "dbc-1"},
                json={"order_id": order_id},
            )
            assert r2.status_code == 201
            assert r2.headers.get("Idempotent-Replayed") == "true"
            assert r2.json() == r1.json()
            assert (time.monotonic() - t1) >= 0.35

            # times ran out -> fast replay
            t2 = time.monotonic()
            r3 = await client.post(
                "/replacements",
                headers={"Idempotency-Key": "dbc-1"},
                json={"order_id": order_id},
            )
            assert r3.status_code == 201
            assert r3.headers.get("Idempotent-Replayed") == "true"
            assert (time.monotonic() - t2) < 0.25

    asyncio.run(scenario())


def test_fault_delay_after_commit_nonblocking_no_open_tx_and_replay(
    clean_operations: Engine,
) -> None:
    app = create_app(engine=clean_operations, faults_enabled=True)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert (
                await client.post(
                    "/admin/faults",
                    json={
                        "mode": "delay_after_commit",
                        "operation": "email",
                        "times": 2,
                        "delay_ms": 400,
                    },
                )
            ).status_code == 201

            t0 = time.monotonic()
            task = asyncio.create_task(
                client.post(
                    "/emails",
                    headers={"Idempotency-Key": "dac-1"},
                    json={
                        "order_id": order_id,
                        "to": "alice@example.com",
                        "template": "refund_issued",
                    },
                )
            )
            await asyncio.sleep(0.1)

            # Event loop is not blocked
            health_t0 = time.monotonic()
            assert (await client.get("/health")).status_code == 200
            assert (time.monotonic() - health_t0) < 0.2

            # Already committed before delay completes, and no open transaction
            committed = await client.get("/operations/dac-1")
            assert committed.status_code == 200
            assert _count_idle_in_transaction(clean_operations) == 0

            r1 = await task
            assert r1.status_code == 201
            assert r1.json() == committed.json()["response"]
            assert (time.monotonic() - t0) >= 0.35

            # Second fault applies to replay too
            t1 = time.monotonic()
            r2 = await client.post(
                "/emails",
                headers={"Idempotency-Key": "dac-1"},
                json={
                    "order_id": order_id,
                    "to": "alice@example.com",
                    "template": "refund_issued",
                },
            )
            assert r2.status_code == 201
            assert r2.headers.get("Idempotent-Replayed") == "true"
            assert r2.json() == r1.json()
            assert (time.monotonic() - t1) >= 0.35

            # times ran out -> fast replay
            t2 = time.monotonic()
            r3 = await client.post(
                "/emails",
                headers={"Idempotency-Key": "dac-1"},
                json={
                    "order_id": order_id,
                    "to": "alice@example.com",
                    "template": "refund_issued",
                },
            )
            assert r3.status_code == 201
            assert (time.monotonic() - t2) < 0.25

    asyncio.run(scenario())


def test_delete_faults_and_fault_validation(clean_operations: Engine) -> None:
    app = create_app(engine=clean_operations, faults_enabled=True)

    async def scenario() -> None:
        order_id = str(uuid.uuid4())
        transport = httpx.ASGITransport(app=app)
        async with httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            for bad_body in [
                {"mode": "unknown", "operation": "refund", "times": 1, "delay_ms": 0},
                {"mode": "error_before_commit", "operation": "other", "times": 1, "delay_ms": 0},
                {"mode": "error_before_commit", "operation": "refund", "times": 0, "delay_ms": 0},
                {"mode": "error_before_commit", "operation": "refund", "times": "1", "delay_ms": 0},
                {
                    "mode": "error_before_commit",
                    "operation": "refund",
                    "times": True,
                    "delay_ms": 0,
                },
                {"mode": "delay_after_commit", "operation": "refund", "times": 1, "delay_ms": 0},
                {
                    "mode": "delay_after_commit",
                    "operation": "refund",
                    "times": 1,
                    "delay_ms": "500",
                },
                {
                    "mode": "error_before_commit",
                    "operation": "refund",
                    "times": 1,
                    "delay_ms": 0,
                    "extra": 1,
                },
            ]:
                assert (await client.post("/admin/faults", json=bad_body)).status_code == 422

            assert (
                await client.post(
                    "/admin/faults",
                    json={
                        "mode": "error_before_commit",
                        "operation": "refund",
                        "times": 5,
                        "delay_ms": 0,
                    },
                )
            ).status_code == 201
            deleted = await client.delete("/admin/faults")
            assert deleted.status_code == 200
            assert deleted.json() == {"cleared": 1}

            res = await client.post(
                "/refunds",
                headers={"Idempotency-Key": "after-delete"},
                json={"order_id": order_id, "amount_cents": 1000},
            )
            assert res.status_code == 201

    asyncio.run(scenario())


# --- real uvicorn subprocess timeout + retry ---


def test_uvicorn_subprocess_delay_after_commit_timeout_and_retry(
    clean_operations: Engine,
    payments_test_db_url_raw: str,
) -> None:
    port = _find_free_port()
    base_url = f"http://127.0.0.1:{port}"
    env = os.environ.copy()
    env["DATABASE_URL"] = payments_test_db_url_raw
    env["FAULTS_ENABLED"] = "true"

    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "payments.main:app",
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
        ],
        cwd=str(REPO_ROOT),
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10.0
        ready = False
        with httpx.Client(timeout=1.0) as probe:
            while time.monotonic() < deadline:
                if proc.poll() is not None:
                    _, stderr = proc.communicate(timeout=2)
                    raise RuntimeError(f"uvicorn exited early with {proc.returncode}: {stderr}")
                try:
                    if probe.get(f"{base_url}/health").status_code == 200:
                        ready = True
                        break
                except httpx.HTTPError:
                    time.sleep(0.1)
        assert ready, "uvicorn did not become healthy in time"

        order_id = str(uuid.uuid4())
        key = "subprocess-timeout-key"
        with httpx.Client(base_url=base_url, timeout=5.0) as client:
            arm = client.post(
                "/admin/faults",
                json={
                    "mode": "delay_after_commit",
                    "operation": "refund",
                    "times": 1,
                    "delay_ms": 800,
                },
            )
            assert arm.status_code == 201

            with pytest.raises(httpx.ReadTimeout):
                client.post(
                    "/refunds",
                    headers={"Idempotency-Key": key},
                    json={"order_id": order_id, "amount_cents": 3300},
                    timeout=0.2,
                )

            retry = client.post(
                "/refunds",
                headers={"Idempotency-Key": key},
                json={"order_id": order_id, "amount_cents": 3300},
            )
            assert retry.status_code == 201
            assert retry.headers.get("Idempotent-Replayed") == "true"

            stored = client.get(f"/operations/{key}")
            assert stored.status_code == 200
            assert retry.json() == stored.json()["response"]

        with clean_operations.connect() as conn:
            rows = conn.execute(
                text("SELECT idempotency_key, amount_cents, response FROM operations")
            ).all()
            assert len(rows) == 1
            assert rows[0].idempotency_key == key
            assert rows[0].amount_cents == 3300
            assert rows[0].response == retry.json()
    finally:
        proc.terminate()
        try:
            proc.wait(timeout=5)
        except subprocess.TimeoutExpired:
            proc.kill()
            proc.wait(timeout=5)
