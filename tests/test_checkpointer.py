"""Real PostgreSQL tests for FencedPostgresSaver and checkpoint table setup (S7)."""

from __future__ import annotations

import asyncio
import threading
import time
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime
from typing import Any

import psycopg
import pytest
from langgraph.checkpoint.base import Checkpoint, empty_checkpoint
from langgraph.checkpoint.postgres import PostgresSaver
from langgraph.graph import END, START, StateGraph
from psycopg.rows import DictRow, dict_row
from psycopg_pool import ConnectionPool
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url
from typing_extensions import TypedDict

from saferun.checkpoints import FencedPostgresSaver, setup_checkpoints, to_psycopg_dsn
from saferun.leases import Lease, StaleLease, acquire, release
from tests.crash.harness import (
    ALEMBIC_INI,
    APP_TEST_DB_NAME,
    ensure_and_reset_db,
    resolve_app_test_db_url,
)


@pytest.fixture(scope="module")
def app_db_url() -> str:
    return resolve_app_test_db_url()


@pytest.fixture(scope="module")
def app_engine(app_db_url: str) -> Iterator[Engine]:
    parsed = make_url(app_db_url)
    ensure_and_reset_db(parsed, APP_TEST_DB_NAME, ALEMBIC_INI)
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
        _truncate_all(engine)
        engine.dispose()


def _truncate_all(engine: Engine) -> None:
    with engine.begin() as conn:
        conn.execute(
            text(
                """
                TRUNCATE TABLE
                    checkpoint_writes,
                    checkpoint_blobs,
                    checkpoints,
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


@pytest.fixture(autouse=True)
def _clean_db(app_engine: Engine) -> Iterator[None]:
    _truncate_all(app_engine)
    try:
        yield
    finally:
        _truncate_all(app_engine)


def _create_run(engine: Engine) -> uuid.UUID:
    cid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'CP User')"),
            {"id": cid, "email": f"{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Test', 'Body', NULL)
                """
            ),
            {"id": tid, "cid": cid},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return rid


def _make_checkpoint(
    *,
    checkpoint_id: str,
    step: int,
    payload: dict[str, Any],
) -> tuple[Checkpoint, dict[str, Any], dict[str, str]]:
    cp = empty_checkpoint()
    cp["id"] = checkpoint_id
    cp["ts"] = datetime.now(UTC).isoformat()
    cp["channel_values"] = {"step_num": step, "blob_data": payload}
    cp["channel_versions"] = {"step_num": f"{step:010d}", "blob_data": f"{step:010d}"}
    metadata = {"source": "loop", "step": step, "parents": {}}
    new_versions = {"step_num": f"{step:010d}", "blob_data": f"{step:010d}"}
    return cp, metadata, new_versions


def _snapshot_checkpoint_tables(engine: Engine) -> tuple[list[Any], list[Any], list[Any]]:
    with engine.connect() as conn:
        cps = list(
            conn.execute(
                text(
                    "SELECT thread_id, checkpoint_ns, checkpoint_id, parent_checkpoint_id, "
                    "checkpoint, metadata FROM checkpoints ORDER BY thread_id, checkpoint_id"
                )
            ).all()
        )
        blobs = list(
            conn.execute(
                text(
                    "SELECT thread_id, checkpoint_ns, channel, version, type, blob "
                    "FROM checkpoint_blobs ORDER BY thread_id, channel, version"
                )
            ).all()
        )
        writes = list(
            conn.execute(
                text(
                    "SELECT thread_id, checkpoint_ns, checkpoint_id, task_id, task_path, "
                    "idx, channel, type, blob FROM checkpoint_writes "
                    "ORDER BY thread_id, checkpoint_id, task_id, idx"
                )
            ).all()
        )
    return cps, blobs, writes


def _seed_two_checkpoints(app_db_url: str, lease: Lease) -> tuple[str, str]:
    cp1_id = "00000000-0000-0000-0000-000000000001"
    cp2_id = "00000000-0000-0000-0000-000000000002"
    tid = str(lease.run_id)
    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease) as saver:
        cp1, meta1, vers1 = _make_checkpoint(checkpoint_id=cp1_id, step=1, payload={"msg": "first"})
        saver.put({"configurable": {"thread_id": tid, "checkpoint_ns": ""}}, cp1, meta1, vers1)
        saver.put_writes(
            {"configurable": {"thread_id": tid, "checkpoint_ns": "", "checkpoint_id": cp1_id}},
            [("blob_data", {"w": 1})],
            task_id="task-1",
            task_path="p1",
        )
        cp2, meta2, vers2 = _make_checkpoint(
            checkpoint_id=cp2_id, step=2, payload={"msg": "second"}
        )
        saver.put(
            {
                "configurable": {
                    "thread_id": tid,
                    "checkpoint_ns": "",
                    "checkpoint_id": cp1_id,
                }
            },
            cp2,
            meta2,
            vers2,
        )
        saver.put_writes(
            {"configurable": {"thread_id": tid, "checkpoint_ns": "", "checkpoint_id": cp2_id}},
            [("blob_data", {"w": 2})],
            task_id="task-2",
            task_path="p2",
        )
    return cp1_id, cp2_id


def test_setup_checkpoints_creates_tables_and_is_idempotent(
    app_engine: Engine, app_db_url: str
) -> None:
    setup_checkpoints(app_db_url)
    setup_checkpoints(app_db_url)
    with app_engine.connect() as conn:
        for table in (
            "checkpoint_migrations",
            "checkpoints",
            "checkpoint_blobs",
            "checkpoint_writes",
        ):
            found = conn.execute(
                text("SELECT to_regclass(:name)"),
                {"name": f"public.{table}"},
            ).scalar_one()
            assert found == table


def test_current_lease_writes_reads_prunes_and_deletes(app_engine: Engine, app_db_url: str) -> None:
    run_id = _create_run(app_engine)
    lease = acquire(app_engine, run_id, "worker-a", ttl=30)
    assert lease is not None
    tid = str(run_id)

    cp1_id, cp2_id = _seed_two_checkpoints(app_db_url, lease)
    cps, blobs, writes = _snapshot_checkpoint_tables(app_engine)
    assert [r.checkpoint_id for r in cps] == [cp1_id, cp2_id]
    assert len(blobs) == 2
    assert len(writes) == 2

    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease) as saver:
        latest = saver.get_tuple({"configurable": {"thread_id": tid}})
        assert latest is not None
        assert latest.config["configurable"]["checkpoint_id"] == cp2_id
        assert latest.checkpoint["channel_values"]["blob_data"] == {"msg": "second"}

        listed = list(saver.list({"configurable": {"thread_id": tid}}))
        assert len(listed) == 2

        saver.prune([tid], strategy="keep_latest")

    cps, blobs, writes = _snapshot_checkpoint_tables(app_engine)
    assert [r.checkpoint_id for r in cps] == [cp2_id]
    assert len(blobs) == 1
    assert [r.checkpoint_id for r in writes] == [cp2_id]

    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease) as saver:
        saver.prune([tid], strategy="delete")
    assert _snapshot_checkpoint_tables(app_engine) == ([], [], [])

    # Delete via delete_thread as well.
    _seed_two_checkpoints(app_db_url, lease)
    assert len(_snapshot_checkpoint_tables(app_engine)[0]) == 2
    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease) as saver:
        saver.delete_thread(tid)
    assert _snapshot_checkpoint_tables(app_engine) == ([], [], [])


@pytest.mark.parametrize(
    "stale_kind", ["takeover_other", "takeover_same_owner", "expired", "released"]
)
def test_stale_or_expired_lease_writes_nothing_through_any_write_method(
    app_engine: Engine,
    app_db_url: str,
    stale_kind: str,
) -> None:
    run_id = _create_run(app_engine)
    old_lease = acquire(app_engine, run_id, "worker-a", ttl=30)
    assert old_lease is not None
    tid = str(run_id)
    _seed_two_checkpoints(app_db_url, old_lease)

    if stale_kind == "takeover_other":
        with app_engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' "
                    "WHERE id = :id"
                ),
                {"id": run_id},
            )
        new_lease = acquire(app_engine, run_id, "worker-b", ttl=30)
        assert new_lease is not None and new_lease.token > old_lease.token
    elif stale_kind == "takeover_same_owner":
        with app_engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' "
                    "WHERE id = :id"
                ),
                {"id": run_id},
            )
        new_lease = acquire(app_engine, run_id, "worker-a", ttl=30)
        assert new_lease is not None and new_lease.token > old_lease.token
    elif stale_kind == "expired":
        with app_engine.begin() as conn:
            conn.execute(
                text(
                    "UPDATE runs SET lease_expires_at = clock_timestamp() - interval '1 second' "
                    "WHERE id = :id"
                ),
                {"id": run_id},
            )
    elif stale_kind == "released":
        release(app_engine, old_lease, "queued")
    else:
        raise AssertionError(stale_kind)

    before = _snapshot_checkpoint_tables(app_engine)
    cp3, meta3, vers3 = _make_checkpoint(
        checkpoint_id="00000000-0000-0000-0000-000000000003",
        step=3,
        payload={"msg": "stale"},
    )

    with FencedPostgresSaver.from_conn_string(app_db_url, lease=old_lease) as saver:
        with pytest.raises(StaleLease):
            saver.put(
                {"configurable": {"thread_id": tid, "checkpoint_ns": ""}},
                cp3,
                meta3,
                vers3,
            )
        with pytest.raises(StaleLease):
            saver.put_writes(
                {
                    "configurable": {
                        "thread_id": tid,
                        "checkpoint_ns": "",
                        "checkpoint_id": "00000000-0000-0000-0000-000000000002",
                    }
                },
                [("blob_data", {"stale": True})],
                task_id="task-stale",
                task_path="stale",
            )
        with pytest.raises(StaleLease):
            saver.delete_thread(tid)
        with pytest.raises(StaleLease):
            saver.prune([tid], strategy="keep_latest")
        with pytest.raises(StaleLease):
            saver.prune([tid], strategy="delete")

    after = _snapshot_checkpoint_tables(app_engine)
    assert after == before


def test_wrong_thread_id_rejected_by_all_write_methods(app_engine: Engine, app_db_url: str) -> None:
    run_a = _create_run(app_engine)
    run_b = _create_run(app_engine)
    lease_a = acquire(app_engine, run_a, "worker-a", ttl=30)
    lease_b = acquire(app_engine, run_b, "worker-b", ttl=30)
    assert lease_a is not None and lease_b is not None

    _seed_two_checkpoints(app_db_url, lease_b)
    before = _snapshot_checkpoint_tables(app_engine)
    cp, meta, vers = _make_checkpoint(
        checkpoint_id="00000000-0000-0000-0000-000000000099",
        step=99,
        payload={"msg": "wrong-thread"},
    )
    bad_ids: list[Any] = [str(run_b), "", None, run_a]

    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease_a) as saver:
        for bad_id in bad_ids:
            with pytest.raises(ValueError, match="thread_id"):
                saver.put(
                    {"configurable": {"thread_id": bad_id, "checkpoint_ns": ""}},
                    cp,
                    meta,
                    vers,
                )
            with pytest.raises(ValueError, match="thread_id"):
                saver.put_writes(
                    {
                        "configurable": {
                            "thread_id": bad_id,
                            "checkpoint_ns": "",
                            "checkpoint_id": "00000000-0000-0000-0000-000000000001",
                        }
                    },
                    [("blob_data", {"bad": True})],
                    task_id="bad-task",
                )
            with pytest.raises(ValueError, match="thread_id"):
                saver.delete_thread(bad_id)
            with pytest.raises(ValueError, match="thread_id"):
                saver.prune([bad_id], strategy="delete")
            with pytest.raises(ValueError, match="thread_id"):
                saver.prune([bad_id], strategy="keep_latest")

        # Mixed sequence containing valid and wrong thread_id must also fail.
        with pytest.raises(ValueError, match="thread_id"):
            saver.prune([str(run_a), str(run_b)], strategy="delete")

    assert _snapshot_checkpoint_tables(app_engine) == before


def test_async_and_unimplemented_write_methods_raise_and_write_nothing(
    app_engine: Engine, app_db_url: str
) -> None:
    run_id = _create_run(app_engine)
    lease = acquire(app_engine, run_id, "worker-a", ttl=30)
    assert lease is not None
    tid = str(run_id)
    _seed_two_checkpoints(app_db_url, lease)
    before = _snapshot_checkpoint_tables(app_engine)
    cp, meta, vers = _make_checkpoint(
        checkpoint_id="00000000-0000-0000-0000-000000000077",
        step=77,
        payload={"msg": "async"},
    )
    cfg = {"configurable": {"thread_id": tid, "checkpoint_ns": "", "checkpoint_id": "c"}}

    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease) as saver:
        with pytest.raises(NotImplementedError):
            asyncio.run(saver.aput(cfg, cp, meta, vers))
        with pytest.raises(NotImplementedError):
            asyncio.run(saver.aput_writes(cfg, [("k", "v")], "t"))
        with pytest.raises(NotImplementedError):
            asyncio.run(saver.adelete_thread(tid))
        with pytest.raises(NotImplementedError):
            asyncio.run(saver.aprune([tid]))
        with pytest.raises(NotImplementedError):
            saver.delete_for_runs([tid])
        with pytest.raises(NotImplementedError):
            asyncio.run(saver.adelete_for_runs([tid]))
        with pytest.raises(NotImplementedError):
            saver.copy_thread(tid, str(uuid.uuid4()))
        with pytest.raises(NotImplementedError):
            asyncio.run(saver.acopy_thread(tid, str(uuid.uuid4())))

    assert _snapshot_checkpoint_tables(app_engine) == before


def test_pipeline_mode_rejected(app_engine: Engine, app_db_url: str) -> None:
    run_id = _create_run(app_engine)
    lease = acquire(app_engine, run_id, "worker-a", ttl=30)
    assert lease is not None

    with pytest.raises(ValueError, match="pipeline"):
        with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease, pipeline=True):
            pass

    dsn = to_psycopg_dsn(app_db_url)
    with psycopg.Connection.connect(
        dsn, autocommit=True, prepare_threshold=0, row_factory=dict_row
    ) as conn:
        with conn.pipeline() as pipe:
            with pytest.raises(ValueError, match="pipeline"):
                FencedPostgresSaver(conn, lease=lease, pipe=pipe)


def test_write_and_lease_check_share_same_connection_and_transaction(
    app_engine: Engine, app_db_url: str
) -> None:
    run_id = _create_run(app_engine)
    lease = acquire(app_engine, run_id, "worker-a", ttl=30)
    assert lease is not None
    tid = str(run_id)
    recorded: list[tuple[str, int, int]] = []

    class RecordingCursor(psycopg.Cursor[DictRow]):
        def execute(self, query: Any, params: Any = None, **kwargs: Any) -> Any:
            sql = str(query)
            if "FROM runs" in sql or "INSERT INTO checkpoints" in sql:
                # Query txid and backend pid on the exact same cursor/connection.
                super().execute("SELECT pg_backend_pid() AS pid, txid_current() AS xid")
                info = super().fetchone()
                assert info is not None
                recorded.append((sql, int(info["pid"]), int(info["xid"])))
            return super().execute(query, params, **kwargs)

    dsn = to_psycopg_dsn(app_db_url)
    with psycopg.Connection.connect(
        dsn,
        autocommit=True,
        prepare_threshold=0,
        row_factory=dict_row,
        cursor_factory=RecordingCursor,
    ) as conn:
        saver = FencedPostgresSaver(conn, lease=lease)
        cp, meta, vers = _make_checkpoint(
            checkpoint_id="00000000-0000-0000-0000-000000000010",
            step=1,
            payload={"same": "tx"},
        )
        saver.put({"configurable": {"thread_id": tid, "checkpoint_ns": ""}}, cp, meta, vers)

    assert len(recorded) == 2
    assert "FOR UPDATE" in recorded[0][0]
    assert "INSERT INTO checkpoints" in recorded[1][0]
    assert recorded[0][1] == recorded[1][1], "lease check and write used different connections"
    assert recorded[0][2] == recorded[1][2], "lease check and write used different transactions"


def test_takeover_blocked_while_checkpoint_write_is_in_progress(
    app_engine: Engine, app_db_url: str
) -> None:
    run_id = _create_run(app_engine)
    lease_a = acquire(app_engine, run_id, "worker-a", ttl=0.5)
    assert lease_a is not None
    tid = str(run_id)

    lock_acquired = threading.Event()
    proceed_write = threading.Event()
    writer_error: list[BaseException] = []
    takeover_result: list[Lease | None] = []
    takeover_done = threading.Event()

    class PausingCursor(psycopg.Cursor[DictRow]):
        def execute(self, query: Any, params: Any = None, **kwargs: Any) -> Any:
            if "INSERT INTO checkpoints" in str(query):
                lock_acquired.set()
                assert proceed_write.wait(timeout=5.0), "timed out waiting to resume write"
            return super().execute(query, params, **kwargs)

    def writer() -> None:
        dsn = to_psycopg_dsn(app_db_url)
        try:
            with psycopg.Connection.connect(
                dsn,
                autocommit=True,
                prepare_threshold=0,
                row_factory=dict_row,
                cursor_factory=PausingCursor,
            ) as conn:
                saver = FencedPostgresSaver(conn, lease=lease_a)
                cp, meta, vers = _make_checkpoint(
                    checkpoint_id="00000000-0000-0000-0000-000000000050",
                    step=1,
                    payload={"in_flight": True},
                )
                saver.put({"configurable": {"thread_id": tid, "checkpoint_ns": ""}}, cp, meta, vers)
        except BaseException as exc:
            writer_error.append(exc)

    def taker() -> None:
        try:
            takeover_result.append(acquire(app_engine, run_id, "worker-b", ttl=30))
        finally:
            takeover_done.set()

    writer_thread = threading.Thread(target=writer)
    writer_thread.start()
    assert lock_acquired.wait(timeout=5.0), "writer did not reach INSERT INTO checkpoints"

    # Let lease_a expire while writer holds the FOR UPDATE lock on runs.
    time.sleep(0.6)

    taker_thread = threading.Thread(target=taker)
    taker_thread.start()
    assert not takeover_done.wait(timeout=0.35), "takeover was NOT blocked by in-progress write"

    proceed_write.set()
    writer_thread.join(timeout=5.0)
    taker_thread.join(timeout=5.0)

    assert not writer_error, writer_error
    assert takeover_done.is_set()
    assert len(takeover_result) == 1 and takeover_result[0] is not None
    assert takeover_result[0].owner == "worker-b"
    assert takeover_result[0].token == lease_a.token + 1

    # Writer's checkpoint committed cleanly before takeover succeeded.
    cps, _, _ = _snapshot_checkpoint_tables(app_engine)
    assert [r.checkpoint_id for r in cps] == ["00000000-0000-0000-0000-000000000050"]

    # Subsequent write from lease_a is now rejected.
    with FencedPostgresSaver.from_conn_string(app_db_url, lease=lease_a) as saver:
        cp2, meta2, vers2 = _make_checkpoint(
            checkpoint_id="00000000-0000-0000-0000-000000000051",
            step=2,
            payload={"too_late": True},
        )
        with pytest.raises(StaleLease):
            saver.put(
                {"configurable": {"thread_id": tid, "checkpoint_ns": ""}},
                cp2,
                meta2,
                vers2,
            )


def test_fenced_saver_with_pool_and_state_graph_durability_sync(
    app_engine: Engine, app_db_url: str
) -> None:
    class DemoState(TypedDict):
        value: int

    def step_one(state: DemoState) -> dict[str, int]:
        return {"value": state["value"] + 1}

    builder = StateGraph(DemoState)
    builder.add_node("step_one", step_one)
    builder.add_edge(START, "step_one")
    builder.add_edge("step_one", END)

    run_id = _create_run(app_engine)
    lease = acquire(app_engine, run_id, "worker-a", ttl=30)
    assert lease is not None
    dsn = to_psycopg_dsn(app_db_url)

    with ConnectionPool(
        dsn,
        min_size=1,
        max_size=2,
        kwargs={"autocommit": True, "prepare_threshold": 0, "row_factory": dict_row},
    ) as pool:
        saver = FencedPostgresSaver(pool, lease=lease)
        assert isinstance(saver, PostgresSaver)
        graph = builder.compile(checkpointer=saver)
        out = graph.invoke(
            {"value": 41},
            config={"configurable": {"thread_id": str(run_id)}},
            durability="sync",
        )
        assert out == {"value": 42}

        release(app_engine, lease, "completed")
        with pytest.raises(StaleLease):
            graph.invoke(
                {"value": 100},
                config={"configurable": {"thread_id": str(run_id)}},
                durability="sync",
            )
