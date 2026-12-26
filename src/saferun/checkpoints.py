"""Fenced LangGraph PostgreSQL checkpointer and table setup (S7)."""

from __future__ import annotations

from collections.abc import Generator, Sequence
from contextlib import contextmanager
from typing import Any

from langchain_core.runnables import RunnableConfig
from langgraph.checkpoint.base import (
    WRITES_IDX_MAP,
    ChannelVersions,
    Checkpoint,
    CheckpointMetadata,
    get_serializable_checkpoint_metadata,
)
from langgraph.checkpoint.postgres import PostgresSaver, _internal
from langgraph.checkpoint.postgres.base import (
    PRUNE_DELETE_THREADS_SQL,
    PRUNE_SNAPSHOT_SQL,
    PRUNE_STRATEGIES,
    _execute,
    _keep_latest,
    _refuse_delta_threads,
)
from langgraph.checkpoint.serde.base import SerializerProtocol
from langgraph.checkpoint.serde.types import _DeltaSnapshot
from psycopg import Connection, Cursor, Pipeline
from psycopg.rows import DictRow, dict_row
from psycopg.types.json import Jsonb
from sqlalchemy.engine import make_url

from saferun.leases import (
    ASSERT_LEASE_SELECT_PSYCOPG,
    Lease,
    StaleLease,
    validate_lease_row,
)


def to_psycopg_dsn(database_url: str) -> str:
    """Convert a SQLAlchemy PostgreSQL URL into a psycopg connection URI."""
    parsed = make_url(database_url)
    if parsed.drivername.startswith("postgresql+"):
        parsed = parsed.set(drivername="postgresql")
    return parsed.render_as_string(hide_password=False)


def setup_checkpoints(database_url: str) -> None:
    """Create or migrate LangGraph checkpoint tables outside any transaction.

    Uses autocommit=True because langgraph-checkpoint-postgres runs
    CREATE INDEX CONCURRENTLY during setup().
    """
    dsn = to_psycopg_dsn(database_url)
    with Connection.connect(
        dsn, autocommit=True, prepare_threshold=0, row_factory=dict_row
    ) as conn:
        PostgresSaver(conn).setup()


def _without_snapshot(statements: Any) -> Any:
    try:
        item = next(statements)
        while True:
            if item[0] == PRUNE_SNAPSHOT_SQL:
                item = statements.send([])
                continue
            reply = yield item
            item = statements.send(reply)
    except StopIteration:
        return


def _assert_lease_on_cursor(cur: Cursor[DictRow], lease: Lease) -> None:
    cur.execute(ASSERT_LEASE_SELECT_PSYCOPG, (lease.run_id,))
    row = cur.fetchone()
    if row is None:
        raise StaleLease(f"Lease is stale or invalid for run {lease.run_id}")
    validate_lease_row(
        lease=lease,
        status=row["status"],
        lease_owner=row["lease_owner"],
        fencing_token=row["fencing_token"],
        lease_valid=row["lease_valid"],
    )


class FencedPostgresSaver(PostgresSaver):
    """PostgresSaver bound to a single Lease; all writes are fenced in one transaction.

    Every write method locks the ``runs`` row ``FOR UPDATE``, verifies the lease
    against ``clock_timestamp()``, and executes the write on the same connection
    inside a single explicit transaction. Pipeline mode is rejected because
    fencing requires explicit transactional semantics.

    Inherited async and unimplemented write methods (``aput``, ``aput_writes``,
    ``adelete_thread``, ``aprune``, ``delete_for_runs``, ``adelete_for_runs``,
    ``copy_thread``, ``acopy_thread``) raise ``NotImplementedError``.
    """

    def __init__(
        self,
        conn: _internal.Conn,
        *,
        lease: Lease,
        pipe: Pipeline | None = None,
        serde: SerializerProtocol | None = None,
    ) -> None:
        if not isinstance(lease, Lease):
            raise TypeError(f"lease must be a Lease instance, got {type(lease).__name__}")
        if pipe is not None:
            raise ValueError("FencedPostgresSaver does not support pipeline mode")
        super().__init__(conn, pipe=None, serde=serde)
        self._lease = lease
        self._expected_thread_id = str(lease.run_id)

    @property
    def lease(self) -> Lease:
        return self._lease

    @classmethod
    @contextmanager
    def from_conn_string(  # type: ignore[override]
        cls,
        conn_string: str,
        *,
        lease: Lease,
        pipeline: bool = False,
    ) -> Generator[FencedPostgresSaver, None, None]:
        if pipeline:
            raise ValueError("FencedPostgresSaver does not support pipeline mode")
        dsn = to_psycopg_dsn(conn_string)
        with Connection.connect(
            dsn, autocommit=True, prepare_threshold=0, row_factory=dict_row
        ) as conn:
            yield cls(conn, lease=lease)

    def _validate_thread_id(self, thread_id: Any) -> str:
        if not isinstance(thread_id, str) or thread_id != self._expected_thread_id:
            raise ValueError(
                f"thread_id {thread_id!r} does not match lease run_id {self._expected_thread_id!r}"
            )
        return thread_id

    @contextmanager
    def _fenced_cursor(self) -> Generator[Cursor[DictRow], None, None]:
        with (
            self.lock,
            _internal.get_connection(self.conn) as conn,
            conn.transaction(),
            conn.cursor(binary=True, row_factory=dict_row) as cur,
        ):
            _assert_lease_on_cursor(cur, self._lease)
            yield cur

    def put(
        self,
        config: RunnableConfig,
        checkpoint: Checkpoint,
        metadata: CheckpointMetadata,
        new_versions: ChannelVersions,
    ) -> RunnableConfig:
        configurable = config["configurable"].copy()
        thread_id = self._validate_thread_id(configurable.pop("thread_id", None))
        checkpoint_ns = configurable.pop("checkpoint_ns")
        checkpoint_id = configurable.pop("checkpoint_id", None)
        copy = checkpoint.copy()
        copy["channel_values"] = copy["channel_values"].copy()
        next_config: RunnableConfig = {
            "configurable": {
                "thread_id": thread_id,
                "checkpoint_ns": checkpoint_ns,
                "checkpoint_id": checkpoint["id"],
            }
        }

        blob_values = {}
        for k, v in checkpoint["channel_values"].items():
            if isinstance(v, _DeltaSnapshot):
                blob_values[k] = copy["channel_values"].pop(k)
                copy["channel_values"][k] = True
            elif v is None or isinstance(v, (str, int, float, bool)):
                pass
            else:
                blob_values[k] = copy["channel_values"].pop(k)

        with self._fenced_cursor() as cur:
            if blob_versions := {k: v for k, v in new_versions.items() if k in blob_values}:
                cur.executemany(
                    self.UPSERT_CHECKPOINT_BLOBS_SQL,
                    self._dump_blobs(
                        thread_id,
                        checkpoint_ns,
                        blob_values,
                        blob_versions,
                    ),
                )
            cur.execute(
                self.UPSERT_CHECKPOINTS_SQL,
                (
                    thread_id,
                    checkpoint_ns,
                    checkpoint["id"],
                    checkpoint_id,
                    Jsonb(copy),
                    Jsonb(get_serializable_checkpoint_metadata(config, metadata)),
                ),
            )
        return next_config

    def put_writes(
        self,
        config: RunnableConfig,
        writes: Sequence[tuple[str, Any]],
        task_id: str,
        task_path: str = "",
    ) -> None:
        configurable = config["configurable"]
        thread_id = self._validate_thread_id(configurable.get("thread_id"))
        query = (
            self.UPSERT_CHECKPOINT_WRITES_SQL
            if all(w[0] in WRITES_IDX_MAP for w in writes)
            else self.INSERT_CHECKPOINT_WRITES_SQL
        )
        with self._fenced_cursor() as cur:
            cur.executemany(
                query,
                self._dump_writes(
                    thread_id,
                    configurable["checkpoint_ns"],
                    configurable["checkpoint_id"],
                    task_id,
                    task_path,
                    writes,
                ),
            )

    def delete_thread(self, thread_id: str) -> None:
        validated_id = self._validate_thread_id(thread_id)
        with self._fenced_cursor() as cur:
            cur.execute(
                "DELETE FROM checkpoints WHERE thread_id = %s",
                (validated_id,),
            )
            cur.execute(
                "DELETE FROM checkpoint_blobs WHERE thread_id = %s",
                (validated_id,),
            )
            cur.execute(
                "DELETE FROM checkpoint_writes WHERE thread_id = %s",
                (validated_id,),
            )

    def prune(
        self,
        thread_ids: Sequence[str],
        *,
        strategy: str = "keep_latest",
    ) -> None:
        if isinstance(thread_ids, str):
            raise TypeError("thread_ids must be a sequence of thread IDs, not a str")
        if strategy not in PRUNE_STRATEGIES:
            raise ValueError(f"Unknown prune strategy: {strategy!r}")
        validated_ids = [self._validate_thread_id(t) for t in thread_ids]
        if not validated_ids:
            return
        if strategy == "delete":
            with self._fenced_cursor() as cur:
                for sql in PRUNE_DELETE_THREADS_SQL:
                    cur.execute(sql, (validated_ids,))
            return

        # keep_latest: omit SET TRANSACTION ISOLATION LEVEL REPEATABLE READ because
        # PostgreSQL forbids SET TRANSACTION after SELECT ... FOR UPDATE; the runs row
        # lock already serializes all fenced writers for this thread_id, and staying in
        # READ COMMITTED lets FOR UPDATE see a concurrent takeover's committed token
        # and raise StaleLease instead of SerializationFailure.
        with self._fenced_cursor() as cur:
            _execute(cur, _refuse_delta_threads(validated_ids))
            for thread_id in validated_ids:
                _execute(cur, _without_snapshot(_keep_latest(thread_id)))
