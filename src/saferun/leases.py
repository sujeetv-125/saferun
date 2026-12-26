import json
from dataclasses import dataclass
from datetime import timedelta
from typing import Any
from uuid import UUID

from sqlalchemy import Connection, Engine, text

ALLOWED_RELEASE_STATUSES = frozenset(
    {"queued", "waiting_approval", "completed", "failed", "rejected"}
)


class StaleLease(Exception):
    """Raised when a run lease is missing, expired, wrong owner, wrong token, or not running."""


@dataclass(frozen=True)
class Lease:
    run_id: UUID
    owner: str
    token: int


def _ttl_seconds(ttl: timedelta | int | float) -> float:
    if isinstance(ttl, bool):
        raise ValueError("ttl must be a positive timedelta or number of seconds")
    seconds = ttl.total_seconds() if isinstance(ttl, timedelta) else float(ttl)
    if seconds <= 0:
        raise ValueError("ttl must be positive")
    return seconds


def _validate_owner(owner: str) -> str:
    if not isinstance(owner, str) or not owner.strip():
        raise ValueError("owner must be a non-blank string")
    return owner


def acquire(
    engine: Engine,
    run_id: UUID,
    owner: str,
    ttl: timedelta | int | float,
) -> Lease | None:
    """Atomically acquire a run lease using the database clock."""
    owner = _validate_owner(owner)
    seconds = _ttl_seconds(ttl)
    with engine.begin() as conn:
        row = conn.execute(
            text(
                """
                UPDATE runs
                SET status = 'running',
                    lease_owner = :owner,
                    lease_expires_at = clock_timestamp() + make_interval(secs => :ttl_seconds),
                    fencing_token = fencing_token + 1,
                    updated_at = clock_timestamp()
                WHERE id = :run_id
                  AND (
                      status = 'queued'
                      OR (
                          status = 'running'
                          AND lease_expires_at IS NOT NULL
                          AND lease_expires_at <= clock_timestamp()
                      )
                  )
                RETURNING id, lease_owner, fencing_token
                """
            ),
            {"run_id": run_id, "owner": owner, "ttl_seconds": seconds},
        ).fetchone()
    if row is None:
        return None
    return Lease(run_id=row.id, owner=row.lease_owner, token=int(row.fencing_token))


ASSERT_LEASE_SELECT_PSYCOPG = """
SELECT status,
       lease_owner,
       fencing_token,
       (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp())
           AS lease_valid
FROM runs
WHERE id = %s
FOR UPDATE
"""


def validate_lease_row(
    *,
    lease: Lease,
    status: str | None,
    lease_owner: str | None,
    fencing_token: int | None,
    lease_valid: bool | None,
) -> None:
    if (
        status != "running"
        or lease_owner != lease.owner
        or fencing_token != lease.token
        or not lease_valid
    ):
        raise StaleLease(f"Lease is stale or invalid for run {lease.run_id}")


def assert_lease(conn: Connection, lease: Lease) -> None:
    """Lock the run row FOR UPDATE and verify the lease is current and unexpired."""
    row = conn.execute(
        text(
            """
            SELECT status,
                   lease_owner,
                   fencing_token,
                   (lease_expires_at IS NOT NULL AND lease_expires_at > clock_timestamp())
                       AS lease_valid
            FROM runs
            WHERE id = :run_id
            FOR UPDATE
            """
        ),
        {"run_id": lease.run_id},
    ).fetchone()
    if row is None:
        raise StaleLease(f"Lease is stale or invalid for run {lease.run_id}")
    validate_lease_row(
        lease=lease,
        status=row.status,
        lease_owner=row.lease_owner,
        fencing_token=row.fencing_token,
        lease_valid=row.lease_valid,
    )


def renew(
    engine: Engine,
    lease: Lease,
    ttl: timedelta | int | float,
) -> Lease:
    """Extend a valid lease using the database clock."""
    seconds = _ttl_seconds(ttl)
    with engine.begin() as conn:
        assert_lease(conn, lease)
        conn.execute(
            text(
                """
                UPDATE runs
                SET lease_expires_at = clock_timestamp() + make_interval(secs => :ttl_seconds),
                    updated_at = clock_timestamp()
                WHERE id = :run_id
                """
            ),
            {"run_id": lease.run_id, "ttl_seconds": seconds},
        )
    return lease


def release(engine: Engine, lease: Lease, new_status: str) -> None:
    """Release a valid lease and transition the run to new_status."""
    if new_status not in ALLOWED_RELEASE_STATUSES:
        raise ValueError(f"Invalid release status: {new_status!r}")
    with engine.begin() as conn:
        assert_lease(conn, lease)
        conn.execute(
            text(
                """
                UPDATE runs
                SET status = :new_status,
                    lease_owner = NULL,
                    lease_expires_at = NULL,
                    updated_at = clock_timestamp()
                WHERE id = :run_id
                """
            ),
            {"run_id": lease.run_id, "new_status": new_status},
        )


def _insert_run_event(
    conn: Connection,
    *,
    run_id: UUID,
    event_type: str,
    payload: dict[str, Any],
) -> int:
    return int(
        conn.execute(
            text(
                """
                INSERT INTO run_events (run_id, type, payload)
                VALUES (:run_id, :type, CAST(:payload AS jsonb))
                RETURNING id
                """
            ),
            {
                "run_id": run_id,
                "type": event_type,
                "payload": json.dumps(payload),
            },
        ).scalar_one()
    )


def record_run_event(
    engine: Engine,
    lease: Lease,
    event_type: str,
    payload: dict[str, Any],
) -> int:
    """Append a run event guarded by assert_lease in the same transaction."""
    with engine.begin() as conn:
        assert_lease(conn, lease)
        return _insert_run_event(
            conn,
            run_id=lease.run_id,
            event_type=event_type,
            payload=payload,
        )
