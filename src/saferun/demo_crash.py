"""Demo crash button arming and fenced worker crash-claim helpers (S11)."""

from __future__ import annotations

import os
from dataclasses import dataclass
from typing import Literal
from uuid import UUID

from sqlalchemy import Engine, text

from saferun.leases import Lease, _insert_run_event, assert_lease

DEMO_CRASH_COOLDOWN_SECONDS = 60.0
DEMO_CRASH_EXIT_CODE = 1
# Fixed 64-bit advisory lock key dedicated exclusively to serializing crash cooldown claims.
DEMO_CRASH_ADVISORY_LOCK_KEY = 84210060

CrashClaimOutcome = Literal["fired", "skipped", "ineligible"]


class RunNotWaitingApprovalError(Exception):
    """Raised when attempting to arm a crash on a run that is not waiting_approval."""


@dataclass(frozen=True)
class ArmCrashResult:
    run_id: UUID
    status: str
    already_armed: bool


def is_demo_mode_enabled() -> bool:
    return os.environ.get("DEMO_MODE", "false").strip().lower() == "true"


def arm_demo_crash(
    engine: Engine,
    run_id: UUID,
    *,
    owner_subject: str,
) -> ArmCrashResult | None:
    """Arm the one-shot demo crash on a visitor's own waiting_approval run.

    Locks the ``runs`` row ``FOR UPDATE OF r`` (safe without a lease because
    ``waiting_approval`` has no active worker lease and ``fencing_token`` is left
    untouched) and emits ``demo.crash_armed`` via ``_insert_run_event`` under the
    same row lock so the SSE cursor stays monotonic.
    """
    with engine.begin() as conn:
        row = conn.execute(
            text(
                """
                SELECT r.id, r.status, r.crash_armed_at
                FROM runs r
                JOIN tickets t ON t.id = r.ticket_id
                WHERE r.id = :run_id
                  AND t.owner_subject = :owner_subject
                FOR UPDATE OF r
                """
            ),
            {"run_id": run_id, "owner_subject": owner_subject},
        ).fetchone()
        if row is None:
            return None
        if row.status != "waiting_approval":
            raise RunNotWaitingApprovalError(
                f"Run {run_id} is in status {row.status!r}, expected 'waiting_approval'"
            )
        if row.crash_armed_at is not None:
            return ArmCrashResult(run_id=row.id, status=str(row.status), already_armed=True)

        conn.execute(
            text(
                """
                UPDATE runs
                SET crash_armed_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE id = :run_id
                """
            ),
            {"run_id": row.id},
        )
        _insert_run_event(
            conn,
            run_id=row.id,
            event_type="demo.crash_armed",
            payload={"armed_by": owner_subject},
        )
        return ArmCrashResult(run_id=row.id, status=str(row.status), already_armed=False)


def _is_potentially_eligible(engine: Engine, run_id: UUID) -> bool:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT t.owner_subject, r.crash_armed_at, r.crash_fired_at
                FROM runs r
                JOIN tickets t ON t.id = r.ticket_id
                WHERE r.id = :run_id
                """
            ),
            {"run_id": run_id},
        ).fetchone()
    if row is None:
        return False
    return (
        row.owner_subject is not None
        and row.crash_armed_at is not None
        and row.crash_fired_at is None
    )


def claim_demo_crash(
    engine: Engine,
    lease: Lease,
    *,
    action_id: UUID,
    demo_mode: bool | None = None,
    cooldown_seconds: float = DEMO_CRASH_COOLDOWN_SECONDS,
) -> CrashClaimOutcome:
    """Atomically claim the one-shot, globally-cooled-down demo crash in its own tx.

    Lock ordering is always ``pg_advisory_xact_lock -> runs FOR UPDATE`` (via
    ``assert_lease``) so concurrent claims across distinct runs cannot race and
    cannot deadlock. All locks and the transaction are committed and released before
    this function returns.
    """
    enabled = is_demo_mode_enabled() if demo_mode is None else bool(demo_mode)
    if not enabled:
        return "ineligible"
    if not _is_potentially_eligible(engine, lease.run_id):
        return "ineligible"

    with engine.begin() as conn:
        conn.execute(
            text("SELECT pg_advisory_xact_lock(:lock_key)"),
            {"lock_key": DEMO_CRASH_ADVISORY_LOCK_KEY},
        )
        assert_lease(conn, lease)

        row = conn.execute(
            text(
                """
                SELECT t.owner_subject, r.crash_armed_at, r.crash_fired_at
                FROM runs r
                JOIN tickets t ON t.id = r.ticket_id
                WHERE r.id = :run_id
                """
            ),
            {"run_id": lease.run_id},
        ).fetchone()
        if (
            row is None
            or row.owner_subject is None
            or row.crash_armed_at is None
            or row.crash_fired_at is not None
        ):
            return "ineligible"

        recent_fire = conn.execute(
            text(
                """
                SELECT 1
                FROM runs
                WHERE crash_fired_at IS NOT NULL
                  AND crash_fired_at > clock_timestamp() - make_interval(secs => :cooldown_seconds)
                LIMIT 1
                """
            ),
            {"cooldown_seconds": float(cooldown_seconds)},
        ).fetchone()
        if recent_fire is not None:
            _insert_run_event(
                conn,
                run_id=lease.run_id,
                event_type="demo.crash_skipped",
                payload={"reason": "global_cooldown", "action_id": str(action_id)},
            )
            return "skipped"

        conn.execute(
            text(
                """
                UPDATE runs
                SET crash_fired_at = clock_timestamp(),
                    updated_at = clock_timestamp()
                WHERE id = :run_id
                """
            ),
            {"run_id": lease.run_id},
        )
        _insert_run_event(
            conn,
            run_id=lease.run_id,
            event_type="demo.crash_fired",
            payload={"action_id": str(action_id), "action_type": "refund"},
        )
        return "fired"


def maybe_crash_after_refund(
    engine: Engine,
    lease: Lease,
    *,
    action_id: UUID,
) -> CrashClaimOutcome:
    """Commit the crash claim if eligible, then exit immediately with os._exit."""
    outcome = claim_demo_crash(engine, lease, action_id=action_id)
    if outcome == "fired":
        os._exit(DEMO_CRASH_EXIT_CODE)
    return outcome
