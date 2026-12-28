"""Crash-recovery benchmark: real ARQ workers killed across all crash points and scenarios.

Usage:
    uv run python -m benchmarks.crash --runs 9
    uv run python -m benchmarks.crash --runs 300 --resume benchmarks/results/<file>.json
    uv run python -m benchmarks.crash --self-test
"""

from __future__ import annotations

import argparse
import hashlib
import json
import pathlib
import sys
import time
import uuid
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from typing import Any, Literal

from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

from benchmarks.common import (
    RESULTS_DIR,
    ResumeMismatchError,
    TargetGuardError,
    ValidatedTargets,
    collect_git_info,
    collect_machine_info,
    latency_summary,
    load_json_file,
    resolve_and_validate_targets,
    sanitize_text,
    utc_now_iso,
    utc_stamp,
    validate_resume_metadata,
    write_json_atomic,
    write_text_atomic,
)
from saferun.approvals import decide
from saferun.policy import compute_args_hash
from saferun.worker import HEALTH_CHECK_INTERVAL_SECONDS
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    DEFAULT_CRASH_WAIT_TIMEOUT_S,
    DEFAULT_HTTP_TIMEOUT_S,
    DEFAULT_JOB_TIMEOUT_S,
    DEFAULT_LEASE_TTL_S,
    DEFAULT_RECONCILE_INTERVAL_S,
    DEFAULT_RECONCILE_STALE_S,
    DEFAULT_RECOVERY_TIMEOUT_S,
    PAYMENTS_TEST_DB_NAME,
    PaymentsServer,
    PreparedRun,
    enqueue,
    ensure_and_reset_db,
    fetch_actions,
    fetch_events,
    fetch_operations,
    fetch_run,
    flush_redis,
    prepare_agent_run,
    start_worker,
    truncate_app_tables,
    truncate_payments_tables,
    wait_for_run_status,
    wait_for_sigkill,
)

CrashScenario = Literal["auto_refund", "approved_refund", "replacement"]
SCENARIOS: tuple[CrashScenario, ...] = ("auto_refund", "approved_refund", "replacement")

ALL_CRASH_POINTS: tuple[str, ...] = (
    "after_acquire",
    "after_llm",
    "after_plan_saved",
    "after_interrupt_saved",
    "after_resume",
    "after_start:refund",
    "after_response:refund",
    "after_finish:refund",
    "after_start:replacement",
    "after_response:replacement",
    "after_finish:replacement",
    "after_start:email",
    "after_response:email",
    "after_finish:email",
    "before_release",
)

# Ordered so even a small pilot (e.g. 9 runs) hits diverse lifecycle stages immediately.
VALID_CRASH_POINTS_BY_SCENARIO: dict[CrashScenario, tuple[str, ...]] = {
    "auto_refund": (
        "after_response:refund",
        "after_acquire",
        "after_finish:email",
        "after_llm",
        "after_plan_saved",
        "after_start:refund",
        "after_finish:refund",
        "after_start:email",
        "after_response:email",
        "before_release",
    ),
    "approved_refund": (
        "after_interrupt_saved",
        "after_resume",
        "after_response:refund",
        "after_acquire",
        "after_llm",
        "after_plan_saved",
        "before_release",
        "after_start:refund",
        "after_finish:refund",
        "after_start:email",
        "after_response:email",
        "after_finish:email",
    ),
    "replacement": (
        "after_response:replacement",
        "after_llm",
        "after_plan_saved",
        "after_acquire",
        "after_start:replacement",
        "after_finish:replacement",
        "after_start:email",
        "after_response:email",
        "after_finish:email",
        "before_release",
    ),
}

PHASE_2_APPROVAL_CRASH_POINTS = frozenset(
    {
        "after_resume",
        "after_start:refund",
        "after_response:refund",
        "after_finish:refund",
        "after_start:email",
        "after_response:email",
        "after_finish:email",
    }
)

SCHEDULE_VERSION = 1
AUTO_REFUND_AMOUNT_CENTS = 2000
APPROVED_REFUND_AMOUNT_CENTS = 5001
REPLACEMENT_PRICE_CENTS = 3000


def impossible_combinations() -> list[dict[str, str]]:
    """Return every (scenario, crash_point) pair that cannot happen, with its reason."""
    items: list[dict[str, str]] = []
    for scenario in SCENARIOS:
        valid = set(VALID_CRASH_POINTS_BY_SCENARIO[scenario])
        for point in ALL_CRASH_POINTS:
            if point in valid:
                continue
            if point in ("after_interrupt_saved", "after_resume"):
                reason = f"{scenario} is automatic and never pauses for human approval"
            elif point.endswith(":replacement"):
                reason = f"{scenario} creates no replacement action"
            elif point.endswith(":refund"):
                reason = f"{scenario} creates no refund action"
            else:
                reason = f"{point} is not reachable in {scenario}"
            items.append({"scenario": scenario, "crash_point": point, "reason": reason})
    return items


@dataclass(frozen=True)
class ScheduledRun:
    index: int
    scenario: CrashScenario
    crash_point: str


def build_crash_schedule(total_runs: int) -> list[ScheduledRun]:
    """Spread runs evenly over the 3 scenarios and each scenario's valid crash points."""
    if total_runs <= 0:
        raise ValueError(f"total_runs must be positive, got {total_runs}")
    scenario_counts: dict[CrashScenario, int] = {s: 0 for s in SCENARIOS}
    schedule: list[ScheduledRun] = []
    for idx in range(total_runs):
        scenario = SCENARIOS[idx % len(SCENARIOS)]
        points = VALID_CRASH_POINTS_BY_SCENARIO[scenario]
        point = points[scenario_counts[scenario] % len(points)]
        scenario_counts[scenario] += 1
        schedule.append(ScheduledRun(index=idx, scenario=scenario, crash_point=point))
    return schedule


@dataclass(frozen=True)
class ActionSnapshot:
    id: str
    type: str
    order_id: str | None
    amount_cents: int | None
    args: dict[str, Any]
    args_hash: str
    idempotency_key: str


@dataclass
class CrashCheckResult:
    passed: bool
    duplicates: list[str] = field(default_factory=list)
    missing_actions: list[str] = field(default_factory=list)
    wrong_args: list[str] = field(default_factory=list)
    stuck_reasons: list[str] = field(default_factory=list)

    @property
    def has_duplicate(self) -> bool:
        return bool(self.duplicates)

    @property
    def has_missing(self) -> bool:
        return bool(self.missing_actions)

    @property
    def has_wrong_args(self) -> bool:
        return bool(self.wrong_args)

    @property
    def is_stuck(self) -> bool:
        return bool(self.stuck_reasons)

    def all_errors(self) -> list[str]:
        return [
            *self.duplicates,
            *self.missing_actions,
            *self.wrong_args,
            *self.stuck_reasons,
        ]

    def to_dict(self) -> dict[str, Any]:
        return {
            "passed": self.passed,
            "duplicates": self.duplicates,
            "missing_actions": self.missing_actions,
            "wrong_args": self.wrong_args,
            "stuck_reasons": self.stuck_reasons,
        }


def default_timer_settings() -> dict[str, float]:
    return {
        "lease_ttl_s": DEFAULT_LEASE_TTL_S,
        "http_timeout_s": DEFAULT_HTTP_TIMEOUT_S,
        "job_timeout_s": DEFAULT_JOB_TIMEOUT_S,
        "reconcile_interval_s": DEFAULT_RECONCILE_INTERVAL_S,
        "reconcile_stale_s": DEFAULT_RECONCILE_STALE_S,
        "in_progress_timeout_s": DEFAULT_JOB_TIMEOUT_S + 10.0,
        "health_check_interval_s": float(HEALTH_CHECK_INTERVAL_SECONDS),
        "crash_wait_timeout_s": DEFAULT_CRASH_WAIT_TIMEOUT_S,
        "recovery_timeout_s": DEFAULT_RECOVERY_TIMEOUT_S,
    }


def normalize_timers(timers: Mapping[str, float]) -> dict[str, float]:
    """Return timers with string keys in sorted order and float values."""
    normalized: dict[str, float] = {}
    for key in sorted(timers):
        value = timers[key]
        if isinstance(value, bool) or not isinstance(value, (int, float)):
            raise ValueError(f"timer {key!r} must be numeric, got {value!r}")
        normalized[str(key)] = float(value)
    return normalized


def schedule_sha256(schedule: Sequence[ScheduledRun]) -> str:
    """Return SHA-256 of the canonical crash schedule (excluding timestamps/paths)."""
    canonical = json.dumps(
        [
            {
                "index": item.index,
                "scenario": item.scenario,
                "crash_point": item.crash_point,
            }
            for item in schedule
        ],
        sort_keys=True,
        separators=(",", ":"),
    )
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def build_settings(
    total_runs: int, targets: ValidatedTargets, timers: Mapping[str, float]
) -> dict[str, Any]:
    schedule = build_crash_schedule(total_runs)
    return {
        "schedule_version": SCHEDULE_VERSION,
        "total_runs": total_runs,
        "scenarios": list(SCENARIOS),
        "crash_points": list(ALL_CRASH_POINTS),
        "scenario_amounts_cents": {
            "approved_refund": APPROVED_REFUND_AMOUNT_CENTS,
            "auto_refund": AUTO_REFUND_AMOUNT_CENTS,
            "replacement_price": REPLACEMENT_PRICE_CENTS,
        },
        "schedule_sha256": schedule_sha256(schedule),
        "timers": normalize_timers(timers),
        "targets": targets.redacted_summary(),
    }


def _normalized_resume_settings(settings: Mapping[str, Any]) -> dict[str, Any]:
    """Normalize settings values so JSON int/float or key ordering cannot break matching."""
    normalized = dict(settings)
    timers = normalized.get("timers")
    if isinstance(timers, Mapping):
        try:
            normalized["timers"] = normalize_timers(timers)
        except ValueError:
            pass
    targets = normalized.get("targets")
    if isinstance(targets, Mapping):
        normalized["targets"] = {str(k): str(v) for k, v in sorted(targets.items())}
    amounts = normalized.get("scenario_amounts_cents")
    if isinstance(amounts, Mapping):
        normalized["scenario_amounts_cents"] = {str(k): v for k, v in sorted(amounts.items())}
    return normalized


def _validate_saved_results(
    saved: Mapping[str, Any],
    *,
    path: pathlib.Path,
    total_runs: int,
    schedule: Sequence[ScheduledRun] | None,
) -> set[int]:
    """Validate saved result records and return their unique schedule indices."""
    results = saved.get("results")
    if not isinstance(results, list):
        raise ResumeMismatchError(f"Saved benchmark file {path} is missing a results list")
    seen: set[int] = set()
    for pos, record in enumerate(results):
        if not isinstance(record, Mapping):
            raise ResumeMismatchError(
                f"Saved benchmark file {path} has non-object result at position {pos}"
            )
        raw_index = record.get("index")
        if isinstance(raw_index, bool) or not isinstance(raw_index, int):
            raise ResumeMismatchError(
                f"Saved benchmark file {path} has invalid result index {raw_index!r} "
                f"at position {pos}"
            )
        if raw_index < 0 or raw_index >= total_runs:
            raise ResumeMismatchError(
                f"Saved benchmark file {path} has out-of-range index {raw_index} "
                f"for total_runs={total_runs}"
            )
        if raw_index in seen:
            raise ResumeMismatchError(
                f"Saved benchmark file {path} has duplicate result for index {raw_index}"
            )
        if schedule is not None:
            expected = schedule[raw_index]
            if (
                record.get("scenario") != expected.scenario
                or record.get("crash_point") != expected.crash_point
            ):
                raise ResumeMismatchError(
                    f"Saved benchmark file {path} index {raw_index} has "
                    f"({record.get('scenario')!r}, {record.get('crash_point')!r}), "
                    f"expected ({expected.scenario!r}, {expected.crash_point!r})"
                )
        seen.add(raw_index)
    return seen


def _load_crash_payload(path: pathlib.Path) -> dict[str, Any]:
    try:
        saved = load_json_file(path)
    except (OSError, json.JSONDecodeError, ValueError) as exc:
        raise ResumeMismatchError(f"Cannot read benchmark file {path}: {exc}") from exc
    if saved.get("kind") != "crash_benchmark":
        raise ResumeMismatchError(
            f"Cannot resume {path}: expected kind 'crash_benchmark', got {saved.get('kind')!r}"
        )
    return saved


def _extract_saved_total_runs(saved: Mapping[str, Any], path: pathlib.Path) -> int:
    saved_settings = saved.get("settings")
    if not isinstance(saved_settings, Mapping):
        raise ResumeMismatchError(f"Saved benchmark file {path} is missing settings metadata")
    raw_total = saved_settings.get("total_runs")
    if isinstance(raw_total, bool) or not isinstance(raw_total, int) or raw_total <= 0:
        raise ResumeMismatchError(
            f"Saved benchmark file {path} has invalid settings.total_runs={raw_total!r}"
        )
    return raw_total


def _validate_crash_resume(
    saved: Mapping[str, Any],
    *,
    path: pathlib.Path,
    expected_runs: int,
    current_git: Mapping[str, Any],
    current_settings: Mapping[str, Any],
    schedule: Sequence[ScheduledRun],
) -> set[int]:
    saved_runs = _extract_saved_total_runs(saved, path)
    if saved_runs != expected_runs:
        raise ResumeMismatchError(
            f"Cannot resume {path}: saved total_runs {saved_runs} != requested runs {expected_runs}"
        )
    normalized_saved = dict(saved)
    saved_settings = saved.get("settings")
    if isinstance(saved_settings, Mapping):
        normalized_saved["settings"] = _normalized_resume_settings(saved_settings)
    validate_resume_metadata(
        normalized_saved,
        current_git=current_git,
        current_settings=_normalized_resume_settings(current_settings),
    )
    return _validate_saved_results(saved, path=path, total_runs=expected_runs, schedule=schedule)


def _discover_existing_crash_run(
    output_dir: pathlib.Path,
    *,
    expected_runs: int,
    current_git: Mapping[str, Any],
    current_settings: Mapping[str, Any],
    schedule: Sequence[ScheduledRun],
) -> tuple[pathlib.Path, dict[str, Any], set[int], bool] | None:
    """Inspect existing crash_benchmark files in output_dir for auto-resume or mismatch."""
    if not output_dir.exists():
        return None
    matching_partial: list[tuple[pathlib.Path, dict[str, Any], set[int]]] = []
    matching_complete: list[tuple[pathlib.Path, dict[str, Any], set[int]]] = []
    mismatched_partial: list[str] = []

    for candidate in sorted(output_dir.glob("crash_*.json")):
        try:
            saved = load_json_file(candidate)
        except (OSError, json.JSONDecodeError, ValueError) as exc:
            raise ResumeMismatchError(
                f"Cannot inspect existing benchmark file {candidate}: {exc}"
            ) from exc
        if saved.get("kind") == "crash_self_test":
            continue
        if saved.get("kind") != "crash_benchmark":
            raise ResumeMismatchError(
                f"Unexpected benchmark file {candidate}: kind={saved.get('kind')!r}"
            )
        saved_runs = _extract_saved_total_runs(saved, candidate)
        saved_indices = _validate_saved_results(
            saved, path=candidate, total_runs=saved_runs, schedule=None
        )
        is_complete = saved_indices == set(range(saved_runs))

        try:
            done_indices = _validate_crash_resume(
                saved,
                path=candidate,
                expected_runs=expected_runs,
                current_git=current_git,
                current_settings=current_settings,
                schedule=schedule,
            )
        except ResumeMismatchError as exc:
            if not is_complete:
                mismatched_partial.append(
                    f"{candidate} ({len(saved_indices)}/{saved_runs} runs): {exc}"
                )
            continue

        if is_complete:
            matching_complete.append((candidate, saved, done_indices))
        else:
            matching_partial.append((candidate, saved, done_indices))

    if mismatched_partial:
        raise ResumeMismatchError(
            "Existing partial crash benchmark results do not match the requested commit, "
            "total runs, or settings; refusing to start over or mix records:\n  - "
            + "\n  - ".join(mismatched_partial)
        )
    if matching_partial and matching_complete:
        paths = [str(p) for p, _, _ in (*matching_partial, *matching_complete)]
        raise ResumeMismatchError(
            f"Found both partial and complete matching crash benchmark files: {', '.join(paths)}"
        )
    if len(matching_partial) > 1:
        paths = [str(p) for p, _, _ in matching_partial]
        raise ResumeMismatchError(
            "Found multiple matching partial crash benchmark files; pass --resume <path> "
            f"or remove extras: {', '.join(paths)}"
        )
    if len(matching_complete) > 1:
        paths = [str(p) for p, _, _ in matching_complete]
        raise ResumeMismatchError(
            f"Found multiple matching complete crash benchmark files: {', '.join(paths)}"
        )
    if matching_partial:
        path, payload, done_indices = matching_partial[0]
        return path, payload, done_indices, False
    if matching_complete:
        path, payload, done_indices = matching_complete[0]
        return path, payload, done_indices, True
    return None


def _snapshot_actions(app_engine: Engine, run_id: uuid.UUID) -> list[ActionSnapshot]:
    return [
        ActionSnapshot(
            id=str(a.id),
            type=str(a.type),
            order_id=str(a.order_id) if a.order_id is not None else None,
            amount_cents=int(a.amount_cents) if a.amount_cents is not None else None,
            args=dict(a.args),
            args_hash=str(a.args_hash),
            idempotency_key=str(a.idempotency_key),
        )
        for a in fetch_actions(app_engine, run_id)
    ]


def _count_checkpoints(app_engine: Engine, run_id: uuid.UUID) -> int:
    with app_engine.connect() as conn:
        return int(
            conn.execute(
                text("SELECT count(*) FROM checkpoints WHERE thread_id = :tid"),
                {"tid": str(run_id)},
            ).scalar_one()
        )


def _has_interrupt_write(app_engine: Engine, run_id: uuid.UUID) -> bool:
    with app_engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT 1
                FROM checkpoint_writes
                WHERE thread_id = :tid AND channel = '__interrupt__'
                LIMIT 1
                """
            ),
            {"tid": str(run_id)},
        ).fetchone()
    return row is not None


def _count_approvals(app_engine: Engine, run_id: uuid.UUID) -> int:
    with app_engine.connect() as conn:
        return int(
            conn.execute(
                text(
                    """
                    SELECT count(*)
                    FROM approvals ap
                    JOIN actions a ON a.id = ap.action_id
                    WHERE a.run_id = :run_id
                    """
                ),
                {"run_id": run_id},
            ).scalar_one()
        )


def confirm_crash_state(
    app_engine: Engine,
    payments_engine: Engine,
    *,
    run_id: uuid.UUID,
    scenario: CrashScenario,
    crash_point: str,
    phase: int,
) -> tuple[bool, str]:
    """Verify database state proves the SIGKILL happened at the intended crash point."""
    run_row = fetch_run(app_engine, run_id)
    actions = fetch_actions(app_engine, run_id)
    actions_by_type = {str(a.type): a for a in actions}
    events = fetch_events(app_engine, run_id)
    plan_events = [e for e in events if e.type in ("plan.saved", "plan.rejected", "plan.no_action")]
    ops = fetch_operations(payments_engine)
    ops_by_key = {str(op.idempotency_key): op for op in ops}

    if run_row.status != "running":
        return False, f"expected run status 'running' at crash, got {run_row.status!r}"

    if crash_point == "after_acquire":
        if actions or _count_checkpoints(app_engine, run_id) != 0 or ops:
            return False, "after_acquire state had unexpected actions, checkpoints, or operations"
        return True, "confirmed at after_acquire"

    if crash_point == "after_llm":
        if actions or plan_events or ops or _count_checkpoints(app_engine, run_id) < 1:
            return (
                False,
                f"after_llm mismatch: actions={len(actions)}, plan_events={len(plan_events)}, "
                f"ops={len(ops)}, checkpoints={_count_checkpoints(app_engine, run_id)}",
            )
        return True, "confirmed at after_llm"

    if crash_point == "after_plan_saved":
        if len(plan_events) != 1 or plan_events[0].type != "plan.saved":
            return False, f"after_plan_saved expected 1 plan.saved event, got {plan_events!r}"
        if ops:
            return False, f"after_plan_saved expected 0 operations, got {len(ops)}"
        if not actions:
            return False, "after_plan_saved expected saved actions"
        return True, "confirmed at after_plan_saved"

    if crash_point == "after_interrupt_saved":
        if scenario != "approved_refund":
            return False, f"after_interrupt_saved invalid for {scenario}"
        if not _has_interrupt_write(app_engine, run_id):
            return False, "after_interrupt_saved missing __interrupt__ checkpoint write"
        if ops or actions_by_type.get("refund") is None:
            return False, "after_interrupt_saved missing awaiting refund or had operations"
        if actions_by_type["refund"].status != "awaiting_approval":
            return (
                False,
                f"after_interrupt_saved refund status={actions_by_type['refund'].status!r}",
            )
        return True, "confirmed at after_interrupt_saved"

    if crash_point == "after_resume":
        if _count_approvals(app_engine, run_id) != 1 or ops:
            return False, "after_resume expected 1 approval and 0 operations"
        refund_action = actions_by_type.get("refund")
        if refund_action is None or refund_action.status != "approved":
            return False, "after_resume expected approved refund action"
        return True, "confirmed at after_resume"

    if crash_point.startswith(("after_start:", "after_response:", "after_finish:")):
        stage, target_type = crash_point.split(":", 1)
        target_action = actions_by_type.get(target_type)
        if target_action is None:
            return False, f"{crash_point} missing action {target_type!r}"
        has_op = str(target_action.idempotency_key) in ops_by_key
        if stage == "after_start":
            if target_action.status != "executing" or has_op:
                return (
                    False,
                    f"{crash_point} expected executing without op "
                    f"(status={target_action.status!r}, has_op={has_op})",
                )
            return True, f"confirmed at {crash_point}"
        if stage == "after_response":
            if target_action.status != "executing" or not has_op:
                return (
                    False,
                    f"{crash_point} expected executing with committed op "
                    f"(status={target_action.status!r}, has_op={has_op})",
                )
            return True, f"confirmed at {crash_point}"
        if stage == "after_finish":
            if target_action.status != "succeeded" or not has_op:
                return (
                    False,
                    f"{crash_point} expected succeeded with committed op "
                    f"(status={target_action.status!r}, has_op={has_op})",
                )
            return True, f"confirmed at {crash_point}"

    if crash_point == "before_release":
        if scenario == "approved_refund" and phase == 1:
            refund_action = actions_by_type.get("refund")
            if refund_action is None or refund_action.status != "awaiting_approval" or ops:
                return False, "before_release (phase 1) expected awaiting_approval refund and 0 ops"
            return True, "confirmed at before_release (phase 1)"
        if not actions or not all(a.status == "succeeded" for a in actions):
            return False, "before_release expected all actions succeeded"
        if len(ops) != len(actions):
            return False, f"before_release expected {len(actions)} ops, got {len(ops)}"
        return True, "confirmed at before_release"

    return False, f"unknown crash_point {crash_point!r}"


def check_crash_run(
    app_engine: Engine,
    payments_engine: Engine,
    *,
    run_id: uuid.UUID,
    order_id: uuid.UUID,
    customer_email: str,
    scenario: CrashScenario,
    expected_amount_cents: int | None,
    pre_recovery_actions: Sequence[ActionSnapshot] = (),
) -> CrashCheckResult:
    """Independently verify app DB and payments DB invariants after crash recovery."""
    result = CrashCheckResult(passed=True)

    expected_money_type = "replacement" if scenario == "replacement" else "refund"
    expected_template = "replacement_sent" if scenario == "replacement" else "refund_issued"
    expected_is_auto = scenario != "approved_refund"

    run_row = fetch_run(app_engine, run_id)
    if run_row.status != "completed":
        result.stuck_reasons.append(f"run status={run_row.status!r}, expected 'completed'")
    if run_row.lease_owner is not None:
        result.stuck_reasons.append(f"lease_owner not cleared: {run_row.lease_owner!r}")
    if run_row.lease_expires_at is not None:
        result.stuck_reasons.append(f"lease_expires_at not cleared: {run_row.lease_expires_at!r}")

    events = fetch_events(app_engine, run_id)
    plan_events = [e for e in events if e.type in ("plan.saved", "plan.rejected", "plan.no_action")]
    if len(plan_events) != 1 or plan_events[0].type != "plan.saved":
        result.wrong_args.append(
            f"expected exactly 1 plan.saved event, got {[e.type for e in plan_events]!r}"
        )

    actions = fetch_actions(app_engine, run_id)
    money_actions = [a for a in actions if a.type in ("refund", "replacement")]
    email_actions = [a for a in actions if a.type == "email"]
    other_actions = [a for a in actions if a.type not in ("refund", "replacement", "email")]

    if other_actions:
        result.duplicates.append(f"unexpected app action types: {[a.type for a in other_actions]}")

    expected_money_actions = [a for a in money_actions if a.type == expected_money_type]
    wrong_money_actions = [a for a in money_actions if a.type != expected_money_type]
    if wrong_money_actions:
        result.wrong_args.append(
            f"unexpected money action type(s) in app DB: {[a.type for a in wrong_money_actions]}"
        )
    if len(expected_money_actions) == 0:
        result.missing_actions.append(f"missing {expected_money_type} action in app DB")
    elif len(expected_money_actions) > 1:
        result.duplicates.append(
            f"duplicate {expected_money_type} actions in app DB: {len(expected_money_actions)}"
        )

    if len(email_actions) == 0:
        result.missing_actions.append("missing email action in app DB")
    elif len(email_actions) > 1:
        result.duplicates.append(f"duplicate email actions in app DB: {len(email_actions)}")

    actions_by_id = {str(a.id): a for a in actions}
    for snap in pre_recovery_actions:
        actual = actions_by_id.get(snap.id)
        if actual is None:
            result.missing_actions.append(f"saved action {snap.id} ({snap.type}) disappeared")
            continue
        if actual.idempotency_key != snap.idempotency_key:
            result.wrong_args.append(
                f"{snap.type} idempotency_key changed: {snap.idempotency_key!r} -> "
                f"{actual.idempotency_key!r}"
            )
        if dict(actual.args) != snap.args:
            result.wrong_args.append(
                f"{snap.type} args changed: {snap.args!r} -> {dict(actual.args)!r}"
            )
        if actual.args_hash != snap.args_hash:
            result.wrong_args.append(
                f"{snap.type} args_hash changed: {snap.args_hash!r} -> {actual.args_hash!r}"
            )

    for action in actions:
        if action.status != "succeeded":
            result.stuck_reasons.append(
                f"app action {action.type} status={action.status!r}, expected 'succeeded'"
            )
        expected_key = f"{run_id}:{action.type}"
        if action.idempotency_key != expected_key:
            result.wrong_args.append(
                f"app action {action.type} idempotency_key={action.idempotency_key!r}, "
                f"expected {expected_key!r}"
            )
        recomputed_hash = compute_args_hash(str(action.type), dict(action.args))
        if action.args_hash != recomputed_hash:
            result.wrong_args.append(
                f"app action {action.type} args_hash mismatch: "
                f"stored={action.args_hash!r}, computed={recomputed_hash!r}"
            )
        if action.order_id != order_id:
            result.wrong_args.append(
                f"app action {action.type} order_id={action.order_id}, expected {order_id}"
            )
        if action.type == expected_money_type:
            if bool(action.is_auto) != expected_is_auto:
                result.wrong_args.append(
                    f"app action {action.type} is_auto={action.is_auto}, "
                    f"expected {expected_is_auto}"
                )
            if expected_money_type == "refund":
                if action.amount_cents != expected_amount_cents:
                    result.wrong_args.append(
                        f"app refund amount_cents={action.amount_cents}, "
                        f"expected {expected_amount_cents}"
                    )
                if action.args.get("amount_cents") != expected_amount_cents:
                    result.wrong_args.append(
                        f"app refund args.amount_cents={action.args.get('amount_cents')}, "
                        f"expected {expected_amount_cents}"
                    )
            else:
                if action.amount_cents is not None:
                    result.wrong_args.append(
                        f"app replacement amount_cents={action.amount_cents}, expected None"
                    )
        if action.type == "email":
            if action.args.get("template") != expected_template:
                result.wrong_args.append(
                    f"app email template={action.args.get('template')!r}, "
                    f"expected {expected_template!r}"
                )
            if action.args.get("to") != customer_email:
                result.wrong_args.append(
                    f"app email to={action.args.get('to')!r}, expected {customer_email!r}"
                )

    if scenario == "approved_refund":
        approval_events = [e for e in events if e.type == "approval.approved"]
        if len(approval_events) != 1:
            result.wrong_args.append(
                f"expected 1 approval.approved event, got {len(approval_events)}"
            )
        if _count_approvals(app_engine, run_id) != 1:
            result.wrong_args.append(
                f"expected 1 approvals row, got {_count_approvals(app_engine, run_id)}"
            )

    # Independent check against payments database (never deduplicating by idempotency_key).
    ops = fetch_operations(payments_engine)
    money_ops = [op for op in ops if op.type in ("refund", "replacement")]
    email_ops = [op for op in ops if op.type == "email"]
    other_ops = [op for op in ops if op.type not in ("refund", "replacement", "email")]

    if other_ops:
        result.duplicates.append(
            f"unexpected payments operation types: {[op.type for op in other_ops]}"
        )

    expected_money_ops = [op for op in money_ops if op.type == expected_money_type]
    wrong_money_ops = [op for op in money_ops if op.type != expected_money_type]
    if wrong_money_ops:
        result.wrong_args.append(
            f"unexpected money operation type(s) in payments DB: "
            f"{[(op.type, op.idempotency_key) for op in wrong_money_ops]}"
        )
    if len(expected_money_ops) == 0:
        result.missing_actions.append(f"missing {expected_money_type} operation in payments DB")
    elif len(expected_money_ops) > 1:
        keys = [str(op.idempotency_key) for op in expected_money_ops]
        result.duplicates.append(
            f"duplicate {expected_money_type} operations in payments DB "
            f"({len(expected_money_ops)} rows, keys={keys})"
        )

    if len(email_ops) == 0:
        result.missing_actions.append("missing email operation in payments DB")
    elif len(email_ops) > 1:
        keys = [str(op.idempotency_key) for op in email_ops]
        result.duplicates.append(
            f"duplicate email operations in payments DB ({len(email_ops)} rows, keys={keys})"
        )

    ops_by_key = {str(op.idempotency_key): op for op in ops}
    for action in actions:
        op = ops_by_key.get(str(action.idempotency_key))
        if op is None:
            result.missing_actions.append(
                f"payments DB missing operation for saved key {action.idempotency_key!r}"
            )
            continue
        if op.type != action.type:
            result.wrong_args.append(
                f"payments op type={op.type!r} != app action type={action.type!r}"
            )
        if op.request_hash != action.args_hash:
            result.wrong_args.append(
                f"payments op request_hash={op.request_hash!r} "
                f"!= app args_hash={action.args_hash!r}"
            )
        if op.order_id != order_id:
            result.wrong_args.append(f"payments op order_id={op.order_id} != expected {order_id}")
        if action.type == "refund":
            if op.amount_cents != expected_amount_cents:
                result.wrong_args.append(
                    f"payments refund amount_cents={op.amount_cents} != {expected_amount_cents}"
                )
            if op.recipient is not None or op.template is not None:
                result.wrong_args.append("payments refund unexpectedly has email fields")
        elif action.type == "replacement":
            if op.amount_cents is not None or op.recipient is not None or op.template is not None:
                result.wrong_args.append(
                    "payments replacement unexpectedly has amount/email fields"
                )
        elif action.type == "email":
            if op.amount_cents is not None:
                result.wrong_args.append("payments email unexpectedly has amount_cents")
            if op.recipient != customer_email:
                result.wrong_args.append(
                    f"payments email recipient={op.recipient!r} != {customer_email!r}"
                )
            if op.template != expected_template:
                result.wrong_args.append(
                    f"payments email template={op.template!r} != {expected_template!r}"
                )
        if op.response != action.result:
            result.wrong_args.append(f"payments op response != app action result for {action.type}")

    result.passed = not result.all_errors()
    return result


def prepare_replacement_agent_run(
    app_engine: Engine,
    *,
    price_cents: int = REPLACEMENT_PRICE_CENTS,
) -> PreparedRun:
    """Create a queued replacement agent run with NO pre-saved actions."""
    cid = uuid.uuid4()
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Agent Crash User')"
            ),
            {"id": cid, "email": f"{cid}@example.com"},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Crash Headset', :price, 'delivered',
                        clock_timestamp() - interval '2 days')
                """
            ),
            {"id": oid, "cid": cid, "price": price_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, 'Replacement request',
                        'Item arrived cracked. Please send a replacement.', :order_ref)
                """
            ),
            {"id": tid, "cid": cid, "order_ref": str(oid)},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return PreparedRun(
        customer_id=cid,
        order_id=oid,
        ticket_id=tid,
        run_id=rid,
        scenario="replacement_email",
        actions=(),
    )


def _prepare_scenario(
    app_engine: Engine, scenario: CrashScenario
) -> tuple[PreparedRun, int | None]:
    if scenario == "auto_refund":
        return (
            prepare_agent_run(
                app_engine,
                amount_cents=AUTO_REFUND_AMOUNT_CENTS,
                price_cents=AUTO_REFUND_AMOUNT_CENTS,
            ),
            AUTO_REFUND_AMOUNT_CENTS,
        )
    if scenario == "approved_refund":
        return (
            prepare_agent_run(
                app_engine,
                amount_cents=APPROVED_REFUND_AMOUNT_CENTS,
                price_cents=APPROVED_REFUND_AMOUNT_CENTS,
            ),
            APPROVED_REFUND_AMOUNT_CENTS,
        )
    return (
        prepare_replacement_agent_run(app_engine, price_cents=REPLACEMENT_PRICE_CENTS),
        None,
    )


def _execute_single_crash_run(
    item: ScheduledRun,
    *,
    targets: ValidatedTargets,
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    timers: dict[str, float],
) -> dict[str, Any]:
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    payments_server.clear_faults()
    flush_redis(targets.redis_url)

    started_wall = time.monotonic()
    prepared, expected_amount = _prepare_scenario(app_engine, item.scenario)
    customer_email = f"{prepared.customer_id}@example.com"
    is_phase_2 = (
        item.scenario == "approved_refund" and item.crash_point in PHASE_2_APPROVAL_CRASH_POINTS
    )
    phase = 2 if is_phase_2 else 1
    recovery_target = (
        "waiting_approval" if (item.scenario == "approved_refund" and phase == 1) else "completed"
    )

    record: dict[str, Any] = {
        "index": item.index,
        "scenario": item.scenario,
        "crash_point": item.crash_point,
        "phase": phase,
        "recovery_target": recovery_target,
        "run_id": str(prepared.run_id),
        "crash_confirmed": False,
        "crash_confirmation_detail": "",
        "recovery_time_s": None,
        "total_time_s": None,
        "passed": False,
        "check": None,
        "error": None,
    }

    worker_a = None
    worker_b = None
    worker_c = None
    try:
        worker_kwargs = {
            "app_db_url": targets.app_db_url,
            "payments_url": payments_server.base_url,
            "redis_url": targets.redis_url,
            "lease_ttl_s": timers["lease_ttl_s"],
            "http_timeout_s": timers["http_timeout_s"],
            "job_timeout_s": timers["job_timeout_s"],
            "reconcile_interval_s": timers["reconcile_interval_s"],
            "reconcile_stale_s": timers["reconcile_stale_s"],
        }

        if is_phase_2:
            worker_a = start_worker(
                name=f"bench-a-{item.index}",
                crash_point=None,
                wait_for_health=True,
                **worker_kwargs,
            )
            enqueue(targets.redis_url, prepared.run_id)
            wait_for_run_status(
                app_engine,
                prepared.run_id,
                "waiting_approval",
                timeout_s=timers["recovery_timeout_s"],
                watch_workers=(worker_a,),
            )
            worker_a.stop()
            worker_a = None

            awaiting_actions = fetch_actions(app_engine, prepared.run_id)
            if len(awaiting_actions) != 1 or awaiting_actions[0].status != "awaiting_approval":
                raise RuntimeError(
                    f"expected 1 awaiting_approval action before phase 2, got {awaiting_actions}"
                )
            refund_action = awaiting_actions[0]
            decide(
                refund_action.id,
                refund_action.args_hash,
                "approved",
                "bench-approver",
                engine=app_engine,
                redis_url=targets.redis_url,
                enqueue_fn=lambda _: None,
            )

            worker_b = start_worker(
                name=f"bench-b-{item.index}",
                crash_point=item.crash_point,
                crash_mode="kill",
                wait_for_health=True,
                **worker_kwargs,
            )
            enqueue(targets.redis_url, prepared.run_id)
            wait_for_sigkill(worker_b, timeout_s=timers["crash_wait_timeout_s"])
            recovery_start = time.monotonic()
            worker_b.stop()
            worker_b = None

            confirmed, detail = confirm_crash_state(
                app_engine,
                payments_engine,
                run_id=prepared.run_id,
                scenario=item.scenario,
                crash_point=item.crash_point,
                phase=2,
            )
            record["crash_confirmed"] = confirmed
            record["crash_confirmation_detail"] = detail
            pre_snapshot = _snapshot_actions(app_engine, prepared.run_id)

            worker_c = start_worker(
                name=f"bench-c-{item.index}",
                crash_point=None,
                wait_for_health=False,
                **worker_kwargs,
            )
            wait_for_run_status(
                app_engine,
                prepared.run_id,
                "completed",
                timeout_s=timers["recovery_timeout_s"],
                watch_workers=(worker_c,),
            )
            record["recovery_time_s"] = round(time.monotonic() - recovery_start, 4)
        else:
            worker_a = start_worker(
                name=f"bench-a-{item.index}",
                crash_point=item.crash_point,
                crash_mode="kill",
                wait_for_health=True,
                **worker_kwargs,
            )
            enqueue(targets.redis_url, prepared.run_id)
            wait_for_sigkill(worker_a, timeout_s=timers["crash_wait_timeout_s"])
            recovery_start = time.monotonic()
            worker_a.stop()
            worker_a = None

            confirmed, detail = confirm_crash_state(
                app_engine,
                payments_engine,
                run_id=prepared.run_id,
                scenario=item.scenario,
                crash_point=item.crash_point,
                phase=1,
            )
            record["crash_confirmed"] = confirmed
            record["crash_confirmation_detail"] = detail
            pre_snapshot = _snapshot_actions(app_engine, prepared.run_id)

            worker_b = start_worker(
                name=f"bench-b-{item.index}",
                crash_point=None,
                wait_for_health=False,
                **worker_kwargs,
            )
            wait_for_run_status(
                app_engine,
                prepared.run_id,
                recovery_target,
                timeout_s=timers["recovery_timeout_s"],
                watch_workers=(worker_b,),
            )
            record["recovery_time_s"] = round(time.monotonic() - recovery_start, 4)

            if item.scenario == "approved_refund":
                awaiting_actions = fetch_actions(app_engine, prepared.run_id)
                if len(awaiting_actions) != 1 or awaiting_actions[0].status != "awaiting_approval":
                    raise RuntimeError(
                        f"expected 1 awaiting_approval action after phase 1, got {awaiting_actions}"
                    )
                refund_action = awaiting_actions[0]
                decide(
                    refund_action.id,
                    refund_action.args_hash,
                    "approved",
                    "bench-approver",
                    engine=app_engine,
                    redis_url=targets.redis_url,
                )
                wait_for_run_status(
                    app_engine,
                    prepared.run_id,
                    "completed",
                    timeout_s=timers["recovery_timeout_s"],
                    watch_workers=(worker_b,),
                )

        check = check_crash_run(
            app_engine,
            payments_engine,
            run_id=prepared.run_id,
            order_id=prepared.order_id,
            customer_email=customer_email,
            scenario=item.scenario,
            expected_amount_cents=expected_amount,
            pre_recovery_actions=pre_snapshot,
        )
        record["check"] = check.to_dict()
        record["passed"] = bool(record["crash_confirmed"] and check.passed)
        if not record["crash_confirmed"]:
            record["error"] = f"crash not confirmed: {record['crash_confirmation_detail']}"
        elif not check.passed:
            record["error"] = "; ".join(check.all_errors())
    except Exception as exc:
        record["error"] = sanitize_text(f"{type(exc).__name__}: {exc}")
        is_timeout = isinstance(exc, TimeoutError)
        if record["check"] is None:
            record["check"] = CrashCheckResult(
                passed=False,
                stuck_reasons=[record["error"]] if is_timeout else [],
            ).to_dict()
    finally:
        if worker_c is not None:
            worker_c.stop()
        if worker_b is not None:
            worker_b.stop()
        if worker_a is not None:
            worker_a.stop()
        record["total_time_s"] = round(time.monotonic() - started_wall, 4)

    return record


def summarize_crash_results(results: list[dict[str, Any]]) -> dict[str, Any]:
    total = len(results)
    confirmed = sum(1 for r in results if r.get("crash_confirmed"))
    passed = sum(1 for r in results if r.get("passed"))
    duplicates = sum(1 for r in results if (r.get("check") or {}).get("duplicates"))
    missing_actions = sum(1 for r in results if (r.get("check") or {}).get("missing_actions"))
    wrong_args = sum(1 for r in results if (r.get("check") or {}).get("wrong_args"))
    stuck_runs = sum(1 for r in results if (r.get("check") or {}).get("stuck_reasons"))
    recovery_times = [
        float(r["recovery_time_s"])
        for r in results
        if r.get("crash_confirmed") and isinstance(r.get("recovery_time_s"), (int, float))
    ]
    total_times = [
        float(r["total_time_s"]) for r in results if isinstance(r.get("total_time_s"), (int, float))
    ]
    avg_run_s = round(sum(total_times) / len(total_times), 4) if total_times else None
    projected_300_s = round(avg_run_s * 300.0, 1) if avg_run_s is not None else None
    failures = [
        {
            "index": r["index"],
            "scenario": r["scenario"],
            "crash_point": r["crash_point"],
            "run_id": r["run_id"],
            "crash_confirmed": r["crash_confirmed"],
            "error": r.get("error"),
            "check": r.get("check"),
        }
        for r in results
        if not r.get("passed")
    ]
    by_scenario: dict[str, int] = {s: 0 for s in SCENARIOS}
    by_point: dict[str, int] = {}
    for r in results:
        sc = str(r.get("scenario", ""))
        if sc in by_scenario:
            by_scenario[sc] += 1
        pt = str(r.get("crash_point", ""))
        by_point[pt] = by_point.get(pt, 0) + 1

    return {
        "runs": total,
        "crashes_confirmed": confirmed,
        "passed": passed,
        "failed": total - passed,
        "duplicates": duplicates,
        "missing_actions": missing_actions,
        "wrong_args": wrong_args,
        "stuck_runs": stuck_runs,
        "recovery_time_s": latency_summary(recovery_times),
        "avg_run_wall_time_s": avg_run_s,
        "projected_300_runs_s": projected_300_s,
        "counts_by_scenario": by_scenario,
        "counts_by_crash_point": by_point,
        "failures": failures,
    }


def render_crash_markdown(payload: dict[str, Any]) -> str:
    summary = payload["summary"]
    git = payload["git"]
    timers = payload["settings"]["timers"]
    rec = summary["recovery_time_s"]
    lines = [
        "# Crash Recovery Benchmark",
        "",
        f"- Date: {payload['date']}",
        f"- Git commit: `{git['commit']}`",
        f"- Dirty tree: `{git['dirty']}`",
        f"- Kind: `{payload.get('kind', 'crash_benchmark')}`",
        f"- Total planned runs: {payload['settings']['total_runs']}",
        f"- Targets: `{json.dumps(payload['settings']['targets'], sort_keys=True)}`",
        f"- Machine: `{json.dumps(payload['machine'], sort_keys=True)}`",
        "",
        "## Timers (seconds)",
        "",
        f"- `lease_ttl_s`: {timers['lease_ttl_s']}",
        f"- `http_timeout_s`: {timers['http_timeout_s']}",
        f"- `job_timeout_s`: {timers['job_timeout_s']}",
        f"- `in_progress_timeout_s`: {timers['in_progress_timeout_s']}",
        f"- `reconcile_interval_s`: {timers['reconcile_interval_s']}",
        f"- `reconcile_stale_s`: {timers['reconcile_stale_s']}",
        f"- `health_check_interval_s`: {timers['health_check_interval_s']}",
        "",
        "## Results",
        "",
        "| Metric | Value |",
        "| --- | --- |",
        f"| Runs | {summary['runs']} |",
        f"| Crashes confirmed | {summary['crashes_confirmed']} |",
        f"| Passed | {summary['passed']} |",
        f"| Failed | {summary['failed']} |",
        f"| Duplicates | {summary['duplicates']} |",
        f"| Missing actions | {summary['missing_actions']} |",
        f"| Wrong args / keys | {summary['wrong_args']} |",
        f"| Stuck runs | {summary['stuck_runs']} |",
        f"| Recovery time p50 (s) | {rec['p50']} |",
        f"| Recovery time p95 (s) | {rec['p95']} |",
        f"| Recovery time max (s) | {rec['max']} |",
        f"| Avg run wall time (s) | {summary['avg_run_wall_time_s']} |",
        f"| Projected 300 runs (s) | {summary['projected_300_runs_s']} |",
        "",
        "## Impossible combinations (excluded, not counted)",
        "",
    ]
    for combo in payload["impossible_combinations"]:
        lines.append(f"- `{combo['scenario']}` + `{combo['crash_point']}`: {combo['reason']}")
    lines.extend(["", "## Failures", ""])
    if not summary["failures"]:
        lines.append("None.")
    else:
        for failure in summary["failures"]:
            lines.append(
                f"- Run #{failure['index']} (`{failure['scenario']}` @ `{failure['crash_point']}`, "
                f"run `{failure['run_id']}`): {failure['error']}"
            )
    lines.append("")
    return "\n".join(lines)


def _persist_crash_report(
    json_path: pathlib.Path, md_path: pathlib.Path, payload: dict[str, Any]
) -> None:
    payload["results"] = sorted(payload["results"], key=lambda r: int(r["index"]))
    payload["summary"] = summarize_crash_results(payload["results"])
    payload["updated_at"] = utc_now_iso()
    write_json_atomic(json_path, payload)
    write_text_atomic(md_path, render_crash_markdown(payload))


def run_self_test(
    targets: ValidatedTargets,
    *,
    output_dir: pathlib.Path,
) -> int:
    """Inject a duplicate refund under a different key; confirm checker reports it and exits 1."""
    timers = default_timer_settings()
    git = collect_git_info()
    machine = collect_machine_info()

    ensure_and_reset_db(make_url(targets.app_db_url), APP_TEST_DB_NAME, ALEMBIC_INI)
    ensure_and_reset_db(
        make_url(targets.payments_db_url), PAYMENTS_TEST_DB_NAME, ALEMBIC_PAYMENTS_INI
    )
    app_engine = create_engine(make_url(targets.app_db_url), pool_size=5, max_overflow=5)
    payments_engine = create_engine(make_url(targets.payments_db_url), pool_size=5, max_overflow=5)
    try:
        truncate_app_tables(app_engine)
        truncate_payments_tables(payments_engine)
        flush_redis(targets.redis_url)

        with PaymentsServer(targets.payments_db_url) as payments_server:
            prepared = prepare_agent_run(
                app_engine,
                amount_cents=AUTO_REFUND_AMOUNT_CENTS,
                price_cents=AUTO_REFUND_AMOUNT_CENTS,
            )
            worker = start_worker(
                name="bench-self-test",
                app_db_url=targets.app_db_url,
                payments_url=payments_server.base_url,
                redis_url=targets.redis_url,
                lease_ttl_s=timers["lease_ttl_s"],
                http_timeout_s=timers["http_timeout_s"],
                job_timeout_s=timers["job_timeout_s"],
                reconcile_interval_s=timers["reconcile_interval_s"],
                reconcile_stale_s=timers["reconcile_stale_s"],
                crash_point=None,
                wait_for_health=True,
            )
            try:
                enqueue(targets.redis_url, prepared.run_id)
                wait_for_run_status(
                    app_engine,
                    prepared.run_id,
                    "completed",
                    timeout_s=timers["recovery_timeout_s"],
                    watch_workers=(worker,),
                )
            finally:
                worker.stop()

        dup_key = f"{prepared.run_id}:refund:self-test-duplicate"
        dup_args = {"order_id": str(prepared.order_id), "amount_cents": AUTO_REFUND_AMOUNT_CENTS}
        dup_hash = compute_args_hash("refund", dup_args)
        with payments_engine.begin() as conn:
            conn.execute(
                text(
                    """
                    INSERT INTO operations (
                        idempotency_key, type, request_hash, order_id,
                        amount_cents, recipient, template, response
                    )
                    VALUES (
                        :key, 'refund', :req_hash, :order_id,
                        :amount_cents, NULL, NULL, CAST(:response AS jsonb)
                    )
                    """
                ),
                {
                    "key": dup_key,
                    "req_hash": dup_hash,
                    "order_id": prepared.order_id,
                    "amount_cents": AUTO_REFUND_AMOUNT_CENTS,
                    "response": json.dumps({"status": "refunded", "injected": True}),
                },
            )

        check = check_crash_run(
            app_engine,
            payments_engine,
            run_id=prepared.run_id,
            order_id=prepared.order_id,
            customer_email=f"{prepared.customer_id}@example.com",
            scenario="auto_refund",
            expected_amount_cents=AUTO_REFUND_AMOUNT_CENTS,
        )
        stamp = utc_stamp()
        short_sha = git["commit"][:7] if git["commit"] != "unknown" else "unknown"
        json_path = output_dir / f"crash_self_test_{stamp}_{short_sha}.json"
        md_path = output_dir / f"crash_self_test_{stamp}_{short_sha}.md"
        payload: dict[str, Any] = {
            "kind": "crash_self_test",
            "date": utc_now_iso(),
            "updated_at": utc_now_iso(),
            "git": git,
            "machine": machine,
            "settings": build_settings(1, targets, timers),
            "impossible_combinations": [],
            "results": [
                {
                    "index": 0,
                    "scenario": "auto_refund",
                    "crash_point": "self_test_duplicate_refund",
                    "phase": 1,
                    "recovery_target": "completed",
                    "run_id": str(prepared.run_id),
                    "crash_confirmed": False,
                    "recovery_time_s": None,
                    "total_time_s": None,
                    "passed": check.passed,
                    "check": check.to_dict(),
                    "error": "; ".join(check.all_errors()) if not check.passed else None,
                }
            ],
        }
        _persist_crash_report(json_path, md_path, payload)
        print(f"Self-test duplicate detected: {check.has_duplicate}")
        for err in check.all_errors():
            print(f"  - {err}")
        print(f"Wrote self-test results to {json_path} and {md_path}")
        if check.has_duplicate and not check.passed:
            return 1
        print("ERROR: self-test did NOT detect the injected duplicate!", file=sys.stderr)
        return 2
    finally:
        app_engine.dispose()
        payments_engine.dispose()


def run_benchmark(
    total_runs: int | None,
    *,
    resume_path: pathlib.Path | None,
    output_dir: pathlib.Path,
    targets: ValidatedTargets,
) -> int:
    timers = default_timer_settings()
    git = collect_git_info()
    machine = collect_machine_info()

    if resume_path is not None:
        saved = _load_crash_payload(resume_path)
        saved_runs = _extract_saved_total_runs(saved, resume_path)
        if total_runs is None:
            effective_runs = saved_runs
        elif total_runs != saved_runs:
            raise ResumeMismatchError(
                f"Cannot resume {resume_path}: --runs {total_runs} != saved total_runs {saved_runs}"
            )
        else:
            effective_runs = total_runs
        current_settings = build_settings(effective_runs, targets, timers)
        schedule = build_crash_schedule(effective_runs)
        done_indices = _validate_crash_resume(
            saved,
            path=resume_path,
            expected_runs=effective_runs,
            current_git=git,
            current_settings=current_settings,
            schedule=schedule,
        )
        payload = saved
        json_path = resume_path
        md_path = resume_path.with_suffix(".md")
        is_complete = done_indices == set(range(effective_runs))
    else:
        if total_runs is None or total_runs <= 0:
            raise ValueError("--runs must be a positive integer")
        effective_runs = total_runs
        current_settings = build_settings(effective_runs, targets, timers)
        schedule = build_crash_schedule(effective_runs)
        existing = _discover_existing_crash_run(
            output_dir,
            expected_runs=effective_runs,
            current_git=git,
            current_settings=current_settings,
            schedule=schedule,
        )
        if existing is not None:
            json_path, payload, done_indices, is_complete = existing
            md_path = json_path.with_suffix(".md")
        else:
            stamp = utc_stamp()
            short_sha = git["commit"][:7] if git["commit"] != "unknown" else "unknown"
            json_path = output_dir / f"crash_{effective_runs}_{stamp}_{short_sha}.json"
            md_path = json_path.with_suffix(".md")
            payload = {
                "kind": "crash_benchmark",
                "date": utc_now_iso(),
                "updated_at": utc_now_iso(),
                "git": git,
                "machine": machine,
                "settings": current_settings,
                "impossible_combinations": impossible_combinations(),
                "results": [],
            }
            done_indices = set()
            is_complete = False

    if is_complete:
        summary = summarize_crash_results(payload["results"])
        print(
            f"Benchmark already complete: {effective_runs}/{effective_runs} runs recorded "
            f"in {json_path} and {md_path}. Executing no new runs.",
            flush=True,
        )
        print(
            f"Crash benchmark summary: runs={summary['runs']}, "
            f"crashes_confirmed={summary['crashes_confirmed']}, "
            f"passed={summary['passed']}, failed={summary['failed']}, "
            f"duplicates={summary['duplicates']}, missing={summary['missing_actions']}, "
            f"wrong_args={summary['wrong_args']}, stuck={summary['stuck_runs']}, "
            f"recovery_p50={summary['recovery_time_s']['p50']}s, "
            f"p95={summary['recovery_time_s']['p95']}s, "
            f"max={summary['recovery_time_s']['max']}s",
            flush=True,
        )
        return 0 if summary["failed"] == 0 else 1

    if done_indices:
        next_item = next(item for item in schedule if item.index not in done_indices)
        print(
            f"Resuming: {len(done_indices)}/{effective_runs} runs already recorded; "
            f"continuing at [{next_item.index + 1}/{effective_runs}].",
            flush=True,
        )

    ensure_and_reset_db(make_url(targets.app_db_url), APP_TEST_DB_NAME, ALEMBIC_INI)
    ensure_and_reset_db(
        make_url(targets.payments_db_url), PAYMENTS_TEST_DB_NAME, ALEMBIC_PAYMENTS_INI
    )
    app_engine = create_engine(make_url(targets.app_db_url), pool_size=10, max_overflow=10)
    payments_engine = create_engine(
        make_url(targets.payments_db_url), pool_size=10, max_overflow=10
    )
    try:
        with PaymentsServer(targets.payments_db_url) as payments_server:
            for item in schedule:
                if item.index in done_indices:
                    print(
                        f"[{item.index + 1}/{effective_runs}] skip (already done): "
                        f"{item.scenario} @ {item.crash_point}",
                        flush=True,
                    )
                    continue
                record = _execute_single_crash_run(
                    item,
                    targets=targets,
                    app_engine=app_engine,
                    payments_engine=payments_engine,
                    payments_server=payments_server,
                    timers=timers,
                )
                payload["results"].append(record)
                done_indices.add(item.index)
                _persist_crash_report(json_path, md_path, payload)
                status = "PASS" if record["passed"] else "FAIL"
                print(
                    f"[{item.index + 1}/{effective_runs}] {status} "
                    f"{item.scenario} @ {item.crash_point} "
                    f"(confirmed={record['crash_confirmed']}, "
                    f"recovery={record['recovery_time_s']}s, "
                    f"total={record['total_time_s']}s)"
                    + (f" — {record['error']}" if record["error"] else ""),
                    flush=True,
                )
    except KeyboardInterrupt:
        if payload["results"]:
            print(
                f"\nInterrupted: {len(payload['results'])}/{effective_runs} runs saved to "
                f"{json_path} and {md_path}. Rerun the same command to resume.",
                file=sys.stderr,
                flush=True,
            )
        else:
            print(
                "\nInterrupted before any run completed; no result file was written.",
                file=sys.stderr,
                flush=True,
            )
        raise
    finally:
        truncate_app_tables(app_engine)
        truncate_payments_tables(payments_engine)
        flush_redis(targets.redis_url)
        app_engine.dispose()
        payments_engine.dispose()

    _persist_crash_report(json_path, md_path, payload)
    summary = payload["summary"]
    print(
        f"\nCrash benchmark finished: runs={summary['runs']}, "
        f"crashes_confirmed={summary['crashes_confirmed']}, "
        f"passed={summary['passed']}, failed={summary['failed']}, "
        f"duplicates={summary['duplicates']}, missing={summary['missing_actions']}, "
        f"wrong_args={summary['wrong_args']}, stuck={summary['stuck_runs']}, "
        f"recovery_p50={summary['recovery_time_s']['p50']}s, "
        f"p95={summary['recovery_time_s']['p95']}s, "
        f"max={summary['recovery_time_s']['max']}s"
    )
    print(f"Results written to {json_path} and {md_path}")
    return 0 if summary["failed"] == 0 else 1


def parse_args(argv: list[str] | None = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="SafeRun crash-recovery benchmark")
    parser.add_argument("--runs", type=int, default=None, help="Total crash runs to execute")
    parser.add_argument("--resume", type=pathlib.Path, default=None, help="Resume JSON file path")
    parser.add_argument(
        "--self-test",
        action="store_true",
        help="Inject a duplicate refund under a different key; verify checker fails non-zero",
    )
    parser.add_argument(
        "--output-dir",
        type=pathlib.Path,
        default=RESULTS_DIR,
        help="Directory for JSON and Markdown outputs",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = parse_args(argv)
    try:
        targets = resolve_and_validate_targets()
        if args.self_test:
            return run_self_test(targets, output_dir=args.output_dir)
        return run_benchmark(
            args.runs,
            resume_path=args.resume,
            output_dir=args.output_dir,
            targets=targets,
        )
    except (TargetGuardError, ResumeMismatchError, ValueError) as exc:
        print(f"ERROR: {sanitize_text(str(exc))}", file=sys.stderr)
        return 2
    except KeyboardInterrupt:
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
