"""Shared target safety guards, metadata, statistics, resume checks, and result writers."""

from __future__ import annotations

import hashlib
import json
import math
import os
import pathlib
import platform
import subprocess
import tempfile
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any
from urllib.parse import parse_qs, urlsplit

from sqlalchemy.engine import URL, make_url

from saferun.llm import redact_secret
from tests.crash.harness import (
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REPO_ROOT,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    resolve_test_redis_url,
)

RESULTS_DIR = REPO_ROOT / "benchmarks" / "results"
TEST_REDIS_DB_INDEX = 15
ALLOWED_LOOPBACK_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


class TargetGuardError(RuntimeError):
    """Raised when a benchmark database or Redis target is not clearly a test target."""


class ResumeMismatchError(RuntimeError):
    """Raised when attempting to resume a benchmark from a different commit or settings."""


@dataclass(frozen=True)
class ValidatedTargets:
    app_db_url: str
    payments_db_url: str
    redis_url: str

    def redacted_summary(self) -> dict[str, str]:
        return {
            "app_db": redact_url(self.app_db_url),
            "payments_db": redact_url(self.payments_db_url),
            "redis": redact_url(self.redis_url),
        }


def redact_url(raw_url: str) -> str:
    """Return a URL string with any password removed (never prints secrets)."""
    if raw_url.startswith(("redis://", "rediss://")):
        parts = urlsplit(raw_url)
        host = parts.hostname or ""
        if ":" in host and not host.startswith("["):
            host = f"[{host}]"
        port_part = f":{parts.port}" if parts.port is not None else ""
        auth_part = (
            "***@"
            if parts.password is not None
            else (f"{parts.username}@" if parts.username else "")
        )
        return f"{parts.scheme}://{auth_part}{host}{port_part}{parts.path}"
    try:
        parsed = make_url(raw_url)
        return parsed.render_as_string(hide_password=True)
    except Exception:
        return "<invalid-url>"


def sanitize_text(value: str, *, extra_secrets: Sequence[str] = ()) -> str:
    """Redact known secrets (API key and optional URL passwords) from text."""
    cleaned = redact_secret(value, os.environ.get("GEMINI_API_KEY", ""))
    for secret in extra_secrets:
        if secret:
            cleaned = redact_secret(cleaned, secret)
    return cleaned


def _parse_pg_url(raw_url: str, label: str) -> URL:
    if not raw_url or not raw_url.strip():
        raise TargetGuardError(f"{label} is empty")
    try:
        parsed = make_url(raw_url)
    except Exception as exc:
        raise TargetGuardError(f"{label} could not be parsed: {type(exc).__name__}") from exc
    if not parsed.drivername.startswith("postgresql"):
        raise TargetGuardError(f"{label} must use a PostgreSQL driver, got {parsed.drivername!r}")
    if not parsed.database:
        raise TargetGuardError(f"{label} must specify a database name")
    host = (parsed.host or "").lower()
    if host not in ALLOWED_LOOPBACK_HOSTS:
        raise TargetGuardError(
            f"{label} host {host!r} is not loopback ({sorted(ALLOWED_LOOPBACK_HOSTS)})"
        )
    return parsed


def validate_app_db_url(raw_url: str) -> str:
    parsed = _parse_pg_url(raw_url, "app database")
    if parsed.database != APP_TEST_DB_NAME:
        raise TargetGuardError(
            f"app database must be {APP_TEST_DB_NAME!r}, got {parsed.database!r}"
        )
    return raw_url


def validate_payments_db_url(raw_url: str) -> str:
    parsed = _parse_pg_url(raw_url, "payments database")
    if parsed.database != PAYMENTS_TEST_DB_NAME:
        raise TargetGuardError(
            f"payments database must be {PAYMENTS_TEST_DB_NAME!r}, got {parsed.database!r}"
        )
    return raw_url


def validate_redis_url(raw_url: str) -> str:
    if not raw_url or not raw_url.strip():
        raise TargetGuardError("redis URL is empty")
    parts = urlsplit(raw_url)
    if parts.scheme not in ("redis", "rediss"):
        raise TargetGuardError(f"redis URL scheme must be redis/rediss, got {parts.scheme!r}")
    host = (parts.hostname or "").lower()
    if host not in ALLOWED_LOOPBACK_HOSTS:
        raise TargetGuardError(
            f"redis host {host!r} is not loopback ({sorted(ALLOWED_LOOPBACK_HOSTS)})"
        )
    query = parse_qs(parts.query)
    if "db" in query:
        db_vals = query["db"]
        if len(db_vals) != 1 or db_vals[0] != str(TEST_REDIS_DB_INDEX):
            raise TargetGuardError(
                f"redis URL query db must be {TEST_REDIS_DB_INDEX}, got {db_vals!r}"
            )
    stripped_path = parts.path.strip("/")
    if not stripped_path or not stripped_path.isdigit():
        raise TargetGuardError(
            f"redis URL must explicitly target DB /{TEST_REDIS_DB_INDEX}, got path {parts.path!r}"
        )
    if int(stripped_path) != TEST_REDIS_DB_INDEX:
        raise TargetGuardError(
            f"redis URL must target test DB {TEST_REDIS_DB_INDEX}, got {int(stripped_path)}"
        )
    return raw_url


def validate_targets(
    app_db_url: str,
    payments_db_url: str,
    redis_url: str,
) -> ValidatedTargets:
    """Validate all three benchmark targets before any database or Redis connection."""
    safe_app = validate_app_db_url(app_db_url)
    safe_payments = validate_payments_db_url(payments_db_url)
    safe_redis = validate_redis_url(redis_url)
    app_parsed = make_url(safe_app)
    payments_parsed = make_url(safe_payments)
    if (app_parsed.host, app_parsed.port, app_parsed.database) == (
        payments_parsed.host,
        payments_parsed.port,
        payments_parsed.database,
    ):
        raise TargetGuardError("app database and payments database must not be the same target")
    return ValidatedTargets(
        app_db_url=safe_app,
        payments_db_url=safe_payments,
        redis_url=safe_redis,
    )


def resolve_and_validate_targets() -> ValidatedTargets:
    """Resolve test URLs via the crash harness and enforce strict target guards."""
    try:
        app_db_url = resolve_app_test_db_url()
        payments_db_url = resolve_payments_test_db_url()
        redis_url = resolve_test_redis_url()
    except RuntimeError as exc:
        raise TargetGuardError(str(exc)) from exc
    return validate_targets(app_db_url, payments_db_url, redis_url)


def collect_git_info(repo_root: pathlib.Path = REPO_ROOT) -> dict[str, Any]:
    """Return current git commit SHA and whether the working tree is dirty.

    Files under ``benchmarks/results/`` are excluded so writing incremental
    benchmark reports does not flip a clean checkout to dirty before resume.
    """
    try:
        commit = subprocess.check_output(
            ["git", "rev-parse", "HEAD"],
            cwd=str(repo_root),
            text=True,
            stderr=subprocess.DEVNULL,
        ).strip()
        status = subprocess.check_output(
            [
                "git",
                "status",
                "--porcelain",
                "--",
                ".",
                ":(exclude)benchmarks/results",
            ],
            cwd=str(repo_root),
            text=True,
            stderr=subprocess.DEVNULL,
        )
        return {"commit": commit, "dirty": bool(status.strip())}
    except (subprocess.SubprocessError, OSError):
        return {"commit": "unknown", "dirty": True}


def collect_machine_info() -> dict[str, Any]:
    """Return non-secret machine and runtime metadata."""
    return {
        "python": platform.python_version(),
        "platform": platform.platform(),
        "machine": platform.machine(),
        "processor": platform.processor() or "unknown",
        "cpu_count": os.cpu_count(),
    }


def utc_now_iso() -> str:
    return datetime.now(UTC).isoformat()


def utc_stamp() -> str:
    return datetime.now(UTC).strftime("%Y%m%dT%H%M%SZ")


def sha256_file(path: pathlib.Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def percentile(values: Sequence[float], q: float) -> float | None:
    """Return linear-interpolated percentile q in [0, 100], or None if empty."""
    if not values:
        return None
    ordered = sorted(float(v) for v in values)
    if len(ordered) == 1:
        return round(ordered[0], 4)
    rank = (q / 100.0) * (len(ordered) - 1)
    low = math.floor(rank)
    high = math.ceil(rank)
    if low == high:
        return round(ordered[low], 4)
    weight = rank - low
    return round(ordered[low] * (1.0 - weight) + ordered[high] * weight, 4)


def latency_summary(values: Sequence[float]) -> dict[str, float | None]:
    return {
        "p50": percentile(values, 50.0),
        "p95": percentile(values, 95.0),
        "max": round(max(values), 4) if values else None,
    }


def validate_resume_metadata(
    saved_payload: Mapping[str, Any],
    *,
    current_git: Mapping[str, Any],
    current_settings: Mapping[str, Any],
) -> None:
    """Refuse to resume unless git commit, dirty flag, and settings match exactly."""
    saved_git = saved_payload.get("git")
    if not isinstance(saved_git, Mapping):
        raise ResumeMismatchError("Saved benchmark file is missing git metadata")
    if saved_git.get("commit") != current_git.get("commit"):
        raise ResumeMismatchError(
            f"Cannot resume: saved commit {saved_git.get('commit')!r} != "
            f"current commit {current_git.get('commit')!r}"
        )
    if bool(saved_git.get("dirty")) != bool(current_git.get("dirty")):
        raise ResumeMismatchError(
            f"Cannot resume: saved git dirty={saved_git.get('dirty')!r} != "
            f"current git dirty={current_git.get('dirty')!r}"
        )
    saved_settings = saved_payload.get("settings")
    if not isinstance(saved_settings, Mapping):
        raise ResumeMismatchError("Saved benchmark file is missing settings metadata")
    if dict(saved_settings) != dict(current_settings):
        diffs: list[str] = []
        all_keys = sorted(set(saved_settings.keys()) | set(current_settings.keys()))
        for key in all_keys:
            if saved_settings.get(key) != current_settings.get(key):
                diffs.append(
                    f"{key}: saved={saved_settings.get(key)!r} != {current_settings.get(key)!r}"
                )
        raise ResumeMismatchError("Cannot resume: settings differ (" + "; ".join(diffs) + ")")


def write_text_atomic(path: pathlib.Path, content: str) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp_name = tempfile.mkstemp(
        dir=str(path.parent),
        prefix=f".{path.name}.",
        suffix=".tmp",
    )
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as handle:
            handle.write(content)
            handle.flush()
            os.fsync(handle.fileno())
        os.replace(tmp_name, path)
    except BaseException:
        try:
            os.unlink(tmp_name)
        except OSError:
            pass
        raise


def write_json_atomic(path: pathlib.Path, payload: Mapping[str, Any]) -> None:
    write_text_atomic(path, json.dumps(payload, indent=2, sort_keys=False) + "\n")


def load_json_file(path: pathlib.Path) -> dict[str, Any]:
    data = json.loads(path.read_text(encoding="utf-8"))
    if not isinstance(data, dict):
        raise ValueError(f"Expected JSON object in {path}")
    return data
