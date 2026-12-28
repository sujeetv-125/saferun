"""Rate-limited Gemini worker wrapper for the agent benchmark (<= 10 RPM incl. retries).

Never modifies ``src/saferun``. Wraps the unmodified ``GeminiLLM`` with an in-memory client
proxy that:
1. Enforces at most 10 requests per rolling 60-second window (and >= 6.1s spacing) across
   both initial requests and retries.
2. Detects daily quota exhaustion (RPD / PerDay) cleanly without logging secrets or raw
   provider responses, writing a sentinel JSON file so the benchmark runner stops cleanly.
3. Records request timestamps and per-call latency to a JSONL sidecar file.
"""

from __future__ import annotations

import asyncio
import collections
import json
import math
import os
import pathlib
import threading
import time
from typing import Any

from saferun.llm import DEFAULT_GEMINI_MODEL, DEFAULT_LLM_TIMEOUT_SECONDS, GeminiLLM
from saferun.worker import WorkerSettings, get_job_timeout_seconds, startup

MAX_RPM = 10
WINDOW_SECONDS = 60.0
MIN_SPACING_SECONDS = 6.1
DAILY_QUOTA_RETRY_AFTER_S = 3600.0

RATE_LOG_ENV = "BENCH_GEMINI_LOG_PATH"
QUOTA_FLAG_ENV = "BENCH_GEMINI_QUOTA_FLAG_PATH"

_DAILY_QUOTA_MARKERS = (
    "perday",
    "per day",
    "requests per day",
    "daily",
    "rpd",
    "generaterequestsperday",
)


class RollingRateLimiter:
    """Thread-safe sliding-window rate limiter enforcing <= max_requests per window_s."""

    def __init__(
        self,
        *,
        max_requests: int = MAX_RPM,
        window_s: float = WINDOW_SECONDS,
        min_spacing_s: float = MIN_SPACING_SECONDS,
        clock: Any = time.monotonic,
        sleep_fn: Any = time.sleep,
        initial_timestamps: list[float] | None = None,
    ) -> None:
        if max_requests <= 0 or window_s <= 0 or min_spacing_s < 0:
            raise ValueError("Invalid rate limiter parameters")
        self._max_requests = max_requests
        self._window_s = window_s
        self._min_spacing_s = min_spacing_s
        self._clock = clock
        self._sleep = sleep_fn
        self._lock = threading.Lock()
        self._timestamps: collections.deque[float] = collections.deque(
            sorted(initial_timestamps or ())
        )

    def acquire(self) -> float:
        """Block until a request slot is available, record it, and return wait duration."""
        total_wait = 0.0
        while True:
            with self._lock:
                now = float(self._clock())
                while self._timestamps and now - self._timestamps[0] >= self._window_s:
                    self._timestamps.popleft()
                target = now
                if len(self._timestamps) >= self._max_requests:
                    window_ready = self._timestamps[0] + self._window_s + 0.05
                    if window_ready > target:
                        target = window_ready
                if self._timestamps:
                    spacing_ready = self._timestamps[-1] + self._min_spacing_s
                    if spacing_ready > target:
                        target = spacing_ready
                wait = target - now
                eps = max(1e-9, 4.0 * math.ulp(max(abs(now), abs(target), 1.0)))
                if wait <= eps:
                    self._timestamps.append(now)
                    return total_wait
            self._sleep(wait)
            total_wait += wait

    @property
    def recent_timestamps(self) -> list[float]:
        with self._lock:
            now = float(self._clock())
            return [t for t in self._timestamps if now - t < self._window_s]


def is_daily_quota_error(exc: BaseException) -> bool:
    """Return True if an exception indicates daily quota exhaustion (RPD / PerDay)."""
    code = getattr(exc, "code", None)
    status = str(getattr(exc, "status", "") or "").upper()
    if code != 429 and status != "RESOURCE_EXHAUSTED":
        return False
    chunks: list[str] = [str(getattr(exc, "message", "") or "")]
    details = getattr(exc, "details", None)
    if details is not None:
        chunks.append(json.dumps(details, default=str))
    combined = " ".join(chunks).lower()
    if any(marker in combined for marker in _DAILY_QUOTA_MARKERS):
        return True
    response = getattr(exc, "response", None)
    headers = getattr(response, "headers", None)
    if headers is not None:
        try:
            for key, value in headers.items():
                if str(key).lower() == "retry-after":
                    if float(str(value).strip()) >= DAILY_QUOTA_RETRY_AFTER_S:
                        return True
        except Exception:
            pass
    return False


class _RecordingModelsProxy:
    def __init__(
        self,
        real_models: Any,
        limiter: RollingRateLimiter,
        log_path: pathlib.Path | None,
        quota_flag_path: pathlib.Path | None,
    ) -> None:
        self._real_models = real_models
        self._limiter = limiter
        self._log_path = log_path
        self._quota_flag_path = quota_flag_path

    def _append_log(self, entry: dict[str, Any]) -> None:
        if self._log_path is None:
            return
        self._log_path.parent.mkdir(parents=True, exist_ok=True)
        with self._log_path.open("a", encoding="utf-8") as handle:
            handle.write(json.dumps(entry, sort_keys=True) + "\n")
            handle.flush()

    def _write_quota_flag(self) -> None:
        if self._quota_flag_path is None:
            return
        self._quota_flag_path.parent.mkdir(parents=True, exist_ok=True)
        self._quota_flag_path.write_text(
            json.dumps({"daily_quota_exhausted": True, "ts_wall": time.time()}),
            encoding="utf-8",
        )

    def generate_content(self, *args: Any, **kwargs: Any) -> Any:
        waited_s = self._limiter.acquire()
        t0 = time.monotonic()
        ts_wall = time.time()
        try:
            response = self._real_models.generate_content(*args, **kwargs)
        except Exception as exc:
            duration_s = round(time.monotonic() - t0, 4)
            daily_hit = is_daily_quota_error(exc)
            if daily_hit:
                self._write_quota_flag()
            self._append_log(
                {
                    "ts_wall": round(ts_wall, 4),
                    "waited_s": round(waited_s, 4),
                    "duration_s": duration_s,
                    "ok": False,
                    "status_code": getattr(exc, "code", None),
                    "daily_quota": daily_hit,
                }
            )
            raise
        duration_s = round(time.monotonic() - t0, 4)
        self._append_log(
            {
                "ts_wall": round(ts_wall, 4),
                "waited_s": round(waited_s, 4),
                "duration_s": duration_s,
                "ok": True,
                "status_code": 200,
                "daily_quota": False,
            }
        )
        return response


class _RecordingClientProxy:
    def __init__(
        self,
        real_client: Any,
        limiter: RollingRateLimiter,
        log_path: pathlib.Path | None,
        quota_flag_path: pathlib.Path | None,
    ) -> None:
        self._real_client = real_client
        self.models = _RecordingModelsProxy(
            real_client.models,
            limiter=limiter,
            log_path=log_path,
            quota_flag_path=quota_flag_path,
        )

    def close(self) -> None:
        close_fn = getattr(self._real_client, "close", None)
        if callable(close_fn):
            close_fn()


def _build_rate_limited_gemini() -> GeminiLLM:
    from google import genai
    from google.genai import types

    api_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if not api_key:
        raise ValueError("GEMINI_API_KEY must be set when running agent benchmark with gemini")
    model = (os.environ.get("GEMINI_MODEL") or DEFAULT_GEMINI_MODEL).strip()
    raw_timeout = os.environ.get("LLM_TIMEOUT_SECONDS")
    timeout_s = DEFAULT_LLM_TIMEOUT_SECONDS if not raw_timeout else float(raw_timeout)
    timeout_ms = max(1, int(timeout_s * 1000.0))

    # Validate job timeout relation early without changing worker rules.
    _ = get_job_timeout_seconds()

    raw_log = os.environ.get(RATE_LOG_ENV)
    raw_flag = os.environ.get(QUOTA_FLAG_ENV)
    log_path = pathlib.Path(raw_log) if raw_log else None
    quota_flag_path = pathlib.Path(raw_flag) if raw_flag else None

    initial_timestamps: list[float] = []
    if log_path is not None and log_path.exists():
        now_wall = time.time()
        now_mono = time.monotonic()
        for raw_line in log_path.read_text(encoding="utf-8").splitlines():
            line = raw_line.strip()
            if not line:
                continue
            try:
                entry = json.loads(line)
                ts_wall = float(entry["ts_wall"])
            except Exception:
                continue
            age = now_wall - ts_wall
            if 0.0 <= age < WINDOW_SECONDS:
                initial_timestamps.append(now_mono - age)

    real_client = genai.Client(
        api_key=api_key,
        http_options=types.HttpOptions(
            timeout=timeout_ms,
            retry_options=types.HttpRetryOptions(attempts=1),
        ),
    )
    proxy_client = _RecordingClientProxy(
        real_client,
        limiter=RollingRateLimiter(
            max_requests=MAX_RPM,
            window_s=WINDOW_SECONDS,
            min_spacing_s=MIN_SPACING_SECONDS,
            initial_timestamps=initial_timestamps,
        ),
        log_path=log_path,
        quota_flag_path=quota_flag_path,
    )
    llm = GeminiLLM(
        api_key=api_key,
        model=model,
        timeout_s=timeout_s,
        client=proxy_client,
    )
    # Ensure shutdown closes our real genai client even though GeminiLLM didn't construct it.
    llm._owns_client = True  # type: ignore[attr-defined]
    return llm


async def _bench_gemini_startup(ctx: dict[str, Any]) -> None:
    ctx["llm"] = await asyncio.to_thread(_build_rate_limited_gemini)
    ctx["_owns_llm"] = True
    await startup(ctx)


class BenchGeminiWorkerSettings:
    """Copy all production WorkerSettings onto this class dict for arq.worker.get_kwargs().

    arq==0.28.0 reads ``settings_cls.__dict__`` directly rather than inherited attributes,
    so subclassing ``WorkerSettings`` silently drops every setting not reassigned here.
    """

    on_startup = _bench_gemini_startup


for _attr_name, _attr_value in WorkerSettings.__dict__.items():
    if not _attr_name.startswith("__") and _attr_name != "on_startup":
        setattr(BenchGeminiWorkerSettings, _attr_name, _attr_value)
del _attr_name, _attr_value
