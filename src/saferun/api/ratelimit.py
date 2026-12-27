"""Redis fixed-window rate limits and in-process SSE concurrency limits."""

from __future__ import annotations

import asyncio
import contextlib
import logging
import os
import threading
from collections.abc import AsyncIterator, Mapping
from dataclasses import dataclass
from typing import Any

from fastapi import HTTPException, Request
from fastapi.responses import StreamingResponse
from redis.asyncio import Redis
from redis.asyncio.retry import Retry
from redis.backoff import NoBackoff
from redis.exceptions import RedisError
from starlette.types import Receive, Scope, Send

from saferun.api.passwords import hash_session_token
from saferun.worker import DEFAULT_REDIS_URL

logger = logging.getLogger(__name__)

RATE_LIMIT_PREFIX = "ratelimit:"

DEFAULT_LOGIN_PER_IP_5MIN = 10
DEFAULT_DEMO_SESSIONS_PER_IP_HOUR = 10
DEFAULT_DEMO_SESSIONS_GLOBAL_HOUR = 100
DEFAULT_WRITES_PER_SESSION_MINUTE = 60
DEFAULT_SSE_STREAMS_PER_SESSION = 3
DEFAULT_SSE_STREAMS_GLOBAL = 50

DEFAULT_LOGIN_WINDOW_SECONDS = 300
DEFAULT_DEMO_SESSION_WINDOW_SECONDS = 3600
DEFAULT_WRITE_WINDOW_SECONDS = 60

DEFAULT_REDIS_CONNECT_TIMEOUT_SECONDS = 1.0
DEFAULT_REDIS_SOCKET_TIMEOUT_SECONDS = 1.0
DEFAULT_REDIS_CALL_TIMEOUT_SECONDS = 1.5

RATE_LIMIT_EXCEEDED_DETAIL = "Too many requests. Please try again later."
RATE_LIMIT_UNAVAILABLE_DETAIL = "Service temporarily unavailable"
SSE_LIMIT_EXCEEDED_DETAIL = "Too many open event streams"
SSE_RETRY_AFTER_SECONDS = "5"

# Atomically increment counter, attach TTL on first hit (or if missing), and return {allowed, ttl}.
_FIXED_WINDOW_LUA = """
local limit = tonumber(ARGV[1])
local window_s = tonumber(ARGV[2])
local count = redis.call("INCR", KEYS[1])
if count == 1 then
    redis.call("EXPIRE", KEYS[1], window_s)
end
local ttl = redis.call("TTL", KEYS[1])
if ttl < 0 then
    redis.call("EXPIRE", KEYS[1], window_s)
    ttl = window_s
end
if count > limit then
    return {0, ttl}
end
return {1, ttl}
"""

# Atomically enforce both per-IP and global fixed windows without incrementing either
# when the other is already exhausted.
_DUAL_WINDOW_LUA = """
local ip_limit = tonumber(ARGV[1])
local global_limit = tonumber(ARGV[2])
local window_s = tonumber(ARGV[3])

local ip_cur = tonumber(redis.call("GET", KEYS[1]) or "0")
if ip_cur >= ip_limit then
    local ttl = redis.call("TTL", KEYS[1])
    if ttl < 0 then
        redis.call("EXPIRE", KEYS[1], window_s)
        ttl = window_s
    end
    return {0, ttl}
end

local global_cur = tonumber(redis.call("GET", KEYS[2]) or "0")
if global_cur >= global_limit then
    local ttl = redis.call("TTL", KEYS[2])
    if ttl < 0 then
        redis.call("EXPIRE", KEYS[2], window_s)
        ttl = window_s
    end
    return {0, ttl}
end

local ip_new = redis.call("INCR", KEYS[1])
if ip_new == 1 then
    redis.call("EXPIRE", KEYS[1], window_s)
end
local global_new = redis.call("INCR", KEYS[2])
if global_new == 1 then
    redis.call("EXPIRE", KEYS[2], window_s)
end
return {1, 0}
"""

_FALLBACK_LIMITER_LOCK = threading.Lock()


@dataclass(frozen=True)
class RateLimitSettings:
    login_per_ip_5min: int = DEFAULT_LOGIN_PER_IP_5MIN
    demo_sessions_per_ip_hour: int = DEFAULT_DEMO_SESSIONS_PER_IP_HOUR
    demo_sessions_global_hour: int = DEFAULT_DEMO_SESSIONS_GLOBAL_HOUR
    writes_per_session_minute: int = DEFAULT_WRITES_PER_SESSION_MINUTE
    sse_streams_per_session: int = DEFAULT_SSE_STREAMS_PER_SESSION
    sse_streams_global: int = DEFAULT_SSE_STREAMS_GLOBAL
    login_window_seconds: int = DEFAULT_LOGIN_WINDOW_SECONDS
    demo_session_window_seconds: int = DEFAULT_DEMO_SESSION_WINDOW_SECONDS
    write_window_seconds: int = DEFAULT_WRITE_WINDOW_SECONDS

    def __post_init__(self) -> None:
        for name in (
            "login_per_ip_5min",
            "demo_sessions_per_ip_hour",
            "demo_sessions_global_hour",
            "writes_per_session_minute",
            "sse_streams_per_session",
            "sse_streams_global",
            "login_window_seconds",
            "demo_session_window_seconds",
            "write_window_seconds",
        ):
            value = getattr(self, name)
            if isinstance(value, bool) or not isinstance(value, int) or value <= 0:
                raise ValueError(f"{name} must be a positive integer")


def _parse_positive_int_env(env: Mapping[str, str], name: str, default: int) -> int:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    stripped = raw.strip()
    if not stripped.isascii() or not stripped.isdigit():
        raise ValueError(f"{name} must be a positive integer")
    value = int(stripped)
    if value <= 0:
        raise ValueError(f"{name} must be a positive integer")
    return value


def load_rate_limit_settings(env: Mapping[str, str] | None = None) -> RateLimitSettings:
    """Load rate-limit configuration from environment variables with safe defaults."""
    source = os.environ if env is None else env
    return RateLimitSettings(
        login_per_ip_5min=_parse_positive_int_env(
            source, "LOGIN_PER_IP_5MIN", DEFAULT_LOGIN_PER_IP_5MIN
        ),
        demo_sessions_per_ip_hour=_parse_positive_int_env(
            source, "DEMO_SESSIONS_PER_IP_HOUR", DEFAULT_DEMO_SESSIONS_PER_IP_HOUR
        ),
        demo_sessions_global_hour=_parse_positive_int_env(
            source, "DEMO_SESSIONS_GLOBAL_HOUR", DEFAULT_DEMO_SESSIONS_GLOBAL_HOUR
        ),
        writes_per_session_minute=_parse_positive_int_env(
            source, "WRITES_PER_SESSION_MINUTE", DEFAULT_WRITES_PER_SESSION_MINUTE
        ),
        sse_streams_per_session=_parse_positive_int_env(
            source, "SSE_STREAMS_PER_SESSION", DEFAULT_SSE_STREAMS_PER_SESSION
        ),
        sse_streams_global=_parse_positive_int_env(
            source, "SSE_STREAMS_GLOBAL", DEFAULT_SSE_STREAMS_GLOBAL
        ),
    )


def get_rate_limit_settings(request: Request) -> RateLimitSettings:
    pinned = getattr(request.app.state, "rate_limit_settings", None)
    if pinned is not None:
        return pinned
    return load_rate_limit_settings()


def _resolve_redis_url(request: Request) -> str:
    pinned = getattr(request.app.state, "redis_url", None)
    if pinned is not None:
        return str(pinned)
    return os.environ.get("REDIS_URL", DEFAULT_REDIS_URL)


def get_client_ip(request: Request) -> str:
    """Return the direct peer IP from request.client.host only (never X-Forwarded-For)."""
    if request.client is None or not request.client.host:
        return "unknown"
    return request.client.host


def _raise_rate_limited(retry_after_s: int, detail: str = RATE_LIMIT_EXCEEDED_DETAIL) -> None:
    retry_after = str(max(1, int(retry_after_s)))
    raise HTTPException(
        status_code=429,
        detail=detail,
        headers={
            "Cache-Control": "no-store",
            "Retry-After": retry_after,
        },
    )


def _raise_unavailable() -> None:
    raise HTTPException(
        status_code=503,
        detail=RATE_LIMIT_UNAVAILABLE_DETAIL,
        headers={"Cache-Control": "no-store"},
    )


async def _eval_lua(
    redis_url: str,
    script: str,
    keys: tuple[str, ...],
    args: tuple[int, ...],
    *,
    timeout_s: float = DEFAULT_REDIS_CALL_TIMEOUT_SECONDS,
) -> list[Any]:
    client = Redis.from_url(
        redis_url,
        socket_connect_timeout=DEFAULT_REDIS_CONNECT_TIMEOUT_SECONDS,
        socket_timeout=DEFAULT_REDIS_SOCKET_TIMEOUT_SECONDS,
        retry_on_timeout=False,
        retry=Retry(NoBackoff(), 0),
        decode_responses=True,
    )
    try:
        result = await asyncio.wait_for(
            client.eval(script, len(keys), *keys, *args),
            timeout=timeout_s,
        )
        return list(result)
    finally:
        with contextlib.suppress(Exception):
            await asyncio.wait_for(client.aclose(), timeout=0.5)


async def enforce_login_rate_limit(request: Request) -> None:
    """Limit login attempts per client IP; fails closed (503) if Redis is unavailable."""
    settings = get_rate_limit_settings(request)
    redis_url = _resolve_redis_url(request)
    key = f"{RATE_LIMIT_PREFIX}login:ip:{get_client_ip(request)}"
    try:
        allowed, ttl = await _eval_lua(
            redis_url,
            _FIXED_WINDOW_LUA,
            (key,),
            (settings.login_per_ip_5min, settings.login_window_seconds),
        )
    except (RedisError, OSError, TimeoutError, ValueError) as exc:
        logger.warning(
            "Login rate limit check unavailable (%s); failing closed with 503",
            type(exc).__name__,
        )
        _raise_unavailable()
    if int(allowed) != 1:
        _raise_rate_limited(int(ttl))


async def enforce_demo_session_rate_limit(request: Request) -> None:
    """Limit new demo sessions per IP and globally; fails closed (503) if Redis is unavailable."""
    settings = get_rate_limit_settings(request)
    redis_url = _resolve_redis_url(request)
    ip_key = f"{RATE_LIMIT_PREFIX}demo_session:ip:{get_client_ip(request)}"
    global_key = f"{RATE_LIMIT_PREFIX}demo_session:global"
    try:
        allowed, ttl = await _eval_lua(
            redis_url,
            _DUAL_WINDOW_LUA,
            (ip_key, global_key),
            (
                settings.demo_sessions_per_ip_hour,
                settings.demo_sessions_global_hour,
                settings.demo_session_window_seconds,
            ),
        )
    except (RedisError, OSError, TimeoutError, ValueError) as exc:
        logger.warning(
            "Demo session rate limit check unavailable (%s); failing closed with 503",
            type(exc).__name__,
        )
        _raise_unavailable()
    if int(allowed) != 1:
        _raise_rate_limited(int(ttl))


async def enforce_write_rate_limit(request: Request, *, raw_token: str) -> None:
    """Limit authenticated writes per session; fails open if Redis is unavailable."""
    settings = get_rate_limit_settings(request)
    redis_url = _resolve_redis_url(request)
    session_key = hash_session_token(raw_token)
    key = f"{RATE_LIMIT_PREFIX}write:session:{session_key}"
    try:
        allowed, ttl = await _eval_lua(
            redis_url,
            _FIXED_WINDOW_LUA,
            (key,),
            (settings.writes_per_session_minute, settings.write_window_seconds),
        )
    except (RedisError, OSError, TimeoutError, ValueError) as exc:
        logger.warning(
            "Write rate limit check unavailable (%s); failing open",
            type(exc).__name__,
        )
        return
    if int(allowed) != 1:
        _raise_rate_limited(int(ttl))


class SSESlot:
    """Idempotent handle representing one active SSE stream slot."""

    def __init__(self, limiter: SSEStreamLimiter, session_key: str) -> None:
        self._limiter = limiter
        self._session_key = session_key
        self._released = False

    def release(self) -> None:
        with self._limiter._lock:
            if self._released:
                return
            self._released = True
            self._limiter._release_locked(self._session_key)


class SSEStreamLimiter:
    """In-process concurrency limiter for open SSE streams (single-process api)."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._active_global = 0
        self._active_by_session: dict[str, int] = {}

    def acquire(self, session_key: str, settings: RateLimitSettings) -> SSESlot:
        with self._lock:
            session_count = self._active_by_session.get(session_key, 0)
            if (
                session_count >= settings.sse_streams_per_session
                or self._active_global >= settings.sse_streams_global
            ):
                _raise_rate_limited(int(SSE_RETRY_AFTER_SECONDS), SSE_LIMIT_EXCEEDED_DETAIL)
            self._active_global += 1
            self._active_by_session[session_key] = session_count + 1
            return SSESlot(self, session_key)

    def _release_locked(self, session_key: str) -> None:
        self._active_global -= 1
        current = self._active_by_session.get(session_key, 0)
        if current <= 1:
            self._active_by_session.pop(session_key, None)
        else:
            self._active_by_session[session_key] = current - 1

    def active_counts(self, session_key: str | None = None) -> tuple[int, int]:
        """Return (global_count, session_count) snapshot for inspection and tests."""
        with self._lock:
            session_count = (
                self._active_by_session.get(session_key, 0) if session_key is not None else 0
            )
            return self._active_global, session_count


def get_sse_stream_limiter(request: Request) -> SSEStreamLimiter:
    existing = getattr(request.app.state, "sse_stream_limiter", None)
    if existing is not None:
        return existing
    lock = getattr(request.app.state, "sse_stream_limiter_lock", _FALLBACK_LIMITER_LOCK)
    with lock:
        existing = getattr(request.app.state, "sse_stream_limiter", None)
        if existing is not None:
            return existing
        created = SSEStreamLimiter()
        request.app.state.sse_stream_limiter = created
        return created


class SlotReleasingStreamingResponse(StreamingResponse):
    """StreamingResponse that guarantees releasing an SSE slot on any exit path."""

    def __init__(
        self,
        content: AsyncIterator[str],
        *,
        slot: SSESlot,
        media_type: str,
        headers: Mapping[str, str],
    ) -> None:
        self._slot = slot

        async def _guarded() -> AsyncIterator[str]:
            try:
                async for chunk in content:
                    yield chunk
            finally:
                slot.release()

        super().__init__(_guarded(), media_type=media_type, headers=headers)

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            self._slot.release()
