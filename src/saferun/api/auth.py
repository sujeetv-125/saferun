"""Authentication settings, DB session store, CSRF middleware, routes, and dependencies."""

from __future__ import annotations

import asyncio
import hmac
import logging
import os
import threading
import uuid
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Annotated, Any, Literal

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from fastapi.exceptions import RequestValidationError
from fastapi.responses import JSONResponse
from fastapi.routing import APIRoute
from pydantic import BaseModel, ConfigDict, Field, StrictStr
from sqlalchemy import Engine, text
from starlette.types import ASGIApp, Receive, Scope, Send

from saferun.api.passwords import (
    DUMMY_PARSED_HASH,
    InvalidPasswordHashError,
    generate_session_token,
    hash_session_token,
    parse_password_hash,
    verify_password_parsed,
)
from saferun.api.ratelimit import (
    enforce_demo_session_rate_limit,
    enforce_login_rate_limit,
)
from saferun.db import make_engine

logger = logging.getLogger(__name__)

SESSION_COOKIE_NAME = "saferun_session"
CSRF_HEADER_NAME = "X-SafeRun-CSRF"
CSRF_HEADER_VALUE = "1"
_CSRF_HEADER_BYTES = b"x-saferun-csrf"

DEFAULT_OPERATOR_USERNAME = "operator"
DEFAULT_DEMO_MODE = False
DEFAULT_COOKIE_SECURE = True
DEFAULT_OPERATOR_SESSION_SECONDS = 28800
DEFAULT_VISITOR_SESSION_SECONDS = 3600

INVALID_CREDENTIALS_DETAIL = "Invalid credentials"
AUTH_REQUIRED_DETAIL = "Authentication required"
OPERATOR_REQUIRED_DETAIL = "Operator role required"
VISITOR_REQUIRED_DETAIL = "Visitor role required"
CSRF_INVALID_DETAIL = "Missing or invalid CSRF header"

Role = Literal["operator", "visitor"]

_FALLBACK_ENGINE_LOCK = threading.Lock()


@dataclass(frozen=True, repr=False)
class AuthSettings:
    operator_username: str = DEFAULT_OPERATOR_USERNAME
    operator_password_hash: str | None = None
    demo_mode: bool = DEFAULT_DEMO_MODE
    cookie_secure: bool = DEFAULT_COOKIE_SECURE
    operator_session_seconds: int = DEFAULT_OPERATOR_SESSION_SECONDS
    visitor_session_seconds: int = DEFAULT_VISITOR_SESSION_SECONDS

    def __repr__(self) -> str:
        hash_state = "configured" if self.operator_password_hash else "unset"
        return (
            f"AuthSettings(operator_username={self.operator_username!r}, "
            f"operator_password_hash=<{hash_state}>, "
            f"demo_mode={self.demo_mode!r}, "
            f"cookie_secure={self.cookie_secure!r}, "
            f"operator_session_seconds={self.operator_session_seconds!r}, "
            f"visitor_session_seconds={self.visitor_session_seconds!r})"
        )


@dataclass(frozen=True)
class AuthSession:
    """Authenticated caller identity (intentionally never carries tokens)."""

    subject: str
    role: Role


class LoginRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    username: StrictStr = Field(min_length=1, max_length=256)
    password: StrictStr = Field(min_length=1, max_length=1024)

    def __repr__(self) -> str:
        return f"LoginRequest(username={self.username!r}, password=<redacted>)"

    def __str__(self) -> str:
        return self.__repr__()


def _parse_bool_env(env: Mapping[str, str], name: str, default: bool) -> bool:
    raw = env.get(name)
    if raw is None or raw == "":
        return default
    normalized = raw.strip().lower()
    if normalized == "true":
        return True
    if normalized == "false":
        return False
    raise ValueError(f"{name} must be 'true' or 'false'")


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


def load_auth_settings(env: Mapping[str, str] | None = None) -> AuthSettings:
    """Load auth configuration from environment variables with safe defaults."""
    source = os.environ if env is None else env

    raw_username = source.get("OPERATOR_USERNAME")
    if raw_username is None or raw_username == "":
        operator_username = DEFAULT_OPERATOR_USERNAME
    elif not raw_username.strip():
        raise ValueError("OPERATOR_USERNAME must not be blank")
    else:
        operator_username = raw_username.strip()

    raw_hash = source.get("OPERATOR_PASSWORD_HASH")
    operator_password_hash = raw_hash.strip() if raw_hash and raw_hash.strip() else None

    return AuthSettings(
        operator_username=operator_username,
        operator_password_hash=operator_password_hash,
        demo_mode=_parse_bool_env(source, "DEMO_MODE", DEFAULT_DEMO_MODE),
        cookie_secure=_parse_bool_env(source, "COOKIE_SECURE", DEFAULT_COOKIE_SECURE),
        operator_session_seconds=_parse_positive_int_env(
            source, "OPERATOR_SESSION_SECONDS", DEFAULT_OPERATOR_SESSION_SECONDS
        ),
        visitor_session_seconds=_parse_positive_int_env(
            source, "VISITOR_SESSION_SECONDS", DEFAULT_VISITOR_SESSION_SECONDS
        ),
    )


def warn_if_operator_hash_unusable(settings: AuthSettings) -> None:
    """Log a warning (without any secret value) if operator login hash is missing or malformed."""
    if settings.operator_password_hash is None:
        logger.warning("OPERATOR_PASSWORD_HASH is not configured; operator login is disabled")
        return
    try:
        parse_password_hash(settings.operator_password_hash)
    except InvalidPasswordHashError:
        logger.warning("OPERATOR_PASSWORD_HASH is malformed; operator login is disabled")


def _sanitize_validation_errors(exc: RequestValidationError) -> list[dict[str, Any]]:
    """Strip input, ctx, and url fields so auth 422 responses never echo secrets."""
    return [
        {
            "loc": list(err.get("loc", ())),
            "msg": str(err.get("msg", "Invalid input")),
            "type": str(err.get("type", "value_error")),
        }
        for err in exc.errors()
    ]


class SanitizedValidationRoute(APIRoute):
    """APIRoute subclass that prevents RequestValidationError from echoing request input."""

    def get_route_handler(self) -> Callable[[Request], Any]:
        original_handler = super().get_route_handler()
        is_login_route = self.path == "/auth/login" and "POST" in self.methods

        async def sanitized_handler(request: Request) -> Response:
            if is_login_route:
                try:
                    await enforce_login_rate_limit(request)
                except HTTPException as exc:
                    return JSONResponse(
                        status_code=exc.status_code,
                        content={"detail": exc.detail},
                        headers=dict(exc.headers or {}),
                    )
            try:
                return await original_handler(request)
            except RequestValidationError as exc:
                return JSONResponse(
                    status_code=422,
                    content={"detail": _sanitize_validation_errors(exc)},
                    headers={"Cache-Control": "no-store"},
                )

        return sanitized_handler


class CSRFMiddleware:
    """Pure ASGI middleware requiring ``X-SafeRun-CSRF: 1`` on every POST request."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "http" and scope["method"] == "POST":
            values = [
                value.decode("latin-1")
                for key, value in scope.get("headers", ())
                if key.lower() == _CSRF_HEADER_BYTES
            ]
            if values != [CSRF_HEADER_VALUE]:
                response = JSONResponse(
                    status_code=403,
                    content={"detail": CSRF_INVALID_DETAIL},
                    headers={"Cache-Control": "no-store"},
                )
                await response(scope, receive, send)
                return
        await self.app(scope, receive, send)


def get_auth_settings(request: Request) -> AuthSettings:
    pinned = getattr(request.app.state, "auth_settings", None)
    if pinned is not None:
        return pinned
    return load_auth_settings()


def get_db_engine(request: Request) -> Engine:
    existing = getattr(request.app.state, "db_engine", None)
    if existing is not None:
        return existing
    lock = getattr(request.app.state, "db_engine_lock", _FALLBACK_ENGINE_LOCK)
    with lock:
        existing = getattr(request.app.state, "db_engine", None)
        if existing is not None:
            return existing
        created = make_engine()
        request.app.state.db_engine = created
        request.app.state.owns_db_engine = True
        return created


def create_session(
    engine: Engine,
    *,
    subject: str,
    role: Role,
    ttl_seconds: int,
    replace_token: str | None = None,
) -> str:
    """Create a session row storing only the SHA-256 hash and return the raw token."""
    raw_token = generate_session_token()
    token_hash = hash_session_token(raw_token)
    old_hash = hash_session_token(replace_token) if replace_token else None

    with engine.begin() as conn:
        if old_hash is not None:
            conn.execute(
                text("DELETE FROM auth_sessions WHERE token_hash = :old_hash"),
                {"old_hash": old_hash},
            )
        conn.execute(
            text(
                """
                INSERT INTO auth_sessions (token_hash, subject, role, created_at, expires_at)
                VALUES (
                    :token_hash,
                    :subject,
                    :role,
                    clock_timestamp(),
                    clock_timestamp() + make_interval(secs => :ttl_seconds)
                )
                """
            ),
            {
                "token_hash": token_hash,
                "subject": subject,
                "role": role,
                "ttl_seconds": ttl_seconds,
            },
        )

    return raw_token


def get_active_session(engine: Engine, raw_token: str) -> AuthSession | None:
    """Fetch an unexpired session by raw token (expiry checked in PostgreSQL)."""
    if not raw_token:
        return None
    token_hash = hash_session_token(raw_token)
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT subject, role
                FROM auth_sessions
                WHERE token_hash = :token_hash
                  AND expires_at > clock_timestamp()
                """
            ),
            {"token_hash": token_hash},
        ).fetchone()
    if row is None:
        return None
    return AuthSession(subject=row.subject, role=row.role)


def delete_session(engine: Engine, raw_token: str) -> None:
    """Delete a session row by raw token if it exists."""
    if not raw_token:
        return
    token_hash = hash_session_token(raw_token)
    with engine.begin() as conn:
        conn.execute(
            text("DELETE FROM auth_sessions WHERE token_hash = :token_hash"),
            {"token_hash": token_hash},
        )


def set_session_cookie(
    response: Response,
    raw_token: str,
    *,
    max_age: int,
    secure: bool,
) -> None:
    response.set_cookie(
        key=SESSION_COOKIE_NAME,
        value=raw_token,
        max_age=max_age,
        path="/",
        httponly=True,
        samesite="strict",
        secure=secure,
    )


def clear_session_cookie(response: Response, *, secure: bool) -> None:
    response.delete_cookie(
        key=SESSION_COOKIE_NAME,
        path="/",
        httponly=True,
        samesite="strict",
        secure=secure,
    )


async def require_session(request: Request) -> AuthSession:
    """Require a valid, unexpired ``saferun_session`` cookie."""
    raw_token = request.cookies.get(SESSION_COOKIE_NAME)
    if not raw_token:
        raise HTTPException(status_code=401, detail=AUTH_REQUIRED_DETAIL)
    engine = get_db_engine(request)
    session = await asyncio.to_thread(get_active_session, engine, raw_token)
    if session is None:
        raise HTTPException(status_code=401, detail=AUTH_REQUIRED_DETAIL)
    if session.role == "visitor" and not get_auth_settings(request).demo_mode:
        raise HTTPException(status_code=401, detail=AUTH_REQUIRED_DETAIL)
    return session


async def require_demo_mode(request: Request) -> None:
    """Return 404 when DEMO_MODE is disabled."""
    if not get_auth_settings(request).demo_mode:
        raise HTTPException(status_code=404, detail="Not found")


async def require_operator(
    session: Annotated[AuthSession, Depends(require_session)],
) -> AuthSession:
    """Require an authenticated operator session (403 for visitors)."""
    if session.role != "operator":
        raise HTTPException(status_code=403, detail=OPERATOR_REQUIRED_DETAIL)
    return session


async def require_visitor(
    session: Annotated[AuthSession, Depends(require_session)],
) -> AuthSession:
    """Require an authenticated visitor session (403 for operators)."""
    if session.role != "visitor":
        raise HTTPException(status_code=403, detail=VISITOR_REQUIRED_DETAIL)
    return session


auth_router = APIRouter(prefix="/auth", route_class=SanitizedValidationRoute)


@auth_router.post("/login")
async def login(body: LoginRequest, request: Request, response: Response) -> dict[str, str]:
    response.headers["Cache-Control"] = "no-store"
    settings = get_auth_settings(request)

    parsed_hash = None
    if settings.operator_password_hash is None:
        logger.warning("OPERATOR_PASSWORD_HASH is not configured; operator login rejected")
    else:
        try:
            parsed_hash = parse_password_hash(settings.operator_password_hash)
        except InvalidPasswordHashError:
            logger.warning("OPERATOR_PASSWORD_HASH is malformed; operator login rejected")

    if parsed_hash is None:
        await asyncio.to_thread(verify_password_parsed, body.password, DUMMY_PARSED_HASH)
        raise HTTPException(status_code=401, detail=INVALID_CREDENTIALS_DETAIL)

    # Always compare username and execute the same scrypt work before deciding.
    username_ok = hmac.compare_digest(
        body.username.encode("utf-8"),
        settings.operator_username.encode("utf-8"),
    )
    password_ok = await asyncio.to_thread(verify_password_parsed, body.password, parsed_hash)
    if not (username_ok and password_ok):
        raise HTTPException(status_code=401, detail=INVALID_CREDENTIALS_DETAIL)

    engine = get_db_engine(request)
    presented_token = request.cookies.get(SESSION_COOKIE_NAME)
    new_token = await asyncio.to_thread(
        create_session,
        engine,
        subject=settings.operator_username,
        role="operator",
        ttl_seconds=settings.operator_session_seconds,
        replace_token=presented_token,
    )
    set_session_cookie(
        response,
        new_token,
        max_age=settings.operator_session_seconds,
        secure=settings.cookie_secure,
    )
    return {"subject": settings.operator_username, "role": "operator"}


@auth_router.post("/demo")
async def demo(request: Request, response: Response) -> dict[str, str]:
    response.headers["Cache-Control"] = "no-store"
    settings = get_auth_settings(request)
    if not settings.demo_mode:
        raise HTTPException(status_code=404, detail="Not found")

    engine = get_db_engine(request)
    presented_token = request.cookies.get(SESSION_COOKIE_NAME)
    if presented_token:
        existing = await asyncio.to_thread(get_active_session, engine, presented_token)
        if existing is not None:
            return {"subject": existing.subject, "role": existing.role}

    await enforce_demo_session_rate_limit(request)

    subject = f"visitor:{uuid.uuid4()}"
    new_token = await asyncio.to_thread(
        create_session,
        engine,
        subject=subject,
        role="visitor",
        ttl_seconds=settings.visitor_session_seconds,
    )
    set_session_cookie(
        response,
        new_token,
        max_age=settings.visitor_session_seconds,
        secure=settings.cookie_secure,
    )
    return {"subject": subject, "role": "visitor"}


@auth_router.get("/me")
async def me(
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> dict[str, str]:
    response.headers["Cache-Control"] = "no-store"
    return {"subject": session.subject, "role": session.role}


@auth_router.post("/logout")
async def logout(request: Request, response: Response) -> dict[str, str]:
    response.headers["Cache-Control"] = "no-store"
    settings = get_auth_settings(request)
    presented_token = request.cookies.get(SESSION_COOKIE_NAME)
    if presented_token:
        engine = get_db_engine(request)
        await asyncio.to_thread(delete_session, engine, presented_token)
    clear_session_cookie(response, secure=settings.cookie_secure)
    return {"status": "ok"}
