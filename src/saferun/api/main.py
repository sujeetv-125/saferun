import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from sqlalchemy import Engine

from saferun.api.auth import (
    AuthSettings,
    CSRFMiddleware,
    auth_router,
    load_auth_settings,
    warn_if_operator_hash_unusable,
)
from saferun.api.ratelimit import RateLimitSettings, SSEStreamLimiter
from saferun.api.routes import api_router
from saferun.api.sse import SSESettings


def create_app(
    *,
    engine: Engine | None = None,
    settings: AuthSettings | None = None,
    redis_url: str | None = None,
    sse_settings: SSESettings | None = None,
    rate_limit_settings: RateLimitSettings | None = None,
) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI) -> AsyncIterator[None]:
        effective = settings if settings is not None else load_auth_settings()
        warn_if_operator_hash_unusable(effective)
        try:
            yield
        finally:
            if getattr(app.state, "owns_db_engine", False):
                owned_engine = getattr(app.state, "db_engine", None)
                if owned_engine is not None:
                    owned_engine.dispose()
                    app.state.db_engine = None
                    app.state.owns_db_engine = False

    app = FastAPI(lifespan=lifespan)
    app.state.db_engine = engine
    app.state.owns_db_engine = False
    app.state.db_engine_lock = threading.Lock()
    app.state.auth_settings = settings
    app.state.redis_url = redis_url
    app.state.sse_settings = sse_settings
    app.state.rate_limit_settings = rate_limit_settings
    app.state.sse_stream_limiter = SSEStreamLimiter()
    app.state.sse_stream_limiter_lock = threading.Lock()
    app.add_middleware(CSRFMiddleware)

    @app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": "api"}

    app.include_router(auth_router)
    app.include_router(api_router)
    return app


app = create_app()
