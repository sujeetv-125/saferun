import os
import threading
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import FileResponse
from fastapi.staticfiles import StaticFiles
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


def _resolve_static_dir(static_dir: Path | None) -> Path | None:
    if static_dir is not None:
        return static_dir
    env_dir = os.environ.get("FRONTEND_DIST_DIR")
    if env_dir and env_dir.strip():
        return Path(env_dir.strip())
    cwd_candidate = Path.cwd() / "frontend" / "dist"
    if (cwd_candidate / "index.html").is_file():
        return cwd_candidate
    repo_candidate = Path(__file__).resolve().parents[3] / "frontend" / "dist"
    if (repo_candidate / "index.html").is_file():
        return repo_candidate
    return None


def _mount_frontend(app: FastAPI, static_dir: Path | None) -> None:
    resolved = _resolve_static_dir(static_dir)
    if resolved is None:
        return
    index_file = resolved / "index.html"
    if not index_file.is_file():
        return
    assets_dir = resolved / "assets"
    if assets_dir.is_dir():
        app.mount("/assets", StaticFiles(directory=str(assets_dir)), name="frontend-assets")

    # Serve only "/" explicitly (no catch-all) so unknown API paths still return JSON 404.
    @app.get("/", include_in_schema=False)
    def serve_index() -> FileResponse:
        return FileResponse(str(index_file), headers={"Cache-Control": "no-cache"})


def create_app(
    *,
    engine: Engine | None = None,
    settings: AuthSettings | None = None,
    redis_url: str | None = None,
    payments_url: str | None = None,
    payments_timeout_s: float | None = None,
    sse_settings: SSESettings | None = None,
    rate_limit_settings: RateLimitSettings | None = None,
    static_dir: Path | None = None,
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
    app.state.payments_url = payments_url
    app.state.payments_timeout_s = payments_timeout_s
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
    _mount_frontend(app, static_dir)
    return app


app = create_app()
