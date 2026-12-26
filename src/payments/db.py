import os

from sqlalchemy import Engine, create_engine


def get_database_url() -> str:
    url = os.environ.get("DATABASE_URL")
    if not url:
        raise RuntimeError("DATABASE_URL environment variable must be set")
    return url


def make_engine(url: str | None = None) -> Engine:
    return create_engine(
        url if url is not None else get_database_url(),
        pool_size=20,
        max_overflow=20,
    )
