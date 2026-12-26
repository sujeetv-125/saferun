"""Run Alembic migrations followed by LangGraph checkpoint setup."""

from __future__ import annotations

import pathlib

from alembic.config import Config

from alembic import command
from saferun.checkpoints import setup_checkpoints
from saferun.db import get_database_url

REPO_ROOT = pathlib.Path(__file__).resolve().parent.parent.parent


def migrate() -> None:
    alembic_ini = REPO_ROOT / "alembic.ini"
    if not alembic_ini.exists():
        alembic_ini = pathlib.Path("alembic.ini")
    command.upgrade(Config(str(alembic_ini)), "head")
    setup_checkpoints(get_database_url())


def main() -> None:
    migrate()


if __name__ == "__main__":
    main()
