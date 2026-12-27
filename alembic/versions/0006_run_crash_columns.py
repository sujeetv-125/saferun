"""Add nullable crash_armed_at and crash_fired_at columns to runs.

Revision ID: 0006
Revises: 0005
Create Date: 2026-12-27
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0006"
down_revision: str | Sequence[str] | None = "0005"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE runs
            ADD COLUMN crash_armed_at timestamptz NULL,
            ADD COLUMN crash_fired_at timestamptz NULL
        """
    )
    op.execute(
        """
        CREATE INDEX ix_runs_crash_fired_at
            ON runs (crash_fired_at)
            WHERE crash_fired_at IS NOT NULL
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX ix_runs_crash_fired_at")
    op.execute(
        """
        ALTER TABLE runs
            DROP COLUMN crash_fired_at,
            DROP COLUMN crash_armed_at
        """
    )
