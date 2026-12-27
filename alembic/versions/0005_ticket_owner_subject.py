"""Add nullable owner_subject column to tickets.

Revision ID: 0005
Revises: 0004
Create Date: 2026-12-27
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0005"
down_revision: str | Sequence[str] | None = "0004"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE tickets
            ADD COLUMN owner_subject text NULL
        """
    )
    op.execute(
        """
        CREATE INDEX ix_tickets_owner_subject
            ON tickets (owner_subject)
        """
    )


def downgrade() -> None:
    op.execute("DROP INDEX ix_tickets_owner_subject")
    op.execute("ALTER TABLE tickets DROP COLUMN owner_subject")
