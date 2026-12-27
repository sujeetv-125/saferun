"""Create auth_sessions table.

Revision ID: 0004
Revises: 0003
Create Date: 2026-12-27
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0004"
down_revision: str | Sequence[str] | None = "0003"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE auth_sessions (
            token_hash text NOT NULL,
            subject text NOT NULL,
            role text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            expires_at timestamptz NOT NULL,
            CONSTRAINT pk_auth_sessions PRIMARY KEY (token_hash),
            CONSTRAINT ck_auth_sessions_role CHECK (role IN ('operator', 'visitor'))
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE auth_sessions")
