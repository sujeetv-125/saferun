"""Make succeeded actions and approvals immutable.

Revision ID: 0002
Revises: 0001
Create Date: 2026-12-26
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0002"
down_revision: str | Sequence[str] | None = "0001"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE OR REPLACE FUNCTION fn_actions_final_status() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF OLD.status IN ('rejected', 'failed', 'succeeded')
               AND NEW.status IS DISTINCT FROM OLD.status
            THEN
                RAISE EXCEPTION
                    'trg_actions_final_status - status % is final and cannot change to %',
                    OLD.status,
                    NEW.status;
            END IF;

            IF OLD.status = 'succeeded'
               AND NEW.result IS DISTINCT FROM OLD.result
            THEN
                RAISE EXCEPTION
                    'trg_actions_final_status - result cannot be changed once status is succeeded';
            END IF;

            RETURN NEW;
        END;
        $$
        """
    )

    op.execute(
        """
        CREATE FUNCTION fn_approvals_immutable() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            RAISE EXCEPTION 'trg_approvals_immutable - % on approvals is forbidden', TG_OP;
        END;
        $$
        """
    )

    op.execute(
        """
        CREATE TRIGGER trg_approvals_immutable
            BEFORE UPDATE OR DELETE ON approvals
            FOR EACH ROW
            EXECUTE FUNCTION fn_approvals_immutable()
        """
    )


def downgrade() -> None:
    op.execute("DROP TRIGGER trg_approvals_immutable ON approvals")
    op.execute("DROP FUNCTION fn_approvals_immutable()")

    op.execute(
        """
        CREATE OR REPLACE FUNCTION fn_actions_final_status() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF OLD.status IN ('rejected', 'failed')
               AND NEW.status IS DISTINCT FROM OLD.status
            THEN
                RAISE EXCEPTION
                    'trg_actions_final_status - status % is final and cannot change to %',
                    OLD.status,
                    NEW.status;
            END IF;
            RETURN NEW;
        END;
        $$
        """
    )
