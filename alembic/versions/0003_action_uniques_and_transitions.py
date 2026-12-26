"""Add unique (run_id, type) and status transition rules on actions.

Revision ID: 0003
Revises: 0002
Create Date: 2026-12-26
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0003"
down_revision: str | Sequence[str] | None = "0002"
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        ALTER TABLE actions
            ADD CONSTRAINT uq_actions_run_id_type UNIQUE (run_id, type)
        """
    )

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

            IF OLD.status = 'unknown'
               AND NEW.status IS DISTINCT FROM OLD.status
               AND NEW.status NOT IN ('executing', 'succeeded')
            THEN
                RAISE EXCEPTION
                    'trg_actions_final_status - status unknown cannot change to %',
                    NEW.status;
            END IF;

            IF OLD.status = 'executing'
               AND NEW.status IN ('proposed', 'awaiting_approval', 'approved')
            THEN
                RAISE EXCEPTION
                    'trg_actions_final_status - status executing cannot change to %',
                    NEW.status;
            END IF;

            RETURN NEW;
        END;
        $$
        """
    )


def downgrade() -> None:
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

    op.execute("ALTER TABLE actions DROP CONSTRAINT uq_actions_run_id_type")
