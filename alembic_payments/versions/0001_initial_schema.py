"""Initial payments database schema.

Revision ID: 0001
Revises:
Create Date: 2026-12-26
"""

from collections.abc import Sequence

from alembic import op

revision: str = "0001"
down_revision: str | Sequence[str] | None = None
branch_labels: str | Sequence[str] | None = None
depends_on: str | Sequence[str] | None = None


def upgrade() -> None:
    op.execute(
        """
        CREATE TABLE operations (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            idempotency_key text NOT NULL,
            type text NOT NULL,
            request_hash text NOT NULL,
            order_id uuid NOT NULL,
            amount_cents integer NULL,
            recipient text NULL,
            template text NULL,
            response jsonb NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_operations PRIMARY KEY (id),
            CONSTRAINT uq_operations_idempotency_key UNIQUE (idempotency_key),
            CONSTRAINT ck_operations_type CHECK (
                type IN ('refund', 'replacement', 'email')
            ),
            CONSTRAINT ck_operations_amount_cents CHECK (
                (type = 'refund' AND amount_cents IS NOT NULL AND amount_cents > 0)
                OR (type <> 'refund' AND amount_cents IS NULL)
            ),
            CONSTRAINT ck_operations_email_fields CHECK (
                (
                    type = 'email'
                    AND recipient IS NOT NULL
                    AND length(btrim(recipient)) > 0
                    AND template IS NOT NULL
                )
                OR (type <> 'email' AND recipient IS NULL AND template IS NULL)
            ),
            CONSTRAINT ck_operations_template CHECK (
                template IS NULL
                OR template IN ('refund_issued', 'replacement_sent', 'request_rejected')
            )
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE operations")
