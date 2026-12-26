"""Initial app database schema.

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
        CREATE TABLE customers (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            email text NOT NULL,
            name text NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_customers PRIMARY KEY (id),
            CONSTRAINT uq_customers_email UNIQUE (email)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE orders (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            customer_id uuid NOT NULL,
            product_name text NOT NULL,
            price_cents integer NOT NULL,
            status text NOT NULL,
            delivered_at timestamptz NULL,
            CONSTRAINT pk_orders PRIMARY KEY (id),
            CONSTRAINT fk_orders_customer_id
                FOREIGN KEY (customer_id) REFERENCES customers (id),
            CONSTRAINT ck_orders_price_cents_positive CHECK (price_cents > 0),
            CONSTRAINT ck_orders_status CHECK (
                status IN ('processing', 'shipped', 'delivered')
            ),
            CONSTRAINT ck_orders_delivered_at_matches_status CHECK (
                (status = 'delivered' AND delivered_at IS NOT NULL)
                OR (status <> 'delivered' AND delivered_at IS NULL)
            ),
            CONSTRAINT uq_orders_id_customer_price
                UNIQUE (id, customer_id, price_cents)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE tickets (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            customer_id uuid NOT NULL,
            subject text NOT NULL,
            body text NOT NULL,
            order_ref text NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_tickets PRIMARY KEY (id),
            CONSTRAINT fk_tickets_customer_id
                FOREIGN KEY (customer_id) REFERENCES customers (id)
        )
        """
    )

    op.execute(
        """
        CREATE TABLE runs (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            ticket_id uuid NOT NULL,
            status text NOT NULL,
            lease_owner text NULL,
            lease_expires_at timestamptz NULL,
            fencing_token bigint NOT NULL DEFAULT 0,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_runs PRIMARY KEY (id),
            CONSTRAINT fk_runs_ticket_id
                FOREIGN KEY (ticket_id) REFERENCES tickets (id),
            CONSTRAINT ck_runs_status CHECK (
                status IN (
                    'queued',
                    'running',
                    'waiting_approval',
                    'completed',
                    'failed',
                    'rejected'
                )
            )
        )
        """
    )

    op.execute(
        """
        CREATE UNIQUE INDEX uq_runs_active_ticket
            ON runs (ticket_id)
            WHERE status IN ('queued', 'running', 'waiting_approval')
        """
    )

    op.execute(
        """
        CREATE TABLE actions (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            run_id uuid NOT NULL,
            type text NOT NULL,
            customer_id uuid NOT NULL,
            order_id uuid NULL,
            order_price_cents integer NULL,
            amount_cents integer NULL,
            args jsonb NOT NULL,
            args_hash text NOT NULL,
            idempotency_key text NOT NULL,
            is_auto boolean NOT NULL,
            status text NOT NULL,
            result jsonb NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            updated_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_actions PRIMARY KEY (id),
            CONSTRAINT fk_actions_run_id
                FOREIGN KEY (run_id) REFERENCES runs (id),
            CONSTRAINT fk_actions_customer_id
                FOREIGN KEY (customer_id) REFERENCES customers (id),
            CONSTRAINT fk_actions_order_customer_price
                FOREIGN KEY (order_id, customer_id, order_price_cents)
                REFERENCES orders (id, customer_id, price_cents),
            CONSTRAINT ck_actions_type CHECK (
                type IN ('refund', 'replacement', 'email')
            ),
            CONSTRAINT ck_actions_status CHECK (
                status IN (
                    'proposed',
                    'awaiting_approval',
                    'approved',
                    'executing',
                    'succeeded',
                    'rejected',
                    'failed',
                    'unknown'
                )
            ),
            CONSTRAINT ck_actions_refund_fields CHECK (
                type <> 'refund'
                OR (
                    order_id IS NOT NULL
                    AND order_price_cents IS NOT NULL
                    AND amount_cents IS NOT NULL
                    AND amount_cents > 0
                    AND amount_cents <= order_price_cents
                )
            ),
            CONSTRAINT ck_actions_replacement_fields CHECK (
                type <> 'replacement'
                OR (
                    order_id IS NOT NULL
                    AND order_price_cents IS NOT NULL
                    AND amount_cents IS NULL
                )
            ),
            CONSTRAINT ck_actions_auto_refund_limit CHECK (
                NOT (type = 'refund' AND is_auto)
                OR amount_cents <= 5000
            ),
            CONSTRAINT ck_actions_auto_replacement_limit CHECK (
                NOT (type = 'replacement' AND is_auto)
                OR order_price_cents <= 5000
            ),
            CONSTRAINT uq_actions_idempotency_key UNIQUE (idempotency_key),
            CONSTRAINT uq_actions_id_args_hash UNIQUE (id, args_hash)
        )
        """
    )

    op.execute(
        """
        CREATE UNIQUE INDEX uq_actions_one_per_order
            ON actions (order_id)
            WHERE type IN ('refund', 'replacement')
              AND status NOT IN ('rejected', 'failed')
        """
    )

    op.execute(
        """
        CREATE FUNCTION fn_actions_immutable() RETURNS trigger
        LANGUAGE plpgsql AS $$
        BEGIN
            IF TG_OP = 'DELETE' THEN
                RAISE EXCEPTION 'trg_actions_immutable - DELETE on actions is forbidden';
            END IF;

            IF NEW.id IS DISTINCT FROM OLD.id THEN
                RAISE EXCEPTION 'trg_actions_immutable - id cannot be changed';
            ELSIF NEW.run_id IS DISTINCT FROM OLD.run_id THEN
                RAISE EXCEPTION 'trg_actions_immutable - run_id cannot be changed';
            ELSIF NEW.type IS DISTINCT FROM OLD.type THEN
                RAISE EXCEPTION 'trg_actions_immutable - type cannot be changed';
            ELSIF NEW.customer_id IS DISTINCT FROM OLD.customer_id THEN
                RAISE EXCEPTION 'trg_actions_immutable - customer_id cannot be changed';
            ELSIF NEW.order_id IS DISTINCT FROM OLD.order_id THEN
                RAISE EXCEPTION 'trg_actions_immutable - order_id cannot be changed';
            ELSIF NEW.order_price_cents IS DISTINCT FROM OLD.order_price_cents THEN
                RAISE EXCEPTION 'trg_actions_immutable - order_price_cents cannot be changed';
            ELSIF NEW.amount_cents IS DISTINCT FROM OLD.amount_cents THEN
                RAISE EXCEPTION 'trg_actions_immutable - amount_cents cannot be changed';
            ELSIF NEW.args IS DISTINCT FROM OLD.args THEN
                RAISE EXCEPTION 'trg_actions_immutable - args cannot be changed';
            ELSIF NEW.args_hash IS DISTINCT FROM OLD.args_hash THEN
                RAISE EXCEPTION 'trg_actions_immutable - args_hash cannot be changed';
            ELSIF NEW.idempotency_key IS DISTINCT FROM OLD.idempotency_key THEN
                RAISE EXCEPTION 'trg_actions_immutable - idempotency_key cannot be changed';
            ELSIF NEW.is_auto IS DISTINCT FROM OLD.is_auto THEN
                RAISE EXCEPTION 'trg_actions_immutable - is_auto cannot be changed';
            END IF;

            RETURN NEW;
        END;
        $$
        """
    )

    op.execute(
        """
        CREATE TRIGGER trg_actions_immutable
            BEFORE UPDATE OR DELETE ON actions
            FOR EACH ROW
            EXECUTE FUNCTION fn_actions_immutable()
        """
    )

    op.execute(
        """
        CREATE FUNCTION fn_actions_final_status() RETURNS trigger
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

    op.execute(
        """
        CREATE TRIGGER trg_actions_final_status
            BEFORE UPDATE ON actions
            FOR EACH ROW
            EXECUTE FUNCTION fn_actions_final_status()
        """
    )

    op.execute(
        """
        CREATE TABLE approvals (
            id uuid NOT NULL DEFAULT gen_random_uuid(),
            action_id uuid NOT NULL,
            args_hash text NOT NULL,
            decision text NOT NULL,
            decided_by text NOT NULL,
            decided_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_approvals PRIMARY KEY (id),
            CONSTRAINT uq_approvals_action_id UNIQUE (action_id),
            CONSTRAINT fk_approvals_action_args_hash
                FOREIGN KEY (action_id, args_hash)
                REFERENCES actions (id, args_hash),
            CONSTRAINT ck_approvals_decision CHECK (
                decision IN ('approved', 'rejected')
            )
        )
        """
    )

    op.execute(
        """
        CREATE TABLE run_events (
            id bigint GENERATED ALWAYS AS IDENTITY NOT NULL,
            run_id uuid NOT NULL,
            type text NOT NULL,
            payload jsonb NOT NULL,
            created_at timestamptz NOT NULL DEFAULT now(),
            CONSTRAINT pk_run_events PRIMARY KEY (id),
            CONSTRAINT fk_run_events_run_id
                FOREIGN KEY (run_id) REFERENCES runs (id)
        )
        """
    )


def downgrade() -> None:
    op.execute("DROP TABLE run_events")
    op.execute("DROP TABLE approvals")
    op.execute("DROP TRIGGER trg_actions_final_status ON actions")
    op.execute("DROP TRIGGER trg_actions_immutable ON actions")
    op.execute("DROP FUNCTION fn_actions_final_status()")
    op.execute("DROP FUNCTION fn_actions_immutable()")
    op.execute("DROP TABLE actions")
    op.execute("DROP TABLE runs")
    op.execute("DROP TABLE tickets")
    op.execute("DROP TABLE orders")
    op.execute("DROP TABLE customers")
