import argparse
import asyncio
import uuid
from dataclasses import dataclass

from arq.connections import create_pool
from sqlalchemy import Engine, text

from saferun.db import make_engine
from saferun.leases import acquire, release
from saferun.ledger import save_action
from saferun.seed import (
    ORDER_ALICE_2000,
    ORDER_ALICE_5001,
    TICKET_ALICE_2000,
    TICKET_ALICE_5001,
)
from saferun.worker import enqueue_run, get_redis_settings


@dataclass(frozen=True)
class _ActionSpec:
    action_type: str
    order_id: uuid.UUID
    amount_cents: int | None = None
    template: str | None = None


@dataclass(frozen=True)
class _Scenario:
    ticket_id: uuid.UUID
    actions: tuple[_ActionSpec, ...]


SCENARIOS: dict[str, _Scenario] = {
    "small-refund": _Scenario(
        ticket_id=TICKET_ALICE_2000,
        actions=(
            _ActionSpec(
                action_type="refund",
                order_id=ORDER_ALICE_2000,
                amount_cents=2000,
            ),
            _ActionSpec(
                action_type="email",
                order_id=ORDER_ALICE_2000,
                template="refund_issued",
            ),
        ),
    ),
    "big-refund": _Scenario(
        ticket_id=TICKET_ALICE_5001,
        actions=(
            _ActionSpec(
                action_type="refund",
                order_id=ORDER_ALICE_5001,
                amount_cents=5001,
            ),
        ),
    ),
}


def create_scenario_run(engine: Engine, scenario_name: str) -> uuid.UUID:
    scenario = SCENARIOS[scenario_name]
    run_id = uuid.uuid4()
    with engine.begin() as conn:
        exists = conn.execute(
            text("SELECT 1 FROM tickets WHERE id = :ticket_id"),
            {"ticket_id": scenario.ticket_id},
        ).fetchone()
        if exists is None:
            raise RuntimeError(
                f"Seeded ticket {scenario.ticket_id} not found. Run `python -m saferun.seed` first."
            )
        conn.execute(
            text(
                """
                INSERT INTO runs (id, ticket_id, status)
                VALUES (:id, :ticket_id, 'queued')
                """
            ),
            {"id": run_id, "ticket_id": scenario.ticket_id},
        )

    lease = acquire(engine, run_id, f"devtools:{scenario_name}:{run_id}", ttl=30)
    if lease is None:
        raise RuntimeError(f"Failed to acquire lease for newly created run {run_id}")

    try:
        for spec in scenario.actions:
            save_action(
                engine,
                lease,
                spec.action_type,
                order_id=spec.order_id,
                amount_cents=spec.amount_cents,
                template=spec.template,
            )
    finally:
        release(engine, lease, "queued")

    return run_id


async def _enqueue(run_id: uuid.UUID, redis_url: str | None = None) -> None:
    redis = await create_pool(get_redis_settings(redis_url))
    try:
        job = await enqueue_run(redis, run_id)
        if job is None:
            raise RuntimeError(f"Run {run_id} is already queued in Redis")
    finally:
        await redis.aclose()


def run_scenario(scenario_name: str) -> uuid.UUID:
    engine = make_engine()
    try:
        run_id = create_scenario_run(engine, scenario_name)
    finally:
        engine.dispose()
    asyncio.run(_enqueue(run_id))
    return run_id


def main() -> None:
    parser = argparse.ArgumentParser(description="Create and enqueue a SafeRun scenario run.")
    parser.add_argument("scenario", choices=sorted(SCENARIOS.keys()))
    args = parser.parse_args()
    run_id = run_scenario(args.scenario)
    print(run_id)


if __name__ == "__main__":
    main()
