"""LangGraph planning agent: load_ticket -> propose -> save_plan.

Runs under the worker's existing Lease with durability='sync' and
FencedPostgresSaver. Contains no Lease, Connection, Engine, or LLM objects
in graph state.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from langgraph.graph import END, START, StateGraph
from sqlalchemy import Engine, text
from typing_extensions import TypedDict

from saferun import crashpoints
from saferun.checkpoints import FencedPostgresSaver
from saferun.executor import PlannerResult
from saferun.leases import Lease, record_run_event
from saferun.ledger import ActionProposal, save_plan
from saferun.llm import (
    InvalidLLMOutput,
    LLMClient,
    LLMUnavailable,
    TicketData,
    TicketOrderView,
    get_llm_provider,
    parse_llm_proposal,
)


class AgentState(TypedDict, total=False):
    run_id: str
    customer_id: str
    ticket: dict[str, Any]
    customer_orders: list[dict[str, Any]]
    proposal: dict[str, Any] | None
    plan_outcome: str | None
    plan_reason: str | None


def _parse_uuid_or_none(value: str | None) -> UUID | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return UUID(value.strip())
    except ValueError:
        return None


def _has_existing_plan(engine: Engine, run_id: UUID) -> str | None:
    """Return planner status if the run already has actions or a plan event."""
    with engine.connect() as conn:
        has_action = (
            conn.execute(
                text("SELECT 1 FROM actions WHERE run_id = :run_id LIMIT 1"),
                {"run_id": run_id},
            ).fetchone()
            is not None
        )
        event_type = conn.execute(
            text(
                """
                SELECT type
                FROM run_events
                WHERE run_id = :run_id
                  AND type IN (
                      'plan.saved',
                      'plan.rejected',
                      'plan.no_action',
                      'plan.invalid_output'
                  )
                ORDER BY id ASC
                LIMIT 1
                """
            ),
            {"run_id": run_id},
        ).scalar_one_or_none()
    if has_action or event_type in ("plan.saved", "plan.rejected"):
        return "ready"
    if event_type == "plan.no_action":
        return "no_action"
    if event_type == "plan.invalid_output":
        return "failed"
    return None


def _build_graph(
    *,
    load_ticket_node: Callable[[AgentState], dict[str, Any]],
    propose_node: Callable[[AgentState], dict[str, Any]],
    save_plan_node: Callable[[AgentState], dict[str, Any]],
    checkpointer: FencedPostgresSaver,
) -> Any:
    builder = StateGraph(AgentState)
    builder.add_node("load_ticket", load_ticket_node)
    builder.add_node("propose", propose_node)
    builder.add_node("save_plan", save_plan_node)
    builder.add_edge(START, "load_ticket")
    builder.add_edge("load_ticket", "propose")
    builder.add_edge("propose", "save_plan")
    builder.add_edge("save_plan", END)
    return builder.compile(checkpointer=checkpointer)


def plan_run(
    engine: Engine,
    lease: Lease,
    *,
    llm: LLMClient | None = None,
    database_url: str | None = None,
) -> PlannerResult:
    """Plan a run via LangGraph using the given Lease and FencedPostgresSaver.

    If the run already has actions or a plan event, returns immediately without
    calling the LLM or touching the checkpoint tables.
    """
    existing = _has_existing_plan(engine, lease.run_id)
    if existing is not None:
        return PlannerResult(status=existing)

    llm_client = llm if llm is not None else get_llm_provider()
    dsn = (
        database_url
        if database_url is not None
        else engine.url.render_as_string(hide_password=False)
    )

    def load_ticket_node(state: AgentState) -> dict[str, Any]:
        del state
        with engine.connect() as conn:
            ticket_row = conn.execute(
                text(
                    """
                    SELECT t.id, t.customer_id, t.subject, t.body, t.order_ref
                    FROM runs r
                    JOIN tickets t ON t.id = r.ticket_id
                    WHERE r.id = :run_id
                    """
                ),
                {"run_id": lease.run_id},
            ).one()
            order_rows = conn.execute(
                text(
                    """
                    SELECT id, product_name, price_cents, status, delivered_at
                    FROM orders
                    WHERE customer_id = :customer_id
                    ORDER BY id ASC
                    """
                ),
                {"customer_id": ticket_row.customer_id},
            ).all()

        return {
            "customer_id": str(ticket_row.customer_id),
            "ticket": {
                "id": str(ticket_row.id),
                "subject": ticket_row.subject,
                "body": ticket_row.body,
                "order_ref": ticket_row.order_ref,
            },
            "customer_orders": [
                {
                    "id": str(row.id),
                    "product_name": row.product_name,
                    "price_cents": int(row.price_cents),
                    "status": row.status,
                    "delivered_at": (
                        row.delivered_at.isoformat() if row.delivered_at is not None else None
                    ),
                }
                for row in order_rows
            ],
        }

    def propose_node(state: AgentState) -> dict[str, Any]:
        ticket_data = TicketData.model_validate(state["ticket"])
        orders_view = tuple(TicketOrderView.model_validate(o) for o in state["customer_orders"])
        raw = llm_client.propose(ticket=ticket_data, customer_orders=orders_view)
        crashpoints.hit("after_llm")
        try:
            proposal = parse_llm_proposal(raw)
        except InvalidLLMOutput as exc:
            return {
                "proposal": None,
                "plan_outcome": "invalid_output",
                "plan_reason": str(exc),
            }
        return {
            "proposal": proposal.model_dump(),
            "plan_outcome": None,
            "plan_reason": None,
        }

    def save_plan_node(state: AgentState) -> dict[str, Any]:
        if state.get("plan_outcome") == "invalid_output":
            record_run_event(
                engine,
                lease,
                "plan.invalid_output",
                {"reason": state.get("plan_reason") or "invalid_llm_output"},
            )
            return {"plan_outcome": "failed"}

        try:
            proposal = parse_llm_proposal(state.get("proposal"))
        except InvalidLLMOutput as exc:
            record_run_event(
                engine,
                lease,
                "plan.invalid_output",
                {"reason": str(exc)},
            )
            return {"plan_outcome": "failed", "plan_reason": str(exc)}

        if proposal.intent == "none":
            save_plan(engine, lease, ())
            crashpoints.hit("after_plan_saved")
            return {"plan_outcome": "no_action", "plan_reason": None}

        order_id = _parse_uuid_or_none(proposal.order_ref)
        customer_orders_by_id = {o["id"]: o for o in state["customer_orders"]}

        if proposal.intent == "refund":
            if proposal.amount_cents is not None:
                amount_cents: int | None = proposal.amount_cents
            elif order_id is not None and str(order_id) in customer_orders_by_id:
                amount_cents = int(customer_orders_by_id[str(order_id)]["price_cents"])
            else:
                amount_cents = None
            proposals = (
                ActionProposal(
                    action_type="refund",
                    order_id=order_id,
                    amount_cents=amount_cents,
                ),
                ActionProposal(
                    action_type="email",
                    order_id=order_id,
                    template="refund_issued",
                ),
            )
        else:
            proposals = (
                ActionProposal(
                    action_type="replacement",
                    order_id=order_id,
                ),
                ActionProposal(
                    action_type="email",
                    order_id=order_id,
                    template="replacement_sent",
                ),
            )

        plan_result = save_plan(engine, lease, proposals)
        crashpoints.hit("after_plan_saved")
        return {
            "plan_outcome": "ready",
            "plan_reason": plan_result.rejected_reason,
        }

    config = {"configurable": {"thread_id": str(lease.run_id)}}
    try:
        with FencedPostgresSaver.from_conn_string(dsn, lease=lease) as saver:
            graph = _build_graph(
                load_ticket_node=load_ticket_node,
                propose_node=propose_node,
                save_plan_node=save_plan_node,
                checkpointer=saver,
            )
            snapshot = graph.get_state(config)
            if snapshot.values and snapshot.next:
                final_state = graph.invoke(None, config=config, durability="sync")
            else:
                final_state = graph.invoke(
                    {"run_id": str(lease.run_id)},
                    config=config,
                    durability="sync",
                )
    except LLMUnavailable as exc:
        record_run_event(
            engine,
            lease,
            "plan.llm_unavailable",
            {"error": str(exc)},
        )
        return PlannerResult(status="retry")

    outcome = final_state.get("plan_outcome")
    if outcome == "no_action":
        return PlannerResult(status="no_action")
    if outcome == "failed":
        return PlannerResult(status="failed")
    return PlannerResult(status="ready")
