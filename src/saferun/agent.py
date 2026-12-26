"""LangGraph planning agent: load_ticket -> propose -> save_plan (-> approval).

Runs under the worker's existing Lease with durability='sync' and
FencedPostgresSaver. Contains no Lease, Connection, Engine, or LLM objects
in graph state.

When save_plan saves a money action requiring approval, the graph pauses in the
``approval`` node using LangGraph ``interrupt()``. ``interrupt()`` is the first
statement with any effect in that node, and after resume the decision is always
read from PostgreSQL's ``approvals`` table, never from the resume value.
PostgreSQL is the source of truth: a missing or already-finished checkpoint
never stops or duplicates execution, and resume never calls the LLM.
"""

from __future__ import annotations

from collections.abc import Callable
from typing import Any
from uuid import UUID

from langgraph.graph import END, START, StateGraph
from langgraph.types import Command, interrupt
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
    needs_approval: bool
    approval_action_id: str | None
    approval_args_hash: str | None
    approval_action_type: str | None
    approval_amount_cents: int | None
    approval_order_id: str | None
    approval_decision: str | None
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


def _read_approval_decision(engine: Engine, run_id: UUID) -> str | None:
    """Return the committed approval decision ('approved'/'rejected') for run_id, or None."""
    with engine.connect() as conn:
        decision = conn.execute(
            text(
                """
                SELECT ap.decision
                FROM approvals ap
                JOIN actions a
                  ON a.id = ap.action_id
                 AND a.args_hash = ap.args_hash
                WHERE a.run_id = :run_id
                  AND a.type IN ('refund', 'replacement')
                ORDER BY ap.decided_at DESC, ap.id DESC
                LIMIT 1
                """
            ),
            {"run_id": run_id},
        ).scalar_one_or_none()
    return str(decision) if decision is not None else None


def _route_after_save_plan(state: AgentState) -> str:
    if state.get("needs_approval"):
        return "approval"
    return END


def _build_graph(
    *,
    load_ticket_node: Callable[[AgentState], dict[str, Any]],
    propose_node: Callable[[AgentState], dict[str, Any]],
    save_plan_node: Callable[[AgentState], dict[str, Any]],
    approval_node: Callable[[AgentState], dict[str, Any]],
    checkpointer: FencedPostgresSaver,
) -> Any:
    builder = StateGraph(AgentState)
    builder.add_node("load_ticket", load_ticket_node)
    builder.add_node("propose", propose_node)
    builder.add_node("save_plan", save_plan_node)
    builder.add_node("approval", approval_node)
    builder.add_edge(START, "load_ticket")
    builder.add_edge("load_ticket", "propose")
    builder.add_edge("propose", "save_plan")
    builder.add_conditional_edges(
        "save_plan",
        _route_after_save_plan,
        {"approval": "approval", END: END},
    )
    builder.add_edge("approval", END)
    return builder.compile(checkpointer=checkpointer)


def plan_run(
    engine: Engine,
    lease: Lease,
    *,
    llm: LLMClient | None = None,
    database_url: str | None = None,
    resume_value: Any = None,
) -> PlannerResult:
    """Plan or resume a run via LangGraph using Lease and FencedPostgresSaver.

    PostgreSQL is the source of truth:
    - If a plan already exists and no approval decision exists yet, returns
      immediately without calling the LLM (unless an explicit ``resume_value``
      is supplied while the graph is paused in ``approval``, in which case the
      ``approval`` node reruns, ignores the resume value, and reads PostgreSQL).
    - If a plan and an approval decision both exist in PostgreSQL, resumes the
      ``approval`` node only when its interrupt checkpoint is still pending; a
      missing or already-finished checkpoint proceeds directly to execution
      without duplicating work or calling the LLM.
    """
    existing = _has_existing_plan(engine, lease.run_id)
    dsn = (
        database_url
        if database_url is not None
        else engine.url.render_as_string(hide_password=False)
    )
    config = {"configurable": {"thread_id": str(lease.run_id)}}

    def _make_approval_node() -> Callable[[AgentState], dict[str, Any]]:
        def approval_node(state: AgentState) -> dict[str, Any]:
            # S9: interrupt() must be the first statement with any effect in this node.
            interrupt(
                {
                    "run_id": state["run_id"],
                    "action_id": state.get("approval_action_id"),
                    "args_hash": state.get("approval_args_hash"),
                    "action_type": state.get("approval_action_type"),
                    "amount_cents": state.get("approval_amount_cents"),
                    "order_id": state.get("approval_order_id"),
                }
            )
            decision = _read_approval_decision(engine, lease.run_id)
            if decision is None:
                return {
                    "approval_decision": None,
                    "plan_outcome": "waiting_approval",
                }
            crashpoints.hit("after_resume")
            return {
                "approval_decision": decision,
                "plan_outcome": "ready",
            }

        return approval_node

    if existing is not None:
        if existing != "ready":
            return PlannerResult(status=existing)
        approval_decision = _read_approval_decision(engine, lease.run_id)
        if approval_decision is None and resume_value is None:
            return PlannerResult(status="ready")

        def _unexpected_node(state: AgentState) -> dict[str, Any]:
            del state
            raise RuntimeError("Unexpected graph re-execution during approval resume")

        with FencedPostgresSaver.from_conn_string(dsn, lease=lease) as saver:
            graph = _build_graph(
                load_ticket_node=_unexpected_node,
                propose_node=_unexpected_node,
                save_plan_node=_unexpected_node,
                approval_node=_make_approval_node(),
                checkpointer=saver,
            )
            snapshot = graph.get_state(config)
            if snapshot.values and "approval" in snapshot.next and snapshot.interrupts:
                # Never pass the real decision as the only source of truth; the node
                # ignores the resume value and always queries PostgreSQL's approvals table.
                payload = resume_value if resume_value is not None else "resume"
                graph.invoke(Command(resume=payload), config=config, durability="sync")
        return PlannerResult(status="ready")

    llm_client = llm if llm is not None else get_llm_provider()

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
        awaiting = next(
            (a for a in plan_result.actions if a.status == "awaiting_approval"),
            None,
        )
        if awaiting is not None:
            return {
                "needs_approval": True,
                "approval_action_id": str(awaiting.id),
                "approval_args_hash": awaiting.args_hash,
                "approval_action_type": awaiting.type,
                "approval_amount_cents": awaiting.amount_cents,
                "approval_order_id": str(awaiting.order_id) if awaiting.order_id else None,
                "plan_outcome": "waiting_approval",
                "plan_reason": None,
            }
        return {
            "needs_approval": False,
            "plan_outcome": "ready",
            "plan_reason": plan_result.rejected_reason,
        }

    interrupted = False
    try:
        with FencedPostgresSaver.from_conn_string(dsn, lease=lease) as saver:
            graph = _build_graph(
                load_ticket_node=load_ticket_node,
                propose_node=propose_node,
                save_plan_node=save_plan_node,
                approval_node=_make_approval_node(),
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
            interrupted = "__interrupt__" in final_state
    except LLMUnavailable as exc:
        record_run_event(
            engine,
            lease,
            "plan.llm_unavailable",
            {"error": str(exc)},
        )
        return PlannerResult(status="retry")

    if interrupted:
        crashpoints.hit("after_interrupt_saved")
        return PlannerResult(status="ready")

    outcome = final_state.get("plan_outcome")
    if outcome == "no_action":
        return PlannerResult(status="no_action")
    if outcome == "failed":
        return PlannerResult(status="failed")
    return PlannerResult(status="ready")
