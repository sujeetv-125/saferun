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

import os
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
from saferun.leases import Lease, _insert_run_event, assert_lease, record_run_event
from saferun.ledger import ActionProposal, save_plan
from saferun.llm import (
    FakeLLM,
    InvalidLLMOutput,
    LLMAuthError,
    LLMClient,
    LLMRateLimited,
    LLMRequestError,
    LLMSafetyBlocked,
    LLMUnavailable,
    TicketData,
    TicketOrderView,
    compute_llm_retry_defer_seconds,
    get_llm_max_attempts,
    get_llm_provider,
    get_llm_rate_limit_defer_bounds,
    get_llm_rate_limit_max_attempts,
    parse_llm_proposal,
    redact_secret,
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
    plan_status_code: int | None


def _parse_uuid_or_none(value: str | None) -> UUID | None:
    if not isinstance(value, str) or not value.strip():
        return None
    try:
        return UUID(value.strip())
    except ValueError:
        return None


def _is_visitor_owned_run(engine: Engine, run_id: UUID) -> bool:
    """Return True if the run's ticket has a non-null owner_subject in PostgreSQL."""
    with engine.connect() as conn:
        owner_subject = conn.execute(
            text(
                """
                SELECT t.owner_subject
                FROM runs r
                JOIN tickets t ON t.id = r.ticket_id
                WHERE r.id = :run_id
                """
            ),
            {"run_id": run_id},
        ).scalar_one()
    return owner_subject is not None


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
                      'plan.invalid_output',
                      'plan.llm_failed',
                      'plan.llm_auth_error',
                      'plan.llm_blocked'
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
    if event_type in (
        "plan.invalid_output",
        "plan.llm_failed",
        "plan.llm_auth_error",
        "plan.llm_blocked",
    ):
        return "failed"
    return None


def _sanitize_for_event(text_value: str) -> str:
    return redact_secret(text_value, os.environ.get("GEMINI_API_KEY", ""))


def _record_transient_llm_error(
    engine: Engine,
    lease: Lease,
    *,
    event_type: str,
    error_type: str,
    status_code: int | None,
    reason: str,
    max_attempts: int,
    retry_defer_fn: Callable[[int], float | None],
) -> PlannerResult:
    """Count prior events of event_type and fail permanently once max_attempts is reached."""
    safe_reason = _sanitize_for_event(reason)
    with engine.begin() as conn:
        assert_lease(conn, lease)
        prior_count = int(
            conn.execute(
                text(
                    """
                    SELECT count(*)
                    FROM run_events
                    WHERE run_id = :run_id AND type = :event_type
                    """
                ),
                {"run_id": lease.run_id, "event_type": event_type},
            ).scalar_one()
        )
        attempt = prior_count + 1
        defer_s: float | None = None
        if attempt < max_attempts:
            defer_s = retry_defer_fn(attempt)

        payload: dict[str, Any] = {
            "error": safe_reason,
            "error_type": error_type,
            "status_code": status_code,
            "attempt": attempt,
            "max_attempts": max_attempts,
            "needs_attention": False,
        }
        if defer_s is not None:
            payload["retry_defer_s"] = defer_s
        _insert_run_event(
            conn,
            run_id=lease.run_id,
            event_type=event_type,
            payload=payload,
        )

        if attempt >= max_attempts:
            _insert_run_event(
                conn,
                run_id=lease.run_id,
                event_type="plan.llm_failed",
                payload={
                    "reason": "llm_attempts_exhausted",
                    "last_error_type": error_type,
                    "last_event_type": event_type,
                    "status_code": status_code,
                    "attempts": attempt,
                    "max_attempts": max_attempts,
                    "needs_attention": True,
                },
            )
            return PlannerResult(status="failed")

    return PlannerResult(status="retry", retry_defer_s=defer_s)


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
    max_llm_attempts: int | None = None,
    max_rate_limit_attempts: int | None = None,
    rate_limit_base_defer_s: float | None = None,
    rate_limit_max_defer_s: float | None = None,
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

    # Always decide FakeLLM vs real LLM from PostgreSQL, never job arguments or request data.
    if _is_visitor_owned_run(engine, lease.run_id):
        llm_client: LLMClient = FakeLLM()
    else:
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
        try:
            raw = llm_client.propose(ticket=ticket_data, customer_orders=orders_view)
        except LLMSafetyBlocked as exc:
            return {
                "proposal": None,
                "plan_outcome": "blocked",
                "plan_reason": _sanitize_for_event(exc.reason),
                "plan_status_code": exc.status_code,
            }
        except LLMAuthError as exc:
            return {
                "proposal": None,
                "plan_outcome": "auth_error",
                "plan_reason": _sanitize_for_event(str(exc)),
                "plan_status_code": exc.status_code,
            }
        except LLMRequestError as exc:
            return {
                "proposal": None,
                "plan_outcome": "request_error",
                "plan_reason": _sanitize_for_event(str(exc)),
                "plan_status_code": exc.status_code,
            }
        except InvalidLLMOutput as exc:
            return {
                "proposal": None,
                "plan_outcome": "invalid_output",
                "plan_reason": _sanitize_for_event(str(exc)),
                "plan_status_code": None,
            }
        crashpoints.hit("after_llm")
        try:
            proposal = parse_llm_proposal(raw)
        except InvalidLLMOutput as exc:
            return {
                "proposal": None,
                "plan_outcome": "invalid_output",
                "plan_reason": _sanitize_for_event(str(exc)),
                "plan_status_code": None,
            }
        return {
            "proposal": proposal.model_dump(),
            "plan_outcome": None,
            "plan_reason": None,
            "plan_status_code": None,
        }

    def save_plan_node(state: AgentState) -> dict[str, Any]:
        outcome_before_save = state.get("plan_outcome")
        if outcome_before_save == "invalid_output":
            record_run_event(
                engine,
                lease,
                "plan.invalid_output",
                {
                    "reason": _sanitize_for_event(state.get("plan_reason") or "invalid_llm_output"),
                    "needs_attention": True,
                },
            )
            return {"plan_outcome": "failed"}
        if outcome_before_save == "blocked":
            record_run_event(
                engine,
                lease,
                "plan.llm_blocked",
                {
                    "reason": _sanitize_for_event(state.get("plan_reason") or "safety_blocked"),
                    "needs_attention": True,
                },
            )
            return {"plan_outcome": "failed"}
        if outcome_before_save == "auth_error":
            record_run_event(
                engine,
                lease,
                "plan.llm_auth_error",
                {
                    "reason": _sanitize_for_event(state.get("plan_reason") or "auth_error"),
                    "status_code": state.get("plan_status_code"),
                    "needs_attention": True,
                },
            )
            return {"plan_outcome": "failed"}
        if outcome_before_save == "request_error":
            record_run_event(
                engine,
                lease,
                "plan.llm_failed",
                {
                    "reason": _sanitize_for_event(state.get("plan_reason") or "request_error"),
                    "status_code": state.get("plan_status_code"),
                    "needs_attention": True,
                },
            )
            return {"plan_outcome": "failed"}

        try:
            proposal = parse_llm_proposal(state.get("proposal"))
        except InvalidLLMOutput as exc:
            safe_reason = _sanitize_for_event(str(exc))
            record_run_event(
                engine,
                lease,
                "plan.invalid_output",
                {"reason": safe_reason, "needs_attention": True},
            )
            return {"plan_outcome": "failed", "plan_reason": safe_reason}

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
    except LLMRateLimited as exc:
        rl_cap = (
            get_llm_rate_limit_max_attempts()
            if max_rate_limit_attempts is None
            else int(max_rate_limit_attempts)
        )
        env_base, env_max = get_llm_rate_limit_defer_bounds()
        base_s = env_base if rate_limit_base_defer_s is None else float(rate_limit_base_defer_s)
        max_s = env_max if rate_limit_max_defer_s is None else float(rate_limit_max_defer_s)
        retry_after_s = exc.retry_after_s
        return _record_transient_llm_error(
            engine,
            lease,
            event_type="plan.llm_rate_limited",
            error_type=exc.error_type,
            status_code=exc.status_code,
            reason=str(exc),
            max_attempts=rl_cap,
            retry_defer_fn=lambda attempt: compute_llm_retry_defer_seconds(
                "rate_limited",
                attempt,
                retry_after_s=retry_after_s,
                base_defer_s=base_s,
                max_defer_s=max_s,
            ),
        )
    except LLMUnavailable as exc:
        unavail_cap = get_llm_max_attempts() if max_llm_attempts is None else int(max_llm_attempts)
        return _record_transient_llm_error(
            engine,
            lease,
            event_type="plan.llm_unavailable",
            error_type=exc.error_type,
            status_code=exc.status_code,
            reason=str(exc),
            max_attempts=unavail_cap,
            retry_defer_fn=lambda _attempt: None,
        )

    if interrupted:
        crashpoints.hit("after_interrupt_saved")
        return PlannerResult(status="ready")

    outcome = final_state.get("plan_outcome")
    if outcome == "no_action":
        return PlannerResult(status="no_action")
    if outcome == "failed":
        return PlannerResult(status="failed")
    return PlannerResult(status="ready")
