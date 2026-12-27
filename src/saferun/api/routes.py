"""Demo ticket creation, run start, approval decisions, and read endpoints."""

from __future__ import annotations

import asyncio
import os
import uuid
from dataclasses import dataclass
from datetime import datetime
from typing import Annotated, Any, Literal
from uuid import UUID

from fastapi import APIRouter, Depends, HTTPException, Request, Response
from pydantic import BaseModel, ConfigDict, StrictStr
from sqlalchemy import Engine, text

from saferun.api.auth import (
    AUTH_REQUIRED_DETAIL,
    SESSION_COOKIE_NAME,
    AuthSession,
    SanitizedValidationRoute,
    get_auth_settings,
    get_db_engine,
    require_demo_mode,
    require_session,
    require_visitor,
)
from saferun.api.passwords import hash_session_token
from saferun.api.payments_client import (
    DEFAULT_PAYMENTS_TIMEOUT_SECONDS,
    PAYMENTS_UNAVAILABLE_DETAIL,
    PaymentRecordResponse,
    PaymentServiceUnavailableError,
    fetch_run_payments,
)
from saferun.api.ratelimit import (
    SlotReleasingStreamingResponse,
    enforce_write_rate_limit,
    get_rate_limit_settings,
    get_sse_stream_limiter,
)
from saferun.api.sse import (
    INVALID_LAST_EVENT_ID_DETAIL,
    SSE_HEADERS,
    RunEventResponse,
    fetch_run_events_snapshot,
    get_sse_settings,
    parse_last_event_id,
    stream_run_events,
)
from saferun.approvals import (
    ActionAlreadyDecidedError,
    ActionNotAwaitingApprovalError,
    ActionNotFoundError,
    ApprovalDecisionResult,
    ArgsHashMismatchError,
    InvalidApproverError,
    InvalidDecisionError,
    RunNotWaitingApprovalError,
    decide,
)
from saferun.demo_crash import (
    RunNotWaitingApprovalError as CrashRunNotWaitingApprovalError,
)
from saferun.demo_crash import arm_demo_crash
from saferun.runs import start_or_get_ticket_run, try_enqueue_run

DEMO_TICKET_LIMIT = 5
TICKET_NOT_FOUND_DETAIL = "Ticket not found"
RUN_NOT_FOUND_DETAIL = "Run not found"
ACTION_NOT_FOUND_DETAIL = "Action not found"
ACTION_HASH_MISMATCH_DETAIL = "Action hash mismatch"
ACTION_ALREADY_DECIDED_DETAIL = "Action already decided"
RUN_NOT_WAITING_APPROVAL_DETAIL = "Run is not waiting for approval"
ACTION_NOT_AWAITING_APPROVAL_DETAIL = "Action is not awaiting approval"
INVALID_DECISION_DETAIL = "Invalid decision"
DEMO_TICKET_LIMIT_DETAIL = "Demo ticket limit reached (maximum 5 per session)"

ACTION_DECISION_MAP: dict[str, str] = {
    "approve": "approved",
    "reject": "rejected",
}

DemoScenarioName = Literal["small_refund", "large_refund", "replacement"]


@dataclass(frozen=True)
class _DemoScenarioSpec:
    product_name: str
    price_cents: int
    subject: str
    body: str


DEMO_SCENARIOS: dict[DemoScenarioName, _DemoScenarioSpec] = {
    "small_refund": _DemoScenarioSpec(
        product_name="USB-C Cable",
        price_cents=2000,
        subject="Refund request for USB-C Cable",
        body="My USB-C Cable stopped charging after a day. Please refund $20.00.",
    ),
    "large_refund": _DemoScenarioSpec(
        product_name="Noise-Cancelling Headphones",
        price_cents=9000,
        subject="Refund request for Noise-Cancelling Headphones",
        body="My headphones arrived defective. Please refund $90.00.",
    ),
    "replacement": _DemoScenarioSpec(
        product_name="Mouse Pad",
        price_cents=3000,
        subject="Replacement request for Mouse Pad",
        body="My Mouse Pad arrived torn. Please send a replacement.",
    ),
}


class DemoTicketRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    scenario: DemoScenarioName


class DemoTicketResponse(BaseModel):
    ticket_id: str


class TicketResponse(BaseModel):
    id: str
    customer_id: str
    subject: str
    body: str
    order_ref: str | None
    order_product_name: str | None = None
    order_price_cents: int | None = None
    order_delivered_at: datetime | None = None
    owner_subject: str | None
    created_at: datetime
    latest_run_id: str | None
    latest_run_status: str | None


class RunStartResponse(BaseModel):
    run_id: str
    status: str


class ActionDecisionRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    args_hash: StrictStr
    decision: Literal["approve", "reject"]


class ActionDecisionResponse(BaseModel):
    run_id: str
    status: str


class DemoCrashResponse(BaseModel):
    run_id: str
    status: str
    armed: bool


class RunActionResponse(BaseModel):
    id: str
    type: str
    amount_cents: int | None
    status: str
    created_at: datetime
    updated_at: datetime


class PendingApprovalResponse(BaseModel):
    action_id: str
    args_hash: str
    args: dict[str, Any]


class RunDetailResponse(BaseModel):
    id: str
    ticket_id: str
    status: str
    created_at: datetime
    updated_at: datetime
    events: list[RunEventResponse]
    actions: list[RunActionResponse]
    pending_approval: PendingApprovalResponse | None


class LedgerActionResponse(BaseModel):
    id: str
    run_id: str
    ticket_id: str
    type: str
    order_id: str | None
    amount_cents: int | None
    is_auto: bool
    status: str
    created_at: datetime
    updated_at: datetime


class DemoTicketLimitError(Exception):
    """Raised when a visitor session has reached the maximum number of demo tickets."""


class SessionGoneError(Exception):
    """Raised when the caller's session expired or was removed before creating a ticket."""


def get_redis_url(request: Request) -> str | None:
    return getattr(request.app.state, "redis_url", None)


def get_payments_url(request: Request) -> str | None:
    pinned = getattr(request.app.state, "payments_url", None)
    if pinned is not None:
        return str(pinned)
    return os.environ.get("PAYMENTS_URL")


def get_payments_timeout_s(request: Request) -> float:
    pinned = getattr(request.app.state, "payments_timeout_s", None)
    if pinned is not None:
        return float(pinned)
    return DEFAULT_PAYMENTS_TIMEOUT_SECONDS


def _create_demo_ticket_tx(engine: Engine, owner_subject: str, scenario: DemoScenarioName) -> UUID:
    spec = DEMO_SCENARIOS[scenario]
    customer_id = uuid.uuid4()
    order_id = uuid.uuid4()
    ticket_id = uuid.uuid4()

    with engine.begin() as conn:
        session_row = conn.execute(
            text(
                """
                SELECT token_hash
                FROM auth_sessions
                WHERE subject = :subject
                  AND expires_at > clock_timestamp()
                FOR NO KEY UPDATE
                """
            ),
            {"subject": owner_subject},
        ).fetchone()
        if session_row is None:
            raise SessionGoneError()

        existing_count = int(
            conn.execute(
                text("SELECT count(*) FROM tickets WHERE owner_subject = :owner_subject"),
                {"owner_subject": owner_subject},
            ).scalar_one()
        )
        if existing_count >= DEMO_TICKET_LIMIT:
            raise DemoTicketLimitError()

        conn.execute(
            text(
                """
                INSERT INTO customers (id, email, name)
                VALUES (:id, :email, :name)
                """
            ),
            {
                "id": customer_id,
                "email": f"demo-{customer_id}@example.com",
                "name": "Demo Customer",
            },
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (
                    :id, :customer_id, :product_name, :price_cents, 'delivered',
                    clock_timestamp() - interval '3 days'
                )
                """
            ),
            {
                "id": order_id,
                "customer_id": customer_id,
                "product_name": spec.product_name,
                "price_cents": spec.price_cents,
            },
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (
                    id, customer_id, subject, body, order_ref, owner_subject
                )
                VALUES (
                    :id, :customer_id, :subject, :body, :order_ref, :owner_subject
                )
                """
            ),
            {
                "id": ticket_id,
                "customer_id": customer_id,
                "subject": spec.subject,
                "body": spec.body,
                "order_ref": str(order_id),
                "owner_subject": owner_subject,
            },
        )

    return ticket_id


def _row_to_ticket_response(row: Any) -> TicketResponse:
    return TicketResponse(
        id=str(row.id),
        customer_id=str(row.customer_id),
        subject=row.subject,
        body=row.body,
        order_ref=row.order_ref,
        order_product_name=row.order_product_name,
        order_price_cents=row.order_price_cents,
        order_delivered_at=row.order_delivered_at,
        owner_subject=row.owner_subject,
        created_at=row.created_at,
        latest_run_id=str(row.latest_run_id) if row.latest_run_id is not None else None,
        latest_run_status=row.latest_run_status,
    )


def _list_tickets_query(engine: Engine, session: AuthSession) -> list[TicketResponse]:
    with engine.connect() as conn:
        if session.role == "operator":
            rows = conn.execute(
                text(
                    """
                    SELECT t.id, t.customer_id, t.subject, t.body, t.order_ref,
                           o.product_name AS order_product_name,
                           o.price_cents AS order_price_cents,
                           o.delivered_at AS order_delivered_at,
                           t.owner_subject, t.created_at,
                           lr.id AS latest_run_id, lr.status AS latest_run_status
                    FROM tickets t
                    LEFT JOIN orders o
                           ON o.id::text = t.order_ref
                          AND o.customer_id = t.customer_id
                    LEFT JOIN LATERAL (
                        SELECT r.id, r.status
                        FROM runs r
                        WHERE r.ticket_id = t.id
                        ORDER BY r.created_at DESC, r.id DESC
                        LIMIT 1
                    ) lr ON true
                    ORDER BY t.created_at ASC, t.id ASC
                    """
                )
            ).all()
        else:
            rows = conn.execute(
                text(
                    """
                    SELECT t.id, t.customer_id, t.subject, t.body, t.order_ref,
                           o.product_name AS order_product_name,
                           o.price_cents AS order_price_cents,
                           o.delivered_at AS order_delivered_at,
                           t.owner_subject, t.created_at,
                           lr.id AS latest_run_id, lr.status AS latest_run_status
                    FROM tickets t
                    LEFT JOIN orders o
                           ON o.id::text = t.order_ref
                          AND o.customer_id = t.customer_id
                    LEFT JOIN LATERAL (
                        SELECT r.id, r.status
                        FROM runs r
                        WHERE r.ticket_id = t.id
                        ORDER BY r.created_at DESC, r.id DESC
                        LIMIT 1
                    ) lr ON true
                    WHERE t.owner_subject = :owner_subject
                    ORDER BY t.created_at ASC, t.id ASC
                    """
                ),
                {"owner_subject": session.subject},
            ).all()
    return [_row_to_ticket_response(row) for row in rows]


def _get_ticket_query(
    engine: Engine, session: AuthSession, ticket_id: UUID
) -> TicketResponse | None:
    with engine.connect() as conn:
        if session.role == "operator":
            row = conn.execute(
                text(
                    """
                    SELECT t.id, t.customer_id, t.subject, t.body, t.order_ref,
                           o.product_name AS order_product_name,
                           o.price_cents AS order_price_cents,
                           o.delivered_at AS order_delivered_at,
                           t.owner_subject, t.created_at,
                           lr.id AS latest_run_id, lr.status AS latest_run_status
                    FROM tickets t
                    LEFT JOIN orders o
                           ON o.id::text = t.order_ref
                          AND o.customer_id = t.customer_id
                    LEFT JOIN LATERAL (
                        SELECT r.id, r.status
                        FROM runs r
                        WHERE r.ticket_id = t.id
                        ORDER BY r.created_at DESC, r.id DESC
                        LIMIT 1
                    ) lr ON true
                    WHERE t.id = :ticket_id
                    """
                ),
                {"ticket_id": ticket_id},
            ).fetchone()
        else:
            row = conn.execute(
                text(
                    """
                    SELECT t.id, t.customer_id, t.subject, t.body, t.order_ref,
                           o.product_name AS order_product_name,
                           o.price_cents AS order_price_cents,
                           o.delivered_at AS order_delivered_at,
                           t.owner_subject, t.created_at,
                           lr.id AS latest_run_id, lr.status AS latest_run_status
                    FROM tickets t
                    LEFT JOIN orders o
                           ON o.id::text = t.order_ref
                          AND o.customer_id = t.customer_id
                    LEFT JOIN LATERAL (
                        SELECT r.id, r.status
                        FROM runs r
                        WHERE r.ticket_id = t.id
                        ORDER BY r.created_at DESC, r.id DESC
                        LIMIT 1
                    ) lr ON true
                    WHERE t.id = :ticket_id
                      AND t.owner_subject = :owner_subject
                    """
                ),
                {"ticket_id": ticket_id, "owner_subject": session.subject},
            ).fetchone()
    if row is None:
        return None
    return _row_to_ticket_response(row)


def _get_run_detail_query(
    engine: Engine,
    session: AuthSession,
    run_id: UUID,
) -> RunDetailResponse | None:
    with engine.connect() as conn:
        if session.role == "operator":
            run_row = conn.execute(
                text(
                    """
                    SELECT r.id, r.ticket_id, r.status, r.created_at, r.updated_at
                    FROM runs r
                    WHERE r.id = :run_id
                    """
                ),
                {"run_id": run_id},
            ).fetchone()
        else:
            run_row = conn.execute(
                text(
                    """
                    SELECT r.id, r.ticket_id, r.status, r.created_at, r.updated_at
                    FROM runs r
                    JOIN tickets t ON t.id = r.ticket_id
                    WHERE r.id = :run_id
                      AND t.owner_subject = :owner_subject
                    """
                ),
                {"run_id": run_id, "owner_subject": session.subject},
            ).fetchone()
        if run_row is None:
            return None

        event_rows = conn.execute(
            text(
                """
                SELECT id, type, created_at
                FROM run_events
                WHERE run_id = :run_id
                ORDER BY id ASC
                """
            ),
            {"run_id": run_id},
        ).all()

        action_rows = conn.execute(
            text(
                """
                SELECT id, type, amount_cents, status, created_at, updated_at
                FROM actions
                WHERE run_id = :run_id
                ORDER BY created_at ASC, id ASC
                """
            ),
            {"run_id": run_id},
        ).all()

        pending_approval: PendingApprovalResponse | None = None
        if run_row.status == "waiting_approval":
            pending_row = conn.execute(
                text(
                    """
                    SELECT id, args_hash, args
                    FROM actions
                    WHERE run_id = :run_id
                      AND type IN ('refund', 'replacement')
                      AND status = 'awaiting_approval'
                    ORDER BY created_at ASC, id ASC
                    LIMIT 1
                    """
                ),
                {"run_id": run_id},
            ).fetchone()
            if pending_row is not None:
                pending_approval = PendingApprovalResponse(
                    action_id=str(pending_row.id),
                    args_hash=pending_row.args_hash,
                    args=dict(pending_row.args),
                )

    return RunDetailResponse(
        id=str(run_row.id),
        ticket_id=str(run_row.ticket_id),
        status=run_row.status,
        created_at=run_row.created_at,
        updated_at=run_row.updated_at,
        events=[
            RunEventResponse(id=int(e.id), type=e.type, created_at=e.created_at) for e in event_rows
        ],
        actions=[
            RunActionResponse(
                id=str(a.id),
                type=a.type,
                amount_cents=a.amount_cents,
                status=a.status,
                created_at=a.created_at,
                updated_at=a.updated_at,
            )
            for a in action_rows
        ],
        pending_approval=pending_approval,
    )


def _noop_enqueue(_run_id: UUID) -> None:
    """Defer resume enqueue to async try_enqueue_run after decide() commits."""


def _visitor_owns_action(engine: Engine, action_id: UUID, owner_subject: str) -> bool:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT 1
                FROM actions a
                JOIN runs r ON r.id = a.run_id
                JOIN tickets t ON t.id = r.ticket_id
                WHERE a.id = :action_id
                  AND t.owner_subject = :owner_subject
                """
            ),
            {"action_id": action_id, "owner_subject": owner_subject},
        ).fetchone()
    return row is not None


def _decide_action_for_session(
    engine: Engine,
    session: AuthSession,
    action_id: UUID,
    args_hash: str,
    decision: Literal["approve", "reject"],
) -> ApprovalDecisionResult:
    if session.role != "operator" and not _visitor_owns_action(engine, action_id, session.subject):
        raise ActionNotFoundError("Action not found")
    return decide(
        action_id,
        args_hash,
        ACTION_DECISION_MAP[decision],
        session.subject,
        engine=engine,
        enqueue_fn=_noop_enqueue,
    )


def _list_ledger_actions_query(engine: Engine, session: AuthSession) -> list[LedgerActionResponse]:
    with engine.connect() as conn:
        if session.role == "operator":
            rows = conn.execute(
                text(
                    """
                    SELECT a.id, a.run_id, r.ticket_id, a.type, a.order_id,
                           a.amount_cents, a.is_auto, a.status,
                           a.created_at, a.updated_at
                    FROM actions a
                    JOIN runs r ON r.id = a.run_id
                    JOIN tickets t ON t.id = r.ticket_id
                    ORDER BY a.created_at ASC, a.id ASC
                    """
                )
            ).all()
        else:
            rows = conn.execute(
                text(
                    """
                    SELECT a.id, a.run_id, r.ticket_id, a.type, a.order_id,
                           a.amount_cents, a.is_auto, a.status,
                           a.created_at, a.updated_at
                    FROM actions a
                    JOIN runs r ON r.id = a.run_id
                    JOIN tickets t ON t.id = r.ticket_id
                    WHERE t.owner_subject = :owner_subject
                    ORDER BY a.created_at ASC, a.id ASC
                    """
                ),
                {"owner_subject": session.subject},
            ).all()
    return [
        LedgerActionResponse(
            id=str(row.id),
            run_id=str(row.run_id),
            ticket_id=str(row.ticket_id),
            type=row.type,
            order_id=str(row.order_id) if row.order_id is not None else None,
            amount_cents=row.amount_cents,
            is_auto=bool(row.is_auto),
            status=row.status,
            created_at=row.created_at,
            updated_at=row.updated_at,
        )
        for row in rows
    ]


api_router = APIRouter(route_class=SanitizedValidationRoute)


@api_router.post(
    "/demo/tickets",
    status_code=201,
    response_model=DemoTicketResponse,
    dependencies=[Depends(require_demo_mode)],
)
async def create_demo_ticket(
    body: DemoTicketRequest,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_visitor)],
) -> DemoTicketResponse:
    response.headers["Cache-Control"] = "no-store"
    await enforce_write_rate_limit(
        request, raw_token=request.cookies.get(SESSION_COOKIE_NAME) or ""
    )
    engine = get_db_engine(request)
    try:
        ticket_id = await asyncio.to_thread(
            _create_demo_ticket_tx,
            engine,
            session.subject,
            body.scenario,
        )
    except SessionGoneError:
        raise HTTPException(
            status_code=401,
            detail=AUTH_REQUIRED_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except DemoTicketLimitError:
        raise HTTPException(
            status_code=429,
            detail=DEMO_TICKET_LIMIT_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    return DemoTicketResponse(ticket_id=str(ticket_id))


@api_router.get("/tickets", response_model=list[TicketResponse])
async def list_tickets(
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> list[TicketResponse]:
    response.headers["Cache-Control"] = "no-store"
    engine = get_db_engine(request)
    return await asyncio.to_thread(_list_tickets_query, engine, session)


@api_router.get("/tickets/{ticket_id}", response_model=TicketResponse)
async def get_ticket(
    ticket_id: UUID,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> TicketResponse:
    response.headers["Cache-Control"] = "no-store"
    engine = get_db_engine(request)
    ticket = await asyncio.to_thread(_get_ticket_query, engine, session, ticket_id)
    if ticket is None:
        raise HTTPException(
            status_code=404,
            detail=TICKET_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        )
    return ticket


@api_router.post(
    "/tickets/{ticket_id}/runs",
    response_model=RunStartResponse,
    responses={200: {"model": RunStartResponse}, 202: {"model": RunStartResponse}},
)
async def start_ticket_run(
    ticket_id: UUID,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> RunStartResponse:
    response.headers["Cache-Control"] = "no-store"
    await enforce_write_rate_limit(
        request, raw_token=request.cookies.get(SESSION_COOKIE_NAME) or ""
    )
    engine = get_db_engine(request)
    result = await asyncio.to_thread(
        start_or_get_ticket_run,
        engine,
        ticket_id,
        owner_subject=session.subject,
        is_operator=(session.role == "operator"),
    )
    if result is None:
        raise HTTPException(
            status_code=404,
            detail=TICKET_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        )
    if result.created:
        await try_enqueue_run(result.run_id, redis_url=get_redis_url(request))
        response.status_code = 202
    else:
        response.status_code = 200
    return RunStartResponse(run_id=str(result.run_id), status=result.status)


@api_router.post(
    "/actions/{action_id}/decision",
    response_model=ActionDecisionResponse,
)
async def decide_action(
    action_id: UUID,
    body: ActionDecisionRequest,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> ActionDecisionResponse:
    response.headers["Cache-Control"] = "no-store"
    await enforce_write_rate_limit(
        request, raw_token=request.cookies.get(SESSION_COOKIE_NAME) or ""
    )
    engine = get_db_engine(request)
    try:
        result = await asyncio.to_thread(
            _decide_action_for_session,
            engine,
            session,
            action_id,
            body.args_hash,
            body.decision,
        )
    except ActionNotFoundError:
        raise HTTPException(
            status_code=404,
            detail=ACTION_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except ArgsHashMismatchError:
        raise HTTPException(
            status_code=409,
            detail=ACTION_HASH_MISMATCH_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except ActionAlreadyDecidedError:
        raise HTTPException(
            status_code=409,
            detail=ACTION_ALREADY_DECIDED_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except RunNotWaitingApprovalError:
        raise HTTPException(
            status_code=409,
            detail=RUN_NOT_WAITING_APPROVAL_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except ActionNotAwaitingApprovalError:
        raise HTTPException(
            status_code=409,
            detail=ACTION_NOT_AWAITING_APPROVAL_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except InvalidDecisionError:
        raise HTTPException(
            status_code=422,
            detail=INVALID_DECISION_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    except InvalidApproverError:
        raise HTTPException(
            status_code=401,
            detail=AUTH_REQUIRED_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    await try_enqueue_run(result.run_id, redis_url=get_redis_url(request))
    return ActionDecisionResponse(run_id=str(result.run_id), status="queued")


@api_router.post(
    "/runs/{run_id}/crash",
    response_model=DemoCrashResponse,
    responses={200: {"model": DemoCrashResponse}, 202: {"model": DemoCrashResponse}},
    dependencies=[Depends(require_demo_mode)],
)
async def arm_run_crash(
    run_id: UUID,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_visitor)],
) -> DemoCrashResponse:
    response.headers["Cache-Control"] = "no-store"
    await enforce_write_rate_limit(
        request, raw_token=request.cookies.get(SESSION_COOKIE_NAME) or ""
    )
    engine = get_db_engine(request)
    try:
        result = await asyncio.to_thread(
            arm_demo_crash,
            engine,
            run_id,
            owner_subject=session.subject,
        )
    except CrashRunNotWaitingApprovalError:
        raise HTTPException(
            status_code=409,
            detail=RUN_NOT_WAITING_APPROVAL_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None
    if result is None:
        raise HTTPException(
            status_code=404,
            detail=RUN_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        )
    response.status_code = 200 if result.already_armed else 202
    return DemoCrashResponse(run_id=str(result.run_id), status=result.status, armed=True)


@api_router.get("/runs/{run_id}", response_model=RunDetailResponse)
async def get_run_detail(
    run_id: UUID,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> RunDetailResponse:
    response.headers["Cache-Control"] = "no-store"
    engine = get_db_engine(request)
    run_detail = await asyncio.to_thread(_get_run_detail_query, engine, session, run_id)
    if run_detail is None:
        raise HTTPException(
            status_code=404,
            detail=RUN_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        )
    return run_detail


def _get_run_action_keys_query(
    engine: Engine,
    session: AuthSession,
    run_id: UUID,
) -> list[str] | None:
    with engine.connect() as conn:
        if session.role == "operator":
            run_row = conn.execute(
                text("SELECT r.id FROM runs r WHERE r.id = :run_id"),
                {"run_id": run_id},
            ).fetchone()
        else:
            run_row = conn.execute(
                text(
                    """
                    SELECT r.id
                    FROM runs r
                    JOIN tickets t ON t.id = r.ticket_id
                    WHERE r.id = :run_id
                      AND t.owner_subject = :owner_subject
                    """
                ),
                {"run_id": run_id, "owner_subject": session.subject},
            ).fetchone()
        if run_row is None:
            return None
        rows = conn.execute(
            text(
                """
                SELECT idempotency_key
                FROM actions
                WHERE run_id = :run_id
                ORDER BY created_at ASC, id ASC
                """
            ),
            {"run_id": run_id},
        ).all()
    return [str(row.idempotency_key) for row in rows]


@api_router.get("/runs/{run_id}/payments", response_model=list[PaymentRecordResponse])
async def get_run_payments(
    run_id: UUID,
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> list[PaymentRecordResponse]:
    response.headers["Cache-Control"] = "no-store"
    engine = get_db_engine(request)
    keys = await asyncio.to_thread(_get_run_action_keys_query, engine, session, run_id)
    if keys is None:
        raise HTTPException(
            status_code=404,
            detail=RUN_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        )
    try:
        return await fetch_run_payments(
            get_payments_url(request),
            keys,
            timeout_s=get_payments_timeout_s(request),
        )
    except PaymentServiceUnavailableError:
        raise HTTPException(
            status_code=503,
            detail=PAYMENTS_UNAVAILABLE_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None


@api_router.get("/runs/{run_id}/events")
async def stream_run_events_endpoint(
    run_id: UUID,
    request: Request,
    session: Annotated[AuthSession, Depends(require_session)],
) -> SlotReleasingStreamingResponse:
    try:
        last_id = parse_last_event_id(request.headers.getlist("last-event-id"))
    except ValueError:
        raise HTTPException(
            status_code=422,
            detail=INVALID_LAST_EVENT_ID_DETAIL,
            headers={"Cache-Control": "no-store"},
        ) from None

    raw_token = request.cookies.get(SESSION_COOKIE_NAME) or ""
    engine = get_db_engine(request)
    initial_snapshot = await asyncio.to_thread(
        fetch_run_events_snapshot,
        engine,
        raw_token=raw_token,
        session=session,
        run_id=run_id,
        last_id=last_id,
    )
    if not initial_snapshot.session_active or (
        session.role == "visitor" and not get_auth_settings(request).demo_mode
    ):
        raise HTTPException(status_code=401, detail=AUTH_REQUIRED_DETAIL)
    if initial_snapshot.run_status is None:
        raise HTTPException(
            status_code=404,
            detail=RUN_NOT_FOUND_DETAIL,
            headers={"Cache-Control": "no-store"},
        )

    limiter = get_sse_stream_limiter(request)
    rate_limit_settings = get_rate_limit_settings(request)
    slot = limiter.acquire(hash_session_token(raw_token), rate_limit_settings)
    sse_settings = get_sse_settings(request)
    return SlotReleasingStreamingResponse(
        stream_run_events(
            request=request,
            engine=engine,
            raw_token=raw_token,
            session=session,
            run_id=run_id,
            last_id=last_id,
            initial_snapshot=initial_snapshot,
            sse_settings=sse_settings,
        ),
        slot=slot,
        media_type="text/event-stream",
        headers=SSE_HEADERS,
    )


@api_router.get("/ledger", response_model=list[LedgerActionResponse])
async def list_ledger(
    request: Request,
    response: Response,
    session: Annotated[AuthSession, Depends(require_session)],
) -> list[LedgerActionResponse]:
    response.headers["Cache-Control"] = "no-store"
    engine = get_db_engine(request)
    return await asyncio.to_thread(_list_ledger_actions_query, engine, session)
