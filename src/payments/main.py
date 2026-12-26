import asyncio
import hashlib
import json
import os
import threading
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any, Literal

from fastapi import FastAPI, Header, HTTPException
from fastapi.responses import JSONResponse
from pydantic import (
    BaseModel,
    ConfigDict,
    Field,
    StrictInt,
    StrictStr,
    field_validator,
    model_validator,
)
from sqlalchemy import Engine, text
from starlette.concurrency import run_in_threadpool

from payments.db import make_engine

OperationType = Literal["refund", "replacement", "email"]
EmailTemplate = Literal["refund_issued", "replacement_sent", "request_rejected"]
FaultMode = Literal[
    "error_before_commit",
    "error_after_commit",
    "delay_before_commit",
    "delay_after_commit",
]


class RefundRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: uuid.UUID
    amount_cents: StrictInt = Field(gt=0)


class ReplacementRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: uuid.UUID


class EmailRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    order_id: uuid.UUID
    to: StrictStr = Field(min_length=1)
    template: EmailTemplate

    @field_validator("to")
    @classmethod
    def _validate_to_not_blank(cls, value: str) -> str:
        if not value.strip():
            raise ValueError("to must not be blank")
        return value


class FaultRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    mode: FaultMode
    operation: OperationType
    times: StrictInt = Field(default=1, gt=0)
    delay_ms: StrictInt = Field(default=0, ge=0)

    @model_validator(mode="after")
    def _validate_delay_ms(self) -> "FaultRequest":
        if self.mode.startswith("delay_") and self.delay_ms <= 0:
            raise ValueError("delay_ms must be > 0 for delay fault modes")
        return self


@dataclass
class _FaultRule:
    mode: FaultMode
    operation: OperationType
    remaining: int
    delay_ms: int


@dataclass(frozen=True)
class _ActiveFault:
    mode: FaultMode
    delay_ms: int


class FaultController:
    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._rules: list[_FaultRule] = []

    def add(self, req: FaultRequest) -> dict[str, Any]:
        rule = _FaultRule(
            mode=req.mode,
            operation=req.operation,
            remaining=req.times,
            delay_ms=req.delay_ms,
        )
        with self._lock:
            self._rules.append(rule)
        return {
            "mode": rule.mode,
            "operation": rule.operation,
            "times": req.times,
            "remaining": rule.remaining,
            "delay_ms": rule.delay_ms,
        }

    def clear(self) -> int:
        with self._lock:
            removed = len(self._rules)
            self._rules.clear()
        return removed

    def consume(self, operation: OperationType) -> _ActiveFault | None:
        with self._lock:
            for idx, rule in enumerate(self._rules):
                if rule.operation == operation:
                    rule.remaining -= 1
                    active = _ActiveFault(mode=rule.mode, delay_ms=rule.delay_ms)
                    if rule.remaining <= 0:
                        self._rules.pop(idx)
                    return active
        return None


@dataclass(frozen=True)
class _OperationOutcome:
    status: Literal["created", "replayed", "conflict"]
    response: dict[str, Any] | None


def compute_request_hash(op_type: OperationType, args: dict[str, Any]) -> str:
    payload = {"type": op_type, "args": args}
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _parse_idempotency_key(raw_key: str) -> str:
    if not raw_key.strip():
        raise HTTPException(status_code=422, detail="Idempotency-Key header must not be blank")
    return raw_key


def _faults_enabled_from_env() -> bool:
    return os.environ.get("FAULTS_ENABLED", "false").lower() == "true"


def _serialize_operation_row(row: Any) -> dict[str, Any]:
    return {
        "id": str(row.id),
        "idempotency_key": row.idempotency_key,
        "type": row.type,
        "request_hash": row.request_hash,
        "order_id": str(row.order_id),
        "amount_cents": row.amount_cents,
        "recipient": row.recipient,
        "template": row.template,
        "response": row.response,
        "created_at": row.created_at.isoformat(),
    }


def _execute_operation(
    engine: Engine,
    *,
    op_type: OperationType,
    idempotency_key: str,
    request_hash: str,
    order_id: uuid.UUID,
    amount_cents: int | None,
    recipient: str | None,
    template: str | None,
) -> _OperationOutcome:
    op_id = uuid.uuid4()
    created_at = datetime.now(UTC)
    response_body: dict[str, Any] = {
        "id": str(op_id),
        "idempotency_key": idempotency_key,
        "type": op_type,
        "order_id": str(order_id),
        "amount_cents": amount_cents,
        "recipient": recipient,
        "template": template,
        "status": "succeeded",
        "created_at": created_at.isoformat(),
    }

    with engine.begin() as conn:
        inserted = conn.execute(
            text(
                """
                INSERT INTO operations (
                    id, idempotency_key, type, request_hash, order_id,
                    amount_cents, recipient, template, response, created_at
                )
                VALUES (
                    :id, :idempotency_key, :type, :request_hash, :order_id,
                    :amount_cents, :recipient, :template, CAST(:response AS jsonb), :created_at
                )
                ON CONFLICT (idempotency_key) DO NOTHING
                RETURNING response
                """
            ),
            {
                "id": op_id,
                "idempotency_key": idempotency_key,
                "type": op_type,
                "request_hash": request_hash,
                "order_id": order_id,
                "amount_cents": amount_cents,
                "recipient": recipient,
                "template": template,
                "response": json.dumps(response_body),
                "created_at": created_at,
            },
        ).fetchone()

        if inserted is not None:
            return _OperationOutcome(status="created", response=inserted[0])

        existing = conn.execute(
            text(
                """
                SELECT request_hash, response
                FROM operations
                WHERE idempotency_key = :idempotency_key
                """
            ),
            {"idempotency_key": idempotency_key},
        ).one()

        if existing.request_hash != request_hash:
            return _OperationOutcome(status="conflict", response=None)

        return _OperationOutcome(status="replayed", response=existing.response)


def _list_operations(engine: Engine) -> list[dict[str, Any]]:
    with engine.connect() as conn:
        rows = conn.execute(
            text(
                """
                SELECT id, idempotency_key, type, request_hash, order_id,
                       amount_cents, recipient, template, response, created_at
                FROM operations
                ORDER BY created_at ASC, id ASC
                """
            )
        ).all()
    return [_serialize_operation_row(row) for row in rows]


def _get_operation_by_key(engine: Engine, key: str) -> dict[str, Any] | None:
    with engine.connect() as conn:
        row = conn.execute(
            text(
                """
                SELECT id, idempotency_key, type, request_hash, order_id,
                       amount_cents, recipient, template, response, created_at
                FROM operations
                WHERE idempotency_key = :key
                """
            ),
            {"key": key},
        ).fetchone()
    if row is None:
        return None
    return _serialize_operation_row(row)


def create_app(
    *,
    engine: Engine | None = None,
    faults_enabled: bool | None = None,
) -> FastAPI:
    effective_faults_enabled = (
        _faults_enabled_from_env() if faults_enabled is None else faults_enabled
    )
    fault_controller = FaultController()
    engine_lock = threading.Lock()
    owns_engine = engine is None
    cached_engine = engine

    def get_engine() -> Engine:
        nonlocal cached_engine
        if cached_engine is None:
            with engine_lock:
                if cached_engine is None:
                    cached_engine = make_engine()
        return cached_engine

    @asynccontextmanager
    async def lifespan(_app: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            if owns_engine and cached_engine is not None:
                cached_engine.dispose()

    payments_app = FastAPI(lifespan=lifespan)
    payments_app.state.fault_controller = fault_controller
    payments_app.state.faults_enabled = effective_faults_enabled

    async def handle_operation(
        *,
        op_type: OperationType,
        idempotency_key: str,
        args: dict[str, Any],
        order_id: uuid.UUID,
        amount_cents: int | None = None,
        recipient: str | None = None,
        template: str | None = None,
    ) -> JSONResponse:
        key = _parse_idempotency_key(idempotency_key)
        request_hash = compute_request_hash(op_type, args)
        fault = fault_controller.consume(op_type) if effective_faults_enabled else None

        if fault is not None and fault.mode == "delay_before_commit":
            await asyncio.sleep(fault.delay_ms / 1000)

        if fault is not None and fault.mode == "error_before_commit":
            return JSONResponse(
                status_code=500,
                content={"detail": "Injected fault: error_before_commit"},
            )

        outcome = await run_in_threadpool(
            _execute_operation,
            get_engine(),
            op_type=op_type,
            idempotency_key=key,
            request_hash=request_hash,
            order_id=order_id,
            amount_cents=amount_cents,
            recipient=recipient,
            template=template,
        )

        if outcome.status == "conflict":
            return JSONResponse(
                status_code=409,
                content={"detail": "Idempotency-Key already used with different request"},
            )

        if fault is not None and fault.mode == "delay_after_commit":
            await asyncio.sleep(fault.delay_ms / 1000)

        if fault is not None and fault.mode == "error_after_commit":
            return JSONResponse(
                status_code=500,
                content={"detail": "Injected fault: error_after_commit"},
            )

        headers = {"Idempotent-Replayed": "true"} if outcome.status == "replayed" else None
        return JSONResponse(status_code=201, content=outcome.response, headers=headers)

    @payments_app.get("/health")
    def health() -> dict[str, str]:
        return {"status": "ok", "service": "payments"}

    @payments_app.post("/refunds", status_code=201)
    async def create_refund(
        body: RefundRequest,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1),
    ) -> JSONResponse:
        return await handle_operation(
            op_type="refund",
            idempotency_key=idempotency_key,
            args={"order_id": str(body.order_id), "amount_cents": body.amount_cents},
            order_id=body.order_id,
            amount_cents=body.amount_cents,
        )

    @payments_app.post("/replacements", status_code=201)
    async def create_replacement(
        body: ReplacementRequest,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1),
    ) -> JSONResponse:
        return await handle_operation(
            op_type="replacement",
            idempotency_key=idempotency_key,
            args={"order_id": str(body.order_id)},
            order_id=body.order_id,
        )

    @payments_app.post("/emails", status_code=201)
    async def create_email(
        body: EmailRequest,
        idempotency_key: str = Header(alias="Idempotency-Key", min_length=1),
    ) -> JSONResponse:
        return await handle_operation(
            op_type="email",
            idempotency_key=idempotency_key,
            args={"order_id": str(body.order_id), "to": body.to, "template": body.template},
            order_id=body.order_id,
            recipient=body.to,
            template=body.template,
        )

    @payments_app.get("/operations")
    async def list_operations() -> list[dict[str, Any]]:
        return await run_in_threadpool(_list_operations, get_engine())

    @payments_app.get("/operations/{key}")
    async def get_operation(key: str) -> dict[str, Any]:
        operation = await run_in_threadpool(_get_operation_by_key, get_engine(), key)
        if operation is None:
            raise HTTPException(status_code=404, detail="Operation not found")
        return operation

    if effective_faults_enabled:

        @payments_app.post("/admin/faults", status_code=201)
        def add_fault(body: FaultRequest) -> dict[str, Any]:
            return fault_controller.add(body)

        @payments_app.delete("/admin/faults")
        def clear_faults() -> dict[str, int]:
            return {"cleared": fault_controller.clear()}

    return payments_app


app = create_app()
