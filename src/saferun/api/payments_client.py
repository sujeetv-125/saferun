"""Bounded read-only client for fetching a run's recorded operations from payments."""

from __future__ import annotations

import asyncio
import logging
from collections.abc import Sequence
from datetime import datetime
from typing import Any
from urllib.parse import quote

import httpx
from pydantic import BaseModel

logger = logging.getLogger(__name__)

DEFAULT_PAYMENTS_TIMEOUT_SECONDS = 2.0
PAYMENTS_UNAVAILABLE_DETAIL = "Payment service unavailable"


class PaymentServiceUnavailableError(Exception):
    """Raised when the payment service cannot be reached or returns an invalid response."""


class PaymentRecordResponse(BaseModel):
    """Minimal caller-safe view of a payment service operation (no keys or recipients)."""

    type: str
    amount_cents: int | None
    status: str
    created_at: datetime


def _parse_operation_record(payload: Any) -> PaymentRecordResponse:
    if not isinstance(payload, dict):
        raise PaymentServiceUnavailableError("Unexpected payment service response format")
    op_type = payload.get("type")
    amount_cents = payload.get("amount_cents")
    created_at = payload.get("created_at")
    response_obj = payload.get("response")
    status = response_obj.get("status") if isinstance(response_obj, dict) else None
    amount_invalid = amount_cents is not None and (
        isinstance(amount_cents, bool) or not isinstance(amount_cents, int)
    )
    if (
        not isinstance(op_type, str)
        or not op_type
        or amount_invalid
        or not isinstance(status, str)
        or not status
        or not isinstance(created_at, str)
        or not created_at
    ):
        raise PaymentServiceUnavailableError("Unexpected payment service operation fields")
    try:
        parsed_created_at = datetime.fromisoformat(created_at)
    except ValueError as exc:
        raise PaymentServiceUnavailableError("Invalid created_at from payment service") from exc
    return PaymentRecordResponse(
        type=op_type,
        amount_cents=amount_cents,
        status=status,
        created_at=parsed_created_at,
    )


async def _fetch_one_operation(
    client: httpx.AsyncClient,
    base_url: str,
    idempotency_key: str,
) -> PaymentRecordResponse | None:
    encoded_key = quote(idempotency_key, safe="")
    try:
        resp = await client.get(f"{base_url}/operations/{encoded_key}")
    except (httpx.HTTPError, TimeoutError, OSError) as exc:
        logger.warning("Payment service lookup failed (%s)", type(exc).__name__)
        raise PaymentServiceUnavailableError(PAYMENTS_UNAVAILABLE_DETAIL) from None
    if resp.status_code == 404:
        return None
    if resp.status_code != 200:
        logger.warning("Payment service returned HTTP %d", resp.status_code)
        raise PaymentServiceUnavailableError(PAYMENTS_UNAVAILABLE_DETAIL)
    try:
        data = resp.json()
    except ValueError:
        logger.warning("Payment service returned invalid JSON")
        raise PaymentServiceUnavailableError(PAYMENTS_UNAVAILABLE_DETAIL) from None
    return _parse_operation_record(data)


async def fetch_run_payments(
    payments_url: str | None,
    idempotency_keys: Sequence[str],
    *,
    timeout_s: float = DEFAULT_PAYMENTS_TIMEOUT_SECONDS,
) -> list[PaymentRecordResponse]:
    """Read each saved action key via GET /operations/{key}; never calls list-all."""
    unique_keys = list(dict.fromkeys(k for k in idempotency_keys if k))
    if not unique_keys:
        return []
    if not payments_url or not payments_url.strip():
        logger.warning("PAYMENTS_URL is not configured; returning 503 for payments lookup")
        raise PaymentServiceUnavailableError(PAYMENTS_UNAVAILABLE_DETAIL)

    base_url = payments_url.rstrip("/")
    connect_timeout = min(1.0, timeout_s)
    client_timeout = httpx.Timeout(
        timeout_s,
        connect=connect_timeout,
        read=timeout_s,
        write=timeout_s,
        pool=timeout_s,
    )
    async with httpx.AsyncClient(timeout=client_timeout) as client:
        try:
            tasks = (_fetch_one_operation(client, base_url, key) for key in unique_keys)
            results = await asyncio.wait_for(
                asyncio.gather(*tasks),
                timeout=timeout_s,
            )
        except TimeoutError:
            logger.warning("Payment service lookup timed out after %.2fs", timeout_s)
            raise PaymentServiceUnavailableError(PAYMENTS_UNAVAILABLE_DETAIL) from None

    records = [item for item in results if item is not None]
    records.sort(key=lambda item: (item.created_at, item.type))
    return records
