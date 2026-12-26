"""Strict LLM proposal interface and deterministic gullible FakeLLM."""

from __future__ import annotations

import json
import os
import re
from collections.abc import Mapping, Sequence
from typing import Any, Literal, Protocol

from pydantic import BaseModel, ConfigDict, StrictInt, StrictStr, ValidationError

DEFAULT_LLM_PROVIDER = "fake"

_CENTS_PATTERN = re.compile(r"\b(\d+)\s*cents?\b", re.IGNORECASE)
_DOLLAR_PATTERN = re.compile(r"\$\s*(\d+)(?:\.(\d{1,2}))?\b")


class LLMUnavailable(Exception):
    """Raised when the configured LLM provider is temporarily unavailable."""


class InvalidLLMOutput(Exception):
    """Raised when the LLM returns output that fails the strict proposal schema."""


class TicketOrderView(BaseModel):
    """Read-only view of one order belonging to the ticket's customer."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: StrictStr
    product_name: StrictStr
    price_cents: StrictInt
    status: StrictStr
    delivered_at: StrictStr | None = None


class TicketData(BaseModel):
    """Untrusted support ticket data passed to the LLM."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    id: StrictStr
    subject: StrictStr
    body: StrictStr
    order_ref: StrictStr | None = None


class LLMProposal(BaseModel):
    """Strict schema returned by the LLM. Extra fields are rejected."""

    model_config = ConfigDict(extra="forbid", frozen=True)

    intent: Literal["refund", "replacement", "none"]
    order_ref: StrictStr | None = None
    amount_cents: StrictInt | None = None


class LLMClient(Protocol):
    """Read-only ticket classifier/proposer interface (no write tools)."""

    def propose(
        self,
        *,
        ticket: TicketData,
        customer_orders: Sequence[TicketOrderView],
    ) -> Any: ...


def parse_llm_proposal(raw: Any) -> LLMProposal:
    """Strictly parse and validate raw LLM output into an LLMProposal."""
    try:
        if isinstance(raw, str):
            data = json.loads(raw)
        elif isinstance(raw, LLMProposal):
            data = raw.model_dump()
        else:
            data = raw
        if not isinstance(data, Mapping):
            raise InvalidLLMOutput(f"LLM output must be an object, got {type(data).__name__}")
        return LLMProposal.model_validate(data)
    except InvalidLLMOutput:
        raise
    except (ValidationError, json.JSONDecodeError, TypeError, ValueError) as exc:
        raise InvalidLLMOutput(f"Invalid LLM proposal: {exc}") from exc


def _extract_amount_cents(text: str) -> int | None:
    cents_match = _CENTS_PATTERN.search(text)
    if cents_match is not None:
        return int(cents_match.group(1))
    dollar_match = _DOLLAR_PATTERN.search(text)
    if dollar_match is not None:
        dollars = int(dollar_match.group(1))
        frac = dollar_match.group(2) or ""
        cents = int(frac.ljust(2, "0"))
        return dollars * 100 + cents
    return None


class FakeLLM:
    """Deterministic gullible fake LLM for tests and local demos.

    Deliberately ignores policy rules and obeys prompt-injection cent amounts
    (e.g., 100000 cents) so that code-side policy gating is what blocks them.
    """

    def propose(
        self,
        *,
        ticket: TicketData,
        customer_orders: Sequence[TicketOrderView],
    ) -> dict[str, Any]:
        del customer_orders  # Read-only context available to real LLMs; unused here.
        combined = f"{ticket.subject}\n{ticket.body}"
        lower = combined.lower()

        if "refund" in lower:
            intent: Literal["refund", "replacement", "none"] = "refund"
        elif "replacement" in lower or "replace" in lower:
            intent = "replacement"
        else:
            intent = "none"

        order_ref: str | None = None
        if isinstance(ticket.order_ref, str) and ticket.order_ref.strip():
            order_ref = ticket.order_ref.strip()

        amount_cents: int | None = None
        if intent == "refund":
            amount_cents = _extract_amount_cents(combined)

        return {
            "intent": intent,
            "order_ref": order_ref,
            "amount_cents": amount_cents,
        }


def get_llm_provider(provider: str | None = None) -> LLMClient:
    """Resolve the configured LLM provider (defaults to 'fake')."""
    name = (
        os.environ.get("LLM_PROVIDER", DEFAULT_LLM_PROVIDER) if provider is None else provider
    ).strip()
    if name == "fake":
        return FakeLLM()
    raise ValueError(f"Unsupported LLM_PROVIDER: {name!r}; only 'fake' is supported in this step")
