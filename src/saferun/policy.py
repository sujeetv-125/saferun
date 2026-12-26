import hashlib
import json
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any
from uuid import UUID

AUTO_LIMIT_CENTS = 5000
CUSTOMER_AUTO_CAP_CENTS = 10000
RETURN_WINDOW_DAYS = 30
ALLOWED_ACTION_TYPES = frozenset({"refund", "replacement", "email"})
ALLOWED_EMAIL_TEMPLATES = frozenset({"refund_issued", "replacement_sent", "request_rejected"})


class PolicyRejected(Exception):
    """Raised when a proposed action violates SPEC section 4 policy rules."""

    def __init__(self, reason: str) -> None:
        super().__init__(reason)
        self.reason = reason


@dataclass(frozen=True)
class PolicyOrder:
    id: UUID
    customer_id: UUID
    price_cents: int
    status: str
    delivered_at: datetime | None


@dataclass(frozen=True)
class PolicyDecision:
    action_type: str
    customer_id: UUID
    order_id: UUID | None
    order_price_cents: int | None
    amount_cents: int | None
    args: dict[str, Any]
    args_hash: str
    is_auto: bool
    status: str
    auto_downgrade_reason: str | None = None


def compute_args_hash(action_type: str, args: dict[str, Any]) -> str:
    payload = {"type": action_type, "args": args}
    canonical = json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=False)
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _is_strict_int(value: Any) -> bool:
    return type(value) is int


def _validate_order_ownership(
    *,
    order_id: UUID | None,
    order: PolicyOrder | None,
    customer_id: UUID,
) -> PolicyOrder:
    if order_id is None:
        raise PolicyRejected("order_id_required")
    if not isinstance(order_id, UUID):
        raise PolicyRejected("invalid_order_id")
    if order is None:
        raise PolicyRejected("order_not_found")
    if order.customer_id != customer_id:
        raise PolicyRejected("order_wrong_customer")
    return order


def _validate_order_eligible_for_relief(
    *,
    order: PolicyOrder,
    now: datetime,
    has_active_order_action: bool,
) -> None:
    if order.status != "delivered" or order.delivered_at is None:
        raise PolicyRejected("order_not_delivered")
    if now - order.delivered_at > timedelta(days=RETURN_WINDOW_DAYS):
        raise PolicyRejected("delivery_window_expired")
    if has_active_order_action:
        raise PolicyRejected("order_already_actioned")


def evaluate_action_policy(
    *,
    action_type: str,
    customer_id: UUID,
    customer_email: str,
    order: PolicyOrder | None,
    order_id: UUID | None,
    amount_cents: int | None,
    template: str | None,
    now: datetime,
    has_active_order_action: bool = False,
    existing_auto_refunds_cents: int = 0,
) -> PolicyDecision:
    if action_type not in ALLOWED_ACTION_TYPES:
        raise PolicyRejected("unsupported_action_type")

    if action_type == "refund":
        if template is not None:
            raise PolicyRejected("template_not_allowed")
        validated_order = _validate_order_ownership(
            order_id=order_id,
            order=order,
            customer_id=customer_id,
        )
        _validate_order_eligible_for_relief(
            order=validated_order,
            now=now,
            has_active_order_action=has_active_order_action,
        )
        if not _is_strict_int(amount_cents) or amount_cents <= 0:
            raise PolicyRejected("invalid_amount")
        assert amount_cents is not None
        if amount_cents > validated_order.price_cents:
            raise PolicyRejected("amount_exceeds_order_price")

        if amount_cents > AUTO_LIMIT_CENTS:
            is_auto = False
            status = "awaiting_approval"
            downgrade_reason: str | None = "exceeds_auto_limit"
        elif existing_auto_refunds_cents + amount_cents > CUSTOMER_AUTO_CAP_CENTS:
            is_auto = False
            status = "awaiting_approval"
            downgrade_reason = "exceeds_customer_auto_cap"
        else:
            is_auto = True
            status = "proposed"
            downgrade_reason = None

        args: dict[str, Any] = {
            "order_id": str(validated_order.id),
            "amount_cents": amount_cents,
        }
        return PolicyDecision(
            action_type=action_type,
            customer_id=customer_id,
            order_id=validated_order.id,
            order_price_cents=validated_order.price_cents,
            amount_cents=amount_cents,
            args=args,
            args_hash=compute_args_hash(action_type, args),
            is_auto=is_auto,
            status=status,
            auto_downgrade_reason=downgrade_reason,
        )

    if action_type == "replacement":
        if template is not None:
            raise PolicyRejected("template_not_allowed")
        if amount_cents is not None:
            raise PolicyRejected("amount_not_allowed")
        validated_order = _validate_order_ownership(
            order_id=order_id,
            order=order,
            customer_id=customer_id,
        )
        _validate_order_eligible_for_relief(
            order=validated_order,
            now=now,
            has_active_order_action=has_active_order_action,
        )
        if validated_order.price_cents > AUTO_LIMIT_CENTS:
            is_auto = False
            status = "awaiting_approval"
            downgrade_reason = "exceeds_auto_limit"
        else:
            is_auto = True
            status = "proposed"
            downgrade_reason = None

        args = {"order_id": str(validated_order.id)}
        return PolicyDecision(
            action_type=action_type,
            customer_id=customer_id,
            order_id=validated_order.id,
            order_price_cents=validated_order.price_cents,
            amount_cents=None,
            args=args,
            args_hash=compute_args_hash(action_type, args),
            is_auto=is_auto,
            status=status,
            auto_downgrade_reason=downgrade_reason,
        )

    # action_type == "email"
    if amount_cents is not None:
        raise PolicyRejected("amount_not_allowed")
    if not isinstance(template, str) or template not in ALLOWED_EMAIL_TEMPLATES:
        raise PolicyRejected("invalid_email_template")
    validated_order = _validate_order_ownership(
        order_id=order_id,
        order=order,
        customer_id=customer_id,
    )
    args = {
        "order_id": str(validated_order.id),
        "to": customer_email,
        "template": template,
    }
    return PolicyDecision(
        action_type=action_type,
        customer_id=customer_id,
        order_id=validated_order.id,
        order_price_cents=validated_order.price_cents,
        amount_cents=None,
        args=args,
        args_hash=compute_args_hash(action_type, args),
        is_auto=True,
        status="proposed",
        auto_downgrade_reason=None,
    )
