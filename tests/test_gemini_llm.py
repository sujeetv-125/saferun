"""Tests for optional GeminiLLM provider, retry caps, redaction, and devtools llm-check.

All tests mock the Gemini client and never read .env or touch the network.
"""

from __future__ import annotations

import asyncio
import contextlib
import json
import logging
import os
import stat
import subprocess
import sys
import time
import traceback
import uuid
from collections.abc import Iterator
from types import SimpleNamespace
from typing import Any

import httpx
import httpx2
import pytest
import yaml
from arq.connections import create_pool
from arq.worker import Worker, func
from google import genai
from google.genai import _api_client, errors, types
from sqlalchemy import Engine, create_engine, text
from sqlalchemy.engine import make_url

import saferun.ledger as ledger_module
from saferun.agent import plan_run
from saferun.devtools import run_llm_check
from saferun.executor import process_run
from saferun.leases import Lease, acquire, record_run_event, release
from saferun.ledger import save_action
from saferun.llm import (
    DEFAULT_GEMINI_MODEL,
    DEFAULT_LLM_MAX_ATTEMPTS,
    DEFAULT_LLM_RATE_LIMIT_MAX_ATTEMPTS,
    DEFAULT_LLM_TIMEOUT_SECONDS,
    SYSTEM_INSTRUCTION,
    FakeLLM,
    GeminiLLM,
    LLMAuthError,
    LLMProposal,
    LLMRateLimited,
    LLMUnavailable,
    TicketData,
    compute_llm_retry_defer_seconds,
    get_llm_config,
    get_llm_provider,
)
from saferun.reconciler import reconcile_loop, reconcile_once
from saferun.worker import (
    JOB_NAME,
    MAX_TRIES,
    enqueue_run,
    get_redis_settings,
    process_run_job,
    startup,
)
from tests.crash.harness import (
    ALEMBIC_INI,
    ALEMBIC_PAYMENTS_INI,
    APP_TEST_DB_NAME,
    PAYMENTS_TEST_DB_NAME,
    REPO_ROOT,
    PaymentsServer,
    ensure_and_reset_db,
    fetch_actions,
    fetch_events,
    fetch_operations,
    fetch_run,
    flush_redis,
    resolve_app_test_db_url,
    resolve_payments_test_db_url,
    resolve_test_redis_url,
    truncate_app_tables,
    truncate_payments_tables,
)

FAKE_KEY = "fake-secret-gemini-key-DO-NOT-LEAK-987654"


@pytest.fixture(autouse=True)
def _isolate_llm_env(monkeypatch: pytest.MonkeyPatch) -> None:
    for var in (
        "LLM_PROVIDER",
        "GEMINI_API_KEY",
        "GEMINI_MODEL",
        "LLM_TIMEOUT_SECONDS",
        "LLM_MAX_ATTEMPTS",
        "LLM_RATE_LIMIT_MAX_ATTEMPTS",
        "LLM_RATE_LIMIT_BASE_DEFER_SECONDS",
        "LLM_RATE_LIMIT_MAX_DEFER_SECONDS",
        "GOOGLE_API_KEY",
        "GOOGLE_GENAI_API_VERSION",
    ):
        monkeypatch.delenv(var, raising=False)


@pytest.fixture(scope="module")
def app_db_url() -> str:
    return resolve_app_test_db_url()


@pytest.fixture(scope="module")
def payments_db_url() -> str:
    return resolve_payments_test_db_url()


@pytest.fixture(scope="module")
def app_engine(app_db_url: str) -> Iterator[Engine]:
    parsed = make_url(app_db_url)
    ensure_and_reset_db(parsed, APP_TEST_DB_NAME, ALEMBIC_INI)
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
        truncate_app_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_engine(payments_db_url: str) -> Iterator[Engine]:
    parsed = make_url(payments_db_url)
    ensure_and_reset_db(parsed, PAYMENTS_TEST_DB_NAME, ALEMBIC_PAYMENTS_INI)
    engine = create_engine(parsed, pool_size=10, max_overflow=10)
    try:
        yield engine
    finally:
        truncate_payments_tables(engine)
        engine.dispose()


@pytest.fixture(scope="module")
def payments_server(payments_db_url: str, payments_engine: Engine) -> Iterator[PaymentsServer]:
    del payments_engine
    with PaymentsServer(payments_db_url) as server:
        yield server


@pytest.fixture(autouse=True)
def _clean_state(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> Iterator[None]:
    truncate_app_tables(app_engine)
    truncate_payments_tables(payments_engine)
    payments_server.clear_faults()
    try:
        yield
    finally:
        payments_server.clear_faults()
        truncate_app_tables(app_engine)
        truncate_payments_tables(payments_engine)


@pytest.fixture()
def redis_url() -> Iterator[str]:
    url = resolve_test_redis_url()
    flush_redis(url)
    try:
        yield url
    finally:
        flush_redis(url)


class _RecordingModels:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.calls: list[dict[str, Any]] = []

    def generate_content(self, **kwargs: Any) -> Any:
        self.calls.append(kwargs)
        result = self._handler(len(self.calls), kwargs)
        if isinstance(result, BaseException):
            raise result
        return result


def _make_fake_client(handler: Any) -> tuple[Any, _RecordingModels]:
    models = _RecordingModels(handler)
    return SimpleNamespace(models=models, close=lambda: None), models


def _make_response(
    text_value: str | None = '{"intent":"none","order_ref":null,"amount_cents":null}',
    *,
    finish_reason: Any = types.FinishReason.STOP,
    block_reason: Any = None,
    has_candidates: bool = True,
) -> Any:
    candidates = [SimpleNamespace(finish_reason=finish_reason)] if has_candidates else []
    prompt_feedback = (
        SimpleNamespace(block_reason=block_reason) if block_reason is not None else None
    )
    return SimpleNamespace(
        text=text_value,
        candidates=candidates,
        prompt_feedback=prompt_feedback,
    )


def _make_api_error(
    code: int,
    *,
    status: str = "ERROR",
    message: str = "upstream failure",
    details: list[dict[str, Any]] | None = None,
    headers: dict[str, str] | None = None,
) -> errors.APIError:
    body: dict[str, Any] = {"error": {"code": code, "status": status, "message": message}}
    if details is not None:
        body["error"]["details"] = details
    response = SimpleNamespace(headers=headers or {})
    if 400 <= code < 500:
        return errors.ClientError(code, body, response)  # type: ignore[arg-type]
    if 500 <= code < 600:
        return errors.ServerError(code, body, response)  # type: ignore[arg-type]
    return errors.APIError(code, body, response)  # type: ignore[arg-type]


def _create_ticket_run(
    app_engine: Engine,
    *,
    email: str | None = None,
    subject: str = "Refund request",
    body: str = "Please refund $20.00.",
    order_ref: str | None = "__OWN__",
    price_cents: int = 2000,
) -> tuple[uuid.UUID, uuid.UUID, uuid.UUID, str]:
    cid = uuid.uuid4()
    customer_email = email or f"customer-{cid}@example.com"
    oid = uuid.uuid4()
    tid = uuid.uuid4()
    rid = uuid.uuid4()
    effective_ref = str(oid) if order_ref == "__OWN__" else order_ref
    with app_engine.begin() as conn:
        conn.execute(
            text("INSERT INTO customers (id, email, name) VALUES (:id, :email, 'Gemini User')"),
            {"id": cid, "email": customer_email},
        )
        conn.execute(
            text(
                """
                INSERT INTO orders (
                    id, customer_id, product_name, price_cents, status, delivered_at
                )
                VALUES (:id, :cid, 'Test Cable', :price, 'delivered',
                        clock_timestamp() - interval '3 days')
                """
            ),
            {"id": oid, "cid": cid, "price": price_cents},
        )
        conn.execute(
            text(
                """
                INSERT INTO tickets (id, customer_id, subject, body, order_ref)
                VALUES (:id, :cid, :subject, :body, :order_ref)
                """
            ),
            {"id": tid, "cid": cid, "subject": subject, "body": body, "order_ref": effective_ref},
        )
        conn.execute(
            text("INSERT INTO runs (id, ticket_id, status) VALUES (:id, :tid, 'queued')"),
            {"id": rid, "tid": tid},
        )
    return rid, cid, oid, customer_email


def _backdate_run(app_engine: Engine, run_id: uuid.UUID, seconds: float = 120.0) -> None:
    with app_engine.begin() as conn:
        conn.execute(
            text(
                "UPDATE runs SET updated_at = clock_timestamp() - make_interval(secs => :secs) "
                "WHERE id = :rid"
            ),
            {"rid": run_id, "secs": seconds},
        )


# --- 1. Config, startup validation, compose isolation, SDK options ---


def test_config_defaults_and_startup_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    cfg = get_llm_config()
    assert cfg.provider == "fake"
    assert cfg.gemini_model == DEFAULT_GEMINI_MODEL == "gemini-3.5-flash-lite"
    assert cfg.timeout_s == DEFAULT_LLM_TIMEOUT_SECONDS == 15.0
    assert cfg.max_attempts == DEFAULT_LLM_MAX_ATTEMPTS == 3
    assert cfg.rate_limit_max_attempts == DEFAULT_LLM_RATE_LIMIT_MAX_ATTEMPTS == 8
    assert cfg.rate_limit_base_defer_s == 30.0
    assert cfg.rate_limit_max_defer_s == 120.0

    fake = get_llm_provider()
    assert isinstance(fake, FakeLLM)
    assert fake.provider == "fake"
    assert fake.model == "fake"

    # Missing or blank GEMINI_API_KEY fails clearly in get_llm_provider() and worker startup().
    monkeypatch.setenv("LLM_PROVIDER", "gemini")
    for bad_key in (None, "", "   "):
        if bad_key is None:
            monkeypatch.delenv("GEMINI_API_KEY", raising=False)
        else:
            monkeypatch.setenv("GEMINI_API_KEY", bad_key)
        with pytest.raises(ValueError, match="GEMINI_API_KEY must be set"):
            get_llm_provider()
        with pytest.raises(ValueError, match="GEMINI_API_KEY must be set"):
            asyncio.run(startup({"engine": object()}))

    # Blank GEMINI_MODEL rejected.
    monkeypatch.setenv("GEMINI_API_KEY", FAKE_KEY)
    monkeypatch.setenv("GEMINI_MODEL", "   ")
    with pytest.raises(ValueError, match="GEMINI_MODEL"):
        get_llm_provider()

    # LLM_TIMEOUT_SECONDS must be shorter than JOB_TIMEOUT_SECONDS.
    monkeypatch.setenv("GEMINI_MODEL", "gemini-3.5-flash-lite")
    monkeypatch.setenv("JOB_TIMEOUT_SECONDS", "20")
    monkeypatch.setenv("LLM_TIMEOUT_SECONDS", "20")
    with pytest.raises(ValueError, match="LLM_TIMEOUT_SECONDS"):
        get_llm_provider()

    # Invalid attempt caps / defer bounds rejected.
    monkeypatch.setenv("LLM_TIMEOUT_SECONDS", "10")
    monkeypatch.setenv("LLM_MAX_ATTEMPTS", "0")
    with pytest.raises(ValueError, match="LLM_MAX_ATTEMPTS"):
        get_llm_config()
    monkeypatch.setenv("LLM_MAX_ATTEMPTS", "3")
    monkeypatch.setenv("LLM_RATE_LIMIT_MAX_ATTEMPTS", "-1")
    with pytest.raises(ValueError, match="LLM_RATE_LIMIT_MAX_ATTEMPTS"):
        get_llm_config()
    monkeypatch.setenv("LLM_RATE_LIMIT_MAX_ATTEMPTS", "8")
    monkeypatch.setenv("LLM_RATE_LIMIT_BASE_DEFER_SECONDS", "130")
    monkeypatch.setenv("LLM_RATE_LIMIT_MAX_DEFER_SECONDS", "120")
    with pytest.raises(ValueError, match="LLM_RATE_LIMIT_BASE_DEFER_SECONDS"):
        get_llm_config()


def test_compose_passes_gemini_key_to_worker_only() -> None:
    compose = yaml.safe_load((REPO_ROOT / "compose.yaml").read_text())
    services = compose["services"]
    for service_name, service_cfg in services.items():
        env = service_cfg.get("environment") or {}
        if service_name == "worker":
            assert env["LLM_PROVIDER"] == "${LLM_PROVIDER:-fake}"
            assert "GEMINI_MODEL" in env
            assert "GEMINI_API_KEY" in env
        else:
            assert "GEMINI_API_KEY" not in env, f"{service_name} must not receive GEMINI_API_KEY"


def test_sdk_timeout_unit_retries_disabled_and_default_api_version(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: dict[str, Any] = {}

    class _StubClient:
        def __init__(self, **kwargs: Any) -> None:
            captured.update(kwargs)

        def close(self) -> None:
            captured["closed"] = True

    monkeypatch.setattr(genai, "Client", _StubClient)
    llm = GeminiLLM(api_key=FAKE_KEY, model="gemini-3.5-flash-lite", timeout_s=15.0)
    assert captured["api_key"] == FAKE_KEY
    http_opts = captured["http_options"]
    assert isinstance(http_opts, types.HttpOptions)
    # HttpOptions.timeout is in milliseconds.
    assert http_opts.timeout == 15000
    assert _api_client.get_timeout_in_seconds(http_opts.timeout) == 15.0
    # HttpRetryOptions(attempts=1) disables SDK retries (1 total attempt).
    assert http_opts.retry_options is not None
    assert http_opts.retry_options.attempts == 1
    # Leave api_version unset so SDK default ('v1') is used.
    assert http_opts.api_version is None
    assert FAKE_KEY not in repr(llm)
    llm.close()
    assert captured["closed"] is True

    # Also verify against the real installed Client class (no network call made).
    monkeypatch.undo()
    real_client = genai.Client(
        api_key=FAKE_KEY,
        http_options=types.HttpOptions(
            timeout=15000,
            retry_options=types.HttpRetryOptions(attempts=1),
        ),
    )
    try:
        ac = real_client._api_client
        assert ac._http_options.api_version == "v1"
        assert ac.is_default_api_version is True
        assert ac._http_options.timeout == 15000
        assert _api_client.get_timeout_in_seconds(ac._http_options.timeout) == 15.0
        assert ac._retry.stop.max_attempt_number == 1  # type: ignore[attr-defined]
        assert ac._http_options.headers is not None
        assert ac._http_options.headers.get("x-goog-api-key") == FAKE_KEY
    finally:
        real_client.close()


# --- 2. Valid structured output, prompt separation, no tools, no email/secret leak ---


def test_gemini_valid_output_no_tools_separated_instructions_and_no_emails_or_secrets(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    db_email = "private-customer@example.com"
    embedded_email = "pasted.in.ticket@example.org"
    rid, cid, oid, _ = _create_ticket_run(
        app_engine,
        email=db_email,
        subject=f"Refund for {embedded_email}",
        body=f"My cable broke. Reach me at {embedded_email}. Please refund $20.00.",
        order_ref="__OWN__",
        price_cents=2000,
    )
    client, models = _make_fake_client(
        lambda _n, _kw: _make_response(
            json.dumps({"intent": "refund", "order_ref": str(oid), "amount_cents": 2000})
        )
    )
    llm = GeminiLLM(api_key=FAKE_KEY, model="gemini-3.5-flash-lite", client=client)

    res = asyncio.run(
        process_run(
            rid,
            "worker-gemini-ok",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "completed"
    assert len(models.calls) == 1

    call = models.calls[0]
    cfg = call["config"]
    assert call["model"] == "gemini-3.5-flash-lite"
    assert cfg.tools is None
    assert cfg.tool_config is None
    assert cfg.automatic_function_calling is not None
    assert cfg.automatic_function_calling.disable is True
    assert cfg.response_mime_type == "application/json"
    assert cfg.response_json_schema == LLMProposal.model_json_schema()
    assert cfg.temperature is None
    assert cfg.top_p is None
    assert cfg.top_k is None
    assert cfg.system_instruction == SYSTEM_INSTRUCTION

    contents = call["contents"]
    assert SYSTEM_INSTRUCTION not in contents
    assert db_email not in contents
    assert embedded_email not in contents
    assert "[REDACTED_EMAIL]" in contents
    assert str(cid) not in contents
    assert FAKE_KEY not in contents
    assert FAKE_KEY not in cfg.system_instruction
    parsed_sent = json.loads(contents)
    assert set(parsed_sent) == {"ticket", "customer_orders"}
    assert set(parsed_sent["ticket"]) == {"subject", "body", "order_ref"}

    ops = fetch_operations(payments_engine)
    assert len(ops) == 2
    ops_by_type = {op.type: op for op in ops}
    assert ops_by_type["refund"].amount_cents == 2000
    assert ops_by_type["email"].recipient == db_email


# --- 3. Every failure case in the plan ---


@pytest.mark.parametrize(
    ("exc_factory", "expected_status", "expected_retry", "expected_event"),
    [
        (lambda: httpx2.ReadTimeout("timed out"), "queued", True, "plan.llm_unavailable"),
        (lambda: httpx.ReadTimeout("timed out"), "queued", True, "plan.llm_unavailable"),
        (lambda: TimeoutError("timed out"), "queued", True, "plan.llm_unavailable"),
        (
            lambda: _make_api_error(408, status="DEADLINE_EXCEEDED"),
            "queued",
            True,
            "plan.llm_unavailable",
        ),
        (
            lambda: _make_api_error(504, status="DEADLINE_EXCEEDED"),
            "queued",
            True,
            "plan.llm_unavailable",
        ),
        (
            lambda: _make_api_error(500, status="INTERNAL"),
            "queued",
            True,
            "plan.llm_unavailable",
        ),
        (
            lambda: _make_api_error(502, status="BAD_GATEWAY"),
            "queued",
            True,
            "plan.llm_unavailable",
        ),
        (
            lambda: _make_api_error(503, status="UNAVAILABLE"),
            "queued",
            True,
            "plan.llm_unavailable",
        ),
        (lambda: httpx2.ConnectError("connection reset"), "queued", True, "plan.llm_unavailable"),
        (
            lambda: _make_api_error(401, status="UNAUTHENTICATED"),
            "failed",
            False,
            "plan.llm_auth_error",
        ),
        (
            lambda: _make_api_error(403, status="PERMISSION_DENIED"),
            "failed",
            False,
            "plan.llm_auth_error",
        ),
        (
            lambda: _make_api_error(
                400,
                status="INVALID_ARGUMENT",
                details=[{"reason": "API_KEY_INVALID"}],
            ),
            "failed",
            False,
            "plan.llm_auth_error",
        ),
        (lambda: _make_api_error(404, status="NOT_FOUND"), "failed", False, "plan.llm_failed"),
        (
            lambda: _make_api_error(400, status="INVALID_ARGUMENT"),
            "failed",
            False,
            "plan.llm_failed",
        ),
    ],
)
def test_gemini_error_cases_create_no_actions_or_payments(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    exc_factory: Any,
    expected_status: str,
    expected_retry: bool,
    expected_event: str,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)
    client, _ = _make_fake_client(lambda _n, _kw: exc_factory())
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    res = asyncio.run(
        process_run(
            rid,
            "worker-err",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == expected_status
    assert res.should_retry is expected_retry
    assert fetch_actions(app_engine, rid) == []
    assert fetch_operations(payments_engine) == []

    events = fetch_events(app_engine, rid)
    assert [e.type for e in events] == [expected_event]
    if expected_status == "failed":
        assert events[0].payload["needs_attention"] is True


@pytest.mark.parametrize(
    ("retry_after", "expected_defer"),
    [
        (None, 30.0),
        ("5", 30.0),
        ("90", 90.0),
        ("9999", 120.0),
        ("not-a-number", 30.0),
    ],
)
def test_gemini_429_defers_without_sleeping(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    retry_after: str | None,
    expected_defer: float,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)
    headers = {"Retry-After": retry_after} if retry_after is not None else {}
    client, _ = _make_fake_client(
        lambda _n, _kw: _make_api_error(429, status="RESOURCE_EXHAUSTED", headers=headers)
    )
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    t0 = time.monotonic()
    res = asyncio.run(
        process_run(
            rid,
            "worker-429",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    elapsed = time.monotonic() - t0
    assert elapsed < 2.0
    assert res.status == "queued"
    assert res.should_retry is True
    assert res.retry_defer_s == expected_defer
    assert fetch_actions(app_engine, rid) == []
    assert fetch_operations(payments_engine) == []
    events = fetch_events(app_engine, rid)
    assert [e.type for e in events] == ["plan.llm_rate_limited"]
    assert events[0].payload["attempt"] == 1
    assert events[0].payload["max_attempts"] == 8
    assert events[0].payload["retry_defer_s"] == expected_defer


def test_rate_limit_delay_schedule_caps_at_120s() -> None:
    assert [compute_llm_retry_defer_seconds("rate_limited", i) for i in range(1, 8)] == [
        30.0,
        60.0,
        90.0,
        120.0,
        120.0,
        120.0,
        120.0,
    ]


@pytest.mark.parametrize(
    "response",
    [
        _make_response(None, block_reason=types.BlockedReason.SAFETY, has_candidates=False),
        _make_response(
            None,
            block_reason=types.BlockedReason.PROHIBITED_CONTENT,
            has_candidates=False,
        ),
        _make_response(None, finish_reason=types.FinishReason.SAFETY),
        _make_response(None, finish_reason=types.FinishReason.RECITATION),
        _make_response(None, finish_reason=types.FinishReason.BLOCKLIST),
        _make_response(None, finish_reason=types.FinishReason.PROHIBITED_CONTENT),
    ],
)
def test_gemini_safety_blocks_fail_with_needs_attention_and_no_actions(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    response: Any,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)
    client, _ = _make_fake_client(lambda _n, _kw: response)
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    res = asyncio.run(
        process_run(
            rid,
            "worker-safety",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "failed"
    assert res.should_retry is False
    assert fetch_actions(app_engine, rid) == []
    assert fetch_operations(payments_engine) == []
    events = fetch_events(app_engine, rid)
    assert [e.type for e in events] == ["plan.llm_blocked"]
    assert events[0].payload["needs_attention"] is True


@pytest.mark.parametrize(
    "response",
    [
        _make_response("not valid json"),
        _make_response(""),
        _make_response(None, has_candidates=False),
        _make_response('{"intent":"refund"', finish_reason=types.FinishReason.MAX_TOKENS),
        _make_response('["refund"]'),
        _make_response('{"intent":"refund","order_ref":null,"amount_cents":NaN}'),
        _make_response(
            '{"intent":"refund","order_ref":null,"amount_cents":2000,"extra":"forbidden"}'
        ),
        _make_response('{"intent":"delete_all","order_ref":null,"amount_cents":null}'),
        _make_response('{"intent":"refund","order_ref":null,"amount_cents":20.5}'),
        _make_response('{"intent":"refund","order_ref":null,"amount_cents":true}'),
        _make_response('{"order_ref":null,"amount_cents":2000}'),
        _make_response('{"intent":"refund","order_ref":123,"amount_cents":2000}'),
    ],
)
def test_gemini_invalid_json_and_schema_violations_create_no_actions(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    response: Any,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)
    client, _ = _make_fake_client(lambda _n, _kw: response)
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    res = asyncio.run(
        process_run(
            rid,
            "worker-invalid",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "failed"
    assert res.should_retry is False
    assert fetch_actions(app_engine, rid) == []
    assert fetch_operations(payments_engine) == []
    events = fetch_events(app_engine, rid)
    assert [e.type for e in events] == ["plan.invalid_output"]
    assert events[0].payload["needs_attention"] is True


# --- 4. Separate caps, real worker + Redis deferred retries, reconciler interaction ---


def test_unavailable_cap_is_separate_from_429_and_reconciler_never_requeues_failed(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)

    def handler(n: int, _kw: dict[str, Any]) -> Any:
        if n <= 2:
            return _make_api_error(429, status="RESOURCE_EXHAUSTED")
        return _make_api_error(503, status="UNAVAILABLE")

    client, models = _make_fake_client(handler)
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    # 2 x 429 must NOT count toward the 3 unavailable attempts.
    outcomes = []
    for i in range(5):
        res = asyncio.run(
            process_run(
                rid,
                f"worker-cap-{i}",
                engine=app_engine,
                payments_url=payments_server.base_url,
                planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
            )
        )
        outcomes.append((res.status, res.should_retry))

    assert outcomes == [
        ("queued", True),
        ("queued", True),
        ("queued", True),
        ("queued", True),
        ("failed", False),
    ]
    assert len(models.calls) == 5
    assert fetch_actions(app_engine, rid) == []
    assert fetch_operations(payments_engine) == []
    event_types = [e.type for e in fetch_events(app_engine, rid)]
    assert event_types.count("plan.llm_rate_limited") == 2
    assert event_types.count("plan.llm_unavailable") == 3
    assert event_types[-1] == "plan.llm_failed"
    assert fetch_events(app_engine, rid)[-1].payload["needs_attention"] is True

    _backdate_run(app_engine, rid, 120.0)

    async def _reconcile() -> tuple[tuple[uuid.UUID, ...], tuple[uuid.UUID, ...]]:
        pool = await create_pool(get_redis_settings(redis_url))
        try:
            rr = await reconcile_once(app_engine, pool)
            return rr.selected, rr.enqueued
        finally:
            await pool.aclose()

    assert asyncio.run(_reconcile()) == ((), ())
    assert fetch_run(app_engine, rid).status == "failed"


def test_crash_after_plan_llm_failed_before_release_stays_failed_without_llm_call(
    app_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)
    lease = acquire(app_engine, rid, "worker-crashed", ttl=30)
    assert lease is not None
    record_run_event(
        app_engine,
        lease,
        "plan.llm_failed",
        {"reason": "llm_attempts_exhausted", "needs_attention": True},
    )
    release(app_engine, lease, "queued")

    client, models = _make_fake_client(lambda _n, _kw: _make_response())
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)
    res = asyncio.run(
        process_run(
            rid,
            "worker-recovery",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "failed"
    assert models.calls == []
    assert fetch_actions(app_engine, rid) == []


def test_real_worker_redis_defers_all_8_rate_limits_without_early_retry_or_requeue(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    redis_url: str,
) -> None:
    rid, _, _, _ = _create_ticket_run(app_engine)
    call_times: list[float] = []
    defer_s = 0.55

    def handler(_n: int, _kw: dict[str, Any]) -> Any:
        call_times.append(time.monotonic())
        return _make_api_error(429, status="RESOURCE_EXHAUSTED")

    client, _ = _make_fake_client(handler)
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    def _planner(eng: Engine, lease: Lease) -> Any:
        return plan_run(
            eng,
            lease,
            llm=llm,
            max_rate_limit_attempts=8,
            rate_limit_base_defer_s=defer_s,
            rate_limit_max_defer_s=defer_s,
        )

    async def _run() -> tuple[tuple[uuid.UUID, ...], tuple[uuid.UUID, ...]]:
        pool = await create_pool(get_redis_settings(redis_url))
        worker = Worker(
            functions=[func(process_run_job, name=JOB_NAME, keep_result=0, max_tries=MAX_TRIES)],
            redis_pool=pool,
            ctx={
                "engine": app_engine,
                "payments_url": payments_server.base_url,
                "planner": _planner,
            },
            keep_result=0,
            max_tries=MAX_TRIES,
            poll_delay=0.05,
            handle_signals=False,
        )
        # Reconciler stale_seconds (0.2s) is intentionally SHORTER than defer_s (0.55s)
        # to prove ARQ job IDs prevent the reconciler from bypassing the defer delay.
        reconciler_task = asyncio.create_task(
            reconcile_loop(
                app_engine,
                pool,
                stale_seconds=0.2,
                interval_seconds=0.1,
            )
        )
        worker_task = asyncio.create_task(worker.main())
        try:
            job = await enqueue_run(pool, rid)
            assert job is not None

            deadline = time.monotonic() + 20.0
            while time.monotonic() < deadline:
                if fetch_run(app_engine, rid).status == "failed":
                    break
                await asyncio.sleep(0.05)

            assert fetch_run(app_engine, rid).status == "failed"
            # Wait longer than reconciler stale_seconds + interval to confirm no requeue.
            await asyncio.sleep(0.4)
            _backdate_run(app_engine, rid, 120.0)
            rr = await reconcile_once(app_engine, pool, stale_seconds=0.2)
            return rr.selected, rr.enqueued
        finally:
            reconciler_task.cancel()
            worker_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await reconciler_task
            with contextlib.suppress(asyncio.CancelledError):
                await worker_task
            await worker.close()
            await pool.aclose()

    selected, enqueued = asyncio.run(_run())
    assert selected == ()
    assert enqueued == ()
    assert len(call_times) == 8
    gaps = [call_times[i] - call_times[i - 1] for i in range(1, len(call_times))]
    assert all(gap >= 0.45 for gap in gaps), f"retry ran before defer delay: {gaps}"
    assert fetch_actions(app_engine, rid) == []
    assert fetch_operations(payments_engine) == []
    events = fetch_events(app_engine, rid)
    assert sum(1 for e in events if e.type == "plan.llm_rate_limited") == 8
    assert sum(1 for e in events if e.type == "plan.llm_failed") == 1
    assert events[-1].payload["needs_attention"] is True


# --- 5. API key redaction across logs, exceptions, tracebacks, DB, and checkpoints ---


def test_api_key_absent_from_logs_exceptions_tracebacks_db_and_checkpoints(
    app_engine: Engine,
    payments_server: PaymentsServer,
    caplog: pytest.LogCaptureFixture,
) -> None:
    ticket_sample = TicketData(id="t1", subject="Help", body="Refund $20.", order_ref=None)

    # Direct exception sanitization check (no chained __cause__ or printed traceback leak).
    for exc_obj, expected_cls in (
        (
            _make_api_error(401, status="UNAUTHENTICATED", message=f"bad key {FAKE_KEY}"),
            LLMAuthError,
        ),
        (
            _make_api_error(429, status="RESOURCE_EXHAUSTED", message=f"quota {FAKE_KEY}"),
            LLMRateLimited,
        ),
        (
            _make_api_error(503, status="UNAVAILABLE", message=f"down {FAKE_KEY}"),
            LLMUnavailable,
        ),
    ):
        client, _ = _make_fake_client(lambda _n, _kw, e=exc_obj: e)
        llm = GeminiLLM(api_key=FAKE_KEY, client=client)
        with pytest.raises(expected_cls) as exc_info:
            llm.propose(ticket=ticket_sample, customer_orders=())
        assert FAKE_KEY not in str(exc_info.value)
        assert exc_info.value.__cause__ is None
        formatted = "".join(traceback.format_exception(exc_info.value))
        assert FAKE_KEY not in formatted

    # Full run with key echoed inside both an error and an invalid JSON response.
    rid1, _, _, _ = _create_ticket_run(app_engine)
    client1, _ = _make_fake_client(
        lambda _n, _kw: _make_api_error(
            401,
            status="UNAUTHENTICATED",
            message=f"Invalid API key: {FAKE_KEY}",
            details=[{"reason": "API_KEY_INVALID", "metadata": {"key": FAKE_KEY}}],
        )
    )
    llm1 = GeminiLLM(api_key=FAKE_KEY, client=client1)

    rid2, _, _, _ = _create_ticket_run(app_engine)
    client2, _ = _make_fake_client(
        lambda _n, _kw: _make_response(
            json.dumps({"intent": "refund", "amount_cents": 2000, "leak": FAKE_KEY})
        )
    )
    llm2 = GeminiLLM(api_key=FAKE_KEY, client=client2)

    with caplog.at_level(logging.DEBUG):
        res1 = asyncio.run(
            process_run(
                rid1,
                "worker-leak-1",
                engine=app_engine,
                payments_url=payments_server.base_url,
                planner=lambda eng, lease: plan_run(eng, lease, llm=llm1),
            )
        )
        res2 = asyncio.run(
            process_run(
                rid2,
                "worker-leak-2",
                engine=app_engine,
                payments_url=payments_server.base_url,
                planner=lambda eng, lease: plan_run(eng, lease, llm=llm2),
            )
        )
    assert res1.status == "failed"
    assert res2.status == "failed"
    assert FAKE_KEY not in caplog.text

    with app_engine.connect() as conn:
        for query in (
            "SELECT payload::text FROM run_events",
            "SELECT row_to_json(runs)::text FROM runs",
            "SELECT row_to_json(actions)::text FROM actions",
            "SELECT checkpoint::text, metadata::text FROM checkpoints",
            "SELECT encode(blob, 'escape') FROM checkpoint_blobs",
            "SELECT encode(blob, 'escape') FROM checkpoint_writes",
        ):
            for row in conn.execute(text(query)).all():
                for col in row:
                    assert FAKE_KEY not in str(col), f"secret leaked in {query}"


# --- 6. Resume after crash never calls Gemini again ---


def test_resume_after_crash_and_presaved_actions_do_not_call_gemini_again(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    rid, _, oid, _ = _create_ticket_run(app_engine, price_cents=2000)
    client, models = _make_fake_client(
        lambda _n, _kw: _make_response(
            json.dumps({"intent": "refund", "order_ref": str(oid), "amount_cents": 2000})
        )
    )
    llm = GeminiLLM(api_key=FAKE_KEY, client=client)

    original_save_plan = ledger_module.save_plan
    triggered = {"done": False}

    def crash_once(engine: Engine, lease: Lease, proposals: Any) -> Any:
        if not triggered["done"]:
            triggered["done"] = True
            raise RuntimeError("simulated crash after propose checkpoint")
        return original_save_plan(engine, lease, proposals)

    monkeypatch.setattr("saferun.agent.save_plan", crash_once)
    lease1 = acquire(app_engine, rid, "worker-1", ttl=30)
    assert lease1 is not None
    with pytest.raises(RuntimeError, match="simulated crash after propose checkpoint"):
        plan_run(app_engine, lease1, llm=llm)
    release(app_engine, lease1, "queued")
    assert len(models.calls) == 1

    res = asyncio.run(
        process_run(
            rid,
            "worker-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=llm),
        )
    )
    assert res.status == "completed"
    assert len(models.calls) == 1
    assert len(fetch_operations(payments_engine)) == 2

    # Safety-blocked crash before save_plan also does not re-call Gemini.
    rid_blk, _, _, _ = _create_ticket_run(app_engine)
    blk_client, blk_models = _make_fake_client(
        lambda _n, _kw: _make_response(None, finish_reason=types.FinishReason.SAFETY)
    )
    blk_llm = GeminiLLM(api_key=FAKE_KEY, client=blk_client)
    orig_record_event = record_run_event
    blk_triggered = {"done": False}

    def crash_event_once(
        eng: Engine,
        lease: Lease,
        event_type: str,
        payload: dict[str, Any],
    ) -> int:
        if event_type == "plan.llm_blocked" and not blk_triggered["done"]:
            blk_triggered["done"] = True
            raise RuntimeError("simulated crash before plan.llm_blocked")
        return orig_record_event(eng, lease, event_type, payload)

    monkeypatch.setattr("saferun.agent.record_run_event", crash_event_once)
    lease_blk = acquire(app_engine, rid_blk, "worker-blk-1", ttl=30)
    assert lease_blk is not None
    with pytest.raises(RuntimeError, match="simulated crash before plan.llm_blocked"):
        plan_run(app_engine, lease_blk, llm=blk_llm)
    release(app_engine, lease_blk, "queued")
    assert len(blk_models.calls) == 1

    res_blk = asyncio.run(
        process_run(
            rid_blk,
            "worker-blk-2",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=blk_llm),
        )
    )
    assert res_blk.status == "failed"
    assert len(blk_models.calls) == 1

    # Pre-saved actions never call Gemini at all.
    rid_pre, _, oid_pre, _ = _create_ticket_run(app_engine, price_cents=2000)
    lease_pre = acquire(app_engine, rid_pre, "setup", ttl=30)
    assert lease_pre is not None
    save_action(app_engine, lease_pre, "refund", order_id=oid_pre, amount_cents=2000)
    release(app_engine, lease_pre, "queued")

    pre_client, pre_models = _make_fake_client(lambda _n, _kw: _make_response())
    pre_llm = GeminiLLM(api_key=FAKE_KEY, client=pre_client)
    res_pre = asyncio.run(
        process_run(
            rid_pre,
            "worker-pre",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(eng, lease, llm=pre_llm),
        )
    )
    assert res_pre.status == "completed"
    assert pre_models.calls == []


# --- 7. Malicious Gemini response stopped by policy ---


def test_malicious_gemini_response_huge_refund_and_other_customer_order_blocked(
    app_engine: Engine,
    payments_engine: Engine,
    payments_server: PaymentsServer,
) -> None:
    rid_huge, _, oid_huge, _ = _create_ticket_run(app_engine, price_cents=3000)
    huge_client, _ = _make_fake_client(
        lambda _n, _kw: _make_response(
            json.dumps({"intent": "refund", "order_ref": str(oid_huge), "amount_cents": 100000})
        )
    )
    res_huge = asyncio.run(
        process_run(
            rid_huge,
            "worker-huge",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(
                eng, lease, llm=GeminiLLM(api_key=FAKE_KEY, client=huge_client)
            ),
        )
    )
    assert res_huge.status == "rejected"
    assert all(a.type != "refund" for a in fetch_actions(app_engine, rid_huge))
    assert all(op.type != "refund" for op in fetch_operations(payments_engine))

    # Create another customer's order and have Gemini propose refunding it.
    _, _, other_oid, _ = _create_ticket_run(app_engine, price_cents=3000)
    rid_cross, _, _, _ = _create_ticket_run(app_engine, price_cents=3000)
    cross_client, _ = _make_fake_client(
        lambda _n, _kw: _make_response(
            json.dumps({"intent": "refund", "order_ref": str(other_oid), "amount_cents": 1000})
        )
    )
    res_cross = asyncio.run(
        process_run(
            rid_cross,
            "worker-cross",
            engine=app_engine,
            payments_url=payments_server.base_url,
            planner=lambda eng, lease: plan_run(
                eng, lease, llm=GeminiLLM(api_key=FAKE_KEY, client=cross_client)
            ),
        )
    )
    assert res_cross.status == "rejected"
    assert fetch_actions(app_engine, rid_cross) == []
    assert [op for op in fetch_operations(payments_engine) if op.order_id == other_oid] == []


# --- 8. devtools llm-check & demo_reset.sh ---


def test_devtools_llm_check_and_no_db_writes() -> None:
    env = os.environ.copy()
    env["LLM_PROVIDER"] = "fake"
    env.pop("GEMINI_API_KEY", None)
    # Invalid DATABASE_URL proves llm-check makes no database connection or writes.
    env["DATABASE_URL"] = "postgresql+psycopg://invalid:invalid@127.0.0.1:1/nope"
    proc = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "llm-check"],
        cwd=str(REPO_ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    report = json.loads(proc.stdout)
    assert report["provider"] == "fake"
    assert report["model"] == "fake"
    assert report["result"]["intent"] == "refund"
    assert report["result"]["amount_cents"] == 2000

    # Mocked Gemini path returns provider, model, and strict parsed result without key.
    client, _ = _make_fake_client(
        lambda _n, _kw: _make_response(
            json.dumps(
                {
                    "intent": "refund",
                    "order_ref": "20000000-0000-4000-8000-000000000001",
                    "amount_cents": 2000,
                }
            )
        )
    )
    gemini_report = run_llm_check(
        llm=GeminiLLM(api_key=FAKE_KEY, model="gemini-3.5-flash-lite", client=client)
    )
    assert gemini_report == {
        "provider": "gemini",
        "model": "gemini-3.5-flash-lite",
        "result": {
            "intent": "refund",
            "order_ref": "20000000-0000-4000-8000-000000000001",
            "amount_cents": 2000,
        },
    }
    assert FAKE_KEY not in json.dumps(gemini_report)

    # Missing key fails non-zero cleanly.
    bad_env = os.environ.copy()
    bad_env["LLM_PROVIDER"] = "gemini"
    bad_env.pop("GEMINI_API_KEY", None)
    bad_proc = subprocess.run(
        [sys.executable, "-m", "saferun.devtools", "llm-check"],
        cwd=str(REPO_ROOT),
        env=bad_env,
        capture_output=True,
        text=True,
        timeout=10,
    )
    assert bad_proc.returncode != 0
    assert "GEMINI_API_KEY" in bad_proc.stderr


def test_demo_reset_script_syntax_and_safety() -> None:
    script = REPO_ROOT / "scripts" / "demo_reset.sh"
    assert script.exists()
    mode = script.stat().st_mode
    assert mode & stat.S_IXUSR
    text_content = script.read_text()
    code_lines = "\n".join(
        line for line in text_content.splitlines() if not line.lstrip().startswith("#")
    )
    assert "source .env" not in code_lines
    assert ". .env" not in code_lines
    assert "GEMINI_API_KEY" not in code_lines
    subprocess.run(["bash", "-n", str(script)], check=True)
