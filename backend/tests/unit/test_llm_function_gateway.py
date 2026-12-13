"""The LLM gateway behind the engine's ``AI_*`` functions.

``engine_api.py`` resolves a function's alias here and sends each chat request
through :meth:`LLMGateway.send`. The gateway holds the provider key, the alias
picks the model, every call shares bounded slots and a timeout, and the tokens
are counted in batches.
"""

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock

import httpx
import pytest

from app.core.config import settings
from app.core.metadata_db import MetadataOutcomeUnknown
from app.modules.llm_functions import gateway
from app.modules.llm_functions.gateway import (
    GatewayRefusal,
    LLMGateway,
    UsageMeter,
    provider_endpoint,
)

PROVIDER_KEY = "sk-provider-secret-do-not-leak"
ALIAS = {
    "id": "alias-1",
    "alias_name": "default-complete",
    "function_type": "complete",
    "provider_id": "provider-1",
    "model_id": None,
    "model_name": "provider-model",
    "is_active": True,
}
PROVIDER = {
    "id": "provider-1",
    "name": "fixture",
    "type": "openai",
    "is_active": True,
    "endpoint": "https://llm.example.com/v1",
}
REPLY = {
    "choices": [{"message": {"role": "assistant", "content": "pong"}}],
    "usage": {"prompt_tokens": 11, "completion_tokens": 4, "total_tokens": 15},
}
MESSAGES = [{"role": "user", "content": "ping"}]
PARAMETERS = {"temperature": 0.0, "max_tokens": 16, "top_p": 1.0}


class _Provider:
    """Stands in for the guarded HTTP client and records what it was sent."""

    def __init__(self) -> None:
        self.calls: list[dict] = []
        self.response: httpx.Response | Exception = httpx.Response(200, json=REPLY)

    def client(self, *, timeout, allow_private_network=False, loopback_host=None):
        self.timeout = timeout
        self.allow_private_network = allow_private_network
        self.loopback_host = loopback_host
        return self

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False

    async def post(self, url, *, headers, json):
        self.calls.append({"url": url, "headers": headers, "json": json})
        if isinstance(self.response, Exception):
            raise self.response
        return self.response


@pytest.fixture
def stack(monkeypatch):
    from app.modules.ai_ml.service import ai_service
    from app.modules.llm_functions.service import llm_function_service

    provider = _Provider()
    alias, upstream = dict(ALIAS), dict(PROVIDER)
    monkeypatch.setattr(llm_function_service, "get_alias", AsyncMock(side_effect=lambda _: alias))
    monkeypatch.setattr(ai_service, "get_provider", AsyncMock(side_effect=lambda _: upstream))
    monkeypatch.setattr(ai_service, "get_provider_api_key", AsyncMock(return_value=PROVIDER_KEY))
    monkeypatch.setattr(gateway, "guarded_async_client", provider.client)
    return LLMGateway(), provider, alias, upstream


async def complete(llm: LLMGateway, alias_id: str = "alias-1") -> dict:
    """What ``engine_api.py`` does for one row: resolve the alias, then send."""
    resolved = await llm.resolve(alias_id)
    return await llm.send(
        resolved, {"model": resolved.model_name, "messages": MESSAGES, **PARAMETERS}
    )


# ── Provider endpoint ───────────────────────────────────────────────────────


@pytest.mark.parametrize(
    ("base", "expected"),
    [
        ("https://x/v1", "https://x/v1/chat/completions"),
        ("https://x/v1/", "https://x/v1/chat/completions"),
        ("https://x", "https://x/v1/chat/completions"),
        ("https://x/v1/chat/completions", "https://x/v1/chat/completions"),
    ],
)
def test_provider_endpoint_is_completed(base, expected):
    assert provider_endpoint(base) == expected


# ── Forwarding ──────────────────────────────────────────────────────────────


async def test_request_is_forwarded_with_the_provider_key_and_the_alias_model(stack):
    llm, provider, _, _ = stack

    content = await complete(llm)

    assert content == REPLY
    call = provider.calls[0]
    assert call["url"] == "https://llm.example.com/v1/chat/completions"
    assert call["headers"] == {"Authorization": f"Bearer {PROVIDER_KEY}"}
    # The alias chooses the model.
    assert call["json"] == {"model": "provider-model", "messages": MESSAGES, **PARAMETERS}
    assert provider.timeout == settings.LLM_GATEWAY_TIMEOUT_SECONDS


async def test_deleted_or_disabled_alias_is_refused(stack):
    llm, provider, alias, _ = stack
    alias["is_active"] = False

    with pytest.raises(GatewayRefusal) as refused:
        await complete(llm)

    assert refused.value.status_code == 401 and provider.calls == []


@pytest.mark.parametrize(
    "change",
    [{"is_active": False}, {"endpoint": ""}],
)
async def test_unusable_provider_is_unavailable(stack, change):
    llm, provider, _, upstream = stack
    upstream.update(change)

    with pytest.raises(GatewayRefusal) as refused:
        await complete(llm)

    assert refused.value.status_code == 503 and provider.calls == []


@pytest.mark.parametrize(
    ("failure", "status"),
    [
        (httpx.Response(401, json={"error": f"bad key {PROVIDER_KEY}"}), 502),
        (httpx.Response(429, json={"error": "slow down"}), 429),
        (httpx.Response(500, text=f"upstream echoed {PROVIDER_KEY}"), 502),
        (httpx.ConnectError(f"cannot reach host with {PROVIDER_KEY}"), 502),
        (httpx.ReadTimeout("slow"), 502),
        (httpx.Response(200, text="not json"), 502),
    ],
)
async def test_provider_failures_never_carry_the_key(stack, caplog, failure, status):
    llm, provider, _, _ = stack
    provider.response = failure

    with pytest.raises(GatewayRefusal) as refused:
        await complete(llm)

    assert refused.value.status_code == status
    assert PROVIDER_KEY not in refused.value.message and PROVIDER_KEY not in caplog.text


async def test_blocked_endpoint_is_reported_as_a_provider_failure(stack):
    from app.common.ssrf_guard import BlockedEndpointError

    llm, provider, _, _ = stack
    provider.response = BlockedEndpointError("blocked")

    with pytest.raises(GatewayRefusal) as refused:
        await complete(llm)

    assert refused.value.status_code == 502


async def test_alias_lookup_is_cached_and_can_be_dropped(stack):
    from app.modules.llm_functions.service import llm_function_service

    llm, _, _, _ = stack
    await complete(llm)
    await complete(llm)
    assert llm_function_service.get_alias.await_count == 1

    llm.forget("alias-1")
    await complete(llm)
    assert llm_function_service.get_alias.await_count == 2


async def test_forwarding_is_bounded(monkeypatch, stack):
    llm, provider, _, _ = stack
    monkeypatch.setattr(settings, "LLM_GATEWAY_MAX_CONCURRENCY", 2)
    running = peak = 0
    release = asyncio.Event()

    async def slow_post(url, *, headers, json):
        nonlocal running, peak
        running += 1
        peak = max(peak, running)
        await release.wait()
        running -= 1
        return httpx.Response(200, json=REPLY)

    provider.post = slow_post
    calls = [asyncio.create_task(complete(llm)) for _ in range(6)]
    await asyncio.sleep(0.01)
    assert peak == 2
    release.set()
    await asyncio.gather(*calls)


# ── Usage ───────────────────────────────────────────────────────────────────


class _UsageStore:
    def __init__(self):
        self.rows = []
        self.fail = False
        self.unknown = False

    async def record(self, rows):
        if self.fail:
            raise ConnectionError("metadata unavailable")
        if self.unknown:
            raise MetadataOutcomeUnknown()
        self.rows.extend(rows)


@pytest.fixture
def usage_store(monkeypatch, fake_metadata_db):
    store = _UsageStore()

    def repository(connection, actor):
        assert actor == gateway.USAGE_WRITER
        assert fake_metadata_db.transactions[-1].actor == actor
        return store

    monkeypatch.setattr(gateway, "LLMUsageMetadataRepository", repository)
    return store


async def test_usage_is_summed_per_function_and_written_in_one_row(stack, usage_store):
    llm, provider, _, _ = stack
    for _ in range(3):
        await complete(llm)
    provider.response = httpx.Response(500, text="down")
    with pytest.raises(GatewayRefusal):
        await complete(llm)

    assert usage_store.rows == []
    assert await llm.meter.flush() == 2
    by_status = {row[3]: row for row in usage_store.rows}
    success = by_status["success"]
    assert success[:3] == ("AI_COMPLETE", "default-complete", "provider-model")
    assert success[4:8] == (3, 33, 12, 45)
    assert by_status["error"][4:8] == (1, 0, 0, 0)
    assert await llm.meter.flush() == 0


async def test_usage_written_never_contains_secrets(stack, usage_store):
    llm, _, _, _ = stack

    await complete(llm)
    await llm.meter.flush()

    written = json.dumps(usage_store.rows, default=str)
    assert PROVIDER_KEY not in written


async def test_failed_flush_keeps_the_usage_for_the_next_one(stack, usage_store):
    llm, _, _, _ = stack
    await complete(llm)

    usage_store.fail = True
    with pytest.raises(ConnectionError):
        await llm.meter.flush()
    usage_store.fail = False
    await complete(llm)

    assert await llm.meter.flush() == 1
    assert usage_store.rows[0][4:8] == (2, 22, 8, 30)


@pytest.mark.parametrize("usage", [None, {}, {"prompt_tokens": "9"}, {"prompt_tokens": -1}, []])
async def test_missing_or_odd_usage_counts_the_request_without_tokens(usage_store, usage):
    meter = UsageMeter()
    resolved = gateway.Resolution("AI_COMPLETE", "a", "m", "https://x", "k")

    meter.record(resolved, "success", usage, 5)
    await meter.flush()

    assert usage_store.rows[0][4:9] == (1, 0, 0, 0, 5)


async def test_meter_loop_flushes_on_interval_and_at_stop(monkeypatch, usage_store):
    monkeypatch.setattr(settings, "LLM_USAGE_FLUSH_SECONDS", 0.01)
    meter = UsageMeter()
    resolved = gateway.Resolution("AI_COMPLETE", "a", "m", "https://x", "k")
    stop = asyncio.Event()
    loop = asyncio.create_task(meter.run(stop))

    meter.record(resolved, "success", REPLY["usage"], 1)
    await asyncio.sleep(0.05)
    assert len(usage_store.rows) == 1

    meter.record(resolved, "success", REPLY["usage"], 1)
    stop.set()
    await loop
    assert len(usage_store.rows) == 2


async def test_unknown_usage_commit_is_never_replayed(stack, usage_store):
    llm, _, _, _ = stack
    await complete(llm)
    usage_store.unknown = True
    with pytest.raises(MetadataOutcomeUnknown):
        await llm.meter.flush()
    usage_store.unknown = False
    assert await llm.meter.flush() == 0
    await complete(llm)
    assert await llm.meter.flush() == 1
    assert usage_store.rows[0][4:8] == (1, 11, 4, 15)
