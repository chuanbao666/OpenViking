# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Runtime proxy keeps caller identity and upstream error semantics."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI

from openviking.server.auth import get_request_context
from openviking.server.identity import RequestContext, Role
from openviking.server.routers import bot, compile_runtime
from openviking_cli.session.user_id import UserIdentifier


@pytest.mark.asyncio
@pytest.mark.parametrize("suffix,status", [("", 202), ("/status", 404), ("/cancel", 403), ("/archive", 200)])
async def test_runtime_proxy_canonical_identity_and_status(monkeypatch, suffix, status):
    forwarded = {}

    def handle(request):
        forwarded["headers"] = request.headers
        forwarded["body"] = json.loads(request.content)
        return httpx.Response(status, json={"status": "accepted"})

    monkeypatch.setattr(bot, "BOT_API_URL", "http://child")
    monkeypatch.setattr(bot, "BOT_API_KEY", "child-token")
    monkeypatch.setattr(
        bot, "_create_bot_proxy_client",
        lambda: httpx.AsyncClient(transport=httpx.MockTransport(handle)),
    )
    app = FastAPI()
    app.state.config = SimpleNamespace(with_bot=True)
    ctx = RequestContext(user=UserIdentifier("account", "alice"), role=Role.USER,
                         api_key="caller-key", actor_peer_id="peer")
    app.dependency_overrides[get_request_context] = lambda: ctx
    app.include_router(compile_runtime.router)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as client:
        response = await client.post(
            "/runtime/v1/tasks" + suffix,
            headers={"Idempotency-Key": "cmp_123", "X-Gateway-Token": "forged"},
            json={"payload": {"openviking_connection": {"api_key": "forged"}}},
        )
    assert response.status_code == status
    assert forwarded["headers"]["X-API-Key"] == "caller-key"
    assert forwarded["headers"]["X-OpenViking-Account"] == "account"
    assert forwarded["headers"]["X-OpenViking-User"] == "alice"
    assert forwarded["headers"]["X-OpenViking-Actor-Peer"] == "peer"
    assert forwarded["headers"]["X-Gateway-Token"] == "child-token"
    assert forwarded["headers"]["Idempotency-Key"] == "cmp_123"
    assert "openviking_connection" not in forwarded["body"]["payload"]


@pytest.mark.asyncio
async def test_runtime_disabled_never_contacts_child(monkeypatch):
    transport = AsyncMock()
    monkeypatch.setattr(bot, "_create_bot_proxy_client", transport)
    app = FastAPI()
    app.state.config = SimpleNamespace(with_bot=False)
    ctx = RequestContext(user=UserIdentifier("account", "alice"), role=Role.USER)
    app.dependency_overrides[get_request_context] = lambda: ctx
    app.include_router(compile_runtime.router)
    async with httpx.AsyncClient(transport=httpx.ASGITransport(app), base_url="http://test") as client:
        response = await client.post("/runtime/v1/tasks", json={})
    assert response.status_code == 503
    transport.assert_not_called()
