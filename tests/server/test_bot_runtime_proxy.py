# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Managed Runtime preserves authenticated identity and native responses."""

from unittest.mock import AsyncMock

import httpx
import pytest
from fastapi import FastAPI

from openviking.server.auth.plugins import TrustedAuthPlugin
from openviking.server.config import ServerConfig
from openviking.server.routers import bot, bot_runtime
from openviking_cli.exceptions import UnauthenticatedError


@pytest.fixture
def runtime(monkeypatch):
    post = AsyncMock(return_value=httpx.Response(202, json={"session_id": "cmp_original"}))
    client = AsyncMock()
    client.__aenter__.return_value.post = post
    monkeypatch.setattr(bot, "_create_bot_proxy_client", lambda: client)
    monkeypatch.setattr(bot, "BOT_API_URL", "http://127.0.0.1:18790")
    monkeypatch.setattr(bot, "BOT_API_KEY", "local-gateway")
    app = FastAPI()
    app.state.config = ServerConfig(
        auth_mode="trusted", host="127.0.0.1", root_api_key="test-root"
    )
    app.state.auth_plugin = TrustedAuthPlugin()
    app.include_router(bot_runtime.router)
    return app, post


async def test_create_rebuilds_identity_and_keeps_original_task(runtime):
    app, post = runtime
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.post(
            "/runtime/v1/tasks",
            headers={
                "X-API-Key": "test-root",
                "X-OpenViking-Account": "acct",
                "X-OpenViking-User": "alice",
                "Idempotency-Key": "cmp_original",
                "X-Gateway-Token": "caller-forged",
            },
            json={
                "task_type": "compile",
                "payload": {"openviking_connection": {"account_id": "forged"}},
            },
        )
    assert response.status_code == 202
    assert response.json() == {"session_id": "cmp_original"}
    call = post.call_args
    assert call.args == ("http://127.0.0.1:18790/runtime/v1/tasks",)
    assert call.kwargs["json"]["payload"]["openviking_connection"]["account_id"] == "acct"
    assert call.kwargs["json"]["payload"]["openviking_connection"]["user_id"] == "alice"
    assert call.kwargs["headers"]["X-Gateway-Token"] == "local-gateway"
    assert call.kwargs["headers"]["Idempotency-Key"] == "cmp_original"


@pytest.mark.parametrize("action", ["status", "cancel", "archive"])
async def test_task_operations_keep_native_error_and_principal(runtime, action):
    app, post = runtime
    post.return_value = httpx.Response(404, json={"detail": {"code": "NOT_FOUND"}})
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.post(
            "/runtime/v1/tasks/" + action,
            headers={
                "X-API-Key": "test-root",
                "X-OpenViking-Account": "acct",
                "X-OpenViking-User": "alice",
            },
            json={"session_id": "cmp_original"},
        )
    assert response.status_code == 404
    assert response.json()["detail"]["code"] == "NOT_FOUND"
    assert post.call_args.kwargs["json"] == {"session_id": "cmp_original"}
    assert post.call_args.kwargs["headers"]["X-OpenViking-User"] == "alice"


async def test_unavailable_runtime_has_explicit_error(runtime):
    app, post = runtime
    post.side_effect = httpx.ConnectError("unavailable")
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        response = await client.post(
            "/runtime/v1/tasks/status",
            headers={
                "X-API-Key": "test-root",
                "X-OpenViking-Account": "acct",
                "X-OpenViking-User": "alice",
            },
            json={"session_id": "cmp_original"},
        )
    assert response.status_code == 503
    assert response.json()["detail"] == "Bot Runtime unavailable"


async def test_invalid_key_never_reaches_bot(runtime):
    app, post = runtime
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://testserver"
    ) as client:
        with pytest.raises(UnauthenticatedError):
            await client.post(
                "/runtime/v1/tasks",
                headers={"X-API-Key": "invalid"},
                json={"task_type": "compile", "payload": {}},
            )
    post.assert_not_called()
