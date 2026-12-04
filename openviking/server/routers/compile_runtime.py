# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Authenticated access to the managed VikingBot Runtime task protocol."""

from typing import Literal

import httpx
from fastapi import APIRouter, Body, Depends, HTTPException, Request, Response

from openviking.server.auth import get_request_context
from openviking.server.identity import RequestContext
from openviking.server.routers import bot
from openviking_cli.utils.logger import get_logger

router = APIRouter(prefix="/runtime/v1/tasks", tags=["compile-runtime"])
logger = get_logger(__name__)


async def _forward(body: dict, request: Request, ctx: RequestContext, suffix: str) -> Response:
    """复用子进程协议；连接身份由认证结果派生，不信任请求体中的连接声明。"""
    if not request.app.state.config.with_bot:
        raise HTTPException(status_code=503, detail="Compile Runtime is not enabled")
    payload = dict(body)
    if isinstance(payload.get("payload"), dict):
        payload["payload"] = dict(payload["payload"])
        payload["payload"].pop("openviking_connection", None)
    headers = {
        "X-OpenViking-Account": ctx.account_id,
        "X-OpenViking-User": ctx.user.user_id,
    }
    if ctx.api_key:
        headers["X-API-Key"] = ctx.api_key
    if ctx.actor_peer_id:
        headers["X-OpenViking-Actor-Peer"] = ctx.actor_peer_id
    if bot.BOT_API_KEY:
        headers["X-Gateway-Token"] = bot.BOT_API_KEY
    for name in ("Idempotency-Key", "X-Tt-Logid"):
        if value := request.headers.get(name):
            headers[name] = value
    try:
        async with bot._create_bot_proxy_client() as client:
            response = await client.post(
                bot.get_bot_url() + "/runtime/v1/tasks" + suffix,
                json=payload,
                headers=headers,
                timeout=30,
            )
    except httpx.RequestError as error:
        logger.warning("Compile Runtime transport failed error_type=%s", type(error).__name__)
        raise HTTPException(status_code=503, detail="Compile Runtime is unavailable") from error
    return Response(
        response.content, status_code=response.status_code, media_type="application/json"
    )


@router.post("")
async def create(
    request: Request,
    body: dict = Body(...),
    ctx: RequestContext = Depends(get_request_context),
) -> Response:
    return await _forward(body, request, ctx, "")


@router.post("/{action}")
async def operate(
    action: Literal["status", "cancel", "archive"],
    request: Request,
    body: dict = Body(...),
    ctx: RequestContext = Depends(get_request_context),
) -> Response:
    return await _forward(body, request, ctx, "/" + action)
