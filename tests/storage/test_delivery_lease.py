# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Lost receipts stop execution and settlement never reports false success."""

import asyncio
import json
from unittest.mock import AsyncMock

import pytest

from openviking.storage.queuefs.delivery_lease import (
    DeliveryLease,
    DeliveryLeaseLost,
    get_delivery_lease,
    run_with_delivery_lease,
)
from openviking.storage.queuefs.named_queue import NamedQueue


async def test_failed_renewal_cancels_and_joins_handler():
    exited = asyncio.Event()
    published = []
    lease = DeliveryLease("opaque", AsyncMock(side_effect=[None, RuntimeError("expired")]))

    async def handler():
        try:
            assert get_delivery_lease() is lease
            await asyncio.Event().wait()
            published.append("completed")
        finally:
            exited.set()

    with pytest.raises(DeliveryLeaseLost):
        await run_with_delivery_lease(lease, handler, interval=0.01)
    assert exited.is_set()
    assert lease.lost
    assert published == []
    assert get_delivery_lease() is None


async def test_renewal_keeps_slow_handler_alive_until_result():
    renew = AsyncMock()
    lease = DeliveryLease("other-opaque", renew)

    async def handler():
        await asyncio.sleep(0.04)
        return "completed"

    assert await run_with_delivery_lease(lease, handler, interval=0.01) == "completed"
    assert renew.await_count >= 3
    assert get_delivery_lease() is None


async def test_cancelled_processing_joins_renewal():
    started = asyncio.Event()
    stopped = asyncio.Event()

    async def handler():
        try:
            started.set()
            await asyncio.Event().wait()
        finally:
            stopped.set()

    task = asyncio.create_task(run_with_delivery_lease(DeliveryLease("opaque", AsyncMock()), handler))
    await started.wait()
    task.cancel()
    with pytest.raises(asyncio.CancelledError):
        await task
    assert stopped.is_set()


async def test_receipt_failure_propagates_from_ack_and_retry(monkeypatch):
    client = AsyncMock()
    client.write.side_effect = RuntimeError("delivery lease lost")
    monkeypatch.setattr(
        "openviking.storage.queuefs.named_queue.AsyncAGFSClient", lambda _: client
    )
    queue = NamedQueue(object(), "/queue", "Test")
    message = {"id": "id", "delivery_token": "opaque"}
    for operation in (queue.ack, queue.retry):
        with pytest.raises(RuntimeError, match="lease lost"):
            await operation("id", message)
        receipt = json.loads(client.write.call_args.args[1])
        assert receipt == message
