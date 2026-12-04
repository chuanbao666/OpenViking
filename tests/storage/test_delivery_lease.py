# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""A lost renewal stops the former owner and cannot publish a result."""

import asyncio
from unittest.mock import AsyncMock

import pytest

from openviking.storage.queuefs.delivery_lease import (
    DeliveryLease,
    DeliveryLeaseLost,
    get_delivery_lease,
    run_with_delivery_lease,
)


@pytest.mark.asyncio
async def test_failed_renewal_cancels_and_joins_handler():
    exited = asyncio.Event()
    published = []
    renew = AsyncMock(side_effect=[None, RuntimeError("lease expired")])
    lease = DeliveryLease("1", renew)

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


@pytest.mark.asyncio
async def test_renewal_keeps_slow_handler_alive_until_result():
    renew = AsyncMock()
    lease = DeliveryLease("2", renew)

    async def handler():
        await asyncio.sleep(0.04)
        return "completed"

    assert await run_with_delivery_lease(lease, handler, interval=0.01) == "completed"
    assert renew.await_count >= 3
    assert get_delivery_lease() is None
