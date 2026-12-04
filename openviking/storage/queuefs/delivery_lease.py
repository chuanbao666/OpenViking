# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Keep one QueueFS delivery alive only while its handler is running."""

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Awaitable, Callable, TypeVar

T = TypeVar("T")


class DeliveryLeaseLost(RuntimeError):
    """The delivery expired or was reassigned; its former owner must stop."""


@dataclass
class DeliveryLease:
    token: str
    renew: Callable[[], Awaitable[None]]
    lost: bool = False
    task_id: str = ""
    work_id: str = ""

    async def ensure_current(self) -> None:
        if self.lost:
            raise DeliveryLeaseLost("queue delivery lease lost")
        try:
            await self.renew()
        except Exception as exc:
            self.lost = True
            raise DeliveryLeaseLost("queue delivery renewal failed") from exc


_current_delivery: ContextVar[DeliveryLease | None] = ContextVar(
    "openviking_queue_delivery", default=None
)


def get_delivery_lease() -> DeliveryLease | None:
    return _current_delivery.get()


def delivery_generation(task_id: str, work_id: str) -> int | None:
    """Fence only this delivery's Work; child Work has its own consumer."""
    lease = get_delivery_lease()
    if lease is None or (lease.task_id, lease.work_id) != (task_id, work_id):
        return None
    if lease.lost:
        raise DeliveryLeaseLost("queue delivery lease lost")
    generation = int(lease.token)
    if not 0 < generation < 2**63:
        raise ValueError("invalid queue delivery generation")
    return generation


async def run_with_delivery_lease(
    lease: DeliveryLease, handler: Callable[[], Awaitable[T]], interval: float = 10.0
) -> T:
    """Cancel processing on lost ownership; always join renewal and handler tasks."""
    context_token = _current_delivery.set(lease)
    tasks: list[asyncio.Task] = []

    async def renew() -> None:
        while True:
            await asyncio.sleep(interval)
            await lease.ensure_current()

    try:
        await lease.ensure_current()
        processing = asyncio.create_task(handler())
        renewing = asyncio.create_task(renew())
        tasks = [processing, renewing]
        done, _ = await asyncio.wait(tasks, return_when=asyncio.FIRST_COMPLETED)
        if renewing in done:
            await renewing
        result = await processing
        await lease.ensure_current()
        return result
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)
        _current_delivery.reset(context_token)
