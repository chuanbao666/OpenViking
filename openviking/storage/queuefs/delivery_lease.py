# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Renew the current delivery and stop processing when ownership is lost."""

import asyncio
from contextvars import ContextVar
from dataclasses import dataclass
from typing import Awaitable, Callable, TypeVar

T = TypeVar("T")


class DeliveryLeaseLost(RuntimeError):
    """An expired or reassigned delivery must stop issuing side effects."""


@dataclass
class DeliveryLease:
    token: str
    renew: Callable[[], Awaitable[None]]
    lost: bool = False
    task_id: str = ""
    work_id: str = ""
    generation: int | None = None

    async def ensure_current(self) -> None:
        if self.lost:
            raise DeliveryLeaseLost("queue delivery lease lost")
        try:
            # A stalled transport cannot keep an expired handler running forever.
            await asyncio.wait_for(self.renew(), timeout=10.0)
        except Exception as exc:
            self.lost = True
            raise DeliveryLeaseLost("queue delivery renewal failed") from exc


_current_delivery: ContextVar[DeliveryLease | None] = ContextVar(
    "openviking_queue_delivery", default=None
)


def get_delivery_lease() -> DeliveryLease | None:
    return _current_delivery.get()


def delivery_generation(task_id: str, work_id: str) -> int | None:
    """SQL assigns the generation; the independent Redis token is never parsed."""
    lease = get_delivery_lease()
    if lease is None or (lease.task_id, lease.work_id) != (task_id, work_id):
        return None
    if lease.lost or lease.generation is None:
        raise DeliveryLeaseLost("Work delivery has no current claim")
    return lease.generation


def check_delivery_generation(work, task_id: str, work_id: str) -> None:
    generation = delivery_generation(task_id, work_id)
    if work is None:
        if generation is not None:
            raise DeliveryLeaseLost("Work delivery has no owning record")
        return
    current = work.delivery_generation
    if (generation is not None and current != generation) or (generation is None and current != 0):
        raise DeliveryLeaseLost("Work has been reassigned or requires an owned delivery")


async def run_with_delivery_lease(
    lease: DeliveryLease, handler: Callable[[], Awaitable[T]], interval: float = 10.0
) -> T:
    """Join both tasks on every exit; cancellation leaves the message recoverable."""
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
