# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Shutdown keeps pending deliveries and shares one deadline across queues."""

import asyncio
import threading
import time

import pytest

from openviking.storage.queuefs.process_result import ProcessResult
from openviking.storage.queuefs.queue_manager import QueueManager


@pytest.mark.asyncio
@pytest.mark.parametrize("finish", [False, True])
@pytest.mark.parametrize("late_handler", [False, True])
async def test_shutdown_preserves_unclaimed_work_and_waits_for_handler_exit(finish, late_handler):
    manager = QueueManager(agfs=object(), drain_timeout_seconds=0.05)
    manager._poll_interval = 0.001
    started, release = asyncio.Event(), asyncio.Event()
    stop = threading.Event()
    events = []

    class Queue:
        name = "test"
        handler_ready = not late_handler
        pending = [{"id": "active"}, {"id": "unclaimed"}]

        def has_dequeue_handler(self):
            return self.handler_ready

        async def dequeue_raw(self):
            return self.pending.pop(0) if self.pending else None

        async def process_dequeued(self, message):
            started.set()
            try:
                await release.wait()
                events.append("processed")
                return ProcessResult.success()
            except asyncio.CancelledError:
                events.append("cancelled")
                raise
            finally:
                await asyncio.sleep(0.01)
                events.append("handler-exited")

        async def settle_dequeued(self, message, result):
            events.append("settled")

    queue = Queue()
    worker = asyncio.create_task(manager._worker_async_concurrent(queue, stop, 1))
    try:
        if late_handler:
            await asyncio.sleep(0.01)
            assert len(queue.pending) == 2
            queue.handler_ready = True
        await asyncio.wait_for(started.wait(), 1)
        stop.set()
        if finish:
            release.set()
        await asyncio.wait_for(worker, 1)
        assert queue.pending == [{"id": "unclaimed"}]
        assert events == (
            ["processed", "handler-exited", "settled"]
            if finish
            else ["cancelled", "handler-exited"]
        )
    finally:
        stop.set()
        release.set()
        await asyncio.gather(worker, return_exceptions=True)


async def test_worker_observing_stop_late_does_not_restart_drain_budget():
    manager = QueueManager(object(), drain_timeout_seconds=60)
    manager._shutdown_deadline = time.monotonic() - 1
    manager._poll_interval = 0.001
    stop = threading.Event()
    cancelled = asyncio.Event()

    class Queue:
        name = "late"

        def has_dequeue_handler(self):
            return True

        async def dequeue_raw(self):
            return {"id": "active"}

        async def process_dequeued(self, data):
            stop.set()
            try:
                await asyncio.Event().wait()
            finally:
                cancelled.set()

    await asyncio.wait_for(manager._worker_async_concurrent(Queue(), stop, 1), 1)
    assert cancelled.is_set()
