# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Work claims and outcomes across the native Store providers."""

import sqlite3
from unittest.mock import AsyncMock

import pytest

from openviking.service.task_domain import TaskRecord, WorkRecord, WorkState
from openviking.service.task_store import StoreOperationCode
from openviking.service.task_store_sqlite import SQLiteTaskWorkStore
from openviking.service.task_tracker import TaskTracker
from openviking.storage.queuefs.delivery_lease import (
    DeliveryLease,
    DeliveryLeaseLost,
    run_with_delivery_lease,
)
from tests.service.test_task_work_contract import OWNER
from tests.service.test_task_work_contract import task_stores as task_stores


async def prepare(store):
    await store.create(TaskRecord(task_id="task", task_type="add_resource", **OWNER))
    await store.add_work(
        WorkRecord(task_id="task", work_id="work", queue_name="Jobs", **OWNER), **OWNER
    )


def lease(generation=None):
    return DeliveryLease(
        "opaque-receipt", AsyncMock(), task_id="task", work_id="work", generation=generation
    )


async def test_new_claim_rejects_every_stale_work_and_task_outcome(task_stores):
    first, second = task_stores
    await prepare(first)
    one = await first.start_work("task", "work", expected_generation=0, **OWNER)
    two = await second.start_work("task", "work", expected_generation=1, **OWNER)
    assert (one.delivery_generation, two.delivery_generation) == (1, 2)

    actions = [
        lambda: first.finish_work(
            "task",
            "work",
            WorkState.FAILED,
            error="stale",
            errors=None,
            context_count_delta=1,
            **OWNER,
        ),
        lambda: first.requeue_work("task", "work", delta=1, **OWNER),
        lambda: first.record_work_error("task", "work", "stale", **OWNER),
        lambda: first.settle_work("task", "work", **OWNER),
        lambda: first.discard_work("task", "work", **OWNER),
        lambda: first.record_outcome(
            "task", result={"stale": True}, error=None, resource_id=None, cancelled=False, **OWNER
        ),
    ]
    for action in actions:
        with pytest.raises(DeliveryLeaseLost):
            await run_with_delivery_lease(lease(1), action)
    with pytest.raises(DeliveryLeaseLost):
        await first.start_work("task", "work", **OWNER)
    with pytest.raises(DeliveryLeaseLost):
        await first.settle_work("task", "work", **OWNER)
    work = await second.get_work("task", "work", **OWNER)
    assert work.delivery_generation == 2
    assert work.state is WorkState.RUNNING
    assert work.error is None and work.context_count == 0

    async def finish():
        return await second.finish_work(
            "task", "work", WorkState.DONE, error=None, errors=None, context_count_delta=1, **OWNER
        )

    assert (await run_with_delivery_lease(lease(2), finish)).is_applied


async def test_compare_and_swap_rejects_delayed_claim_without_restarting_work(task_stores):
    first, second = task_stores
    await prepare(first)
    assert (await second.start_work("task", "work", expected_generation=0, **OWNER)).is_applied
    rejected = await first.start_work("task", "work", expected_generation=0, **OWNER)
    assert rejected.code is StoreOperationCode.DELIVERY_CONFLICT
    assert (await second.get_work("task", "work", **OWNER)).delivery_generation == 1
    tracker = TaskTracker(first)
    current = lease()
    claimed = await run_with_delivery_lease(
        current, lambda: tracker.start_work("task", "work", **OWNER)
    )
    assert claimed.delivery_generation == current.generation == 2


async def test_committed_claim_with_lost_response_does_not_admit_handler(task_stores, monkeypatch):
    first, second = task_stores
    await prepare(first)
    original = first.start_work

    async def lost_response(*args, **kwargs):
        await original(*args, **kwargs)
        raise OSError("claim response lost")

    old = lease()
    with monkeypatch.context() as patch:
        patch.setattr(first, "start_work", lost_response)
        tracker = TaskTracker(first)
        with pytest.raises(OSError, match="response lost"):
            await run_with_delivery_lease(old, lambda: tracker.start_work("task", "work", **OWNER))
    assert old.generation is None
    assert (await second.get_work("task", "work", **OWNER)).delivery_generation == 1
    tracker = TaskTracker(second)
    new = lease()
    assert (
        await run_with_delivery_lease(new, lambda: tracker.start_work("task", "work", **OWNER))
    ).delivery_generation == 2


async def test_cancelled_task_can_transfer_cleanup_ownership_without_business_restart(task_stores):
    first, second = task_stores
    await prepare(first)
    await first.start_work("task", "work", expected_generation=0, **OWNER)
    await first.request_cancellation(
        "task", cancellable_types={"add_resource"}, allow_terminal=False, **OWNER
    )
    result = await second.start_work("task", "work", expected_generation=1, **OWNER)
    assert result.code is StoreOperationCode.ALREADY_CANCELLED
    assert result.delivery_generation == 2
    assert (await second.get_work("task", "work", **OWNER)).state is WorkState.RUNNING
    await run_with_delivery_lease(
        lease(2),
        lambda: second.finish_work(
            "task",
            "work",
            WorkState.CANCELLED,
            error=None,
            errors=None,
            context_count_delta=0,
            **OWNER,
        ),
    )


async def test_sqlite_migrates_version_one_with_database_default(tmp_path):
    path = tmp_path / "tasks.db"
    store = SQLiteTaskWorkStore(params={"path": str(path)})
    await store.load()
    await prepare(store)
    await store.close()
    with sqlite3.connect(path) as connection:
        connection.execute("ALTER TABLE ov_tasks_works DROP COLUMN delivery_generation")
        connection.execute("PRAGMA user_version=1")
    migrated = SQLiteTaskWorkStore(params={"path": str(path)})
    try:
        await migrated.load()
        assert (await migrated.get_work("task", "work", **OWNER)).delivery_generation == 0
        with sqlite3.connect(path) as connection:
            column = next(
                row
                for row in connection.execute("PRAGMA table_info(ov_tasks_works)")
                if row[1] == "delivery_generation"
            )
            assert column[3:5] == (1, "0")
            assert connection.execute("PRAGMA user_version").fetchone()[0] == 2
    finally:
        await migrated.close()
