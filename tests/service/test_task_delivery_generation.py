# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""New consumer ownership survives stale SQL/file-store callbacks."""

import sqlite3
from unittest.mock import AsyncMock

import pytest

from openviking.service.task_domain import TaskRecord, WorkRecord, WorkState
from openviking.service.task_store import PersistentTaskStore, StoreOperationCode
from openviking.service.task_store_sqlite import SQLiteTaskWorkStore
from openviking.service.task_tracker import TaskTracker
from openviking.storage.queuefs.delivery_lease import (
    DeliveryLease,
    DeliveryLeaseLost,
    run_with_delivery_lease,
)
from tests.test_task_tracker import _FakeAgfs

OWNER = {"account_id": "account", "user_id": "user"}


@pytest.mark.asyncio
async def test_sqlite_v1_upgrade_preserves_existing_task_and_work(tmp_path):
    path = tmp_path / "tasks.db"
    store = SQLiteTaskWorkStore(params={"path": str(path)})
    await store.load()
    await store.create(TaskRecord(task_id="existing", task_type="test", **OWNER))
    await store.add_work(
        WorkRecord(task_id="existing", work_id="work", queue_name="jobs", **OWNER), **OWNER
    )
    await store.close()
    # 还原真实旧表结构，验证加列与版本更新在同一事务内保留业务记录。
    with sqlite3.connect(path) as connection:
        connection.execute("ALTER TABLE ov_tasks_works DROP COLUMN delivery_generation")
        connection.execute("PRAGMA user_version=1")
    restored = SQLiteTaskWorkStore(params={"path": str(path)})
    await restored.load()
    try:
        work = await restored.get_work("existing", "work", **OWNER)
        assert work.state is WorkState.PENDING
        assert work.delivery_generation == 0
        with sqlite3.connect(path) as connection:
            assert connection.execute("PRAGMA user_version").fetchone()[0] == 2
            assert connection.execute("SELECT COUNT(*) FROM ov_tasks").fetchone()[0] == 1
    finally:
        await restored.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["sqlite", "file"])
@pytest.mark.parametrize(
    "stale_action", ["finish", "requeue", "error", "settle", "start", "outcome"]
)
async def test_stale_delivery_cannot_mutate_reclaimed_work(tmp_path, provider, stale_action):
    if provider == "sqlite":
        store = SQLiteTaskWorkStore(params={"path": str(tmp_path / "tasks.db")})
    else:
        store = PersistentTaskStore(_FakeAgfs())
    if provider == "sqlite":
        await store.load()
    try:
        await store.create(TaskRecord(task_id="task", task_type="test", **OWNER))
        await store.add_work(
            WorkRecord(task_id="task", work_id="work", queue_name="jobs", **OWNER), **OWNER
        )

        async def start():
            assert (await store.start_work("task", "work", **OWNER)).is_applied

        async def invoke(token, action):
            return await run_with_delivery_lease(
                DeliveryLease(token, AsyncMock(), task_id="task", work_id="work"), action
            )

        await invoke("1", start)
        await invoke("2", start)

        async def stale():
            if stale_action == "finish":
                await store.finish_work(
                    "task",
                    "work",
                    WorkState.DONE,
                    error=None,
                    errors=None,
                    context_count_delta=0,
                    **OWNER,
                )
            elif stale_action == "requeue":
                await store.requeue_work("task", "work", delta=1, **OWNER)
            elif stale_action == "error":
                await store.record_work_error("task", "work", "stale error", **OWNER)
            elif stale_action == "settle":
                await store.settle_work("task", "work", **OWNER)
            elif stale_action == "outcome":
                await store.record_outcome(
                    "task",
                    result={"stale": True},
                    error="stale outcome",
                    resource_id=None,
                    cancelled=False,
                    **OWNER,
                )
            else:
                await store.start_work("task", "work", **OWNER)

        with pytest.raises(DeliveryLeaseLost):
            await invoke("1", stale)
        work = await store.get_work("task", "work", **OWNER)
        assert work.state is WorkState.RUNNING
        assert work.delivery_generation == 2
        assert work.error is None

        async def finish():
            return await store.finish_work(
                "task",
                "work",
                WorkState.DONE,
                error=None,
                errors=None,
                context_count_delta=0,
                **OWNER,
            )

        assert (await invoke("2", finish)).is_applied
    finally:
        if provider == "sqlite":
            await store.close()


@pytest.mark.asyncio
@pytest.mark.parametrize("provider", ["sqlite", "file"])
@pytest.mark.parametrize("outcome", ["pending_cancel", "running_cancel", "done"])
async def test_rejected_delivery_claims_cleanup_generation(tmp_path, provider, outcome):
    store = (
        SQLiteTaskWorkStore(params={"path": str(tmp_path / "tasks.db")})
        if provider == "sqlite"
        else PersistentTaskStore(_FakeAgfs())
    )
    if provider == "sqlite":
        await store.load()
    tracker = TaskTracker(store)

    async def invoke(token, action):
        return await run_with_delivery_lease(
            DeliveryLease(token, AsyncMock(), task_id="task", work_id="work"), action
        )

    try:
        await tracker.create("add_resource", task_id="task", **OWNER)
        await tracker.register_work("task", "work", "jobs", **OWNER)
        if outcome != "pending_cancel":
            await invoke("1", lambda: tracker.start_work("task", "work", **OWNER))
        if outcome == "done":
            await tracker.complete("task", {"done": True}, **OWNER)
            await invoke("1", lambda: tracker.mark_work_done("task", "work", **OWNER))
        else:
            await tracker.cancel("task", **OWNER)

        async def cleanup():
            result = await tracker.start_work("task", "work", **OWNER)
            assert result.code is (
                StoreOperationCode.ALREADY_TERMINAL
                if outcome == "done"
                else StoreOperationCode.ALREADY_CANCELLED
            )
            if outcome == "done":
                await tracker.settle_work("task", "work", **OWNER)
            else:
                await tracker.mark_work_done("task", "work", **OWNER)

        await invoke("2", cleanup)
        work = await store.get_work("task", "work", **OWNER)
        assert work.delivery_generation == 2
        assert work.state is (WorkState.DONE if outcome == "done" else WorkState.CANCELLED)
        with pytest.raises(DeliveryLeaseLost):
            await invoke("1", lambda: tracker.start_work("task", "work", **OWNER))
    finally:
        if provider == "sqlite":
            await store.close()
