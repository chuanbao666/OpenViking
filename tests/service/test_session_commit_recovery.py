# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Session publication survives process interruption and unknown enqueue replies."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from openviking.message import TextPart
from openviking.service.session_commit_recovery import PUBLICATION_KEY, SessionCommitRecovery
from openviking.service.task_domain import TaskStatus, WorkState
from openviking.service.task_store import PersistentTaskStore
from openviking.service.task_store_sqlite import SQLiteTaskWorkStore
from openviking.service.task_tracker import TaskTracker
from openviking.session.session import Session
from openviking.storage.viking_fs import VikingFS
from openviking.utils.agfs_utils import RagfsBindingConfig, create_agfs_client
from openviking_cli.utils.config.agfs_config import AGFSConfig
from tests.test_task_tracker import _FakeAgfs


class ProcessStopped(BaseException):
    pass


@pytest.mark.asyncio
@pytest.mark.parametrize("stage", ["before_root", "after_root", "before_ready", "enqueue_reply"])
@pytest.mark.parametrize("provider", ["sqlite", "file"])
async def test_durable_intent_repaired_without_resubmitting_messages(
    tmp_path, monkeypatch, stage, provider
):
    agfs = create_agfs_client(
        RagfsBindingConfig(agfs=AGFSConfig(path=str(tmp_path / "data"), backend="local"))
    )
    storage = VikingFS(agfs=agfs)
    path = str(tmp_path / "tasks.db")
    task_files = _FakeAgfs()

    async def open_store():
        if provider == "file":
            return PersistentTaskStore(task_files)
        store = SQLiteTaskWorkStore(params={"path": path})
        await store.load()
        return store

    store = await open_store()
    tracker = TaskTracker(store)
    monkeypatch.setattr("openviking.service.task_tracker.get_task_tracker", lambda: tracker)
    monkeypatch.setattr("openviking.session.session._enabled_memory_types", lambda: set())
    queued = []

    async def enqueue(_queue, payload, **kwargs):
        queued.append((dict(payload), kwargs))
        await tracker.register_work(
            payload["task_id"],
            payload["_task_work_id"],
            _queue,
            account_id=payload["account_id"],
            user_id=payload["user_id"],
        )
        if stage == "enqueue_reply" and len(queued) == 1:
            raise RuntimeError("Redis reply lost after publish")
        return payload["_queue_message_id"]

    monkeypatch.setattr(
        "openviking.storage.queuefs.get_queue_manager",
        lambda: SimpleNamespace(enqueue=enqueue),
    )
    session = Session(viking_fs=storage, session_id="session")
    await session.ensure_exists()
    first = await session.add_message_async("user", [TextPart("archive this")])
    retained = await session.add_message_async("assistant", [TextPart("retain this")])
    try:
        with monkeypatch.context() as patch:
            if stage in ("before_root", "after_root"):
                write = session._write_to_agfs_async

                async def interrupt(*args, **kwargs):
                    if stage == "after_root":
                        await write(*args, **kwargs)
                    raise ProcessStopped()

                patch.setattr(session, "_write_to_agfs_async", interrupt)
            elif stage == "before_ready":
                patch.setattr(session, "_save_meta", AsyncMock(side_effect=ProcessStopped()))
            with pytest.raises(ProcessStopped if stage != "enqueue_reply" else Exception):
                await session.commit_async(
                    keep_recent_count=1,
                    enable_working_memory=False,
                    memory_policy={"self": {"enabled": False}, "peer": {"enabled": False}},
                )

        # 用新 Store/Tracker 读取持久记录，不允许靠施压端的内存补投。
        await tracker.close()
        store = await open_store()
        tracker = TaskTracker(store)
        tasks = await tracker.list_tasks(
            task_type="session_commit", limit=None,
            account_id=session.ctx.account_id, user_id=session.ctx.user.user_id,
        )
        assert len(tasks) == 1
        task = tasks[0]
        auth = await tracker.get_task_auth(
            task.task_id, account_id=task.account_id, user_id=task.user_id
        )
        payload = auth[PUBLICATION_KEY]
        owner = {"account_id": task.account_id, "user_id": task.user_id}
        assert task.status in (TaskStatus.PENDING, TaskStatus.RUNNING)
        await tracker.close()
        tracker = TaskTracker(await open_store())
        # 中断后新增的消息同样必须保留。
        live = Session(viking_fs=storage, session_id="session")
        await live.load()
        tail = await live.add_message_async("user", [TextPart("new tail")])
        service = SimpleNamespace(
            viking_fs=storage,
            session=lambda ctx, sid: Session(viking_fs=storage, ctx=ctx, session_id=sid),
        )
        repair = SessionCommitRecovery(service)
        await repair.recover(warm_file_store=True)
        await repair.recover()
        fresh = Session(viking_fs=storage, session_id="session")
        await fresh.load()
        assert [m.id for m in fresh.messages] == [retained.id, tail.id]
        archived = await fresh._archives.read_messages(payload["archive_uri"])
        assert [m.id for m in archived] == [first.id]
        assert (
            await tracker.get_work_state(task.task_id, payload["_task_work_id"], **owner)
            is WorkState.PENDING
        )
        assert await tracker.is_enqueue_complete(task.task_id, payload["_task_work_id"], **owner)
        assert len(queued) == (2 if stage == "enqueue_reply" else 1)
        assert queued[-1][0]["task_id"] == task.task_id
        assert queued[-1][0]["_queue_message_id"] == payload["_queue_message_id"]
        marker = json.loads(
            await storage.read_file(f"{payload['archive_uri']}/.meta.json", ctx=fresh.ctx)
        )
        assert marker["phase1"]["status"] == "ready"
    finally:
        await tracker.close()
        agfs.close()
