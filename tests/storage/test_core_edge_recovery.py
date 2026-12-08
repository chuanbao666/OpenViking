"""Regressions for stale indexes, deleted subtrees and transport errors."""

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from openviking.server import temp_upload_store
from openviking.server.config import ServerConfig
from openviking.server.identity import RequestContext, Role
from openviking.service.external_task_service import ExternalTaskService
from openviking.service.task_domain import TaskRecord, TaskStatus
from openviking.storage.acl import AclLevel, AclManager
from openviking.storage.vector_ids import vector_record_id
from openviking.storage.vectordb.collection.vikingdb_collection import VikingDBException
from openviking.storage.vectordb_adapters.vikingdb_private_adapter import (
    VikingDBPrivateCollectionAdapter,
)
from openviking.storage.viking_fs import VikingFS
from openviking_cli.exceptions import InvalidArgumentError, NotFoundError, PermissionDeniedError
from openviking_cli.session.user_id import UserIdentifier


@pytest.mark.asyncio
async def test_acl_uses_primary_records_even_before_index_refresh():
    parent = "viking://resources/parent"
    ctx = RequestContext(user=UserIdentifier("test", "alice"), role=Role.USER)
    current = {
        "id": vector_record_id("test", parent, 0),
        "uri": parent,
        "acl_mode": "restricted",
        "acl_direct_grants": ["7:user:alice", "1:user:bob"],
        "acl_inherited_grants": ["none"],
    }

    async def primary_records(ids, *, ctx):
        assert ctx.bypass_acl
        return [current] if current["id"] in ids else []

    store = SimpleNamespace(
        scroll=AsyncMock(return_value=([], None)),
        get_strict=AsyncMock(side_effect=primary_records),
    )
    manager = AclManager(store)
    effective = await manager.resolve(parent + "/child.md", ctx)
    assert {(e.principal, e.level) for e in effective.inherited.entries} == {
        ("user:alice", AclLevel.MANAGE),
        ("user:bob", AclLevel.READ),
    }
    records = await manager._subtree_records(parent, ctx)
    assert records == [current]


@pytest.mark.asyncio
@pytest.mark.parametrize("at", ["child", "root", "later_page"])
@pytest.mark.parametrize("error_type", [NotFoundError, PermissionDeniedError])
async def test_grep_skips_only_inaccessible_first_child_page(monkeypatch, at, error_type):
    fs = VikingFS(agfs=SimpleNamespace())
    root = "viking://resources"
    error = error_type("disappeared")

    async def ls(uri, node_limit, offset, ctx=None):
        if at == "root" or (uri != root and (at == "child" or offset)):
            raise error
        if uri == root:
            return [{"name": "child", "isDir": True}, {"name": "keep.md", "isDir": False}]
        return [{"name": f"{i}.md", "isDir": False} for i in range(node_limit)]

    monkeypatch.setattr(fs, "stat", AsyncMock(return_value={"isDir": True}))
    monkeypatch.setattr(fs, "ls", ls)
    if at == "child":
        assert await fs._collect_grep_files(root, excluded_prefix=None, level_limit=10) == [
            root + "/keep.md"
        ]
    else:
        with pytest.raises(error_type):
            await fs._collect_grep_files(root, excluded_prefix=None, level_limit=10)


@pytest.mark.asyncio
@pytest.mark.parametrize("mode", ["local", "shared"])
async def test_empty_upload_rejected_and_temporary_file_removed(tmp_path, monkeypatch, mode):
    config = SimpleNamespace(storage=SimpleNamespace(get_upload_temp_dir=lambda: tmp_path))
    monkeypatch.setattr(temp_upload_store, "get_openviking_config", lambda: config)
    monkeypatch.setattr(
        temp_upload_store, "_create_temp_file", lambda **kwargs: str(tmp_path / "empty.tmp")
    )
    upload = SimpleNamespace(filename="empty.txt", read=AsyncMock(return_value=b""))
    store = temp_upload_store.TempUploadStore(ServerConfig())
    with pytest.raises(InvalidArgumentError, match="must not be empty"):
        await store.save_upload(upload, mode, object())
    assert list(tmp_path.iterdir()) == []


@pytest.mark.parametrize("status", [404, 403, 503])
def test_private_collection_metadata_preserves_error_status(monkeypatch, status):
    adapter = VikingDBPrivateCollectionAdapter(
        host="http://vikingdb.example.com",
        headers={},
        project_name="default",
        collection_name="context",
        index_name="default",
    )
    error = {"ResponseMetadata": {"Error": {"Code": "AccessDenied", "Message": "denied"}}}
    response = SimpleNamespace(status_code=status, text=json.dumps(error), json=lambda: error)
    monkeypatch.setattr(
        adapter, "_client", lambda: SimpleNamespace(do_req=lambda *args, **kwargs: response)
    )
    if status == 404:
        assert adapter._fetch_collection_meta() is None
    else:
        with pytest.raises(VikingDBException) as exc:
            adapter._fetch_collection_meta()
        assert exc.value.status_code == status
        assert exc.value.code == "AccessDenied"
        assert exc.value.retryable is (status >= 500)


@pytest.mark.asyncio
async def test_restore_claim_does_not_decrypt_unrelated_credentials(monkeypatch):
    service = ExternalTaskService()
    service.register(SimpleNamespace(task_type="compile", serialization_key=lambda p: p["to"]))
    task = TaskRecord(
        task_id="old-task",
        task_type="compile",
        account_id="acme",
        user_id="alice",
        status=TaskStatus.RUNNING,
        stage="queued",
        meta={"request": {"to": "viking://resources/target"}},
    )
    auth = {
        "compile_execution": {"phase": "prepared"},
        "openviking_connection": {"provider": "encrypted_external_task", "ciphertext": "broken"},
    }
    tracker = SimpleNamespace(get_task_auth=AsyncMock(return_value=auth))
    monkeypatch.setattr(
        "openviking.service.external_task_service.get_task_tracker", lambda: tracker
    )
    service._task_auth = AsyncMock(side_effect=AssertionError("must not decrypt during recovery"))
    await service.restore_tasks([task])
    assert service._owners == {("acme", "compile", "viking://resources/target"): {"old-task"}}
    service._task_auth.assert_not_awaited()
