from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from openviking.server.identity import RequestContext, Role
from openviking.storage.acl import AclLevel, AclManager, DirectAcl
from openviking.storage.vector_ids import vector_record_id
from openviking_cli.session.user_id import UserIdentifier


@pytest.mark.parametrize(
    "record",
    [
        {},
        {"acl_direct_grants": ["none"]},
        {"acl_direct_grants": ("", "")},
    ],
)
def test_context_fields_roundtrip_empty_grants(record):
    acl = DirectAcl.from_context_fields(record, "acl_direct")

    assert acl.empty
    assert acl.context_fields("acl_direct") == {"acl_direct_grants": ["none"]}


@pytest.mark.parametrize("prefix", ["acl_direct", "acl_inherited"])
@pytest.mark.parametrize(
    "raw_grants",
    [
        ["3:user:alice", "1:group:readers"],
        ("", "3:user:alice", "1:group:readers", ""),
    ],
)
def test_context_fields_preserve_valid_grants(prefix, raw_grants):
    acl = DirectAcl.from_context_fields(
        {f"{prefix}_grants": raw_grants},
        prefix,
    )

    assert {(entry.principal, entry.level) for entry in acl.entries} == {
        ("user:alice", AclLevel.WRITE),
        ("group:readers", AclLevel.READ),
    }
    assert set(acl.context_fields(prefix)[f"{prefix}_grants"]) == {
        "3:user:alice",
        "1:group:readers",
    }


@pytest.mark.parametrize(
    "raw_grants",
    [
        [" "],
        ["", 1],
        ["", "none"],
        ["none", "3:user:alice"],
    ],
)
def test_context_fields_reject_invalid_grants(raw_grants):
    with pytest.raises(RuntimeError, match="Invalid ACL grant token"):
        DirectAcl.from_context_fields(
            {"acl_direct_grants": raw_grants},
            "acl_direct",
        )


def test_context_fields_reject_nonlist_grants():
    with pytest.raises(RuntimeError, match="expected a list"):
        DirectAcl.from_context_fields(
            {"acl_direct_grants": "none"},
            "acl_direct",
        )


@pytest.mark.asyncio
async def test_acl_materialization_reads_current_record_after_stale_index():
    uri = "viking://resources/parent"
    stale = {"id": "parent-id", "uri": uri, "acl_mode": "inherit",
             "acl_direct_grants": ["none"], "acl_inherited_grants": ["7:user:*"]}
    current = {**stale, "acl_mode": "restricted", "acl_direct_grants": ["7:user:alice"],
               "acl_inherited_grants": ["none"]}
    store = SimpleNamespace(
        scroll=AsyncMock(return_value=([stale], None)),
        get_strict=AsyncMock(return_value=[current]),
    )
    ctx = RequestContext(user=UserIdentifier("test", "alice"), role=Role.USER)
    records = await AclManager(store).materialize_context_records([{"uri": uri}], ctx)

    assert records[0]["acl_mode"] == "restricted"
    assert records[0]["acl_direct_grants"] == ["7:user:alice"]
    assert records[0]["acl_inherited_grants"] == ["none"]
    store.get_strict.assert_awaited_once()
    args, kwargs = store.get_strict.call_args
    assert args[0] == [vector_record_id(ctx.account_id, uri, level) for level in (0, 1, 2)]
    assert kwargs["ctx"].bypass_acl
    store.scroll.assert_not_awaited()


@pytest.mark.asyncio
async def test_acl_parent_is_visible_before_search_index_refresh():
    parent = "viking://resources/parent"
    child = parent + "/child.md"
    current = {
        "id": vector_record_id("test", parent, 0),
        "uri": parent,
        "acl_mode": "restricted",
        "acl_direct_grants": ["7:user:alice", "1:user:bob"],
        "acl_inherited_grants": ["7:user:*"],
    }

    async def primary_records(ids, *, ctx):
        return [current] if current["id"] in ids else []

    store = SimpleNamespace(
        scroll=AsyncMock(return_value=([], None)),
        get_strict=AsyncMock(side_effect=primary_records),
    )
    ctx = RequestContext(user=UserIdentifier("test", "alice"), role=Role.USER)
    effective = await AclManager(store).resolve(child, ctx)
    assert {(entry.principal, entry.level) for entry in effective.inherited.entries} == {
        ("user:alice", AclLevel.MANAGE), ("user:bob", AclLevel.READ)
    }
    store.scroll.assert_not_awaited()
