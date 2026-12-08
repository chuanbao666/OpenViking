# Copyright (c) 2026 Beijing Volcano Engine Technology Co., Ltd.
# SPDX-License-Identifier: AGPL-3.0
"""Execute the production QueueFS Lua against Redis-compatible storage."""

import json
import re
from pathlib import Path

import fakeredis
import pytest

PROTOCOL = (
    Path(__file__).parents[2] / "crates/ragfs/src/plugins/queuefs/cache_protocol.rs"
).read_text()
PREAMBLE = PROTOCOL.split('r#"')[1].split('"#,')[0]


@pytest.fixture
def queue():
    redis = fakeredis.FakeRedis()
    prefix = "{receipt-test}:ov:queue:jobs"
    keys = [f"{prefix}:{suffix}" for suffix in (
        "meta", "pending", "processing", "message_group", "group_active",
        "group_owner", "group_inflight", "delivery_owner", "ready_free",
    )] + ["{receipt-test}:ov:queue:names", f"{prefix}:delivery_lease"]

    def run(name, *args):
        match = re.search(
            rf'const {name}_SCRIPT: &str = queue_script!\(\s*r#"(.*?)"#\s*\);',
            PROTOCOL, re.S,
        )
        assert match, name
        return redis.eval(PREAMBLE + match[1], len(keys), *keys, *args)

    run("CREATE_QUEUE", "jobs", "1")
    return redis, prefix, run


@pytest.mark.parametrize("group", ["p", "s:61", "g:61"])
def test_expired_delivery_rejects_all_old_receipts_and_preserves_followers(queue, group):
    redis, prefix, run = queue
    for name in ("first", "later"):
        assert run("ENQUEUE", "jobs", name, "payload", "1", group) == 1
    old = run("DEQUEUE", prefix + ":msg:", "node", "123", "old", "30")
    assert old[0] == b"first"
    # The processing score remains the claim time, independently of renewal.
    assert run("RENEW", "first", "node", "old", "30") == 1
    assert redis.zscore(prefix + ":processing", "first") == 123
    redis.hset(prefix + ":delivery_lease", "first", json.dumps(
        {"token": "old", "expires_at": 0}
    ))
    for operation in ("ACK", "RETRY", "RENEW"):
        assert run(operation, "first", "node", "old", "30") == -1
    # Owner heartbeat survives, so this specifically exercises per-delivery expiry.
    redis.set("{receipt-test}:ov:queue:instance:node:alive", "1")
    assert run("RECOVER_STALE", "{receipt-test}:ov:queue:instance:") == 1
    new = run("DEQUEUE", prefix + ":msg:", "new-node", "456", "new", "30")
    # Plain/node groups append recovered delivery; serial groups keep it first.
    if new[0] == b"later":
        assert run("ACK", "later", "new-node", "new") == 1
        new = run("DEQUEUE", prefix + ":msg:", "new-node", "456", "new", "30")
    assert new[0] == b"first"
    for operation in ("ACK", "RETRY", "RENEW"):
        assert run(operation, "first", "node", "old", "30") == -1
    assert run("ACK", "first", "wrong-node", "new") == -1
    assert run("ACK", "first", "new-node", "") == -1
    assert run("ACK", "first", "new-node", "new") == 1
    assert redis.hget(prefix + ":delivery_lease", "first") is None


def test_missing_receipt_legacy_processing_waits_for_dead_owner(queue):
    redis, prefix, run = queue
    run("ENQUEUE", "jobs", "legacy", "payload", "1", "p")
    run("DEQUEUE", prefix + ":msg:", "node", "123", "opaque", "30")
    redis.hdel(prefix + ":delivery_lease", "legacy")
    heartbeat = "{receipt-test}:ov:queue:instance:node:alive"
    redis.set(heartbeat, "1")
    assert run("RECOVER_STALE", "{receipt-test}:ov:queue:instance:") == 0
    assert run("ACK", "legacy", "node", "") == -1
    redis.delete(heartbeat)
    assert run("RECOVER_STALE", "{receipt-test}:ov:queue:instance:") == 1


def test_lost_dequeue_response_recovers_same_message_id(queue):
    redis, prefix, run = queue
    run("ENQUEUE", "jobs", "stable", "payload", "1", "p")
    run("DEQUEUE", prefix + ":msg:", "gone", "123", "lost-response", "30")
    assert run("RECOVER_STALE", "{receipt-test}:ov:queue:instance:") == 1
    message = run("DEQUEUE", prefix + ":msg:", "survivor", "456", "receipt", "30")
    assert message == [b"stable", b"payload", b"receipt"]
