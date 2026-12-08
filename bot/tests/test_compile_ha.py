"""Compile recovery contracts on the existing shared JSON record format."""

import asyncio
import multiprocessing
from pathlib import Path

from vikingbot.compile.models import CompileTask, SanitizedCompileRequest, utc_now
from vikingbot.compile.store import CompileTaskStore


def compile_task(task_id="cmp_ha", status="running"):
    return CompileTask(
        task_id=task_id,
        principal_scope="principal",
        sanitized_request=SanitizedCompileRequest(
            **{
                "from": ["viking://resources/input"],
                "to": "viking://resources/output",
                "skill": "viking://agent/skills/wiki",
                "instruction": "Frozen input",
            }
        ),
        status=status,
        stage="queued",
        created_at=utc_now(),
        updated_at=utc_now(),
    )


def _increment_records(root, ready):
    async def run():
        store = CompileTaskStore(Path(root))
        ready.wait(10)
        for _ in range(25):
            await store.update(
                "cmp_ha", lambda task: task.meta.update(count=task.meta.get("count", 0) + 1)
            )

    asyncio.run(run())


def _hold_execution(root, pipe):
    owner = CompileTaskStore(Path(root)).claim_execution("cmp_ha")
    pipe.send(owner is not None)
    pipe.recv()
    if owner is not None:
        owner.close()


async def test_two_processes_update_without_losing_records(tmp_path):
    store = CompileTaskStore(tmp_path)
    await store.create(compile_task())
    ctx = multiprocessing.get_context("spawn")
    ready = ctx.Event()
    processes = [
        ctx.Process(target=_increment_records, args=(str(tmp_path), ready)) for _ in range(2)
    ]
    try:
        for process in processes:
            process.start()
        ready.set()
        for process in processes:
            await asyncio.to_thread(process.join, 20)
            assert process.exitcode == 0
        assert (await store.get("cmp_ha")).meta["count"] == 50
    finally:
        for process in processes:
            if process.is_alive():
                process.kill()
                process.join(5)


async def test_execution_survives_other_replica_start_and_releases_on_crash(tmp_path):
    store = CompileTaskStore(tmp_path)
    await store.create(compile_task())
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(target=_hold_execution, args=(str(tmp_path), child))
    process.start()
    try:
        assert await asyncio.to_thread(parent.poll, 10)
        assert parent.recv()
        assert store.claim_execution("cmp_ha") is None
        assert await store.mark_interrupted_failed() == 0
        assert (await store.get("cmp_ha")).status == "running"
        process.kill()
        await asyncio.to_thread(process.join, 5)
        owner = store.claim_execution("cmp_ha")
        assert owner is not None
        owner.close()
        assert await store.mark_interrupted_failed() == 1
        assert (await store.get("cmp_ha")).error.code == "BOT_RESTARTED"
    finally:
        if process.is_alive():
            process.kill()
        process.join(5)
        parent.close()
        child.close()


async def test_terminal_pruning_does_not_delete_running_owner(tmp_path):
    store = CompileTaskStore(tmp_path)
    await store.create(compile_task(status="completed"))
    owner = store.claim_execution("cmp_ha")
    try:
        assert await store.prune_terminal(retention_seconds=0, max_records=0) == 0
        assert await store.get("cmp_ha") is not None
    finally:
        owner.close()
    assert await store.prune_terminal(retention_seconds=0, max_records=0) == 1


async def test_independent_stores_create_same_id_once(tmp_path):
    stores = [CompileTaskStore(tmp_path), CompileTaskStore(tmp_path)]
    results = await asyncio.gather(
        *(store.create(compile_task()) for store in stores), return_exceptions=True
    )
    assert results.count(None) == 1
    assert sum(isinstance(result, FileExistsError) for result in results) == 1
