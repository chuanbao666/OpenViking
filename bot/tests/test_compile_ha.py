"""Compile recovery contracts on the existing shared JSON record format."""

import asyncio
import multiprocessing
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from vikingbot.compile.models import (
    CompileErrorInfo,
    CompileFailure,
    CompileRequest,
    CompileTask,
    SanitizedCompileRequest,
    utc_now,
)
from vikingbot.compile.service import BotCompileService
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


def service_for_test(tmp_path, mode="dev"):
    from vikingbot.config.schema import Config

    config = Config(storage_workspace=str(tmp_path))
    service = BotCompileService(agent_loop=SimpleNamespace(config=config))
    service._openviking_auth_mode = lambda: mode
    return service


@pytest.mark.parametrize("value", ["", " ", 42, []])
async def test_compile_rejects_invalid_requested_model(tmp_path, value):
    service = service_for_test(tmp_path)
    request = CompileRequest(
        **{
            "from": ["viking://resources/input"],
            "to": "viking://resources/output",
            "skill": "viking://agent/skills/wiki",
            "args": {"model_name": value},
        }
    )
    with pytest.raises(CompileFailure, match="args.model_name"):
        await service._normalize_request(request, connection={})


async def test_compile_freezes_requested_model_during_normalization(tmp_path, monkeypatch):
    service = service_for_test(tmp_path)
    client = SimpleNamespace(
        attrs=AsyncMock(side_effect=lambda uri: {"uri": uri}),
        stat=AsyncMock(side_effect=lambda uri: {"uri": uri, "isDir": True}),
        read_raw=AsyncMock(return_value="---\nname: wiki\ndescription: compile wiki\n---\n"),
        close=AsyncMock(),
    )
    monkeypatch.setattr(
        "vikingbot.compile.service.VikingClient.create", AsyncMock(return_value=client)
    )
    request = CompileRequest(
        **{
            "from": ["viking://resources/input"],
            "to": "viking://resources/output",
            "skill": "viking://agent/skills/wiki",
            "args": {"model_name": " task-model "},
        }
    )
    frozen = await service._normalize_request(request, connection={})
    assert frozen.model_name == "task-model"
    task = compile_task()
    task.sanitized_request = frozen
    await service.store.create(task)
    assert (
        await CompileTaskStore(service.config.bot_data_path).get(task.task_id)
    ).sanitized_request.model_name == "task-model"


@pytest.mark.parametrize(
    "original_status", ["running", "interrupted", "failed", "cancelled", "completed"]
)
async def test_duplicate_submission_resumes_only_interruption_with_frozen_input(
    tmp_path, original_status
):
    service = service_for_test(tmp_path)
    task = compile_task(status="failed" if original_status == "interrupted" else original_status)
    if original_status in {"interrupted", "failed"}:
        task.error = CompileErrorInfo(
            code="BOT_RESTARTED" if original_status == "interrupted" else "BUSINESS_FAILURE",
            message="test",
        )
    await service.store.create(task)
    service._normalize_request = AsyncMock(side_effect=AssertionError("must use frozen request"))
    executed = []

    async def run(task_id, request, connection):
        executed.append((task_id, request.instruction, connection))

    service._run_task = run
    changed = CompileRequest(
        **{
            "from": ["viking://resources/changed"],
            "to": "viking://resources/changed",
            "skill": "viking://agent/skills/changed",
            "instruction": "Different input",
        }
    )
    accepted = await service.create_task(changed, principal_scope="principal", task_id=task.task_id)
    await asyncio.gather(*service._tasks)
    assert accepted.task_id == task.task_id
    assert executed == (
        [("cmp_ha", "Frozen input", {})] if original_status in {"running", "interrupted"} else []
    )
    assert (await service.store.get(task.task_id)).sanitized_request == task.sanitized_request
    assert service._admitted_tasks == 0


async def test_status_lookup_is_read_only_and_does_not_recover(tmp_path):
    service = service_for_test(tmp_path)
    await service.store.create(compile_task())
    before = service.store._path("cmp_ha").read_bytes()
    service.start = AsyncMock(side_effect=AssertionError("read must not start recovery"))
    # running 的前提是实际执行者仍持锁；查询不启动服务或改写记录。
    owner = service.store.claim_execution("cmp_ha")
    try:
        assert (await service.get_task("cmp_ha", principal_scope="principal"))["status"] == "running"
        assert await service.get_task("cmp_ha", principal_scope="stranger") is None
        assert service.store._path("cmp_ha").read_bytes() == before
        assert not service._tasks
    finally:
        owner.close()


async def test_started_replica_reports_crashed_owner_without_rewriting_record(tmp_path):
    service = service_for_test(tmp_path)
    await service.start()
    await service.store.create(compile_task())
    before = service.store._path("cmp_ha").read_bytes()
    ctx = multiprocessing.get_context("spawn")
    parent, child = ctx.Pipe()
    process = ctx.Process(
        target=_hold_execution, args=(str(service.config.bot_data_path), child)
    )
    process.start()
    try:
        assert await asyncio.to_thread(parent.poll, 10)
        assert parent.recv()
        assert (await service.get_task("cmp_ha", principal_scope="principal"))["status"] == "running"
        process.kill()
        await asyncio.to_thread(process.join, 5)
        assert await service.get_task("cmp_ha", principal_scope="stranger") is None
        status = await service.get_task("cmp_ha", principal_scope="principal")
        assert status["status"] == "failed"
        assert status["error"]["code"] == "BOT_RESTARTED"
        assert "sanitized_request" not in status and "principal_scope" not in status
        assert service.store._path("cmp_ha").read_bytes() == before
        assert not service._tasks

        service._normalize_request = AsyncMock(side_effect=AssertionError("frozen input required"))
        service._run_task = AsyncMock()
        accepted = await service.create_task(
            CompileRequest(**{
                "from": ["viking://resources/changed"],
                "to": "viking://resources/changed",
                "skill": "viking://agent/skills/changed",
            }),
            principal_scope="principal", task_id="cmp_ha",
        )
        await asyncio.gather(*service._tasks)
        assert accepted.task_id == "cmp_ha"
        assert service._run_task.await_args.args[1].instruction == "Frozen input"
        assert (await service.store.get("cmp_ha")).meta["restarts"] == 1
    finally:
        if process.is_alive():
            process.kill()
        process.join(5)
        parent.close()
        child.close()
        await service.close()


@pytest.mark.parametrize("status", ["cancelling", "cancelled", "completed", "failed"])
async def test_status_lookup_preserves_cancellation_and_terminal_records(tmp_path, status):
    service = service_for_test(tmp_path)
    task = compile_task(status=status)
    if status == "failed":
        task.error = CompileErrorInfo(code="BUSINESS_FAILURE", message="test")
    await service.store.create(task)
    before = service.store._path("cmp_ha").read_bytes()
    assert (await service.get_task("cmp_ha", principal_scope="principal"))["status"] == status
    assert service.store._path("cmp_ha").read_bytes() == before


async def test_resume_requires_principal_and_authenticated_connection(tmp_path):
    service = service_for_test(tmp_path, mode="api_key")
    task = compile_task()
    await service.store.create(task)
    request = CompileRequest(
        **{
            "from": task.sanitized_request.from_,
            "to": task.sanitized_request.to,
            "skill": task.sanitized_request.skill,
        }
    )
    with pytest.raises(CompileFailure) as error:
        await service.create_task(request, principal_scope="stranger", task_id=task.task_id)
    assert error.value.code == "PERMISSION_DENIED"
    with pytest.raises(CompileFailure) as error:
        await service.create_task(request, principal_scope="principal", task_id=task.task_id)
    assert error.value.code == "UNAUTHENTICATED"
    assert service._admitted_tasks == 0 and not service._tasks


async def test_non_owner_cancel_waits_for_actual_executor_and_cleanup(tmp_path):
    owner, other = service_for_test(tmp_path), service_for_test(tmp_path)
    await owner.store.create(compile_task())
    started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def run(*args):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()

    owner._run_task = run
    await owner._resume_task(await owner.store.get("cmp_ha"), {})
    await asyncio.wait_for(started.wait(), 2)
    try:
        response = await other.cancel_task("cmp_ha", principal_scope="principal")
        assert response["status"] == "cancelling"
        await asyncio.wait_for(cleaning.wait(), 2)
        assert (await other.get_task("cmp_ha", principal_scope="principal"))[
            "status"
        ] == "cancelling"
        assert other.store.claim_execution("cmp_ha") is None
        release.set()
        await asyncio.wait_for(asyncio.gather(*owner._tasks), 2)
        assert (await other.get_task("cmp_ha", principal_scope="principal"))[
            "status"
        ] == "cancelled"
        assert owner._admitted_tasks == 0
    finally:
        release.set()
        await owner.close()


async def test_cancelled_before_runner_first_turn_never_executes_business(tmp_path):
    service = service_for_test(tmp_path)
    await service.store.create(compile_task())
    service._run_task = AsyncMock(side_effect=AssertionError("cancelled task must not execute"))
    await service._resume_task(await service.store.get("cmp_ha"), {})
    await service.cancel_task("cmp_ha", principal_scope="principal")
    await asyncio.gather(*service._tasks)
    service._run_task.assert_not_awaited()
    assert (await service.store.get("cmp_ha")).status == "cancelled"


@pytest.mark.parametrize("interrupted", [False, True])
async def test_cancellation_without_execution_owner_finishes_and_cannot_resume(
    tmp_path, interrupted
):
    service = service_for_test(tmp_path)
    await service.store.create(compile_task())
    if interrupted:
        await service.start()
    assert (await service.cancel_task("cmp_ha", principal_scope="principal"))[
        "status"
    ] == "cancelled"
    await service._resume_task(await service.store.get("cmp_ha"), {})
    assert not service._tasks


@pytest.mark.parametrize("finish", [False, True])
async def test_shutdown_drains_or_interrupts_original_task_with_bounded_cleanup(tmp_path, finish):
    service = service_for_test(tmp_path)
    service.limits = service.limits.model_copy(
        update={"drain_timeout_seconds": 0.05, "shutdown_cleanup_seconds": 0.1}
    )
    await service.store.create(compile_task())
    started, release = asyncio.Event(), asyncio.Event()
    events = []

    async def run(*args):
        started.set()
        try:
            await release.wait()
            events.append("finished")
        finally:
            events.append("cleaned")

    service._run_task = run
    await service._resume_task(await service.store.get("cmp_ha"), {})
    await started.wait()
    closing = asyncio.create_task(service.close())
    if finish:
        release.set()
    await asyncio.wait_for(closing, 1)
    assert events == (["finished", "cleaned"] if finish else ["cleaned"])
    assert service._admitted_tasks == 0 and not service._tasks
    owner = service.store.claim_execution("cmp_ha")
    assert owner is not None
    owner.close()
    task = await service.store.get("cmp_ha")
    assert task.sanitized_request.instruction == "Frozen input"
    with pytest.raises(CompileFailure) as error:
        await service.create_task(
            CompileRequest(
                **{
                    "from": ["viking://resources/input"],
                    "to": "viking://resources/output",
                    "skill": "viking://agent/skills/wiki",
                }
            ),
            principal_scope="principal",
        )
    assert error.value.code == "UNAVAILABLE"


async def test_shutdown_failure_retains_owner_until_inflight_cleanup_exits(tmp_path):
    service = service_for_test(tmp_path)
    service.limits = service.limits.model_copy(
        update={"drain_timeout_seconds": 0, "shutdown_cleanup_seconds": 0.03}
    )
    await service.store.create(compile_task())
    started, cleaning, release = asyncio.Event(), asyncio.Event(), asyncio.Event()

    async def run(*args):
        started.set()
        try:
            await asyncio.Event().wait()
        finally:
            cleaning.set()
            await release.wait()

    service._run_task = run
    await service._resume_task(await service.store.get("cmp_ha"), {})
    await started.wait()
    try:
        with pytest.raises(RuntimeError, match="shutdown cleanup"):
            await asyncio.wait_for(service.close(), 1)
        assert cleaning.is_set()
        assert service.store.claim_execution("cmp_ha") is None
        assert service._admitted_tasks == 1
    finally:
        release.set()
        await asyncio.gather(*service._tasks, return_exceptions=True)
    assert service._admitted_tasks == 0
    await service.close()


async def test_cancel_before_first_turn_releases_admission_and_execution_owner(tmp_path):
    service = service_for_test(tmp_path)
    await service.store.create(compile_task())
    await service._resume_task(await service.store.get("cmp_ha"), {})
    runner = next(iter(service._tasks))
    runner.cancel()
    await asyncio.gather(runner, return_exceptions=True)
    await service.close()
    assert service._admitted_tasks == 0 and not service._tasks
    owner = service.store.claim_execution("cmp_ha")
    assert owner is not None
    owner.close()
