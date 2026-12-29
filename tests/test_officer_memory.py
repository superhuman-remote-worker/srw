"""Officer file, latest delivery and model-facing isolation on a migrated database."""

from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
import shared.personal_memory as lines
from fastapi import HTTPException

from orchestrator.routers import session_runtime_memory as routes
from orchestrator.services import (
    kb_reindex,
    memories,
    officer_memory,
    personal_memory as memory,
    run_memories,
    runtime_actor,
)
from tests._forge_fake import ForgeFake
from tests import test_officer_loop_real_postgres as loop
from tests.test_officer_loop_real_postgres import (
    _officer,
    _wake_check,
    _answer,
    _end,
    TestRunNow as _RunNow,
)
from tests.test_runtime_actor_authorization import _request
from types import SimpleNamespace


pg, db, home = loop.pg, loop.db, loop.home


@pytest.fixture
def deps(db, monkeypatch):
    forge = ForgeFake()
    forge.add_repo("vault")
    repository = SimpleNamespace(
        name="vault",
        branch="main",
        role="knowledge",
        forge="gitea",
        is_managed=True,
        repository_id=str(uuid4()),
    )
    monkeypatch.setattr(
        kb_reindex, "resolve_kb_repo", AsyncMock(return_value=repository)
    )
    monkeypatch.setattr(
        db, "user_can_run_unattended_operations", AsyncMock(return_value=True)
    )
    return routes.SessionRuntimeMemoryDependencies(
        store=db,
        memory=memory.PersonalMemoryDependencies(
            store=db, forge=forge, enabled=lambda: False
        ),
        require_internal_service=AsyncMock(),
    )


async def deliver(db, home, job_id=None):
    actor = await runtime_actor.mint_worker_runtime_actor(
        db, project_id=home.project, user_id=home.owner, job_id=job_id
    )
    return actor, _request(actor.access_credential)


async def path_of(db, pair):
    """The file of the memory an officer names."""
    row = await db.get_automation(pair.worker)
    return (await db.get_memory(str(row["memory_id"])))["path"]


async def read(deps, req):
    return await routes.read_officer_memory(req, dependencies=deps)


async def save(deps, req, text="Inbox handled through message 43"):
    body = routes.MemoryToolEdits(operations=[{"op": "add", "text": text}])
    return await routes.edit_officer_memory(body, req, dependencies=deps)


@pytest.mark.asyncio
async def test_worker_saves_several_items_in_order_in_one_commit(db, home, deps):
    pair = await _officer(db, home)
    job = await _RunNow()._run(db, pair.worker)
    job_id = str(job["id"])
    await _end(db, job_id, "processing")
    _, request = await deliver(db, home, job_id)

    items = ["C-72 incident escalated", "C-35 decision recorded"]
    body = routes.MemoryToolEdits(
        operations=[
            {"op": "add", "section": "Handled work", "text": item} for item in items
        ]
    )
    result = await routes.edit_officer_memory(body, request, dependencies=deps)

    assert result["saved"]
    path = await path_of(db, pair)
    assert len(deps.memory.forge.log("vault", path)) == 1
    content = (await read(deps, request))["content"]
    assert content.index(items[0]) < content.index(items[1])


@pytest.mark.asyncio
async def test_worker_writes_wake_only_reads_and_other_jobs_cannot_select_an_officer(
    db, home, deps
):
    pair = await _officer(db, home)
    job = await _RunNow()._run(db, pair.worker)
    job_id = str(job["id"])
    await _end(db, job_id, "processing")
    other, unrelated = await deliver(db, home)
    assert other.officer_memory is None
    assert await run_memories.for_actor(other, deps.memory) == (
        run_memories.RunMemories()
    )
    with pytest.raises(HTTPException) as denied:
        await read(deps, unrelated)
    assert denied.value.status_code == 403
    worker, old = await deliver(db, home, job_id)
    assert worker.to_payload()["officer_memory"] == "write"
    assert "grant_id" not in worker.to_payload()
    worker, request = await deliver(db, home, job_id)
    with pytest.raises(HTTPException):
        await save(deps, old)
    deps.memory.forge.down = True
    assert (await read(deps, request))["granted"] is False
    deps.memory.forge.down = False
    assert (await read(deps, request))["content"] == ""
    assert (await save(deps, request))["saved"]
    path = await path_of(db, pair)
    assert f"Job: {job_id}" in deps.memory.forge.log("vault", path)[0]
    assert not deps.memory.forge.log("vault", memory.MEMORY_PATH)
    db.user_can_run_unattended_operations.return_value = False
    with pytest.raises(HTTPException):
        await read(deps, request)
    db.user_can_run_unattended_operations.return_value = True
    await _answer(db, job_id, None)
    with pytest.raises(HTTPException):
        await save(deps, request)
    check = await _wake_check(db, pair)
    await _end(db, check, "processing")
    actor, request = await deliver(db, home, check)
    assert actor.to_payload()["officer_memory"] == "read"
    note = await read(deps, request)
    assert note["source"] == path and "message 43" in note["content"]
    assert note["content"].startswith("## Handled work")
    assert note["writable"] is False
    with pytest.raises(HTTPException):
        await save(deps, request)
    assert await db.get_own_memory(home.owner) is None


async def _session(db, home, memory_id, user=None):
    tid = uuid4()
    await db.execute(
        """INSERT INTO threads (id,user_id,project_id,kind,status,memory_id,metadata)
        VALUES ($1,$2,$3,'session','active',$4,'{}'::jsonb)""",
        tid,
        UUID(user or home.owner),
        UUID(home.project),
        UUID(str(memory_id)) if memory_id else None,
    )
    return SimpleNamespace(
        caller_kind="human",
        thread_id=str(tid),
        user_id=user or home.owner,
        project_id=home.project,
    )


async def _role(db, home, role):
    await db.execute(
        "UPDATE project_members SET role=$3 WHERE project_id=$1 AND user_id=$2",
        UUID(home.project),
        UUID(home.owner),
        role,
    )


@pytest.mark.asyncio
async def test_a_talk_writes_the_officers_memory_for_owners_and_editors(db, home, deps):
    pair = await _officer(db, home)
    memory_id = (await db.get_automation(pair.worker))["memory_id"]
    nobody = await _session(db, home, None)
    assert (await run_memories.for_actor(nobody, deps.memory)).picked is None
    actor = await _session(db, home, memory_id)
    for role, writes in (("owner", True), ("editor", True), ("viewer", False)):
        await _role(db, home, role)
        run = await run_memories.for_actor(actor, deps.memory)
        assert run.picked.memory.id == str(memory_id)
        assert run.picked.ok and run.picked.writable is writes, role
        grant = await memory.session_grant(
            await db.get_thread(actor.thread_id),
            caller_kind="human",
            project_ids=[home.project],
            deps=deps.memory,
        )
        assert grant["picked"] == ("write" if writes else "read")
        assert grant["officer_read"] and grant["officer_write"] is writes
        assert not grant["memory"]
    await db.execute(
        "DELETE FROM project_members WHERE project_id=$1 AND user_id=$2",
        UUID(home.project),
        UUID(home.owner),
    )
    run = await run_memories.for_actor(actor, deps.memory)
    assert not run.picked.ok and not run.picked.writable
    assert (await run_memories.note_of(run.picked, deps.memory)).content == ""


@pytest.mark.asyncio
async def test_a_member_edits_the_officers_memory_on_the_version_they_saw(
    db, home, deps
):
    pair = await _officer(db, home)
    name = (await db.get_automation(pair.worker))["officer"]
    access = await officer_memory.access_by_officer(
        deps.memory, home.project, name, writable=True
    )
    ops = lines.operations_from([{"op": "add", "text": "Follow up with support"}])
    options = dict(writer="user", deps=deps.memory, base_blob=None, check_base=True)
    saved = await memories.edit(access, ops, **options)
    view = officer_memory.view(name, access, saved.note)
    assert view["blob"] and "support" in view["content"]
    assert view["source"] == access.memory.path and view["officer"] == name
    with pytest.raises(memories.StaleBase):
        await memories.edit(access, ops, **options)
    with pytest.raises(HTTPException) as missing:
        await officer_memory.access_by_officer(
            deps.memory, home.project, "nobody", writable=False
        )
    assert missing.value.status_code == 404


@pytest.mark.asyncio
async def test_two_officers_with_one_expert_never_see_each_others_memory(
    db, home, deps
):
    pairs = [await _officer(db, home, name=name) for name in ("north", "south")]
    experts = {(await db.get_automation(p.worker))["expert"] for p in pairs}
    assert len(experts) == 1
    requests = []
    for pair, marker in zip(pairs, ("NORTH-1", "SOUTH-1"), strict=True):
        job_id = str((await _RunNow()._run(db, pair.worker))["id"])
        await _end(db, job_id, "processing")
        _, request = await deliver(db, home, job_id)
        assert (await save(deps, request, marker))["saved"]
        requests.append(request)
    north, south = [(await read(deps, request))["content"] for request in requests]
    assert "NORTH-1" in north and "SOUTH-1" not in north
    assert "SOUTH-1" in south and "NORTH-1" not in south


@pytest.mark.asyncio
async def test_memory_is_fenced_when_worker_lease_changes(db, home, deps):
    pair = await _officer(db, home)
    job_id = str((await _RunNow()._run(db, pair.worker))["id"])
    await _end(db, job_id, "processing")
    assert (await db.get_job(job_id))["officer_role"] == "worker"
    async with db.acquire() as conn:
        await conn.execute(
            """
            INSERT INTO run_queue(unit_id, unit_kind, state, lease_token, leased_until)
            VALUES ($1,'worker_batch','leased',42,now()+interval '60 seconds')
        """,
            UUID(job_id),
        )

    async def claim(token):
        return await runtime_actor.mint_worker_runtime_actor(
            db,
            project_id=home.project,
            user_id=home.owner,
            job_id=job_id,
            job_lease_token=token,
        )

    worker = await claim(42)
    previous = _request(worker.access_credential)
    assert (await read(deps, previous))["writable"]
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE run_queue SET lease_token=43 WHERE unit_id=$1", UUID(job_id)
        )
    with pytest.raises(HTTPException):
        await save(deps, previous)
    current = await claim(43)
    assert (await claim(42)).officer_memory is None
    assert (await save(deps, _request(current.access_credential)))["saved"]


async def _managed(db, home, deps):
    ref = await kb_reindex.resolve_kb_repo(db, home.project)
    await db.add_project_repository(
        home.project,
        "vault",
        "https://forge.invalid/srw/vault.git",
        repository_id=ref.repository_id,
        role="knowledge",
        is_managed=True,
    )
    await _officer(db, home)
    access = await officer_memory.access_by_officer(
        deps.memory, home.project, "assistant", writable=True
    )
    await _add(deps, access, "Already handled")
    return access


async def _add(deps, access, text):
    return await memories.edit(
        access,
        lines.operations_from([{"op": "add", "text": text}]),
        writer="user",
        deps=deps.memory,
    )


@pytest.mark.asyncio
async def test_removing_an_officer_keeps_its_memory_for_the_next(db, home, deps):
    from orchestrator.services import officer_setup

    access = await _managed(db, home, deps)
    assert await officer_setup.delete_officer(db, home.project, "assistant")
    assert "Already handled" in deps.memory.forge.text("vault", access.memory.path)
    owner = await db.get_user(home.owner)

    async def again(**fields):
        return await officer_setup.write_officer(
            db,
            project_id=home.project,
            name="assistant",
            spec=officer_setup.OfficerSpec(**fields),
            caller=owner,
        )

    with pytest.raises(HTTPException) as taken:
        await again()
    assert taken.value.status_code == 409
    assert taken.value.detail["code"] == "memory_name_taken"
    assert taken.value.detail["memory"]["id"] == access.memory.id
    officer = await again(memory="Assistant")
    assert officer["memory_id"] == access.memory.id
    # A client that does not know the field changes nothing about it.
    assert (await again())["memory_id"] == access.memory.id
    assert (await again(memory=None))["memory_id"] is None


@pytest.mark.asyncio
async def test_removing_an_officer_with_its_memory_retries_and_spares_the_next(
    db, home, deps
):
    from orchestrator.services import officer_setup, officer_storage

    access = await _managed(db, home, deps)
    forge, path = deps.memory.forge, access.memory.path

    async def remove():
        return await officer_setup.delete_officer(
            db,
            home.project,
            "assistant",
            delete_memory=True,
            memory_dependencies=deps.memory,
        )

    async with db.transaction_scope() as conn:
        with pytest.raises(RuntimeError):
            async with conn.transaction():
                await officer_setup.delete_officer(
                    db, home.project, "assistant", delete_memory=True
                )
                raise RuntimeError("roll back manifest apply")
    assert (await db.get_memory(access.memory.id))["deleted_at"] is None
    assert "Already handled" in forge.text("vault", path)

    forge.down = True
    assert await remove()
    row = await db.get_memory(access.memory.id)
    assert row["deleted_at"] and row["clear_file_at"] and row["content"] == ""
    assert "Already handled" in forge.text("vault", path)
    replacement = await officer_memory.access_by_officer(
        deps.memory,
        home.project,
        (await db.get_automation((await _officer(db, home)).worker))["officer"],
        writable=True,
    )
    assert replacement.memory.path != path
    forge.down = False
    await _add(deps, replacement, "Replacement")
    forge.script("lose_answer")

    async def due():
        await db.execute(
            "UPDATE agent_memories SET clear_file_at=now() WHERE clear_file_at IS NOT NULL"
        )
        await officer_storage.memories.clear_deleted_files(deps.memory)

    await due()
    await due()
    assert (await db.get_memory(access.memory.id))["clear_file_at"] is None
    assert forge.text("vault", path) is None
    assert "Replacement" in forge.text("vault", replacement.memory.path)
    assert len(forge.log("vault", path)) == 2


@pytest.mark.asyncio
async def test_officer_storage_pending_blocks_both_fires_and_preserves_a_legacy_vault(
    db, home
):
    from orchestrator.services import officer_storage

    pair = await _officer(db, home)
    ports = SimpleNamespace(
        store=db,
        forge=ForgeFake(),
        knowledge_index=SimpleNamespace(
            vector_db=SimpleNamespace(fetchval=AsyncMock(return_value=False))
        ),
    )
    async with db.transaction_scope():
        await officer_storage.prepare(ports, home.project)
    for aid in (pair.wake, pair.worker):
        with pytest.raises(HTTPException) as pending:
            await _RunNow()._run(db, aid)
        assert pending.value.status_code == 409 and "vault" in pending.value.detail
    await db.add_project_repository(
        home.project,
        "legacy",
        "https://forge.invalid/srw/legacy.git",
        role="jobs",
        is_managed=True,
    )
    with pytest.raises(HTTPException, match="managed knowledge"):
        await officer_storage.prepare(ports, home.project)


@pytest.mark.asyncio
async def test_a_save_that_crosses_the_removal_does_not_bring_the_file_back(
    db, home, deps, monkeypatch
):
    """Nothing waits: no connection is held while the forge works. The save
    finds its row deleted and has the file removed again."""
    import asyncio

    from orchestrator.services import officer_setup

    access = await _managed(db, home, deps)
    forge = deps.memory.forge
    commit = forge.commit_text_file
    writing, release = asyncio.Event(), asyncio.Event()

    async def hold_commit(*args, **kwargs):
        if args[3] is not None:
            writing.set()
            await release.wait()
        return await commit(*args, **kwargs)

    monkeypatch.setattr(forge, "commit_text_file", hold_commit)
    async with asyncio.timeout(10), asyncio.TaskGroup() as group:
        group.create_task(_add(deps, access, "During removal"))
        await writing.wait()
        assert await officer_setup.delete_officer(
            db,
            home.project,
            "assistant",
            delete_memory=True,
            memory_dependencies=deps.memory,
        )
        assert forge.text("vault", access.memory.path) is None
        forge.write_outside("vault", access.memory.path, "Already handled")
        release.set()
    await memories.clear_deleted_files(deps.memory)
    assert forge.text("vault", access.memory.path) is None
    assert (await db.get_memory(access.memory.id))["content"] == ""


@pytest.mark.asyncio
async def test_removal_during_provisioning_keeps_the_reserved_project_connector_recoverable(
    db, home, monkeypatch
):
    from orchestrator.services import officer_storage, officer_setup

    await _officer(db, home)
    ports = SimpleNamespace(
        store=db,
        forge=ForgeFake(),
        knowledge_index=SimpleNamespace(
            vector_db=SimpleNamespace(fetchval=AsyncMock(return_value=False))
        ),
    )
    async with db.transaction_scope():
        await officer_storage.prepare(ports, home.project)
    reserved = await db.get_native_project_kb_datasource_ref(home.project)
    assert reserved
    ensure = AsyncMock(return_value="failed")
    monkeypatch.setattr(
        officer_storage.default_project_knowledge, "ensure_project_knowledge", ensure
    )
    assert await officer_setup.delete_officer(
        db, home.project, "assistant", provisioning=ports
    )
    ensure.assert_awaited_once()
    assert ensure.await_args.kwargs["reserved_connector"] == reserved
    async with db.transaction_scope():
        await officer_storage.prepare(ports, home.project)
    assert await db.get_native_project_kb_datasource_ref(home.project) == reserved
