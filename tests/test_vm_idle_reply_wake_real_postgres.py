"""A blocking reply cannot bypass ownership of a retained VM idle operation."""

import asyncio
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

from fastapi import HTTPException
import pytest
import pytest_asyncio

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services.inbound_reply import (
    InboundReplyDependencies,
    route_inbound_reply,
)
from orchestrator.services.message_route_reconciler import (
    reconcile_message_routes_once,
)
from orchestrator.services.vm_idle_access import VMIdleAccessStore
from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore
from tests.test_pinned_job_delivery_real_postgres import (
    _due_pinned_route,
    _wait_for_row_waiter,
    bundle_env,  # noqa: F401
)
from tests.test_vm_idle_access_wake_lineage_real_postgres import access_only_cycle
from tests.test_vm_idle_lifecycle_real_postgres import (
    _schema,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    seed_wait,
)
from tests.test_vm_idle_phase_approval_real_postgres import seed_phase_wait
from tests.test_vm_idle_terminal_review_real_postgres import (
    controls_for,
    seed_final_review,
)

db = _db_fixture


@pytest.fixture(autouse=True)
def idle_env(monkeypatch):
    for key, value in {
        "WORKSPACE_IDLE_RELEASE_ENABLED": "true",
        "VM_CREATION_RETRY_ENABLED": "true",
        "VM_REMOTE_OPERATION_PROTOCOL_ENABLED": "true",
        "VM_MODE": "same-cluster",
        "VM_PERSISTENT_ROOTDISK": "true",
        "VM_NETWORK_PROFILE_IMAGE_ALLOWLIST": "registry.example/srw-vm@sha256:"
        + "a" * 64,
    }.items():
        monkeypatch.setenv(key, value)


@pytest_asyncio.fixture(autouse=True)
async def no_older_operations(db):
    await _schema(db)


@pytest.mark.asyncio
async def test_ordinary_resume_rolls_back_when_idle_admission_won(db):
    owner, episode, identity = await seed_wait(db)
    idle = VMIdleLifecycleStore(db)
    operation = await idle.admit_release(
        str(owner),
        episode_id=episode.episode_id,
        revision=episode.revision,
        identity=identity,
    )
    assert operation is not None
    before_job = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", owner))
    before_queue = dict(
        await db.fetchrow("SELECT * FROM run_queue WHERE unit_id=$1", owner)
    )

    assert not await db.queue_stateless_job_for_resume(
        str(owner),
        {"queued_feedback": "Use a comma."},
        expected_status="waiting_for_reply",
        expected_route_id=episode.wait_key,
    )

    assert (
        dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", owner)) == before_job
    )
    assert (
        dict(await db.fetchrow("SELECT * FROM run_queue WHERE unit_id=$1", owner))
        == before_queue
    )
    assert await idle.get_operation(str(operation["id"])) == operation


async def admit(db, owner, episode, identity):
    operation = await VMIdleLifecycleStore(db).admit_release(
        str(owner),
        episode_id=episode.episode_id,
        revision=episode.revision,
        identity=identity,
    )
    assert operation is not None
    return operation


async def stop(db, operation, identity):
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2)",
        operation["owner_id"],
        identity["generation"],
    )
    assert await VMIdleLifecycleStore(db).complete_release(
        str(operation["id"]),
        evidence={
            "version": 1,
            "kind": "vm_idle_physical_stop",
            "operation_id": str(operation["id"]),
            **identity,
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "same_generation_replacement": False,
            "retained_pvc": True,
            "controller_authenticated": True,
        },
    )


async def snapshot(db, owner, operation):
    return (
        dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", owner)),
        dict(await db.fetchrow("SELECT * FROM run_queue WHERE unit_id=$1", owner)),
        await VMIdleLifecycleStore(db).get_operation(str(operation["id"])),
    )


@pytest.mark.asyncio
async def test_reply_before_admission_exits_source_without_wake(
    db, monkeypatch, tmp_path
):
    owner, episode, identity = await seed_wait(db)
    controls = await controls_for(db, monkeypatch, tmp_path)
    assert await controls.internal_resume_job(
        str(owner),
        "Use a comma.",
        expected_status="waiting_for_reply",
        expected_route_id=episode.wait_key,
    )
    assert (
        await VMIdleLifecycleStore(db).admit_release(
            str(owner),
            episode_id=episode.episode_id,
            revision=episode.revision,
            identity=identity,
        )
        is None
    )
    job = await db.get_job(str(owner))
    assert job["status"] == "paused" and job["freeze_data"] is None
    context = json.loads(job["context"])
    assert context["queued_feedback"] == "Use a comma."
    assert UUID(context["queued_feedback_delivery_id"])
    assert (
        await db.fetchval("SELECT state FROM run_queue WHERE unit_id=$1", owner)
        == "queued"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "phase", ["releasing", "release_held", "suspended", "waking", "wake_held"]
)
async def test_reply_reserves_existing_wake_and_preserves_wait(
    db, monkeypatch, tmp_path, phase
):
    owner, episode, identity = await seed_wait(db)
    idle = VMIdleLifecycleStore(db)
    operation = await admit(db, owner, episode, identity)
    if phase in {"suspended", "waking", "wake_held"}:
        await stop(db, operation, identity)
    if phase in {"waking", "wake_held"}:
        assert await idle.request_wake(str(owner), execution_requested=False)
    if phase in {"release_held", "wake_held"}:
        await db.execute(
            "UPDATE vm_idle_operations SET phase=$2 WHERE id=$1", operation["id"], phase
        )
    before = await snapshot(db, owner, operation)
    controls = await controls_for(db, monkeypatch, tmp_path)
    assert await controls.internal_resume_job(
        str(owner),
        "Use a comma.",
        expected_status="waiting_for_reply",
        expected_route_id=episode.wait_key,
    )
    job, queue, wake = await snapshot(db, owner, operation)
    for field in (
        "status",
        "freeze_data",
        "workspace_idle_episode",
        "workspace_idle_revision",
    ):
        assert job[field] == before[0][field]
    assert queue == before[1]
    assert wake["id"] == operation["id"]
    assert wake["wake_requested"] and wake["wake_execution_requested"]
    assert wake["pvc_uid"] == operation["pvc_uid"]
    if before[2]["wake_id"] is not None:
        for field in ("wake_id", "wake_generation", "wake_request_id"):
            assert wake[field] == before[2][field]
    context = json.loads(job["context"])
    assert context["queued_feedback"] == "Use a comma."
    delivery_id = context["queued_feedback_delivery_id"]
    assert UUID(delivery_id)
    if phase in {"releasing", "release_held"}:
        await stop(db, operation, identity)
        settled = await idle.get_operation(str(operation["id"]))
        assert settled["wake_execution_requested"] and settled["stop_verified_at"]
        for field in ("wake_id", "wake_generation", "wake_request_id"):
            assert settled[field] == wake[field]


@pytest.mark.asyncio
async def test_concurrent_route_replies_are_both_kept_in_order(db):
    owner, episode, identity = await seed_wait(db)
    operation = await admit(db, owner, episode, identity)
    idle = VMIdleLifecycleStore(db)

    async def answer(text):
        return await idle.request_wake(
            str(owner),
            execution_requested=True,
            expected_route_id=episode.wait_key,
            context_merge={"queued_feedback": text},
        )

    async def stored():
        context = json.loads((await db.get_job(str(owner)))["context"])
        assert UUID(context["queued_feedback_delivery_id"])
        return context["queued_feedback"], context["queued_feedback_delivery_id"]

    results = await asyncio.gather(answer("Use a comma."), answer("Use a tab."))
    assert all(result is not None for result in results)
    assert results[0]["wake_id"] == results[1]["wake_id"]
    both, first_id = await stored()
    assert sorted(both.split("\n\n---\n\n")) == ["Use a comma.", "Use a tab."]
    before = await snapshot(db, owner, operation)
    assert await answer("Third answer.")
    text, second_id = await stored()
    assert text == f"{both}\n\n---\n\nThird answer." and second_id != first_id
    job, queue, wake = await snapshot(db, owner, operation)
    assert (job["status"], job["freeze_data"]) == (
        "waiting_for_reply",
        before[0]["freeze_data"],
    )
    assert queue == before[1] and wake["wake_id"] == before[2]["wake_id"]


@pytest.mark.asyncio
async def test_stale_route_cannot_reserve_or_change_input(db):
    owner, episode, identity = await seed_wait(db)
    operation = await admit(db, owner, episode, identity)
    before = await snapshot(db, owner, operation)
    assert (
        await VMIdleLifecycleStore(db).request_wake(
            str(owner),
            execution_requested=True,
            expected_route_id=str(uuid4()),
            context_merge={"queued_feedback": "Stale answer."},
        )
        is None
    )
    assert await snapshot(db, owner, operation) == before


@pytest.mark.asyncio
@pytest.mark.parametrize("after_access_rebind", [False, True])
async def test_attested_finish_rollback_and_replay_keep_every_reply(
    db, monkeypatch, tmp_path, after_access_rebind
):
    owner, episode, identity = await seed_wait(db)
    operation, rebound, successor = await access_only_cycle(
        db,
        owner,
        episode,
        identity,
        execution_requested=not after_access_rebind,
        finish=False,
        wake_context_merge=None
        if after_access_rebind
        else {"queued_feedback": "Use a comma."},
        expected_route_id=None if after_access_rebind else episode.wait_key,
    )
    idle = VMIdleLifecycleStore(db)
    ready = await idle.get_operation(str(operation["id"]))
    assert ready["wake_ready_at"] is not None and ready["closed_at"] is None
    if after_access_rebind:
        controls = await controls_for(db, monkeypatch, tmp_path)
        assert await controls.internal_resume_job(
            str(owner),
            "Use a comma.",
            expected_status="waiting_for_reply",
            expected_route_id=episode.wait_key,
        )
        joined = await idle.get_operation(str(operation["id"]))
        assert joined["post_ready_resume_requested"]
        assert joined["access_rebind_proof"] == ready["access_rebind_proof"]
        assert await controls.internal_resume_job(
            str(owner),
            "Use a tab.",
            expected_status="waiting_for_reply",
            expected_route_id=episode.wait_key,
        )
    before = await snapshot(db, owner, operation)
    delivery_id = json.loads(before[0]["context"])["queued_feedback_delivery_id"]
    with monkeypatch.context() as patch:
        patch.setattr(db, "_queue_job_for_resume_on_conn", AsyncMock(return_value=None))
        assert not await idle.finish_wake(str(operation["id"]))
    assert await snapshot(db, owner, operation) == before
    assert await asyncio.gather(
        idle.finish_wake(str(operation["id"])), idle.finish_wake(str(operation["id"]))
    ) == [True, True]
    job, queue, closed = await snapshot(db, owner, operation)
    context = json.loads(job["context"])
    assert job["status"] == "paused" and job["workspace_idle_episode"] is None
    assert job["freeze_data"] is None and queue["state"] == "queued"
    assert closed["phase"] == "ready" and closed["closed_at"] is not None
    assert context["queued_feedback"] == (
        "Use a comma.\n\n---\n\nUse a tab." if after_access_rebind else "Use a comma."
    )
    assert context["queued_feedback_delivery_id"] == delivery_id
    assert context["vm"]["rootdisk_pvc_uid"] == identity["pvc_uid"]
    assert context["vm"]["provision_generation"] == successor["generation"]
    assert UUID(context["worker_resume_id"])
    committed = await snapshot(db, owner, operation)
    assert await idle.finish_wake(str(operation["id"]))
    assert await snapshot(db, owner, operation) == committed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "texts",
    [(None, "Use a comma."), ("Use a comma.", "And no header.")],
    ids=["none_then_text", "text_then_text"],
)
async def test_feedback_given_while_the_vm_wakes_is_kept(
    db, monkeypatch, tmp_path, minimal_execution_snapshot, texts
):
    owner, episode, identity = await seed_wait(db)
    controls = await controls_for(db, monkeypatch, tmp_path)
    idle = VMIdleLifecycleStore(db)
    generations, delivery_ids = [], []

    async def resume_twice():
        for text in texts:
            answer = await controls.resume_job(
                str(owner),
                user={"id": "reviewer"},
                job=await db.get_job(str(owner)),
                request=JobResumeRequest(feedback=text) if text else None,
                req=None,
            )
            assert answer["status"] == "waking"
            wake = await idle.get_open_for_owner(str(owner))
            generations.append(wake["wake_generation"])
            context = json.loads((await db.get_job(str(owner)))["context"])
            delivery_ids.append(context.get("queued_feedback_delivery_id"))

    operation, _, _ = await access_only_cycle(
        db,
        owner,
        episode,
        identity,
        execution_requested=True,
        finish=False,
        open_wake=resume_twice,
    )
    expected = "\n\n---\n\n".join(text for text in texts if text)
    before, queue_before, _ = await snapshot(db, owner, operation)
    assert json.loads(before["context"])["queued_feedback"] == expected
    assert generations[0] is not None and generations[0] == generations[1]
    assert UUID(delivery_ids[1]) and delivery_ids[0] != delivery_ids[1]

    assert await idle.finish_wake(str(operation["id"]))
    job, queue, closed = await snapshot(db, owner, operation)
    context = json.loads(job["context"])
    assert context["queued_feedback"] == expected
    assert context["queued_feedback_delivery_id"] == delivery_ids[1]
    assert job["status"] == "paused" and queue["state"] == "queued"
    assert queue["input_seq"] == (queue_before["input_seq"] or 0) + 1
    assert closed["phase"] == "ready" and closed["wake_generation"] == generations[0]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "order", [("reply", "ide", "ssh"), ("ide", "ssh", "reply")], ids="-".join
)
async def test_reply_ide_and_ssh_after_a_second_sleep(db, monkeypatch, tmp_path, order):
    owner, episode, identity = await seed_wait(db)
    access = VMIdleAccessStore(db)
    idle = VMIdleLifecycleStore(db)
    reader = str(uuid4())
    first, rebound, awake = await access_only_cycle(
        db, owner, episode, identity, access_user_id=reader
    )
    first = await idle.get_operation(str(first["id"]))
    # The reader leaves; an open connection would hold the second sleep.
    opened = await db.fetchval(
        "SELECT id FROM vm_idle_access_leases WHERE owner_id=$1", owner
    )
    assert await access.close_for_user(
        str(opened), owner_kind="job", owner_id=str(owner), kind="ide", user_id=reader
    )
    controls = await controls_for(db, monkeypatch, tmp_path)
    users, leases, wakes = {}, {}, []

    async def ask():
        for kind in order:
            if kind == "reply":
                assert await controls.internal_resume_job(
                    str(owner),
                    "Use a comma.",
                    expected_status="waiting_for_reply",
                    expected_route_id=episode.wait_key,
                )
            else:
                users[kind] = str(uuid4())
                leases[kind] = await access.request(
                    owner_kind="job",
                    owner_id=str(owner),
                    kind=kind,
                    user_id=users[kind],
                )
                assert leases[kind] is not None
            wakes.append((await idle.get_open_for_owner(str(owner)))["wake_id"])

    second, _, successor = await access_only_cycle(
        db,
        owner,
        rebound,
        awake,
        execution_requested=True,
        finish=False,
        open_wake=ask,
    )
    second = await idle.get_operation(str(second["id"]))
    assert second["id"] != first["id"] and second["wake_id"] != first["wake_id"]
    assert set(wakes) == {second["wake_id"]}
    assert successor["generation"] not in {
        identity["generation"],
        awake["generation"],
    }
    assert await idle.finish_wake(str(second["id"]))
    for kind, lease in leases.items():
        current = await access.inspect_for_user(
            str(lease["id"]),
            owner_kind="job",
            owner_id=str(owner),
            kind=kind,
            user_id=users[kind],
        )
        assert current is not None and current["wake_id"] == second["wake_id"]
        assert current["provision_generation"] == UUID(successor["generation"])
        assert current["vm_uid"] == UUID(successor["vm_uid"])
        # A connection made after the wake is admitted to the same VM.
        late = await access.request(
            owner_kind="job", owner_id=str(owner), kind=kind, user_id=str(uuid4())
        )
        assert late is not None and late["wake_id"] == second["wake_id"]
        assert late["provision_generation"] == UUID(successor["generation"])
    job, queue, _ = await snapshot(db, owner, second)
    assert json.loads(job["context"])["queued_feedback"] == "Use a comma."
    assert job["status"] == "paused" and queue["state"] == "queued"


@pytest.mark.asyncio
async def test_a_restart_between_ready_and_finish_queues_once(db):
    owner, episode, identity = await seed_wait(db)
    operation, _, _ = await access_only_cycle(
        db,
        owner,
        episode,
        identity,
        execution_requested=True,
        finish=False,
        wake_context_merge={"queued_feedback": "Use a comma."},
        expected_route_id=episode.wait_key,
    )
    ready, before, marked = await snapshot(db, owner, operation)
    assert marked["wake_ready_at"] is not None and marked["closed_at"] is None
    assert ready["status"] == "waiting_for_reply" and before["state"] == "done"

    for _ in range(2):
        assert await VMIdleLifecycleStore(db).finish_wake(str(operation["id"]))
        rows = await db.fetch(
            "SELECT state,input_seq FROM run_queue WHERE unit_id=$1", owner
        )
        assert [(row["state"], row["input_seq"]) for row in rows] == [
            ("queued", (before["input_seq"] or 0) + 1)
        ]
    job, _, closed = await snapshot(db, owner, operation)
    assert closed["phase"] == "ready" and closed["closed_at"] is not None
    assert job["status"] == "paused"
    assert json.loads(job["context"])["queued_feedback"] == "Use a comma."


async def waiting_job(db, monkeypatch, lane):
    """A Job of either lane whose VM may be put to sleep now."""
    if lane == "stateless":
        owner, episode, identity = await seed_wait(db)
        return owner, episode, identity
    owner, _, _, revision, episode, identity = await _due_pinned_route(db, monkeypatch)
    return (
        owner,
        SimpleNamespace(
            episode_id=episode["episode_id"],
            revision=revision,
            wait_key=episode["wait_key"],
        ),
        identity,
    )


@pytest.mark.asyncio
async def test_a_reply_that_meets_the_end_of_an_access_wake_is_kept(
    db, monkeypatch, tmp_path
):
    """The wake is seen open and is closed before the reply can join it."""
    owner, episode, identity = await seed_wait(db)
    operation, _, _ = await access_only_cycle(
        db, owner, episode, identity, finish=False
    )
    controls = await controls_for(db, monkeypatch, tmp_path)
    request_wake = VMIdleLifecycleStore.request_wake

    async def closed_just_before(self, *args, **kwargs):
        assert await self.finish_wake(str(operation["id"]))
        return await request_wake(self, *args, **kwargs)

    monkeypatch.setattr(VMIdleLifecycleStore, "request_wake", closed_just_before)
    assert await controls.internal_resume_job(
        str(owner),
        "Use a comma.",
        expected_status="waiting_for_reply",
        expected_route_id=episode.wait_key,
    )
    job, queue, closed = await snapshot(db, owner, operation)
    assert closed["closed_at"] is not None
    assert job["status"] == "paused" and queue["state"] == "queued"
    assert json.loads(job["context"])["queued_feedback"] == "Use a comma."


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_reply_that_meets_the_start_of_a_sleep_is_kept(
    db, monkeypatch, tmp_path, lane
):
    """No sleep is seen, and one is admitted before the queue write."""
    owner, episode, identity = await waiting_job(db, monkeypatch, lane)
    controls = await controls_for(db, monkeypatch, tmp_path)
    name = (
        "queue_stateless_job_for_resume"
        if lane == "stateless"
        else "queue_job_for_resume"
    )
    write = getattr(db, name)

    async def asleep_just_before(*args, **kwargs):
        await admit(db, owner, episode, identity)
        return await write(*args, **kwargs)

    monkeypatch.setattr(db, name, asleep_just_before)
    assert await controls.internal_resume_job(
        str(owner),
        "Use a comma.",
        expected_status="waiting_for_reply",
        expected_route_id=episode.wait_key,
    )
    wake = await VMIdleLifecycleStore(db).get_open_for_owner(str(owner))
    assert wake["wake_requested"] and wake["wake_execution_requested"]
    job = await db.get_job(str(owner))
    assert job["status"] == "waiting_for_reply"
    context = json.loads(job["context"])
    assert context["queued_feedback"] == "Use a comma."
    assert UUID(context["queued_feedback_delivery_id"])


class HeldBeforeCommit:
    """The database, with the first transaction held open before its commit."""

    def __init__(self, db):
        self.db, self.ready, self.go = db, asyncio.Event(), asyncio.Event()
        self.pid = None

    def __getattr__(self, name):
        return getattr(self.db, name)

    @asynccontextmanager
    async def acquire(self):
        async with self.db.acquire() as conn:
            yield HeldConnection(conn, self)


class HeldConnection:
    def __init__(self, conn, held):
        self.conn, self.held = conn, held

    def __getattr__(self, name):
        return getattr(self.conn, name)

    @asynccontextmanager
    async def transaction(self):
        async with self.conn.transaction():
            yield
            self.held.pid = await self.conn.fetchval("SELECT pg_backend_pid()")
            self.held.ready.set()
            await self.held.go.wait()


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize("lane", ["stateless", "pinned"])
async def test_a_queue_write_behind_an_admitted_sleep_changes_nothing(
    db, monkeypatch, lane, commands
):
    owner, episode, identity = await waiting_job(db, monkeypatch, lane)
    held = HeldBeforeCommit(db)
    sleep = asyncio.create_task(admit(held, owner, episode, identity))
    await asyncio.wait_for(held.ready.wait(), 20)
    write = asyncio.create_task(
        db.queue_job_for_resume(
            str(owner),
            {"queued_feedback": "Use a comma."},
            expected_status="waiting_for_reply",
            expected_route_id=episode.wait_key,
            completion_commands_enabled=commands,
        )
    )
    await _wait_for_row_waiter(db, "%jobs%", {held.pid})
    held.go.set()
    operation, queued = await asyncio.gather(sleep, write)
    assert queued is False
    job = await db.get_job(str(owner))
    assert job["status"] == "waiting_for_reply" and job["freeze_data"]
    assert "queued_feedback" not in json.loads(job["context"])
    current = await VMIdleLifecycleStore(db).get_open_for_owner(str(owner))
    assert current["id"] == operation["id"] and not current["wake_requested"]


async def resume_with(db, controls, owner, text):
    return await controls.resume_job(
        str(owner),
        user={"id": "reviewer"},
        job=await db.get_job(str(owner)),
        request=JobResumeRequest(feedback=text),
        req=None,
    )


async def approve(db, controls, owner):
    return await controls.approve_job(
        str(owner),
        user={"id": "reviewer"},
        job=await db.get_job(str(owner)),
        request=None,
    )


@pytest.fixture
def minimal_execution_snapshot(monkeypatch):
    # The seeded execution snapshot is minimal; only its parser is replaced.
    monkeypatch.setattr(
        "orchestrator.services.manifest_execution_snapshot.srw_snapshot_config",
        lambda snapshot: ({}, {}),
    )


@pytest.mark.asyncio
async def test_a_phase_approval_and_a_later_text_share_one_wake(
    db, monkeypatch, tmp_path, minimal_execution_snapshot
):
    owner, episode, identity, command_id = await seed_phase_wait(db)
    controls = await controls_for(db, monkeypatch, tmp_path)
    wakes = []

    async def approve_then_write():
        for answer in (
            approve(db, controls, owner),
            resume_with(db, controls, owner, "And no header."),
        ):
            assert (await answer)["status"] == "waking"
            wakes.append(
                (await VMIdleLifecycleStore(db).get_open_for_owner(str(owner)))[
                    "wake_id"
                ]
            )

    operation, _, _ = await access_only_cycle(
        db,
        owner,
        episode,
        identity,
        execution_requested=True,
        finish=False,
        open_wake=approve_then_write,
    )
    assert wakes[0] is not None and wakes[0] == wakes[1]
    assert await VMIdleLifecycleStore(db).finish_wake(str(operation["id"]))
    job, queue, closed = await snapshot(db, owner, operation)
    context = json.loads(job["context"])
    assert job["status"] == "paused" and queue["state"] == "queued"
    assert closed["phase"] == "ready"
    assert context["queued_feedback"] == "And no header."
    assert context["_vm_idle_last_phase_approval"]["command_id"] == str(command_id)
    assert "_vm_idle_phase_approval" not in context


@pytest.mark.asyncio
async def test_a_text_keeps_the_job_open_against_a_later_final_approval(
    db, monkeypatch, tmp_path, minimal_execution_snapshot
):
    """As for a VM that is awake: the text sends the Job back to work, so the
    approval of the result it no longer stands by is refused, and visibly."""
    owner, episode, identity, _ = await seed_final_review(db)
    controls = await controls_for(db, monkeypatch, tmp_path)
    controls.dependencies.forge.is_initialized = False

    async def write_then_approve():
        assert (await resume_with(db, controls, owner, "Use a comma."))[
            "status"
        ] == "waking"
        with pytest.raises(HTTPException) as refused:
            await approve(db, controls, owner)
        assert refused.value.status_code == 409
        assert "sent back to work" in refused.value.detail

    operation, _, _ = await access_only_cycle(
        db,
        owner,
        episode,
        identity,
        execution_requested=True,
        finish=False,
        open_wake=write_then_approve,
    )
    assert await VMIdleLifecycleStore(db).finish_wake(str(operation["id"]))
    job, queue, closed = await snapshot(db, owner, operation)
    context = json.loads(job["context"])
    assert job["status"] == "paused" and queue["state"] == "queued"
    assert closed["terminal_source_command_id"] is None
    assert context["queued_feedback"] == "Use a comma."
    assert "_completion_control_claim" not in context


@pytest.mark.asyncio
async def test_a_text_after_an_opened_ide_holds_a_later_final_approval_too(
    db, monkeypatch, tmp_path, minimal_execution_snapshot
):
    """The VM woke for the IDE, and the text comes before that wake is finished."""
    owner, episode, identity, _ = await seed_final_review(db)
    controls = await controls_for(db, monkeypatch, tmp_path)
    controls.dependencies.forge.is_initialized = False
    operation, _, _ = await access_only_cycle(
        db, owner, episode, identity, execution_requested=False, finish=False
    )
    answer = await resume_with(db, controls, owner, "Use a comma.")
    assert answer["status"] == "waking"
    idle = VMIdleLifecycleStore(db)
    asked = await idle.get_operation(str(operation["id"]))
    assert asked["post_ready_resume_requested"]
    assert not asked["wake_execution_requested"]

    with pytest.raises(HTTPException) as refused:
        await approve(db, controls, owner)

    assert refused.value.status_code == 409
    assert "sent back to work" in refused.value.detail
    assert await idle.finish_wake(str(operation["id"]))
    job, queue, _ = await snapshot(db, owner, operation)
    assert job["status"] == "paused" and queue["state"] == "queued"
    assert json.loads(job["context"])["queued_feedback"] == "Use a comma."


@pytest.mark.asyncio
async def test_an_answer_after_the_timeout_notice_is_kept_while_asleep(
    db, monkeypatch, tmp_path
):
    owner, episode, identity = await seed_wait(db)
    thread = "d78144"
    await db.execute(
        "INSERT INTO job_message_routes"
        "(route_id,job_id,thread_id,state,blocking,user_delivery_at,total_deadline) "
        "VALUES($1,$2,$3,'user_direct',true,now(),$4)",
        UUID(episode.wait_key),
        owner,
        thread,
        datetime.now(timezone.utc) - timedelta(minutes=1),
    )
    await db.execute(
        "UPDATE jobs SET freeze_data=freeze_data || jsonb_build_object("
        "'thread_id',$2::text,'subject','Which separator?') WHERE id=$1",
        owner,
        thread,
    )
    controls = await controls_for(db, monkeypatch, tmp_path)
    dependencies = InboundReplyDependencies(
        store=db,
        notifier=SimpleNamespace(resolve_source=AsyncMock()),
        guard_completion_control=AsyncMock(),
        completion_dispatch_guard_kwargs=dict,
        internal_resume_job=controls.internal_resume_job,
        kick_officer_event_drain=lambda store: None,
    )

    async def tick():
        await reconcile_message_routes_once(
            db, resume_job=controls.internal_resume_job, notifier=AsyncMock()
        )
        return json.loads((await db.get_job(str(owner)))["context"])

    async def notice_then_answers():
        notice = (await tick())["queued_feedback"]
        assert "no answer arrived" in notice
        for text in ("Use a comma.", "And no header."):
            assert (
                await route_inbound_reply(
                    str(owner), thread, text, dependencies=dependencies
                )
            )[0] == "immediate_resume"
        # The route stays timed out and the Job frozen until the VM is awake;
        # the repair leg must not put its notice behind the answers.
        for _ in range(2):
            assert (await tick())[
                "queued_feedback"
            ] == f"{notice}\n\n---\n\nUse a comma.\n\n---\n\nAnd no header."

    operation, _, _ = await access_only_cycle(
        db,
        owner,
        episode,
        identity,
        execution_requested=True,
        finish=False,
        open_wake=notice_then_answers,
    )
    assert await VMIdleLifecycleStore(db).finish_wake(str(operation["id"]))
    job, queue, _ = await snapshot(db, owner, operation)
    assert job["status"] == "paused" and queue["state"] == "queued"
    assert json.loads(job["context"])["queued_feedback"].endswith(
        "\n\n---\n\nUse a comma.\n\n---\n\nAnd no header."
    )
    assert [
        row["message"]
        for row in await db.fetch(
            "SELECT message FROM message_log WHERE job_id=$1 AND direction='inbound' "
            "ORDER BY created_at",
            owner,
        )
    ] == ["Use a comma.", "And no header."]
