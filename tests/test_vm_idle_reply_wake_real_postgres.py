"""A blocking reply cannot bypass ownership of a retained VM idle operation."""

import asyncio
import json
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
import pytest_asyncio

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services.vm_idle_access import VMIdleAccessStore
from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore
from tests.test_vm_idle_access_wake_lineage_real_postgres import access_only_cycle
from tests.test_vm_idle_lifecycle_real_postgres import (
    _schema,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    seed_wait,
)
from tests.test_vm_idle_terminal_review_real_postgres import controls_for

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
async def test_concurrent_route_replies_have_one_durable_winner(db):
    owner, episode, identity = await seed_wait(db)
    operation = await admit(db, owner, episode, identity)
    idle = VMIdleLifecycleStore(db)
    answers = ("Use a comma.", "Use a tab.")
    results = await asyncio.gather(
        *(
            idle.request_wake(
                str(owner),
                execution_requested=True,
                expected_route_id=episode.wait_key,
                context_merge={"queued_feedback": answer},
            )
            for answer in answers
        )
    )
    assert sum(result is not None for result in results) == 1
    job = await db.get_job(str(owner))
    context = json.loads(job["context"])
    assert (
        context["queued_feedback"]
        == answers[next(i for i, result in enumerate(results) if result)]
    )
    assert UUID(context["queued_feedback_delivery_id"])
    before = await snapshot(db, owner, operation)
    assert (
        await idle.request_wake(
            str(owner),
            execution_requested=True,
            expected_route_id=episode.wait_key,
            context_merge={"queued_feedback": "Third answer."},
        )
        is None
    )
    assert await snapshot(db, owner, operation) == before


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
async def test_attested_finish_rollback_and_replay_keep_one_reply(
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
        before_second = await snapshot(db, owner, operation)
        assert not await controls.internal_resume_job(
            str(owner),
            "Use a tab.",
            expected_status="waiting_for_reply",
            expected_route_id=episode.wait_key,
        )
        assert await snapshot(db, owner, operation) == before_second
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
    assert context["queued_feedback"] == "Use a comma."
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
    db, monkeypatch, tmp_path, texts
):
    owner, episode, identity = await seed_wait(db)
    controls = await controls_for(db, monkeypatch, tmp_path)
    # The seeded execution snapshot is minimal; only its parser is replaced.
    monkeypatch.setattr(
        "orchestrator.services.manifest_execution_snapshot.srw_snapshot_config",
        lambda snapshot: ({}, {}),
    )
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
    expected = "\n\n".join(text for text in texts if text)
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
