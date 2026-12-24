"""What a person said last about a finished phase is what the job does.

``context.approved_phase_boundary`` stays on a pinned job until its agent used
it, so every write that queues feedback has to take an older approval back,
and a control that lost a race must not write one.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore
from shared.job_steering import context_delivery_key
from shared.phase_boundary_approval import PHASE_APPROVAL_KEY, phase_approval_context
from tests.test_b11_job_dispatcher import FakeStore, _deps, dispatch_pending_jobs
from tests.test_job_control_operations import _operations
from tests.test_pinned_job_delivery_real_postgres import _due_pinned_route
from tests.test_vm_idle_lifecycle_real_postgres import (
    db as _db_fixture,
    postgres_db_fixture,  # noqa: F401
    pg_dsn,  # noqa: F401
    _schema,
    _schema_applied,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_idle_phase_approval_real_postgres import (
    seed_phase_wait,
    suspend_phase_wait,
)
from tests.test_vm_workspace_recovery_real_postgres import (
    ensure_langgraph_checkpoint_schema,
)

db = _db_fixture

STOP = {
    "freeze_type": "phase_boundary",
    "phase_type": "tactical",
    "phase_number": 1,
    "timestamp": "2026-12-23T13:05:00.123456",
}
APPROVED = phase_approval_context(STOP)
CHANGE = "Not this plan. Change X."
FEEDBACK = {"queued_feedback": CHANGE, "queued_feedback_reason": "review"}


async def _stopped_job(db, lane: str = "pinned"):
    job_id = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,freeze_data) "
        "VALUES('phases','pending_review',$1,$2::jsonb) RETURNING id",
        lane,
        json.dumps(STOP),
    )
    return str(job_id)


async def _approved_job(db):
    """Approved, and no agent took it yet."""
    job_id = await _stopped_job(db)
    assert await db.queue_job_for_resume(
        job_id, APPROVED, expected_status="pending_review"
    )
    assert (await _context(db, job_id))[PHASE_APPROVAL_KEY]
    return job_id


async def _context(db, job_id) -> dict:
    return json.loads(await db.fetchval("SELECT context FROM jobs WHERE id=$1", job_id))


async def _refused_resume(db, tmp_path, job_id, feedback=None):
    before = await db.fetchrow(
        "SELECT status,freeze_data,context FROM jobs WHERE id=$1", UUID(str(job_id))
    )
    with pytest.raises(HTTPException) as refused:
        await _resume(db, tmp_path, job_id, feedback)
    assert refused.value.status_code == 422
    assert refused.value.detail["code"] == "feedback_required"
    assert before == await db.fetchrow(
        "SELECT status,freeze_data,context FROM jobs WHERE id=$1", UUID(str(job_id))
    )


async def _resume(db, tmp_path, job_id, feedback=None):
    """The public Resume, as the route calls it."""
    job = await db.get_job(str(job_id))
    # The seeded VM job has no whole execution document.
    job.pop("execution_harness_adapter", None)
    return await _operations(tmp_path, store=db).resume_job_internal(
        str(job_id),
        user={"id": str(uuid4())},
        job=job,
        request=JobResumeRequest(feedback=feedback),
    )


# --- A Resume is no approval --------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("status", ["pending_review", "cancelled", "failed"])
async def test_a_resume_without_feedback_is_refused_at_the_review_of_a_phase(
    db, tmp_path, lane, status
):
    """Cancelled there, the job keeps the stop, and nobody approved it."""
    job_id = await _stopped_job(db, lane)
    await db.execute("UPDATE jobs SET status=$2 WHERE id=$1", UUID(job_id), status)

    await _refused_resume(db, tmp_path, job_id)
    await _refused_resume(db, tmp_path, job_id, " \n")


# --- Every write that queues feedback ----------------------------------------


async def _public_resume(db, tmp_path, job_id):
    assert (await _resume(db, tmp_path, job_id, CHANGE))["status"] == "queued"


async def _reply(db, tmp_path, job_id):
    operations = _operations(tmp_path, store=db)
    assert await operations.internal_resume_job(job_id, CHANGE, "reply")


async def _before_a_direct_delivery(db, tmp_path, job_id):
    assert await db.merge_job_context(job_id, FEEDBACK)


async def _resume_that_lifts_a_hold(db, tmp_path, job_id):
    await db.execute(
        "UPDATE jobs SET context=context||$2::jsonb WHERE id=$1",
        job_id,
        json.dumps({"_operator_pause_hold": {"version": 1, "hold_id": "hold-1"}}),
    )
    assert await db.queue_job_for_resume(
        job_id, FEEDBACK, lift_operator_pause_hold="hold-1"
    )


async def _acknowledged_lost_leases(db, tmp_path, job_id):
    await db.execute(
        "UPDATE jobs SET context=context||$2::jsonb WHERE id=$1",
        job_id,
        json.dumps({"_lease_recovery": {"state": "tripped", "generation": "trip-1"}}),
    )
    assert await db.acknowledge_lease_recovery_circuit(
        job_id,
        expected_status="paused",
        expected_generation="trip-1",
        acknowledged_by={"kind": "user", "id": "u"},
        context_merge=FEEDBACK,
    )


async def _resume_without_a_vm(db, tmp_path, job_id):
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        job_id,
        json.dumps({"freeze_type": "vm_upgrade_required", "command": "sudo ls"}),
    )
    await _operations(tmp_path, store=db).resume_job_without_vm_internal(
        job_id, decided_by="alice", reason=None, denied=False
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "write",
    [
        _public_resume,
        _reply,
        _before_a_direct_delivery,
        _resume_that_lifts_a_hold,
        _acknowledged_lost_leases,
        _resume_without_a_vm,
    ],
)
async def test_later_feedback_takes_the_approval_back(db, tmp_path, write):
    """An agent that accepts the resume drops the feedback keys from the job.
    With the approval still there, its next dispatch would skip the review."""
    job_id = await _approved_job(db)

    await write(db, tmp_path, job_id)

    context = await _context(db, job_id)
    assert context["queued_feedback"]
    assert PHASE_APPROVAL_KEY not in context


@pytest.mark.asyncio
async def test_a_queue_write_without_feedback_keeps_the_approval(db, tmp_path):
    job_id = await _approved_job(db)

    await _resume(db, tmp_path, job_id)
    assert await db.merge_job_context(job_id, {"evidence_manifest": {}})

    assert (await _context(db, job_id))[PHASE_APPROVAL_KEY] == (
        APPROVED[PHASE_APPROVAL_KEY]
    )


# --- A pinned job whose VM sleeps at the stop --------------------------------


async def _sleeping_vm_job(db, monkeypatch):
    owner, _, _, revision, episode, identity = await _due_pinned_route(db, monkeypatch)
    store = VMIdleLifecycleStore(db)
    operation = await store.admit_release(
        str(owner),
        episode_id=episode["episode_id"],
        revision=revision,
        identity=identity,
    )
    claimed = await store.claim(str(operation["id"]), claimant="t")
    assert await store.record_pinned_terminal(claimed, claimant="t")
    assert await store.record_pinned_stop(claimed, claimant="t", absence="exact_absent")
    await store.release_claim(
        str(operation["id"]), token=claimed["claim_token"], claimant="t"
    )
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2)",
        owner,
        identity["generation"],
    )
    assert await store.complete_release(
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
    await db.execute(
        "UPDATE jobs SET status='pending_review',freeze_data=$2::jsonb WHERE id=$1",
        owner,
        json.dumps(STOP),
    )
    return SimpleNamespace(
        db=db,
        id=owner,
        store=store,
        operation_id=str(operation["id"]),
        identity=identity,
        episode=episode,
        revision=revision,
    )


async def _sleeping_stateless_job(db, monkeypatch):
    for key, value in {
        "WORKSPACE_IDLE_RELEASE_ENABLED": "true",
        "VM_CREATION_RETRY_ENABLED": "true",
        "VM_REMOTE_OPERATION_PROTOCOL_ENABLED": "true",
        "VM_MODE": "same-cluster",
        "VM_PERSISTENT_ROOTDISK": "true",
    }.items():
        monkeypatch.setenv(key, value)
    await _schema(db)
    owner, episode, identity, _ = await seed_phase_wait(db)
    store, operation = await suspend_phase_wait(db, owner, episode, identity)
    return SimpleNamespace(
        db=db,
        id=owner,
        store=store,
        operation_id=str(operation["id"]),
        identity=identity,
    )


async def _approve_asleep(job, monkeypatch):
    """What the Approve of a sleeping job commits: the intent and the wake."""
    command_id = str(uuid4())
    monkeypatch.setattr(
        "orchestrator.services.vm_idle_phase_approval.finalized_phase_source",
        AsyncMock(
            return_value={"command_id": command_id, "semantics": {"freeze": STOP}}
        ),
    )
    intent = {
        "version": 1,
        "operation_id": job.operation_id,
        "command_id": command_id,
        "episode_id": job.episode["episode_id"],
        "episode_revision": job.revision,
        "phase_type": STOP["phase_type"],
        "phase_number": STOP["phase_number"],
        "generation": job.identity["generation"],
    }
    await job.db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{_vm_idle_phase_approval}',"
        "$2::jsonb) WHERE id=$1",
        job.id,
        json.dumps(intent),
    )
    assert await job.store.request_wake(str(job.id), execution_requested=True)


async def _vm_up(job) -> None:
    wake = await job.store.get_operation(job.operation_id)
    successor = {
        "generation": str(wake["wake_generation"]),
        "vm_uid": str(uuid4()),
        "vmi_uid": str(uuid4()),
        "launcher_uid": str(uuid4()),
        "pvc_uid": job.identity["pvc_uid"],
    }
    context = await _context(job.db, job.id)
    context["last_vm"] = context["vm"]
    context["vm"] = {
        "status": "ready",
        "idle_wake_operation_id": job.operation_id,
        "provision_generation": successor["generation"],
        "vm_uid": successor["vm_uid"],
        "vmi_uid": successor["vmi_uid"],
        "active_pod_uid": successor["launcher_uid"],
        "rootdisk_pvc_uid": successor["pvc_uid"],
    }
    await job.db.execute(
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1", job.id, json.dumps(context)
    )
    assert await job.store.mark_wake_ready(job.operation_id, **successor)


async def _queued_after_the_wake(job) -> dict:
    """The job is queued for its next agent."""
    assert await job.store.finish_wake(job.operation_id)
    row = await job.db.fetchrow(
        "SELECT status,freeze_data FROM jobs WHERE id=$1", job.id
    )
    assert (row["status"], row["freeze_data"]) == ("paused", None)
    return await _context(job.db, job.id)


async def _awake(job) -> dict:
    await _vm_up(job)
    return await _queued_after_the_wake(job)


@pytest.mark.asyncio
async def test_a_resume_without_feedback_leaves_a_sleeping_job_asleep(
    db, monkeypatch, tmp_path
):
    job = await _sleeping_vm_job(db, monkeypatch)

    await _refused_resume(db, tmp_path, job.id)

    assert (
        await db.fetchval(
            "SELECT wake_id FROM vm_idle_operations WHERE id=$1", job.operation_id
        )
        is None
    )


@pytest.mark.asyncio
async def test_opening_the_workspace_of_a_sleeping_job_approves_nothing(
    db, monkeypatch
):
    job = await _sleeping_vm_job(db, monkeypatch)

    assert await job.store.request_wake(
        str(job.id),
        execution_requested=False,
        access_kind="ide",
        access_claimant="reviewer",
    )

    assert PHASE_APPROVAL_KEY not in await _context(db, job.id)


@pytest.mark.asyncio
async def test_feedback_during_the_wake_takes_the_approval_back(
    db, monkeypatch, tmp_path
):
    job = await _sleeping_vm_job(db, monkeypatch)
    await _approve_asleep(job, monkeypatch)

    assert (await _resume(db, tmp_path, job.id, CHANGE))["status"] == "waking"

    context = await _awake(job)
    assert context["queued_feedback"] == CHANGE
    assert PHASE_APPROVAL_KEY not in context


@pytest.mark.asyncio
async def test_feedback_during_the_wake_is_worked_on_before_an_approval(
    db, monkeypatch, tmp_path
):
    job = await _sleeping_vm_job(db, monkeypatch)
    await _resume(db, tmp_path, job.id, CHANGE)

    await _refused_resume(db, tmp_path, job.id)
    await _approve_asleep(job, monkeypatch)

    context = await _awake(job)
    assert context["queued_feedback"] == CHANGE
    assert PHASE_APPROVAL_KEY not in context


@pytest.mark.asyncio
async def test_a_second_feedback_during_the_wake_joins_the_first(
    db, monkeypatch, tmp_path
):
    job = await _sleeping_vm_job(db, monkeypatch)

    # The third is a double click.
    for feedback in (CHANGE, "And shorten Y.", "And shorten Y."):
        await _resume(db, tmp_path, job.id, feedback)

    context = await _awake(job)
    assert context["queued_feedback"] == f"{CHANGE}\n\n---\n\nAnd shorten Y."


@pytest.mark.asyncio
async def test_feedback_that_repeats_words_of_the_first_is_kept(
    db, monkeypatch, tmp_path
):
    job = await _sleeping_vm_job(db, monkeypatch)
    joined = "Do not continue\n\n---\n\ncontinue"

    # The last two repeat what is queued: one text, and all of it.
    for feedback in ("Do not continue", "continue", "continue", joined):
        await _resume(db, tmp_path, job.id, feedback)

    assert (await _awake(job))["queued_feedback"] == joined


@pytest.mark.asyncio
async def test_feedback_is_worked_on_when_the_vm_is_already_up(
    db, monkeypatch, tmp_path
):
    """Opening the workspace woke the VM, and the wake is not finished yet."""
    job = await _sleeping_vm_job(db, monkeypatch)
    assert await job.store.request_wake(
        str(job.id),
        execution_requested=False,
        access_kind="ide",
        access_claimant="reviewer",
    )
    await _vm_up(job)

    await _resume(db, tmp_path, job.id, CHANGE)
    await _refused_resume(db, tmp_path, job.id)

    context = await _queued_after_the_wake(job)
    assert context["queued_feedback"] == CHANGE
    assert PHASE_APPROVAL_KEY not in context


@pytest.mark.asyncio
@pytest.mark.parametrize("left_over", [None, "Shorten Y."])
async def test_an_older_delivery_does_not_count_for_feedback_during_the_wake(
    db, monkeypatch, tmp_path, left_over
):
    """A stateless claim removes the feedback its checkpoint already holds.

    The same words at an earlier stop, or a delivered text still on the row,
    are not the feedback the person gave now.
    """
    job = await _sleeping_stateless_job(db, monkeypatch)
    if left_over:
        await db.merge_job_context(
            str(job.id),
            {"queued_feedback": left_over, "queued_feedback_delivery_id": "delivered"},
        )

    assert (await _resume(db, tmp_path, job.id, CHANGE))["status"] == "waking"

    context = await _awake(job)
    delivered = (
        context_delivery_key("feedback", left_over, delivery_id="delivered")
        if left_over
        else context_delivery_key(
            "feedback", CHANGE, companion=context["queued_feedback_reason"]
        )
    )
    await ensure_langgraph_checkpoint_schema(db)
    await db.execute(
        "INSERT INTO checkpoints(thread_id,checkpoint_ns,checkpoint_id,checkpoint) "
        "VALUES($1,'','cp','{}'::jsonb)",
        str(job.id),
    )
    await db.consume_job_guidance(
        str(job.id), feedback_keys=[delivered], checkpoint_id="cp"
    )
    assert CHANGE in (await _context(db, job.id)).get("queued_feedback", "")


# --- A job that changes its lane ---------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("feedback", [None, CHANGE])
async def test_the_approval_moves_to_the_pinned_lane_with_the_job(db, feedback):
    """The stateless mark (``worker_resume_id``) says nothing to a pinned agent."""
    job_id = await _stopped_job(db, "stateless")
    await db.execute(
        "UPDATE jobs SET config_override=$2::jsonb WHERE id=$1",
        job_id,
        json.dumps({"workspace": {"backend": "vm"}}),
    )
    assert await db.queue_stateless_job_for_resume(
        job_id,
        {"queued_feedback": feedback} if feedback else None,
        expected_status="pending_review",
    )
    store = FakeStore(stateless=[await db.get_job(job_id)])
    store.acquire = db.acquire

    await dispatch_pending_jobs(
        dependencies=_deps(store, stateless_worker_enabled=True)
    )

    assert (
        await db.fetchval("SELECT execution_lane FROM jobs WHERE id=$1", job_id)
        == "pinned"
    )
    context = await _context(db, job_id)
    assert context.get(PHASE_APPROVAL_KEY) == (
        None if feedback else APPROVED[PHASE_APPROVAL_KEY]
    )


# --- The approval that lost a race -------------------------------------------


@pytest.mark.asyncio
async def test_an_approval_that_lost_to_a_cancel_answers_409(db, tmp_path):
    job_id = await _stopped_job(db)
    seen = await db.get_job(job_id)
    await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", job_id)
    operations = _operations(tmp_path, store=db)
    operations.dependencies.subjob_output.resolve_job_repo = AsyncMock(
        return_value=("repo", "job/branch")
    )

    with pytest.raises(HTTPException) as refused:
        await operations.approve_job_internal(job_id, user={"id": "reviewer"}, job=seen)

    assert refused.value.status_code == 409
    assert (
        await db.fetchval("SELECT status FROM jobs WHERE id=$1", job_id) == "cancelled"
    )
    assert PHASE_APPROVAL_KEY not in await _context(db, job_id)


# --- Nobody brings an approval along -----------------------------------------


@pytest.mark.asyncio
async def test_a_new_job_carries_no_approval(db):
    created = await db.create_job("phases", context={**APPROVED, "note": "kept"})

    context = await _context(db, created["id"])
    assert context["note"] == "kept"
    assert PHASE_APPROVAL_KEY not in context
