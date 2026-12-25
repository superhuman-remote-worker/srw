"""A person's Delete of a VM Job that cannot be done now costs the Job nothing.

On real PostgreSQL with the real Delete, Resume and recovery store. The VM
controller, SSH and the snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
from fastapi import HTTPException

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import job_delete_check
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.completion_control import CompletionControl
from orchestrator.services.completion_runtime import CompletionControlBoundary
from orchestrator.services.dispatch_guards import VM_RECYCLE
from orchestrator.services.job_workspace_runtime import resume_missing_workspace
from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
    complete_vm_cleanup_permit,
    vm_cleanup_request_identity,
)
from tests._vm_delete_audit import only_its_own_disk_went
from tests.test_job_control_operations import _operations
from tests.test_job_vm_final_save_real_postgres import (
    COMMANDS,
    _all_admissions,
    _background,
    _base_db,  # noqa: F401
    _charged_job,
    _clicks,
    _context,
    _db_fixture,  # noqa: F401
    _delete_by_person,
    _dispatcher,
    _failed_boot,
    _lease,
    _next_vm_disk,
    _nothing_is_left,
    _recycles,
    _schema_applied,  # noqa: F401
    _set_status,
    _set_vm,
    _ticks,
    _time_passes,
    _vm,
    _vm_admissions,
    _was_admitted_before,
    charged_db,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)

LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
DISK_IS_BEING_DELETED = (
    409,
    {
        "code": "job_disk_being_deleted",
        "message": "The disk of this job is being deleted. Delete the job again to "
        "finish.",
    },
)


@pytest.fixture(autouse=True)
def _checkpoints_in_postgres(monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")


async def _has_talked(db, owner):
    """The conversation of the Job, and a backend that a Resume asks for."""
    await db.execute(
        "CREATE TABLE IF NOT EXISTS checkpoints (thread_id TEXT, "
        "checkpoint_ns TEXT DEFAULT '', checkpoint_id TEXT, "
        "parent_checkpoint_id TEXT, type TEXT, checkpoint JSONB DEFAULT '{}', "
        "metadata JSONB DEFAULT '{}', "
        "PRIMARY KEY(thread_id,checkpoint_ns,checkpoint_id))"
    )
    await db.execute(
        "INSERT INTO checkpoints(thread_id,checkpoint_id) VALUES($1,'cp-1')",
        str(owner),
    )
    await db.execute(
        "UPDATE jobs SET config_override=COALESCE(config_override,'{}')||"
        '\'{"workspace":{"backend":"vm"}}\' WHERE id=$1',
        owner,
    )


async def _conversation(db, owner):
    return await db.fetchval(
        "SELECT count(*) FROM checkpoints WHERE thread_id=$1", str(owner)
    )


async def _everything(db, owner):
    """The Job's row, its conversation and what is recorded about its VM."""
    row = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", owner))
    return row, await _conversation(db, owner), await _all_admissions(db, owner)


async def _resume(db, owner, tmp_path, *, commands=False, trip=None):
    """What a person gets who clicks Resume."""
    control = None
    if commands:
        control = CompletionControlBoundary(
            SimpleNamespace(
                dependencies=SimpleNamespace(
                    commands_enabled=lambda: True, logger=logging.getLogger(__name__)
                ),
                control=lambda: CompletionControl(
                    db, SimpleNamespace(enqueue_job=None)
                ),
            )
        )
    operations = _operations(
        tmp_path,
        store=db,
        completion_control=control,
        completion_commands_enabled=commands,
    )
    d = operations.dependencies
    d.redispatch_livelock_trip.return_value = trip
    d.get_vm_context.side_effect = vm_provisioner_module._extract_vm_context
    d.resume_missing_workspace.side_effect = lambda job: resume_missing_workspace(
        job, dependencies=SimpleNamespace(vm_mode=lambda: "same-cluster")
    )
    job = {**await db.get_job(str(owner)), "execution_harness_adapter": None}
    try:
        answer = await operations.resume_job_internal(
            str(owner),
            user={"id": uuid4()} if trip else None,
            job=job,
            request=(
                JobResumeRequest(feedback="Use a shorter text.")
                if job["status"] == "pending_review"
                else None
            ),
        )
    except HTTPException as exc:
        return exc.status_code, exc.detail
    return answer["status"]


async def _asleep(db, monkeypatch, status):
    """Its files are saved and the reaper gave its VM back. The disk is kept."""
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, status=status
    )
    store.works, store.strict = True, False
    await _ticks(db, owner, reconciler, 1)
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _all_admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    await _has_talked(db, owner)
    return owner, controller


async def _kept_by(db, owner, controller, source):
    """The keep of its disk was that of another clean-up."""
    _, _, request_id, digest, _ = vm_cleanup_request_identity(
        owner_kind="job",
        owner_id=owner,
        identity=await controller.capture_vm_teardown_identity(str(owner)),
        source=source,
        purge_disk=False,
    )
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        assert "UPDATE 1" == await conn.execute(
            "UPDATE vm_workspace_cleanup_admissions "
            "SET source=$2,request_id=$3,intent_digest=$4 "
            "WHERE owner_id=$1 AND source='lifecycle_vm_delete'",
            owner,
            source,
            request_id,
            digest,
        )
        assert "UPDATE 1" == await conn.execute(
            "UPDATE vm_resource_cleanup_stop_receipts SET intent_digest=$2 "
            "WHERE job_id=$1",
            owner,
            digest,
        )


async def _kept_by_the_dispatcher(db, monkeypatch, status, lane="pinned", *, charged):
    """The dispatcher has given a VM back that did not start. The disk is kept."""
    owner, controller, reconciler = await _failed_boot(
        db, monkeypatch, charged=charged, lane=lane
    )
    await _recycles(db, controller, owner)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert (await _dispatcher(db, controller, owner, after_s=2000))[0] == VM_RECYCLE
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", "completed")]
    await _set_status(db, owner, status)
    await _has_talked(db, owner)
    return owner, controller, reconciler


# --- a disk that this version cannot delete ----------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("status", ["waiting_for_reply", "pending_review", "reviewing"])
async def test_a_job_whose_disk_cannot_be_deleted_yet_is_as_before(
    charged_db, monkeypatch, tmp_path, status, commands
):
    """PostgreSQL does not let a Delete purge a disk that a suspension kept."""
    db = charged_db
    owner, controller = await _asleep(db, monkeypatch, status)
    await _kept_by(db, owner, controller, "job_workspace_suspension")
    before = await _everything(db, owner)

    for _ in range(2):
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)

        assert refused.value.status_code == 409
        assert refused.value.detail["code"] == "job_disk_delete_needs_update"
        said = refused.value.detail["message"]
        assert "Nothing was deleted" in said and "update" in said
        assert await _everything(db, owner) == before
        assert controller.disk_present

    assert before[1] == 1
    # The purge itself would have been refused too, and that costs nothing either.
    monkeypatch.setattr(
        job_delete_check, "refuse_a_delete_that_cannot_finish", AsyncMock()
    )
    with pytest.raises(HTTPException) as refused:
        await _delete_by_person(db, controller, owner)
    assert refused.value.status_code == 503
    assert await _everything(db, owner) == before
    assert controller.disk_present

    assert await _resume(db, owner, tmp_path, commands=commands) == "queued"
    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert await _conversation(db, owner) == 1
    assert await _next_vm_disk(db, owner) == controller.identity["pvc_uid"]


async def _refused_for_open_access(db, monkeypatch, *, charged):
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "paused", charged=charged
    )
    before = await _everything(db, owner)
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)
    # Somebody opens the IDE after the Delete looked at the VM.
    capture = controller.capture_vm_teardown_identity

    async def opened(*args, **kwargs):
        await _lease(db, owner, controller.identity, closed="NULL")
        return await capture(*args, **kwargs)

    monkeypatch.setattr(controller, "capture_vm_teardown_identity", opened)

    assert (await click())[0] == 503

    monkeypatch.setattr(controller, "capture_vm_teardown_identity", capture)
    assert await _everything(db, owner) == before
    assert controller.disk_present
    await db.execute("UPDATE vm_idle_access_leases SET closed_at=clock_timestamp()")
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=charged)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["waiting_for_reply", "pending_review", "failed"])
@pytest.mark.parametrize(
    "kept_by", ["lifecycle_vm_delete", "legacy_vm_recovery_release"]
)
async def test_a_kept_disk_goes_with_the_job(
    charged_db, monkeypatch, status, lane, kept_by
):
    """The reaper kept it, or the recovery of an older version."""
    db = charged_db
    owner, controller = await _asleep(db, monkeypatch, "waiting_for_reply")
    await _kept_by(db, owner, controller, kept_by)
    await _set_status(db, owner, status)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    disk = controller.identity["pvc_uid"]
    click = _clicks(db, monkeypatch, controller, owner, charged=True)

    assert await click() == ("deleted", "")

    await _nothing_is_left(db, controller, owner, charged=True)
    await only_its_own_disk_went(db, owner, disk)


@pytest.mark.asyncio
async def test_a_job_of_the_shared_pool_whose_disk_cannot_be_deleted_is_as_before(
    charged_db, monkeypatch
):
    """Its Delete cancels the Job first. This is asked before that."""
    db = charged_db
    owner, controller = await _asleep(db, monkeypatch, "waiting_for_reply")
    await _kept_by(db, owner, controller, "job_workspace_suspension")
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)
    before = await _everything(db, owner)

    with pytest.raises(HTTPException) as refused:
        await _delete_by_person(db, controller, owner)

    assert refused.value.detail["code"] == "job_disk_delete_needs_update"
    assert await _everything(db, owner) == before


@pytest.mark.asyncio
async def test_a_delete_that_open_access_refuses_leaves_the_job_as_it_was(
    charged_db, monkeypatch
):
    await _refused_for_open_access(charged_db, monkeypatch, charged=True)


@pytest.mark.asyncio
async def test_a_delete_that_open_access_refuses_leaves_the_job_as_it_was_uncharged(
    db, monkeypatch
):
    await _refused_for_open_access(db, monkeypatch, charged=False)


async def _resumed_during_the_delete(db, monkeypatch, tmp_path, status, *, charged):
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, status, charged=charged
    )
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)
    capture = controller.capture_vm_teardown_identity

    async def resumed(*args, **kwargs):
        identity = await capture(*args, **kwargs)
        assert await _resume(db, owner, tmp_path) == "queued"
        return identity

    monkeypatch.setattr(controller, "capture_vm_teardown_identity", resumed)

    if status == "failed" and not charged:
        assert await click() == (409, job_delete_check.job_running().message)
    else:
        assert (await click())[0] == 503

    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", "completed")]
    assert await _conversation(db, owner) == 1
    assert controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_job_that_is_resumed_during_its_delete_keeps_its_disk(
    charged_db, monkeypatch, tmp_path, status
):
    """The Resume comes between the Delete's look at the disk and its admission."""
    await _resumed_during_the_delete(
        charged_db, monkeypatch, tmp_path, status, charged=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_job_that_is_resumed_during_its_delete_keeps_its_disk_uncharged(
    db, monkeypatch, tmp_path, status
):
    await _resumed_during_the_delete(db, monkeypatch, tmp_path, status, charged=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("left", ["kept_disk", "running_vm"])
async def test_only_the_delete_itself_removes_the_conversation(
    charged_db, monkeypatch, left
):
    """After the workspace is gone. It is not lost when that step fails."""
    db = charged_db
    if left == "kept_disk":
        owner, controller, _reconciler = await _kept_by_the_dispatcher(
            db, monkeypatch, "paused", charged=True
        )
    else:
        owner, controller, _reconciler, _store = await _charged_job(
            db, monkeypatch, status="waiting_for_reply"
        )
        del controller.attest_vm_cleanup_stop
        controller.vmi_uid = controller.identity["vmi_uid"]
        await _has_talked(db, owner)
    prune, pruned = db.delete_checkpoint_thread, []

    async def watched(thread_id, *, strict=False, for_delete=False):
        pruned.append((strict, for_delete, controller.disk_present))
        return await prune(thread_id, strict=strict, for_delete=for_delete)

    monkeypatch.setattr(db, "delete_checkpoint_thread", watched)
    click = _clicks(db, monkeypatch, controller, owner, charged=True)

    assert await click() == ("deleted", "")

    assert pruned == [(True, True, False)]
    await _nothing_is_left(db, controller, owner, charged=True)


# --- a purge that did not get through ----------------------------------------


async def _resume_waits_for_the_purge(
    db, monkeypatch, tmp_path, status, lane, commands, *, charged
):
    owner, controller, reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, status, lane, charged=charged
    )
    controller.accepts = False
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)

    assert (await click())[0] == 503

    assert ("public_vm_delete", None) in await _vm_admissions(db, owner)
    ended = "cancelled" if status == "paused" else status
    refused = DISK_IS_BEING_DELETED
    if lane == "stateless":
        # There the Delete marks the Job before it begins, and that is asked first.
        refused = (409, "Job lifecycle cleanup is already in progress")
    for _ in range(2):
        assert await _resume(db, owner, tmp_path, commands=commands) == refused
        context = await _context(db, owner)
        assert context["vm"]["rootdisk"] == "kept" and "last_vm" not in context
        assert "_completion_control_claim" not in context
        assert (await db.get_job(str(owner)))["status"] == ended
        await _background(db, controller, owner, reconciler)
    controller.accepts = True
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=charged)


@pytest.mark.asyncio
@COMMANDS
@LANES
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_resume_waits_for_the_purge_of_the_kept_disk(
    charged_db, monkeypatch, tmp_path, status, lane, commands
):
    """The controller refused to delete the disk once. No other VM can take it."""
    await _resume_waits_for_the_purge(
        charged_db, monkeypatch, tmp_path, status, lane, commands, charged=True
    )


@pytest.mark.asyncio
@COMMANDS
@LANES
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_resume_waits_for_the_purge_of_the_kept_disk_uncharged(
    db, monkeypatch, tmp_path, status, lane, commands
):
    await _resume_waits_for_the_purge(
        db, monkeypatch, tmp_path, status, lane, commands, charged=False
    )


@pytest.mark.asyncio
@COMMANDS
@LANES
async def test_a_resume_waits_for_a_vm_delete_and_goes_on_after_it(
    charged_db, monkeypatch, tmp_path, lane, commands
):
    """By "delete VM" on an ended Job, which stays."""
    from orchestrator.services.job_controls import JobControlOperations

    db = charged_db
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "failed", lane, charged=True
    )
    controller.accepts = False
    control = JobControlOperations(
        SimpleNamespace(
            store=db,
            vm_provisioner=controller,
            recovery_store=VMWorkspaceRecoveryStore(db),
            require_editable=AsyncMock(),
        )
    )
    # The second: this fake answers for a disk that is still there.
    with pytest.raises((HTTPException, asyncpg.CheckViolationError)):
        await control.delete_vm(str(owner))

    assert (
        await _resume(db, owner, tmp_path, commands=commands) == DISK_IS_BEING_DELETED
    )

    assert (await _vm(db, owner))["rootdisk"] == "kept"
    controller.accepts = True
    assert (await control.delete_vm(str(owner)))["status"] == "deleting"
    assert not controller.disk_present
    assert await _resume(db, owner, tmp_path, commands=commands) == "queued"


@pytest.mark.asyncio
@COMMANDS
async def test_a_job_that_was_stopped_for_its_restarts_waits_too(
    charged_db, monkeypatch, tmp_path, commands
):
    """Its Resume has a write of its own."""
    db = charged_db
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "paused", charged=True
    )
    trip = {"state": "tripped", "generation": str(uuid4())}
    await db.execute(
        "UPDATE jobs SET context=context||jsonb_build_object("
        "'_lease_recovery',$2::jsonb) WHERE id=$1",
        owner,
        json.dumps(trip),
    )
    controller.accepts = False
    click = _clicks(db, monkeypatch, controller, owner, charged=True)
    assert (await click())[0] == 503

    assert (
        await _resume(db, owner, tmp_path, commands=commands, trip=trip)
        == DISK_IS_BEING_DELETED
    )

    assert (await db.get_job(str(owner)))["status"] == "cancelled"
    controller.accepts = True
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("write", ["shed", "queue"])
async def test_a_resume_that_waited_for_the_delete_sees_its_purge(
    charged_db, monkeypatch, write
):
    """The Delete holds the Job's row while it admits the purge."""
    db = charged_db
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "failed", charged=True
    )
    identity = await controller.capture_vm_teardown_identity(str(owner))
    async with db.acquire() as conn, conn.transaction():
        permit = await acquire_vm_cleanup_permit(
            VMWorkspaceRecoveryStore(db),
            owner_kind="job",
            owner_id=str(owner),
            identity=identity,
            source="public_vm_delete",
            purge_disk=True,
            _conn=conn,
        )
        assert permit.allowed
        resumed = asyncio.create_task(
            db.shed_workspace_context(str(owner), "vm")
            if write == "shed"
            else db.queue_job_for_resume(str(owner), {}, expected_status="failed")
        )
        await asyncio.sleep(0.3)
        assert not resumed.done()

    assert await resumed is False
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    assert (await db.get_job(str(owner)))["status"] == "failed"


# --- the recovery of an older version, during an update ----------------------


async def _old_recovery(db, monkeypatch, lane, *, charged):
    """An orchestrator of the older version replaces a silent VM."""
    owner, controller, reconciler = await _failed_boot(
        db, monkeypatch, charged=charged, lane=lane
    )
    await _set_vm(db, owner, status="ready", provisioning=None)
    controller.running = True
    await _set_status(db, owner, "paused")
    store = VMWorkspaceRecoveryStore(db)
    identity = await controller.capture_vm_teardown_identity(str(owner))
    cleanup = await acquire_vm_cleanup_permit(
        store,
        owner_kind="job",
        owner_id=str(owner),
        identity=identity,
        source="legacy_vm_recovery_release",
        purge_disk=False,
    )
    assert cleanup.allowed
    return owner, controller, reconciler, store, identity, cleanup


@pytest.mark.asyncio
@LANES
async def test_the_pass_leaves_a_running_old_recovery_alone(
    charged_db, monkeypatch, lane
):
    """During an update both versions run. The old one finishes what it began."""
    db = charged_db
    (
        owner,
        controller,
        reconciler,
        store,
        identity,
        cleanup,
    ) = await _old_recovery(db, monkeypatch, lane, charged=True)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=True),
    )
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts(owner_kind,owner_id,"
        "scope,provisioner,runtime_incarnation) VALUES('job',$1,'vm','vm',$2)",
        owner,
        identity.provision_generation,
    )
    controller.vm_present = False
    await _set_vm(db, owner, status="deleted")
    [manager] = reconciler.managers

    await _was_admitted_before(db, owner, 14)
    assert await manager.settle_open_deletes() == 0
    assert await _vm_admissions(db, owner) == [("legacy_vm_recovery_release", None)]
    assert (
        await store.take_over_job_vm_recycle(cleanup.admission_id, str(owner), identity)
        is None
    )
    await complete_vm_cleanup_permit(
        store, cleanup, outcome="completed", provisioner=controller
    )
    assert await _vm_admissions(db, owner) == [
        ("legacy_vm_recovery_release", "completed")
    ]


@pytest.mark.asyncio
@LANES
async def test_the_pass_takes_over_an_old_recovery_that_was_left(
    charged_db, monkeypatch, lane
):
    db = charged_db
    owner, controller, reconciler, *_ = await _old_recovery(
        db, monkeypatch, lane, charged=True
    )
    await _set_status(db, owner, "failed")
    [manager] = reconciler.managers
    await manager.settle_open_deletes()
    assert await _vm_admissions(db, owner) == [("legacy_vm_recovery_release", None)]

    await _was_admitted_before(db, owner, 16)
    await manager.settle_open_deletes()

    assert [source for source, _ in await _vm_admissions(db, owner)] == [
        "dispatcher_vm_recycle"
    ]


async def _delete_waits_for_an_old_recovery(db, monkeypatch, lane, *, charged):
    owner, controller, reconciler, *_ = await _old_recovery(
        db, monkeypatch, lane, charged=charged
    )
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)

    assert (await click())[0] == 503

    assert await _vm_admissions(db, owner) == [("legacy_vm_recovery_release", None)]
    assert not controller.deletes
    await _was_admitted_before(db, owner, 16)
    for _ in range(4):
        await _background(db, controller, owner, reconciler)
        said = await click()
        if said == ("deleted", ""):
            break
        assert said[0] == 503
    await _nothing_is_left(db, controller, owner, charged=charged)


@pytest.mark.asyncio
@LANES
async def test_a_delete_waits_for_a_running_old_recovery(charged_db, monkeypatch, lane):
    await _delete_waits_for_an_old_recovery(charged_db, monkeypatch, lane, charged=True)


@pytest.mark.asyncio
@LANES
async def test_a_delete_waits_for_a_running_old_recovery_uncharged(
    db, monkeypatch, lane
):
    await _delete_waits_for_an_old_recovery(db, monkeypatch, lane, charged=False)
