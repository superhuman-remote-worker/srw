"""A Delete that stops leaves the Job as it was, and a disk that nobody knows stays.

The Jobs have no charge, as in ``test_uncharged_vm_job_delete_real_postgres``. The
controller is the real one, in front of a faked Kubernetes.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import contextlib
import json
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.job_vm_without_charge import JobVMWithoutCharge
from tests.test_job_vm_never_made_real_postgres import Killed, no_wait  # noqa: F401
from tests.test_uncharged_vm_job_delete_real_postgres import (
    DELETED,
    LANES,
    made,  # noqa: F401
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_workspace_recovery_real_postgres import checkpoint_row_counts

UNKNOWN = (409, "vm_disk_unknown")


async def _an_editor_is_open(db, job):
    """And connected: that is an operation of the IDE. A tab alone holds nothing."""
    await db.execute(
        "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,"
        "provision_generation,vm_uid,kind,claimed_by,expires_at,max_expires_at) "
        "VALUES('job',$1,$2,$2,'ide','tab:operation:socket',"
        "clock_timestamp()+interval '1 hour',clock_timestamp()+interval '2 hours')",
        UUID(job.owner),
        uuid4(),
    )


async def _starts_on(job, disk):
    """The next pass of the dispatcher makes its VM, on this disk."""
    assert await job.start()
    vm = await job.record()
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
    assert job.disk_uid == disk


def _silent(job, monkeypatch):
    return monkeypatch.setattr(
        job.provisioner, "_query_http", AsyncMock(return_value=None)
    )


async def _is_named(job, caplog, kind, name, uid):
    """What the administrator needs is in the answer and in the log."""
    status, detail = await job.delete()
    assert (status, detail["code"]) == UNKNOWN
    for text in (detail["message"], caplog.text):
        assert name in text and uid in text and kind in text
    assert "An administrator has to look at it" in detail["message"]


def _administrator_removes(job, *kinds):
    for kind in kinds or ("pvc", "datavolumes"):
        name = f"agent-vm-{job.owner}" + ("-rootdisk" if kind != VM else "")
        job.cluster.objects.pop((kind, name), None)


VM = "virtualmachines"


# --- a Delete that stops -----------------------------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["created", "paused"])
@pytest.mark.parametrize(
    "stops", ["silent", "editor", "killed_before", "killed_inside", "goes_on"]
)
async def test_the_job_starts_on_its_disk_after_a_delete_that_stopped(
    db, monkeypatch, made, stops, status, lane
):
    """It waits for its next VM, and the disk is of the one before."""
    job = await made("a_disk", lane)
    disk = job.disk_uid
    await db.execute("UPDATE jobs SET status=$1::text", status)
    before = await job.as_it_is()

    with monkeypatch.context() as now:
        answer = None
        if stops == "silent":
            _silent(job, now)
            answer = (503, "vm_check_failed")
        elif stops == "editor":
            await _an_editor_is_open(db, job)
            answer = (503, "job_editor_open")
        elif stops == "goes_on":
            now.setattr(db, "cancel_job_on_conn", AsyncMock(return_value=False))
            answer = (503, "vm_in_use")
        elif stops == "killed_before":
            now.setattr(
                JobVMWithoutCharge, "_takes_over", AsyncMock(side_effect=Killed)
            )
        else:
            now.setattr(db, "cancel_job_on_conn", AsyncMock(side_effect=Killed))
        if answer is None:
            with pytest.raises(Killed):
                await job.answer()
        else:
            assert await job.answer() == answer

    assert await job.as_it_is() == before
    await db.execute("DELETE FROM vm_idle_access_leases")
    await _starts_on(job, disk)


@pytest.mark.asyncio
@LANES
async def test_the_dispatcher_is_faster_than_the_delete(db, monkeypatch, made, lane):
    """It asks for the VM between the question and the end of the Job."""
    job = await made("a_disk", lane)
    disk = job.disk_uid
    takes_over = JobVMWithoutCharge._takes_over

    async def later(*args):
        await _starts_on(job, disk)
        return await takes_over(*args)

    with monkeypatch.context() as now:
        now.setattr(JobVMWithoutCharge, "_takes_over", later)
        assert await job.answer() == (503, "vm_in_use")

    assert await job.status() == "created"
    vm = await job.record()
    assert (vm["status"], job.disk_uid) == ("created", disk)
    assert (VM, f"agent-vm-{job.owner}") in job.cluster.objects


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("waits", [True, False])
async def test_a_dispatcher_that_loaded_the_job_before_the_click(
    db, monkeypatch, made, waits, lane
):
    """It goes on after the Job has ended. No request is sent any more, and what it
    wrote does not hold the Delete."""
    job = await made("a_disk", lane)
    if waits:
        await job.waits()
    takes_over = JobVMWithoutCharge._takes_over

    async def then(*args):
        await takes_over(*args)
        with contextlib.suppress(asyncpg.PostgresError):
            assert not await job.start()

    with monkeypatch.context() as now:
        now.setattr(JobVMWithoutCharge, "_takes_over", then)
        await job.answer()
    assert (VM, f"agent-vm-{job.owner}") not in job.cluster.objects

    for _ in range(2):
        if await job.row() is None or await job.answer() == DELETED:
            break
    await job.is_gone()


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("stops", ["killed", "silent"])
async def test_a_delete_goes_on_where_it_stopped(db, monkeypatch, made, stops, lane):
    """The Job has ended, in one step with the record of its disk."""
    job = await made("a_disk", lane)
    disk = job.disk_uid
    takes_over = JobVMWithoutCharge._takes_over

    with monkeypatch.context() as now:

        async def then(*args):
            await takes_over(*args)
            if stops == "killed":
                raise Killed
            _silent(job, now)

        now.setattr(JobVMWithoutCharge, "_takes_over", then)
        if stops == "killed":
            with pytest.raises(Killed):
                await job.answer()
        else:
            assert (await job.answer())[0] == 503
    assert await job.status() == "cancelled"
    vm = await job.record()
    assert (vm["status"], vm["rootdisk"], job.disk_uid) == ("deleted", "kept", disk)

    assert await job.answer() == DELETED
    await job.is_gone()


# --- a disk that nobody knows ------------------------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("now", ["resumed", "waits", "kept", "failed"])
async def test_the_first_answer_does_not_decide_whose_disk_it_is(
    db, monkeypatch, made, caplog, now, lane
):
    """The controller is silent, and then it names a disk that no record knows."""
    job = await made("a_disk", lane)
    name = f"agent-vm-{job.owner}-rootdisk"
    if now == "waits":
        await job.waits()
    elif now == "kept":
        await db.execute(
            "UPDATE jobs SET status='completed',"
            "context=(context-'last_vm')||jsonb_build_object('vm',context->'last_vm')"
        )
    elif now == "failed":
        repaired = job.breaks("never_sent")
        await job.fails_to_start()
        repaired()
    stranger = job.cluster.put_claim_back(job.owner)["uid"]
    before = await job.as_it_is()

    with monkeypatch.context() as silent:
        _silent(job, silent)
        assert await job.answer() == (503, "vm_check_failed")
    assert await job.as_it_is() == before
    for _ in range(2):
        await _is_named(job, caplog, "volume claim", name, stranger)
        assert await job.as_it_is() == before
    assert await checkpoint_row_counts(db, UUID(job.owner)) != (0, 0, 0)
    assert job.disk_uid == stranger

    _administrator_removes(job)
    for _ in range(2):
        if (last := await job.answer()) == DELETED:
            break
    assert last == DELETED
    await job.is_gone()


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("before", ["nothing", "a_disk"])
async def test_files_put_back_are_the_jobs_once_a_vm_has_run_on_them(
    db, made, tmp_path, caplog, before, lane
):
    """Two starts fail, each Resume takes the files along, and the third works."""
    job = await made(before, lane)
    name = f"agent-vm-{job.owner}-rootdisk"
    repaired = job.breaks("vm")
    await job.fails_to_start()
    files = job.cluster.put_claim_back(job.owner)["uid"]

    for _ in range(2):
        await _is_named(job, caplog, "volume claim", name, files)
        assert await job.resume(tmp_path) == (200, "queued")
        assert job.disk_uid == files
        await job.fails_to_start()
    await _is_named(job, caplog, "volume claim", name, files)
    repaired()

    assert await job.resume(tmp_path) == (200, "queued")
    await _starts_on(job, files)
    # Made, and nobody has reached it yet.
    await db.execute("UPDATE jobs SET status='paused'")
    assert await job.answer() == UNKNOWN
    await job.provisioner._set_vm_context(job.owner, {"ssh_verified_at": 1.0})
    vm = await job.record()
    assert legacy.names_the_disk([vm], files) is True


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("made_by", ["nobody", "the_vm_before", "an_older_controller"])
async def test_what_an_older_version_left(db, made, caplog, made_by, lane):
    """It wrote only that a creation had failed. The disk says who made it, and a
    clean-up of the VM before says which disk that one had."""
    job = await made("a_disk", lane)
    name = f"agent-vm-{job.owner}-rootdisk"
    before = (await job.context())["last_vm"]["provision_generation"]
    repaired = job.breaks("never_sent")
    await job.fails_to_start()
    repaired()
    context = await job.context()
    context.pop("last_vm", None)
    for key in ("replaced_vm", "previous_rootdisk", "rootdisk"):
        context["vm"].pop(key, None)
    await db.execute("UPDATE jobs SET context=$1::jsonb", json.dumps(context))
    if made_by == "an_older_controller":
        # It marked no disk. The end of the VM before was one that kept this one.
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,"
            "pvc_uid,source,request_id,intent_digest,completed_at,outcome) VALUES("
            "$1,'job',$2,$3,'job_terminal_vm_release',$1,'an intent',"
            "clock_timestamp(),'completed')",
            uuid4(),
            UUID(job.owner),
            UUID(job.disk_uid),
        )
        volume = job.cluster.objects["datavolumes", name]
        volume["metadata"]["annotations"] = {}
    else:
        _administrator_removes(job)
        job.cluster.make_disk(
            job.owner, before if made_by == "the_vm_before" else str(uuid4())
        )

    if made_by == "nobody":
        await _is_named(job, caplog, "volume claim", name, job.disk_uid)
        return
    assert await job.answer() == DELETED
    await job.is_gone()


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("what", ["label", "volume", "vm"])
async def test_what_has_the_name_and_is_not_of_the_job_is_named(
    db, made, caplog, what, lane
):
    """Waiting does not help, so the person is not told to wait."""
    job = await made("a_disk", lane)
    name = f"agent-vm-{job.owner}-rootdisk"
    if what == "label":
        claim = job.cluster.disk(job.owner)["metadata"]
        claim["labels"]["srw.io/owner-id"] = str(uuid4())
        kind, uid, there = "volume claim", claim["uid"], ("pvc", "datavolumes")
    elif what == "volume":
        del job.cluster.objects["pvc", name]
        volume = job.cluster.objects["datavolumes", name]
        kind, uid, there = "DataVolume", volume["metadata"]["uid"], ("datavolumes",)
    else:
        job.cluster.make_vm(job.owner, str(uuid4()))
        name = f"agent-vm-{job.owner}"
        uid = job.cluster.objects[VM, name]["metadata"]["uid"]
        kind, there = "the VM", (VM,)
    before = await job.as_it_is()

    for _ in range(2):
        await _is_named(job, caplog, kind, name, uid)
    assert await job.as_it_is() == before

    _administrator_removes(job, *there)
    if what == "vm":
        for key in [key for key in job.cluster.objects if key[0] in ("pod", VMI)]:
            del job.cluster.objects[key]
    assert await job.answer() == DELETED
    await job.is_gone()


VMI = "virtualmachineinstances"


# --- the last question -------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["receipt", "volume"])
async def test_the_row_is_asked_for_its_proof_before_the_snapshot_goes(
    db, monkeypatch, made, missing
):
    job = await made("a_disk")
    context = await job.context()
    context["vm"] = context.pop("last_vm") | {"rootdisk": None}
    await db.execute(
        "UPDATE jobs SET status='completed',context=$1::jsonb", json.dumps(context)
    )
    volume = job.cluster.objects["datavolumes", f"agent-vm-{job.owner}-rootdisk"]
    _administrator_removes(job)
    if missing == "receipt":
        generation = str(uuid4())
        context["vm"]["replaced_vm"] = {"provision_generation": generation}
        await db.execute("UPDATE jobs SET context=$1::jsonb", json.dumps(context))
    controls = job.controls()
    snapshots = controls.dependencies.snapshot_service = AsyncMock(is_available=True)
    monkeypatch.setattr(job, "controls", lambda: controls)
    if missing == "volume":
        # It comes back after the first question.
        archive = controls.dependencies.archive_and_cleanup_workspace

        async def and_a_volume(*args, **kwargs):
            job.cluster.objects["datavolumes", volume["metadata"]["name"]] = volume
            return await archive(*args, **kwargs)

        controls.dependencies.archive_and_cleanup_workspace = and_a_volume

    status, _code = await job.answer()

    assert status == (503 if missing == "receipt" else 409)
    assert await job.row() is not None
    snapshots.delete_snapshot.assert_not_awaited()


@pytest.mark.asyncio
async def test_a_name_that_only_an_older_record_has(db, made):
    """The current record was cut short, and the one that it carries has the VM."""
    job = await made("a_disk")
    context = await job.context()
    context["vm"] = {"status": "deleted", "replaced_vm": context.pop("last_vm")}
    await db.execute(
        "UPDATE jobs SET status='failed',context=$1::jsonb", json.dumps(context)
    )

    for _ in range(3):
        if (last := await job.answer()) == DELETED:
            break
    assert last == DELETED
    await job.is_gone()
