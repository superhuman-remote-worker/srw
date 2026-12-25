"""The next VM of a Job or a Session gets its kept disk, or it is not made.

On real PostgreSQL, with the real dispatcher, Resume, provisioner and handlers of the
VM controller. Only Kubernetes and the clock are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
import logging
import threading
import time
from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from fastapi import HTTPException
from kubernetes.client import ApiException

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import job_controls, snapshot_service, vm_kept_disk
from orchestrator.services.job_vm_final_save import claim_digest, writers_digest
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_VOLUME_MISSING,
    RESTORE_VOLUME_REPLACED,
    VOLUME_NOT_CHECKED_MESSAGE,
    VOLUME_REPLACED_MESSAGE,
    old_files_are_saved,
    pending_notice_fields,
)
from orchestrator.services.vm_creation_retry_store import disk_is_gone
from orchestrator.services.vm_idle_public import read_vm_idle_states
from orchestrator.services.vm_provisioning_cleanup import VM_DISK_IS_UNCHECKED
from orchestrator.services.vm_workspace_recovery_store import cleanup_intent_digest
from tests.test_job_end_saves_first_real_postgres import _unchecked
from tests.test_job_gets_its_next_vm_real_postgres import Dispatcher
from tests.test_job_vm_never_made_real_postgres import (
    _is_deleted,
    _job,
    no_wait,  # noqa: F401
)
from tests.test_job_vm_final_save_real_postgres import _lease
from tests.test_kept_disk_survives_failed_creation_real_postgres import (
    _kept_by_the_reaper,
)
from tests.test_snapshot_service import FakeS3, _write_tar
from tests.test_uncharged_vm_job_delete_real_postgres import LANES
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from shared.workspace_restore_notice import GIT_NOTICE, SAVED_COPY_NOTICE
from vm_controller import controller as controller_module

db = _db_fixture
MISSING = {"state": "wake_held", "reason_code": "volume_missing"}
REPLACED = {"state": "wake_held", "reason_code": "volume_replaced"}
GOES_ON = job_controls.WORKSPACE_VOLUME_GIVEN_UP_MESSAGE
CLIENT = httpx.AsyncClient


def _names(owner):
    return [(kind, f"agent-vm-{owner}-rootdisk") for kind in ("datavolumes", "pvc")]


def _goes(owner):
    """The disk is lost: nothing has its name any more. Returns what brings it back."""
    objects = owner.cluster.objects
    lost = {key: objects.pop(key) for key in _names(owner.owner)}
    return lambda: objects.update(lost)


def _made(owner):
    return owner.requests.count("POST")


def _deleted(owner):
    return [kind for kind in owner.cluster.deleted if kind != "lease"]


async def _page(owner):
    return (
        await read_vm_idle_states(
            owner.db, owner_kind=owner.kind, owner_ids=[owner.owner]
        )
    ).get(owner.owner)


def _said(caplog, owner):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.WARNING
        and record.name.startswith("orchestrator.")
        and owner.owner in record.getMessage()
    ]


async def _waiting(db, monkeypatch, lane="pinned"):
    """A Job that starts again. An agent worked in its VM, which is gone, and its disk
    was kept."""
    job = await _job(db, monkeypatch, "a_disk", lane)
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{last_vm,namespace}',"
        "to_jsonb($2::text))||$3::jsonb WHERE id=$1",
        UUID(job.owner),
        controller_module.VM_NAMESPACE,
        json.dumps({WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY: {"version": 1}}),
    )
    # With a second Job in the test it would ask somebody else.
    job.provisioner._http_client = CLIENT(
        transport=httpx.MockTransport(job._controller_answers),
        base_url="http://controller.test",
    )
    return job, Dispatcher(monkeypatch, job)


async def _made_on_a_new_disk(job, dispatcher, monkeypatch):
    """Its disk goes between the dispatcher's look and the creation, so the controller
    makes a new one. Returns both."""
    disk = job.disk_uid
    make = job.controller.http_create

    async def late(request):
        if job.disk_uid == disk:
            _goes(job)
        return await make(request)

    monkeypatch.setattr(job.controller, "http_create", late)
    await dispatcher.passes(3)
    new = job.disk_uid
    assert new not in (None, disk) and _made(job) == 1
    assert await _held(job) == (RESTORE_VOLUME_MISSING, disk)
    return disk, new


async def _held(job):
    record = (await job.context()).get("workspace_restore") or {}
    return record.get("held") and (record["last_error"], record["vm_disk"])


async def _click(job, tmp_path, *, person=True, feedback=None):
    """The answer of the real Resume, with its text."""
    try:
        answer = await job.resume_controls(tmp_path).resume_job_internal(
            job.owner,
            request=JobResumeRequest(feedback=feedback) if feedback else None,
            user={"id": str(uuid4())} if person else None,
            job=await job.row(),
        )
    except HTTPException as refused:
        return refused.status_code, refused.detail
    return answer["status"], answer["message"]


class Store:
    """The real snapshot service on a bucket of our own."""

    def __init__(self, db, monkeypatch, tmp_path):
        self.s3, self.tmp_path, self.days = FakeS3(), tmp_path, 0
        self.service = snapshot_service.SnapshotService()
        self.service._available, self.service._bucket = True, "bucket"
        self.service._s3, self.service._db = self.s3, db
        monkeypatch.setattr(snapshot_service, "snapshot_service", self.service)

    async def save(self, job, files, *, whole=False):
        """The archive of a VM of this Job, each a day after the last one. ``whole``:
        after the last thing it did."""
        at = (datetime.now(timezone.utc) + timedelta(days=self.days)).isoformat()
        self.days += 1
        manifest = {
            "size_compressed_bytes": len(files),
            "source_type": "vm",
            "created_at": at,
        }
        archive = _write_tar(self.tmp_path, "env.tar.zst", files)
        assert await self.service.upload_snapshot(job.owner, archive, manifest)
        if whole:
            await _unchecked(
                job.db,
                "UPDATE jobs SET context=jsonb_set(context,'{last_vm,final_save}',"
                "$2::jsonb) WHERE id=$1",
                UUID(job.owner),
                json.dumps(
                    {
                        "saved_at": at,
                        "claim": claim_digest(await job.context()),
                        "others": writers_digest(None),
                        "began_at": time.time(),
                    }
                ),
            )

    def kept(self, job, disk):
        """What it has of this disk, and no later save can push out."""
        name = f"jobs/{job.owner}/history/volume-{disk}/env.tar.zst"
        return self.s3.store.get(name)

    def is_down(self, monkeypatch):
        """No copy can be made. Returns what ends that."""

        def down(*_args, **_how):
            raise OSError("no answer")

        works = self.s3.copy
        monkeypatch.setattr(self.s3, "copy", down)
        return lambda: monkeypatch.setattr(self.s3, "copy", works)

    def is_silent(self, monkeypatch, at="get_object"):
        """This request is not answered until the returned event is set, or the test
        has taken far too long."""
        works, answers = getattr(self.s3, at), threading.Event()

        def silent(*args, **how):
            answers.wait(30)
            return works(*args, **how)

        monkeypatch.setattr(self.s3, at, silent)
        monkeypatch.setitem(vm_kept_disk.keep_saved_copy.__kwdefaults__, "wait_s", 0.05)
        return answers


async def _rows(job):
    """The clean-ups of its disks. The controller's note that it takes a disk that is
    there is none."""
    return [
        tuple(row)
        for row in await job.db.fetch(
            "SELECT source,outcome,pvc_uid::text FROM vm_workspace_cleanup_admissions "
            "WHERE owner_id=$1 AND source<>'controller_rootdisk_adopt' "
            "ORDER BY admitted_at",
            UUID(job.owner),
        )
    ]


# --- a Job --------------------------------------------------------------------


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("durable", [False, True])
async def test_a_job_gets_no_vm_on_an_empty_disk(
    db, monkeypatch, tmp_path, caplog, lane, durable
):
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", str(durable).lower())
    disk = job.disk_uid
    _goes(job)

    await dispatcher.passes(4)

    assert _made(job) == 0 and job.disk_uid is None
    assert "vm" not in await job.context()
    assert not await db.fetchval("SELECT count(*) FROM vm_creation_retries")
    assert await _held(job) == (RESTORE_VOLUME_MISSING, disk)
    assert await _page(job) == MISSING
    assert await _rows(job) == []
    [line] = _said(caplog, job)
    assert disk in line and "until a person resumes it" in line

    # Only a person decides that.
    status, text = await _click(job, tmp_path, person=False)
    assert (status, text) == (409, job_controls._ONLY_A_PERSON_MESSAGE)
    assert await _held(job)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("copy", [None, "older", "whole"])
async def test_a_person_lets_it_go_on_without_its_files(
    db, monkeypatch, tmp_path, lane, copy
):
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    store = Store(db, monkeypatch, tmp_path)
    if copy is not None:
        await store.save(job, b"files", whole=copy == "whole")
    disk = job.disk_uid
    _goes(job)
    await dispatcher.passes(2)

    status, text = await _click(job, tmp_path)

    assert (status, text) == (
        "queued",
        GOES_ON
        + {
            None: "",
            "older": job_controls._OLDER_COPY_MESSAGE,
            "whole": job_controls._SAVED_COPY_MESSAGE,
        }[copy],
    )
    assert not await _held(job) and await _page(job) != MISSING
    assert await _rows(job) == [("job_kept_disk_missing", "missing", disk)]
    vm = await dispatcher.passes(3)
    assert _made(job) == 1
    assert vm["status"] == "created"
    assert vm["rootdisk_pvc_uid"] == job.disk_uid not in (None, disk)
    assert await _told(job, dispatcher) == GIT_NOTICE + SAVED_COPY_NOTICE * (
        copy == "whole"
    )
    # The saves of the new disk do not push it out.
    for _ in range(5):
        await store.save(job, b"new files")
    assert store.kept(job, disk) == (copy and b"files")


async def _told(job, dispatcher):
    """What its agent is told, once its VM is there."""
    await _unchecked(
        job.db, "UPDATE jobs SET repo_name='a-repo' WHERE id=$1", UUID(job.owner)
    )
    await dispatcher.passes(2)
    return pending_notice_fields(await job.context()).get("workspace_notice")


@pytest.mark.asyncio
@LANES
async def test_a_vm_on_a_new_disk_does_not_push_the_copy_out(
    db, monkeypatch, tmp_path, lane
):
    """It can be saved before anybody has accepted."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk, _new = await _made_on_a_new_disk(job, dispatcher, monkeypatch)

    for _ in range(5):
        await store.save(job, b"new files")

    status, text = await _click(job, tmp_path)
    assert (status, text) == ("queued", GOES_ON + job_controls._SAVED_COPY_MESSAGE)
    assert store.kept(job, disk) == b"files"


@pytest.mark.asyncio
@pytest.mark.parametrize("answers", ["while it is held", "after the resume", "never"])
async def test_a_copy_that_cannot_be_kept_is_not_promised(
    db, monkeypatch, tmp_path, answers
):
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    _goes(job)
    monkeypatch.setattr(vm_kept_disk, "COPY_PAUSE_S", 0)
    works_again = store.is_down(monkeypatch)
    await dispatcher.passes(2)
    assert await _held(job) and store.kept(job, disk) is None
    if answers == "while it is held":
        works_again()
        await dispatcher.passes()
        assert store.kept(job, disk) == b"files"

    _status, text = await _click(job, tmp_path)

    kept = answers == "while it is held"
    assert text == GOES_ON + job_controls._SAVED_COPY_MESSAGE * kept
    if answers == "after the resume":
        works_again()
    await dispatcher.passes(3)
    kept = answers != "never"
    assert await _told(job, dispatcher) == GIT_NOTICE + SAVED_COPY_NOTICE * kept
    assert store.kept(job, disk) == (b"files" if kept else None)


@pytest.mark.asyncio
async def test_a_store_that_is_silent_stops_no_other_job(db, monkeypatch, tmp_path):
    """Two Jobs are held, and that many may get a workspace at the same time."""
    store = Store(db, monkeypatch, tmp_path)
    held = [await _waiting(db, monkeypatch) for _ in range(2)]
    for job, _dispatcher in held:
        await store.save(job, b"files", whole=True)
        _goes(job)
    answers = store.is_silent(monkeypatch)
    try:
        for job, dispatcher in held:
            async with asyncio.timeout(10):
                await dispatcher.passes(2)
            assert await _held(job)
        other, dispatcher = await _waiting(db, monkeypatch)
        # It is newer than both.
        async with asyncio.timeout(10):
            await dispatcher.passes(2)
        assert _made(other) == 1
        assert not answers.is_set()
    finally:
        answers.set()
    await _copies_end()
    for job, _dispatcher in held:
        assert vm_kept_disk.vm_disk_hold(await job.context())[0]
        assert (await job.context())["workspace_restore"]["kept_copy"] == "whole"


async def _copies_end():
    copies = vm_kept_disk._copies.values()
    if running := [copy.task for copy in copies if copy.ended_at is None]:
        await asyncio.wait(running, timeout=20)


@pytest.mark.asyncio
@pytest.mark.parametrize("asks", ["a later pass", "a person"])
async def test_a_store_that_failed_is_left_alone_for_a_while(
    db, monkeypatch, tmp_path, asks
):
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    _goes(job)
    keep, asked = store.service.keep_archive_of_volume, []

    async def fails(job_id, *args, **how):
        asked.append(job_id)
        return len(asked) > 1 and await keep(job_id, *args, **how)

    monkeypatch.setattr(store.service, "keep_archive_of_volume", fails)

    await dispatcher.passes(5)
    assert asked == [job.owner]

    if asks == "a person":
        status, text = await _click(job, tmp_path)
        assert text == GOES_ON + job_controls._SAVED_COPY_MESSAGE
    else:
        monkeypatch.setattr(vm_kept_disk, "COPY_PAUSE_S", 0)
        await dispatcher.passes()
        monkeypatch.setattr(vm_kept_disk, "COPY_PAUSE_S", 300)
    assert asked == [job.owner] * 2
    # Once it is made, nobody asks again.
    await dispatcher.passes(5)
    assert asked == [job.owner] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize("silent", ["get_object", "copy"])
async def test_a_person_does_not_wait_for_a_slow_store(
    db, monkeypatch, tmp_path, silent
):
    """The copy is made all the same, before a VM on a new disk can be saved."""
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    _goes(job)
    monkeypatch.setattr(job_controls, "PERSON_WAITS_S", 0.2)
    answers = store.is_silent(monkeypatch, silent)
    try:
        async with asyncio.timeout(10):
            await dispatcher.passes(2)
            assert await _held(job)
            assert await _click(job, tmp_path) == ("queued", GOES_ON)
            assert await dispatcher.passes(2) is None
        assert _made(job) == 0 and not answers.is_set()
    finally:
        answers.set()
    await _copies_end()

    await dispatcher.passes(3)

    assert _made(job) == 1
    assert await _told(job, dispatcher) == GIT_NOTICE + SAVED_COPY_NOTICE
    for _ in range(4):
        await store.save(job, b"new files")
    assert store.kept(job, disk) == b"files"


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize("copy", ["quick", "slow"])
async def test_a_cancel_while_the_resume_waits_for_the_copy_stays(
    db, monkeypatch, tmp_path, lane, commands, copy
):
    """The Resume reads the Job again after that. It does not start a Job that
    somebody has cancelled in the meantime."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    job.commands = commands
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    _goes(job)
    answers = store.is_silent(monkeypatch, "copy")
    if copy == "quick":
        answers.set()
    monkeypatch.setattr(job_controls, "PERSON_WAITS_S", 2)
    keep = job_controls.keep_saved_copy

    async def and_a_person_cancels(*args, **how):
        kept, said = await asyncio.gather(keep(*args, **how), job.cancel())
        assert (kept, said) == ("whole" if copy == "quick" else None, "cancelled")
        return kept

    monkeypatch.setattr(job_controls, "keep_saved_copy", and_a_person_cancels)
    try:
        await dispatcher.passes(2)
        assert await _held(job)
        assert await _click(job, tmp_path) == (
            409,
            job_controls.JOB_STATE_CONFLICT_DETAIL,
        )
    finally:
        answers.set()
    await _copies_end()

    await dispatcher.passes(3)
    assert await job.status() == "cancelled"
    assert _made(job) == 0
    # Nobody has accepted that its files are gone.
    assert ("job_kept_disk_missing", "missing", disk) not in await _rows(job)


@pytest.mark.asyncio
async def test_the_first_save_of_the_new_disk_makes_the_copy_at_the_latest(
    db, monkeypatch, tmp_path
):
    """The store did not answer while its VM was made. It has to, for a save."""
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    _goes(job)
    works_again = store.is_down(monkeypatch)
    await dispatcher.passes(2)
    assert await _click(job, tmp_path) == ("queued", GOES_ON)
    await dispatcher.passes(3)
    assert await _told(job, dispatcher) == GIT_NOTICE
    assert _made(job) == 1 and store.kept(job, disk) is None
    works_again()

    # Nobody answers there: what counts is what it does before it reads the files.
    assert not await store.service.capture_vm_snapshot(
        job.owner, ssh_host="127.0.0.1", ssh_port=1
    )

    for _ in range(4):
        await store.save(job, b"new files")
    assert store.kept(job, disk) == b"files"


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_went_with_its_vm_has_a_copy_too(
    db, monkeypatch, tmp_path, lane
):
    """As on an installation without persistent disks: the Job waited, its VM was
    saved and deleted, and nobody has to accept anything."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    store = Store(db, monkeypatch, tmp_path)
    await _unchecked(
        db,
        "UPDATE jobs SET status='paused',context=context #- '{last_vm,rootdisk}' "
        "WHERE id=$1",
        UUID(job.owner),
    )
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    _goes(job)

    await dispatcher.passes(3)

    assert _made(job) == 1 and job.disk_uid not in {None, disk}
    assert await _told(job, dispatcher) == GIT_NOTICE + SAVED_COPY_NOTICE
    for _ in range(4):
        await store.save(job, b"new files")
    assert store.kept(job, disk) == b"files"


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["a person", "a critic", "a child"])
async def test_what_somebody_wrote_after_the_save_is_missing(
    db, monkeypatch, tmp_path, who
):
    """A critic carries only a flag, another child the record of the VM. The Job's own
    record is put aside by then."""
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    vm = (await job.context())["last_vm"] | {"vm_name": f"agent-vm-{job.owner}"}
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{last_vm}',$2::jsonb) WHERE id=$1",
        UUID(job.owner),
        json.dumps(vm),
    )
    await store.save(job, b"files", whole=True)
    if who == "a person":
        names = {"generation": vm["provision_generation"], "vm_uid": vm["vm_uid"]}
        await _lease(db, UUID(job.owner), names)
    else:
        works_there = (
            {"vm": vm} if who == "a child" else {"inherits_parent_workspace": True}
        )
        await _unchecked(
            db,
            "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context) "
            "VALUES('child','completed','pinned',$1,$2::jsonb)",
            UUID(job.owner),
            json.dumps({WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY: {}, **works_there}),
        )
    disk = job.disk_uid
    _goes(job)
    await dispatcher.passes(2)

    assert await _click(job, tmp_path) == (
        "queued",
        GOES_ON + job_controls._OLDER_COPY_MESSAGE,
    )
    await dispatcher.passes(3)
    assert await _told(job, dispatcher) == GIT_NOTICE
    assert store.kept(job, disk) == b"files"


@pytest.mark.asyncio
@pytest.mark.parametrize("told", [False, True])
async def test_a_copy_that_a_person_deletes_is_not_named_any_more(
    db, monkeypatch, tmp_path, told
):
    """``told``: the Job goes on already, and its agent has the notice."""
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    _goes(job)
    await dispatcher.passes(2)
    assert store.kept(job, disk) == b"files"
    if told:
        await _click(job, tmp_path)
        await dispatcher.passes(3)
        assert await _told(job, dispatcher) == GIT_NOTICE + SAVED_COPY_NOTICE

    assert await store.service.delete_snapshot(job.owner)

    assert store.kept(job, disk) is None
    if not told:
        assert await _click(job, tmp_path) == ("queued", GOES_ON)
        await dispatcher.passes(3)
    # Nor after the next save.
    for _ in range(2):
        assert await _told(job, dispatcher) == GIT_NOTICE
        assert not old_files_are_saved(await job.context())
        await store.save(job, b"new files")


@pytest.mark.asyncio
async def test_an_archive_of_the_new_disk_is_not_the_old_ones(
    db, monkeypatch, tmp_path
):
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    works_again = store.is_down(monkeypatch)
    disk, _new = await _made_on_a_new_disk(job, dispatcher, monkeypatch)
    works_again()
    await store.save(job, b"new files")

    await dispatcher.passes()

    assert await _click(job, tmp_path) == ("queued", GOES_ON)
    assert store.kept(job, disk) is None


@pytest.mark.asyncio
async def test_a_disk_that_is_lost_later_has_its_later_files_saved(
    db, monkeypatch, tmp_path
):
    """It was back once, and the Job went on in it."""
    job, dispatcher = await _waiting(db, monkeypatch)
    store = Store(db, monkeypatch, tmp_path)
    await store.save(job, b"files", whole=True)
    disk = job.disk_uid
    comes_back = _goes(job)
    await dispatcher.passes(2)
    assert store.kept(job, disk) == b"files"
    comes_back()
    assert (await _click(job, tmp_path))[0] == "queued"
    await store.save(job, b"more files")
    _goes(job)
    await dispatcher.passes(2)

    assert await _held(job) == (RESTORE_VOLUME_MISSING, disk)
    assert store.kept(job, disk) == b"more files"
    _status, text = await _click(job, tmp_path)
    assert text == GOES_ON + job_controls._OLDER_COPY_MESSAGE


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("accepted", [False, True])
async def test_its_delete_is_not_held(db, monkeypatch, tmp_path, lane, accepted):
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    _goes(job)
    await dispatcher.passes()
    assert await _held(job)
    if accepted:
        assert (await _click(job, tmp_path))[0] == "queued"

    assert await job.delete() == (200, "deleted")

    await _is_deleted(job)


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_is_back_is_used(db, monkeypatch, tmp_path, lane):
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    disk = job.disk_uid
    back = _goes(job)
    await dispatcher.passes()
    back()

    status, text = await _click(job, tmp_path)

    assert status == "queued" and not text.startswith(GOES_ON)
    vm = await dispatcher.passes(2)
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
    assert await _rows(job) == [] and not await _held(job)


@pytest.mark.asyncio
async def test_a_disk_that_turns_up_again_is_not_deleted(db, monkeypatch, tmp_path):
    """After a person has let the Job go on. The row says no more than "missing"."""
    job, dispatcher = await _waiting(db, monkeypatch)
    disk = job.disk_uid
    back = _goes(job)
    await dispatcher.passes()
    assert (await _click(job, tmp_path))[0] == "queued"
    back()

    for _ in range(3):
        await job.background()
        await dispatcher.passes()

    assert job.disk_uid == disk and not _deleted(job)
    vm = await job.record()
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("first", ["gone", "there"])
async def test_another_disk_with_its_name_is_not_touched(
    db, monkeypatch, tmp_path, lane, first
):
    """Somebody put it back from a backup, perhaps."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    disk = job.disk_uid
    if first == "gone":
        back = _goes(job)
        await dispatcher.passes()
        back()
    other = job.cluster.put_claim_back(job.owner)["uid"]

    await dispatcher.passes(2)
    for _ in range(2):
        assert await _click(job, tmp_path) == (409, VOLUME_REPLACED_MESSAGE)
        await dispatcher.passes()

    assert await _held(job) == (RESTORE_VOLUME_REPLACED, disk)
    assert await _page(job) == REPLACED
    assert _made(job) == 0 and job.disk_uid == other
    assert not _deleted(job) and await _rows(job) == []


def _hidden(job, monkeypatch, why):
    """Nobody can say where the disk is. Returns what repairs that."""
    with_answers = job.provisioner._query_http
    if why == "no rights":

        def refuses(**_kwargs):
            raise ApiException(status=403)

        job.cluster.read_namespaced_persistent_volume_claim = refuses
        return lambda: vars(job.cluster).pop("read_namespaced_persistent_volume_claim")
    if why == "timeout":
        client = job.provisioner._http_client
        job.provisioner._http_client = AsyncMock(
            get=AsyncMock(side_effect=httpx.ReadTimeout("late")),
            request=AsyncMock(side_effect=httpx.ReadTimeout("late")),
        )
        return lambda: setattr(job.provisioner, "_http_client", client)
    if why == "not signed":
        secret = controller_module.LIFECYCLE_HMAC_SECRET
        monkeypatch.setattr(controller_module, "LIFECYCLE_HMAC_SECRET", b"another" * 8)
        return lambda: monkeypatch.setattr(
            controller_module, "LIFECYCLE_HMAC_SECRET", secret
        )

    async def answers(*args, **kwargs):
        seen = dict(await with_answers(*args, **kwargs))
        if why == "another namespace":
            return seen | {"namespace": "another"}
        seen.pop("namespace", None)
        return seen

    job.provisioner._query_http = answers
    return lambda: vars(job.provisioner).pop("_query_http")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("why", "missing"),
    [
        ("no rights", False),
        ("timeout", False),
        ("not signed", False),
        ("no rights", True),
        ("another namespace", True),
        ("an older controller", True),
    ],
)
async def test_without_a_proof_it_waits_and_asks_again(
    db, monkeypatch, tmp_path, caplog, why, missing
):
    job, dispatcher = await _waiting(db, monkeypatch)
    disk = job.disk_uid
    if missing:
        _goes(job)
    repaired = _hidden(job, monkeypatch, why)

    await dispatcher.passes(3)

    row = await job.row()
    assert _made(job) == 0 and not await _held(job)
    assert await _rows(job) == [] and row["error_message"] is None
    assert not _said(caplog, job)

    for _ in range(2):
        await _unchecked(
            db,
            "UPDATE jobs SET updated_at=now()-interval '11 minutes' WHERE id=$1",
            UUID(job.owner),
        )
        await dispatcher.passes(2)
    assert (await job.row())["error_message"] == VM_DISK_IS_UNCHECKED
    [line] = _said(caplog, job)
    assert disk in line and _made(job) == 0

    repaired()
    vm = await dispatcher.passes(2)
    if missing:
        assert await _held(job) == (RESTORE_VOLUME_MISSING, disk)
        assert _made(job) == 0
    else:
        assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", disk)
        assert not (await job.row())["error_message"]


@pytest.mark.asyncio
async def test_a_resume_cannot_tell_either(db, monkeypatch, tmp_path):
    job, dispatcher = await _waiting(db, monkeypatch)
    _goes(job)
    await dispatcher.passes()
    held = await _held(job)
    _hidden(job, monkeypatch, "no rights")

    assert await _click(job, tmp_path) == (503, VOLUME_NOT_CHECKED_MESSAGE)

    assert await _held(job) == held and await _rows(job) == []


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_goes_after_it_was_looked_for(
    db, monkeypatch, tmp_path, lane
):
    """The controller made a new one then. No agent starts on it."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    disk, new = await _made_on_a_new_disk(job, dispatcher, monkeypatch)
    assert await _page(job) == MISSING
    status, text = await _click(job, tmp_path)
    assert status == "queued" and text.startswith(GOES_ON)
    assert await _rows(job) == [("job_kept_disk_missing", "missing", disk)]
    vm = await dispatcher.passes(3)
    assert not await _held(job)
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", new)
    assert job.disk_uid == new and not _deleted(job)


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_was_deleted_on_purpose_is_not_missed(db, monkeypatch, lane):
    """That is known, and the Job is told of it in another way."""
    job, dispatcher = await _waiting(db, monkeypatch, lane)
    old = (await job.context())["last_vm"]
    intent = {
        "owner_kind": "job",
        "owner_id": job.owner,
        "provision_generation": old["provision_generation"],
        "vm_uid": old["vm_uid"],
        "pvc_uid": old["rootdisk_pvc_uid"],
        "purge_disk": True,
        "resource": "vm_workspace",
        "source": "job_terminal_vm_release",
    }
    await _unchecked(
        db,
        "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,pvc_uid,"
        "source,request_id,intent_digest,completed_at,outcome) VALUES("
        "gen_random_uuid(),'job',$1,$2,$3,gen_random_uuid(),$4,now(),'completed')",
        UUID(job.owner),
        UUID(old["rootdisk_pvc_uid"]),
        intent["source"],
        cleanup_intent_digest(intent),
    )
    _goes(job)

    vm = await dispatcher.passes(2)

    assert vm["status"] == "created" and _made(job) == 1
    assert vm["rootdisk_pvc_uid"] == job.disk_uid != old["rootdisk_pvc_uid"]
    assert not await _held(job) and await _page(job) != MISSING


@pytest.mark.asyncio
async def test_the_row_is_only_about_this_disk_of_this_job(db, monkeypatch, tmp_path):
    job, dispatcher = await _waiting(db, monkeypatch)
    old = (await job.context())["last_vm"]
    _goes(job)
    await dispatcher.passes()
    assert (await _click(job, tmp_path))[0] == "queued"

    async with db.acquire() as conn:

        async def gone(owner=job.owner, **changed):
            return await disk_is_gone(conn, UUID(owner), old | changed)

        assert await gone()
        assert not await gone(owner=str(uuid4()))
        assert not await gone(rootdisk_pvc_uid=str(uuid4()))
        assert not await gone(vm_uid=str(uuid4()))


# --- a Session ----------------------------------------------------------------


async def _session(db, monkeypatch):
    session, before = await _kept_by_the_reaper(db, monkeypatch)
    await _unchecked(
        db,
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,namespace}',"
        "to_jsonb($2::text)) WHERE id=$1",
        UUID(session.owner),
        controller_module.VM_NAMESPACE,
    )
    return session, before


@pytest.mark.asyncio
@pytest.mark.parametrize("other", [False, True], ids=["missing", "replaced"])
@pytest.mark.parametrize("permanent", [False, True], ids=["end", "delete"])
async def test_a_session_gets_no_vm_on_an_empty_disk(
    db, monkeypatch, caplog, other, permanent
):
    session, before = await _session(db, monkeypatch)
    if other:
        session.cluster.put_claim_back(session.owner)
    else:
        _goes(session)
    there = session.disk_uid

    for _ in range(3):
        vm = await session.opens()

    assert _made(session) == 0 and session.disk_uid == there
    session.asleep(vm, before)
    assert vm["kept_disk_not_there"]["pvc_uid"] == before["rootdisk_pvc_uid"]
    assert await _page(session) == (REPLACED if other else MISSING)
    assert len([line for line in _said(caplog, session) if "gets no VM" in line]) == 1

    if other and permanent:
        # Only a look by hand says whose files these are.
        with pytest.raises(HTTPException) as refused:
            await session.ends(permanent=True)
        assert "An administrator has to look at it" in refused.value.detail["message"]
    else:
        await session.ends(permanent=permanent)
    if not permanent:
        # An End in between does not turn it into a start on an empty disk.
        session.asleep(await session.opens(), before)
        assert _made(session) == 0
        assert await _page(session) == (REPLACED if other else MISSING)
        if not other:
            await session.ends(permanent=True)
    assert session.disk_uid == there


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("disk", "purge", "says"),
    [
        ("there", False, "retained"),
        ("missing", False, "missing"),
        ("replaced", False, "missing"),
        ("missing elsewhere", False, None),
        ("missing", True, "purged"),
        ("there", True, None),
    ],
)
async def test_the_proof_of_its_end_says_where_the_disk_is(
    db, monkeypatch, disk, purge, says
):
    session, before = await _session(db, monkeypatch)
    if disk == "replaced":
        session.cluster.put_claim_back(session.owner)
    elif disk != "there":
        _goes(session)
    if disk == "missing elsewhere":
        # The controller works in another namespace now.
        monkeypatch.setattr(controller_module, "VM_NAMESPACE", "elsewhere")

    proof = await session.provisioner.attest_vm_cleanup_stop(
        {
            "owner_kind": "thread",
            "owner_id": session.owner,
            "provision_generation": before["provision_generation"],
            "vm_uid": before["vm_uid"],
            "vmi_uid": None,
            "launcher_uid": None,
            "pvc_uid": before["rootdisk_pvc_uid"],
            "purge_disk": purge,
        }
    )

    assert (proof and proof["pvc_disposition"]) == says


@pytest.mark.asyncio
async def test_a_session_whose_disk_went_with_its_vm_gets_a_new_one(db, monkeypatch):
    session, before = await _session(db, monkeypatch)
    await _unchecked(
        db,
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,rootdisk}','null') "
        "WHERE id=$1",
        UUID(session.owner),
    )
    _goes(session)

    # Opening it brings only a kept disk back. A new VM is made as on its first day.
    await session.opens()
    thread = await db.get_thread(session.owner)
    assert await session.provisioner.create_thread_vm(
        session.owner,
        expected_runtime_generation=str(thread["runtime_generation"]),
        expected_vm_context=await session.record(),
    )

    vm = await session.record()
    assert vm["status"] == "created" and _made(session) == 1
    assert vm["rootdisk_pvc_uid"] == session.disk_uid != before["rootdisk_pvc_uid"]


@pytest.mark.asyncio
async def test_a_session_starts_when_its_disk_is_back(db, monkeypatch):
    session, before = await _session(db, monkeypatch)
    back = _goes(session)
    await session.opens()
    back()

    vm = await session.opens()

    session.runs(vm, before["rootdisk_pvc_uid"])
    assert not vm.get("kept_disk_not_there")
    assert (await _page(session) or {}).get("reason_code") != "volume_missing"


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["no rights", "timeout", "an older controller"])
async def test_a_session_waits_while_nobody_can_tell(db, monkeypatch, why):
    session, before = await _session(db, monkeypatch)
    if why == "an older controller":
        _goes(session)
    _hidden(session, monkeypatch, why)

    vm = await session.opens()

    assert _made(session) == 0
    session.asleep(vm, before)
    assert vm["kept_disk_not_there"]["reason"] == "volume_unchecked"
    assert await _page(session) == {"state": "waking"}
    await _unchecked(
        db,
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,kept_disk_not_there,at}',"
        "to_jsonb($2::int)) WHERE id=$1",
        UUID(session.owner),
        1,
    )
    assert await _page(session) == {
        "state": "waking",
        "reason_code": "volume_unchecked",
    }
