"""A Job whose VM could not be created goes on by Resume and ends by Delete.

On real PostgreSQL, with the provisioner, the controller's HTTP handlers, the
route by which the controller asks, the store and the controls of a Job. Only
Kubernetes and the agents are faked. The proof is that of a Session
(``test_session_vm_never_made_real_postgres``).
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import dataclasses
import functools
import json
import logging
from contextlib import contextmanager
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import (
    job_controls,
    job_delete_check,
    job_workspace_runtime,
    thread_retirement,
)
from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.completion_control import CompletionControl
from orchestrator.services.completion_runtime import CompletionControlBoundary
from orchestrator.services.job_controls import JobControlOperations
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from tests import test_used_vm_disk_not_replaced_real_postgres as used
from tests.test_job_control_operations import _operations
from tests.test_job_vm_final_save_real_postgres import _controls
from tests.test_kept_disk_survives_failed_creation_real_postgres import Session
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from vm_controller import controller as controller_module

db = _db_fixture

LANES = ["pinned", "stateless"]
#: With no disk before, and with one that a VM of the Job worked on.
BEFORE = ["nothing", "a_disk"]
HOW = ["template", "vm", "answer_lost", "never_sent"]


class Killed(BaseException):
    """The orchestrator stops here."""


class Job(Session):
    """One Job on this installation, and what a person does with it."""

    commands = False

    def __init__(self, *args):
        super().__init__(*args)
        self.cluster.owner_kind = "job"

    async def row(self):
        return await self.db.get_job(self.owner)

    async def context(self):
        value = (await self.row())["context"]
        return json.loads(value) if isinstance(value, str) else value

    async def status(self):
        return str((await self.row())["status"])

    async def fails_to_start(self):
        """The dispatcher asks for the VM, and gives the Job up."""
        assert not await self.start()
        vm = await self.record()
        assert (vm["status"], vm.get("vm_uid")) == ("failed", None)
        await job_workspace_runtime.fail_vm_parked_job(
            self.owner, vm["error"], dependencies=SimpleNamespace(store=self.db)
        )
        assert await self.status() == "failed"
        return vm["provision_generation"]

    def controls(self):
        """Delete, Cancel and the pass in the background, once a minute."""
        controls = _controls(self.db, self.provisioner)
        for name, value in {
            "job_without_failed_vm": functools.partial(
                legacy.job_without_failed_vm,
                store=self.db,
                vm_provisioner=self.provisioner,
            ),
            "completion_commands_enabled": lambda: self.commands,
            "completion_control": SimpleNamespace(
                dispatch_guard_kwargs=dict, active_claim=lambda _job: None
            ),
            "handle_scholar_completion": AsyncMock(),
            "maybe_wake_session": AsyncMock(),
            "kick_session_wake_drain": lambda: None,
            "trigger_dispatch": lambda: None,
        }.items():
            setattr(controls.dependencies, name, value)
        return controls

    async def delete(self):
        """What a person gets who deletes the Job."""
        person = await self.db.fetchval(
            "INSERT INTO users(display_name,is_approved) VALUES('person',TRUE) "
            "RETURNING id"
        )
        try:
            answer = await self.controls().delete(
                self.owner,
                caller={"id": person, "is_admin": True},
                job=await self.row(),
            )
        except HTTPException as refused:
            return refused.status_code, refused.detail
        return 200, answer["status"]

    async def cancel(self):
        return (await self.controls().cancel(self.owner, job=await self.row()))[
            "status"
        ]

    async def goes_on(self, then, tmp_path):
        return await (self.resume(tmp_path) if then == "resume" else self.delete())

    async def background(self):
        await self.controls().reconcile_terminal_vm_cleanups(limit=50)

    def resume_controls(self, tmp_path):
        runtime = SimpleNamespace(
            dependencies=SimpleNamespace(
                commands_enabled=lambda: self.commands,
                logger=logging.getLogger(__name__),
            ),
            control=lambda: CompletionControl(self.db, AsyncMock()),
        )
        base = _operations(
            tmp_path,
            store=self.db,
            completion_commands_enabled=self.commands,
            completion_control=CompletionControlBoundary(runtime),
        )
        return JobControlOperations(
            dataclasses.replace(
                base.dependencies,
                resume_missing_workspace=functools.partial(
                    job_workspace_runtime.resume_missing_workspace,
                    dependencies=SimpleNamespace(vm_mode=lambda: "same-cluster"),
                ),
                workspace_context_keys=job_workspace_runtime.WORKSPACE_CONTEXT_KEYS,
                vm_provisioner=self.provisioner,
                recovery_store=VMWorkspaceRecoveryStore(self.db),
                get_vm_context=job_workspace_runtime.get_vm_context,
            )
        )

    async def resume(self, tmp_path):
        try:
            answer = await self.resume_controls(tmp_path).resume_job_internal(
                self.owner, user={"id": str(uuid4())}, job=await self.row()
            )
        except HTTPException as refused:
            return refused.status_code, refused.detail
        return 200, answer["status"]

    async def open_clean_ups(self):
        return [
            source
            for source, outcome, _child in await self.clean_ups(self.owner)
            if outcome is None
        ]


async def _job(db, monkeypatch, before="nothing", lane="pinned"):
    if before == "nothing":
        await _schema(db)
        owner = uuid4()
        await db.execute(
            "INSERT INTO jobs(id,description,status,context,config_override) "
            "VALUES($1,'a VM','created','{}'::jsonb,"
            '\'{"workspace":{"backend":"vm"}}\')',
            owner,
        )
        job = Job(db, monkeypatch, "job", owner)
    else:
        with monkeypatch.context() as patched:
            patched.setattr(used, "Hosting", functools.partial(Job))
            job = await used._owner(db, monkeypatch, "job")
        # Its disk outlives its VM.
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "true")
    await db.execute(
        "UPDATE jobs SET execution_lane=$2 WHERE id=$1", UUID(job.owner), lane
    )
    return job


@pytest.fixture(autouse=True)
def no_wait(monkeypatch):
    """The replay window of a create request has passed."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)


async def _is_deleted(job):
    assert job.disk_uid is None and await job.row() is None
    assert not await job.open_clean_ups()


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize("before", BEFORE)
@pytest.mark.parametrize("how", HOW)
async def test_it_can_be_deleted(db, monkeypatch, how, before, lane):
    job = await _job(db, monkeypatch, before, lane)
    job.breaks(how)
    await job.fails_to_start()

    assert await job.delete() == (200, "deleted")

    await _is_deleted(job)


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize("before", BEFORE)
@pytest.mark.parametrize("how", HOW)
async def test_it_can_be_resumed(
    db, monkeypatch, tmp_path, how, before, lane, commands
):
    """Twice in a row, and the third time it works."""
    job = await _job(db, monkeypatch, before, lane)
    job.commands = commands
    disk = job.disk_uid
    repaired = job.breaks(how)

    generations = set()
    for _ in range(2):
        generations.add(await job.fails_to_start())
        assert await job.resume(tmp_path) == (200, "queued")
        assert "vm" not in await job.context()
        assert job.disk_uid == disk
    assert len(generations) == 2
    repaired()

    assert await job.start()
    vm = await job.record()
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", job.disk_uid)
    assert disk in (None, job.disk_uid)
    assert not await job.open_clean_ups()


THEN = pytest.mark.parametrize("then", ["resume", "delete"])


def _asked_to_wait(answer, then):
    status, detail = answer
    assert (status, detail["code"]) == (
        409 if then == "resume" else 503,
        "vm_stop_unproven",
    )
    again = "Resume" if then == "resume" else "Delete"
    assert "VM could not be created" in detail["message"]
    assert f"{again} the job again in about 3 minutes" in detail["message"]


async def _goes_on(job, then, tmp_path, before, disk):
    """The person's next try works."""
    answer = await job.goes_on(then, tmp_path)
    if then == "delete":
        assert answer == (200, "deleted")
        await _is_deleted(job)
        return
    assert answer == (200, "queued")
    assert job.disk_uid == disk
    assert await job.start()
    assert (await job.record())["rootdisk_pvc_uid"] == job.disk_uid


# --- while it is not proven --------------------------------------------------


@pytest.mark.asyncio
@THEN
@pytest.mark.parametrize("before", BEFORE)
async def test_a_vm_that_appears_late_goes_first(
    db, monkeypatch, tmp_path, before, then
):
    job = await _job(db, monkeypatch, before)
    disk = job.disk_uid
    repaired = job.breaks("never_sent")
    generation = await job.fails_to_start()
    repaired()
    if before == "nothing":
        job.cluster.make_disk(job.owner, None)
        job.cluster.make_vm_with_its_disk(job.owner, generation)
    else:
        job.cluster.make_vm(job.owner, generation)

    _asked_to_wait(await job.goes_on(then, tmp_path), then)
    assert "virtualmachines" in job.cluster.deleted
    # Its machine still writes to the disk.
    _asked_to_wait(await job.goes_on(then, tmp_path), then)
    job.cluster.machines_stop()
    assert job.disk_uid == disk or before == "nothing"

    await _goes_on(job, then, tmp_path, before, disk)


@pytest.mark.asyncio
@THEN
async def test_a_late_vm_on_files_that_were_put_back_needs_an_operator(
    db, monkeypatch, tmp_path, then
):
    """No time makes this better, so the person is not told to wait."""
    monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", False)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")
    job = await _job(db, monkeypatch)
    repaired = job.breaks("never_sent")
    generation = await job.fails_to_start()
    repaired()
    job.cluster.make_disk(job.owner, None)
    job.cluster.make_vm_with_its_disk(job.owner, generation)
    job.cluster.put_claim_back(job.owner)
    files = job.disk_uid

    for _ in range(2):
        status, detail = await job.goes_on(then, tmp_path)
        assert (status, detail["code"]) == (409, "vm_stop_needs_help")
        assert "An operator has to" in detail["message"]
        assert "minutes" not in detail["message"]
    await job.background()
    assert job.cluster.deleted == [] and job.disk_uid == files

    job.cluster.operator_deletes_vm(job.owner)
    await _goes_on(job, then, tmp_path, "nothing", None)


@pytest.mark.asyncio
@THEN
async def test_files_put_back_under_the_disk_of_a_failed_creation_stay(
    db, monkeypatch, tmp_path, then
):
    """Nobody knows whose they are. A Resume takes them, and a Delete does not."""
    job = await _job(db, monkeypatch)
    repaired = job.breaks("vm")
    await job.fails_to_start()
    job.cluster.put_claim_back(job.owner)
    files = job.disk_uid
    repaired()

    if then == "delete":
        status, detail = await job.delete()
        assert (status, detail["code"]) == (409, "vm_disk_unknown")
        assert files in detail["message"]
        assert job.disk_uid == files and await job.status() == "failed"
        return
    await _goes_on(job, then, tmp_path, "a_disk", files)


@pytest.mark.asyncio
@THEN
@pytest.mark.parametrize("before", BEFORE)
async def test_without_an_answer_of_the_controller_nothing_changes(
    db, monkeypatch, tmp_path, before, then
):
    job = await _job(db, monkeypatch, before)
    disk = job.disk_uid
    repaired = job.breaks("vm")
    await job.fails_to_start()
    made = job.disk_uid
    client = job.provisioner._http_client

    async def silent(*_args, **_kwargs):
        raise OSError("no controller")

    with monkeypatch.context() as once:
        for method in ("get", "delete", "request"):
            once.setattr(client, method, silent)
        for _ in range(2):
            if then == "resume":
                _asked_to_wait(await job.goes_on(then, tmp_path), then)
                continue
            # A Delete asks first whose disk is there.
            status, detail = await job.delete()
            assert (status, detail["code"]) == (503, "vm_check_failed")
    assert job.disk_uid == made
    assert (await job.record())["status"] == (
        "retiring_process_zero" if then == "resume" else "failed"
    )
    repaired()

    await _goes_on(job, then, tmp_path, before, disk)


@pytest.mark.asyncio
@THEN
@pytest.mark.parametrize("long_ago", [False, True])
async def test_a_request_on_its_way_is_waited_for(
    db, monkeypatch, tmp_path, long_ago, then
):
    """From the failure on, not from the first click."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 140)
    job = await _job(db, monkeypatch)
    repaired = job.breaks("vm")
    await job.fails_to_start()
    repaired()
    if long_ago:
        await db.execute(
            "DO $$ BEGIN "
            "ALTER TABLE jobs DISABLE TRIGGER update_jobs_updated_at; "
            "UPDATE jobs SET updated_at=now()-interval '141 seconds', "
            "context=jsonb_set(context,'{vm,provisioned_at}',to_jsonb("
            "extract(epoch FROM now()-interval '142 seconds'))); "
            "ALTER TABLE jobs ENABLE TRIGGER update_jobs_updated_at; END $$"
        )
        # A claim writes the row, and a second try does not wait again.
        with monkeypatch.context() as once:
            once.setattr(
                job.provisioner, "prove_legacy_vm_absent", AsyncMock(return_value=None)
            )
            _asked_to_wait(await job.goes_on(then, tmp_path), then)
        await _goes_on(job, then, tmp_path, "nothing", None)
        return
    asked = list(job.requests)

    _asked_to_wait(await job.goes_on(then, tmp_path), then)

    assert job.requests == asked + (["GET"] if then == "delete" else [])
    assert (await job.record())["status"] == "failed"
    assert await job.status() == "failed"


@pytest.mark.asyncio
@THEN
@pytest.mark.parametrize("before", BEFORE)
@pytest.mark.parametrize("step", ["claimed", "deleted", "receipt", "put_back"])
async def test_a_stop_of_the_orchestrator_in_between_changes_nothing(
    db, monkeypatch, tmp_path, step, before, then
):
    job = await _job(db, monkeypatch, before)
    disk = job.disk_uid
    repaired = job.breaks("vm")
    await job.fails_to_start()
    repaired()
    target, name = {
        "claimed": (job.provisioner, "prove_legacy_vm_absent"),
        "deleted": (job.provisioner, "_delete_vm_with_identity"),
        "receipt": (legacy, "_put_back"),
        "put_back": (legacy, "_put_back"),
    }[step]
    real = getattr(target, name)

    async def killed(*args, **kwargs):
        if step in {"deleted", "put_back"}:
            await real(*args, **kwargs)
        raise Killed

    with monkeypatch.context() as once:
        once.setattr(target, name, killed)
        with pytest.raises(Killed):
            await job.goes_on(then, tmp_path)

    await _goes_on(job, then, tmp_path, before, disk)


@pytest.mark.asyncio
@pytest.mark.parametrize("before", BEFORE)
async def test_two_orchestrators_at_once(db, monkeypatch, before):
    """Both prove it, one writes it down, and a disk with work stays."""
    job = await _job(db, monkeypatch, before)
    disk = job.disk_uid
    job.breaks("vm")
    await job.fails_to_start()
    row = await job.row()

    answers = await asyncio.gather(
        *(
            legacy.settle_legacy_failed_vm_absence(
                row,
                owner_kind="job",
                store=db,
                vm_provisioner=job.provisioner,
                logger=logging.getLogger(__name__),
            )
            for _ in range(2)
        )
    )

    assert "proven" in answers
    assert job.disk_uid == disk
    context = await job.context()
    if before == "nothing":
        assert "vm" not in context
        assert context["last_vm"]["status"] == "deleted"
    else:
        assert (context["vm"]["status"], context["vm"]["rootdisk"]) == (
            "deleted",
            "kept",
        )
        assert context["vm"]["rootdisk_pvc_uid"] == disk


# --- Cancel ------------------------------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize("before", BEFORE)
async def test_a_cancelled_one_is_cleaned_up_and_can_be_deleted(
    db, monkeypatch, before, lane, commands
):
    """The creation still failed when the person cancelled the Job."""
    job = await _job(db, monkeypatch, before, lane)
    disk = job.disk_uid
    job.breaks("vm")
    assert not await job.start()

    assert await job.cancel() == "cancelled"
    for _ in range(2):
        await job.background()

    assert await job.status() == "cancelled"
    assert job.disk_uid == disk
    assert not await job.open_clean_ups()
    assert legacy.failed_job_vm_generation(await job.row()) is None

    assert await job.delete() == (200, "deleted")
    await _is_deleted(job)


# --- a disk that cannot be used ----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
@THEN
async def test_a_refused_disk_stays_until_the_person_deletes_the_job(
    db, monkeypatch, tmp_path, lane, then
):
    job = await _job(db, monkeypatch, "a_disk", lane)
    disk = job.disk_uid
    repaired = job.breaks("disk")
    for _ in range(2):
        await job.fails_to_start()
        assert (await job.record())["error_code"] == "disk_unusable"
        if then == "resume":
            assert await job.resume(tmp_path) == (200, "queued")
        assert job.disk_uid == disk
        if then == "delete":
            break
    if then == "resume":
        repaired()
        assert await job.start()
        assert (await job.record())["rootdisk_pvc_uid"] == disk
        return

    assert await job.delete() == (200, "deleted")
    await _is_deleted(job)


# --- what is stuck today -----------------------------------------------------


@contextmanager
def _the_version_before(monkeypatch):
    """The same code without the proof."""

    async def not_asked(job, **_kwargs):
        return job

    with monkeypatch.context() as old:
        for module in (job_controls, thread_retirement, legacy):
            old.setattr(module, "job_without_failed_vm", not_asked)
        yield


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
@pytest.mark.parametrize("before", BEFORE)
@pytest.mark.parametrize("did", ["resume", "delete", "cancel"])
@THEN
async def test_what_an_older_version_left_comes_free(
    db, monkeypatch, tmp_path, did, before, lane, then
):
    job = await _job(db, monkeypatch, before, lane)
    disk = job.disk_uid
    repaired = job.breaks("vm")
    if did == "cancel":
        assert not await job.start()
    else:
        await job.fails_to_start()
    # It did not carry the record of the VM before along.
    vm = await job.record()
    for key in ("replaced_vm", "previous_rootdisk"):
        vm.pop(key, None)
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',$2::jsonb) WHERE id=$1",
        UUID(job.owner),
        json.dumps(vm),
    )
    with _the_version_before(monkeypatch):
        for _ in range(2):
            if did == "cancel":
                await job.cancel()
                await job.background()
            else:
                assert (await job.goes_on(did, tmp_path))[0] in {409, 500, 503}
    assert legacy.failed_job_vm_generation(await job.row())
    repaired()

    if (did, lane, then) == ("delete", "stateless", "resume"):
        # A Delete that began is finished by the next one, and by nothing else.
        assert (await job.resume(tmp_path))[0] == 409
        then = "delete"
    if did == "cancel":
        # By itself, once a minute.
        await job.background()
        assert legacy.failed_job_vm_generation(await job.row()) is None
        assert job.disk_uid == disk
        assert not await job.open_clean_ups()

    await _goes_on(job, then, tmp_path, before, disk)


@pytest.mark.asyncio
@pytest.mark.parametrize("imported", [True, False])
@pytest.mark.parametrize("stuck", [False, True])
@THEN
async def test_a_second_import_whose_vm_was_refused(
    db, monkeypatch, tmp_path, stuck, imported, then
):
    """The first import failed and was replaced, and then no VM was made. The
    controller has a note of the replacement, and the new disk names that note."""
    job = await _job(db, monkeypatch, "a_disk")
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{last_vm}',context->'last_vm'"
        '||\'{"ssh_verified_at":null,"registered_at":null}\') WHERE id=$1',
        UUID(job.owner),
    )
    job.cluster.import_failed(job.owner)
    first = job.disk_uid
    repaired = job.breaks("vm")
    generation = await job.fails_to_start()
    second = job.disk_uid
    assert second not in {None, first}
    if imported:
        job.cluster.volume_is_back(job.owner)
    if stuck:
        # An older version could shed the record by hand only: then the next
        # creation met the note of this one.
        assert await job.db.claim_managed_repository_workspace_retirement(
            job.owner,
            owner_kind="job",
            scope="vm",
            provisioner="vm",
            runtime_incarnation=generation,
        )
        assert await job.db.record_managed_repository_workspace_process_zero(
            job.owner,
            owner_kind="job",
            scope="vm",
            provisioner="vm",
            runtime_incarnation=generation,
        )
        assert await job.db.shed_workspace_context(job.owner, "vm")
        await db.execute(
            "UPDATE jobs SET status='created' WHERE id=$1", UUID(job.owner)
        )
        repaired()
        await job.fails_to_start()
        assert "generation changed" in (await job.record())["error"]
    repaired()

    answer = await job.goes_on(then, tmp_path)

    if then == "delete":
        assert answer == (200, "deleted")
        await _is_deleted(job)
        await job.controller_goes_on()
        assert not await job.controller._list_workspace_cleanup_carriers()
        return
    assert answer == (200, "queued")
    assert await job.start()
    # Only the one that failed knows that nobody used its disk.
    assert (job.disk_uid == second) is stuck
    assert (await job.record())["rootdisk_pvc_uid"] == job.disk_uid
    assert not await job.controller._list_workspace_cleanup_carriers()


@pytest.mark.asyncio
async def test_a_disk_that_needs_an_update_is_not_deleted(db, monkeypatch):
    """This is asked first, while the record is that of the VM that failed."""
    job = await _job(db, monkeypatch, "a_disk")
    disk = job.disk_uid
    job.breaks("vm")
    await job.fails_to_start()
    monkeypatch.setattr(
        db,
        "refuse_a_delete_that_cannot_finish",
        AsyncMock(side_effect=job_delete_check.disk_needs_an_update()),
    )

    status, detail = await job.delete()

    assert (status, detail["code"]) == (409, "job_disk_delete_needs_update")
    assert job.disk_uid == disk and await job.row() is not None


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", LANES)
@THEN
async def test_a_disk_that_the_database_does_not_know(
    db, monkeypatch, tmp_path, lane, then
):
    """An operator put it there, or the database was restored. The next VM takes it.
    A Delete does not, and names it, however many starts have failed."""
    job = await _job(db, monkeypatch, "nothing", lane)
    job.cluster.make_disk(job.owner, None)
    job.cluster.volume_is_back(job.owner)
    disk = job.disk_uid
    repaired = job.breaks("vm")
    for _ in range(2):
        await job.fails_to_start()
        assert await job.resume(tmp_path) == (200, "queued")
        assert job.disk_uid == disk
    if then == "delete":
        await job.fails_to_start()
    repaired()

    if then == "resume":
        assert await job.start()
        assert (await job.record())["rootdisk_pvc_uid"] == job.disk_uid == disk
        return
    status, detail = await job.delete()
    assert (status, detail["code"]) == (409, "vm_disk_unknown")
    assert disk in detail["message"]
    assert job.disk_uid == disk and await job.row() is not None
