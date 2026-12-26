"""A person deletes a Job whose VM ran without a charge, and its row goes.

Durable creation is off, as the chart ships it: nobody writes down which VMs a
Job had. On real PostgreSQL. The Jobs are claimed, ended, resumed and deleted by
the code that does it in the product, and so is the background. Of the VMs only
the controller's answers are faked, or, for those that were not made
(``test_job_vm_never_made_real_postgres``), Kubernetes.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.database.postgres import JobVMAuditNotReady
from orchestrator.services import job_vm_without_charge as without_charge
from orchestrator.services import vm_thread_legacy_absence as legacy
from orchestrator.services.job_controls import _TERMINAL_VM_APPROVAL_CONTEXT_SQL
from orchestrator.services.job_vm_without_charge import JobVMWithoutCharge
from orchestrator.services.vm_idle_access import VMIdleAccessStore
from tests import test_job_vm_never_made_real_postgres as never_made
from tests.test_ended_vm_job_release_real_postgres import Ending, _working_job
from tests.test_job_end_saves_first_real_postgres import (
    _command,
    _finalize,
    _minutes_pass,
    _open_admissions,
)
from tests.test_job_vm_final_save_real_postgres import _context, _start
from tests.test_job_vm_never_made_real_postgres import no_wait  # noqa: F401
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_workspace_recovery_real_postgres import (
    checkpoint_row_counts,
    prepare_checkpoint_rows,
)

LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
COMMANDS = pytest.mark.parametrize("commands", [False, True], ids=["off", "on"])
DELETED = (200, "deleted")
REAL_PERMIT = without_charge.acquire_vm_cleanup_permit


class Job(Ending):
    """One Job that works in its VM, the background, and a person's clicks."""

    def __init__(self, db, monkeypatch, *args, commands=False):
        super().__init__(db, monkeypatch, *args)
        self.commands, self.person = commands, None
        self.manager, self.reconciler, self.store = _start(
            db, self.controller, commands=commands
        )

    def controls(self):
        controls = super().controls()
        for name, value in {
            "job_without_failed_vm": lambda job: legacy.job_without_failed_vm(
                job, store=self.db, vm_provisioner=self.controller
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

    async def ends(self, how):
        """What its worker reports, or how it waits when the worker is done."""
        if how in {"completed", "failed"} and not self.commands:
            error = {"message": "it failed", "type": "Error", "recoverable": False}
            await self.report(
                **({"goal_achieved": False, "error": error} if how == "failed" else {})
            )
        else:
            await self.puts_its_work_down(how)
            if how in {"completed", "failed"}:
                command = await _command(self.db, self.owner)
                done = await _finalize(self.db, self.owner, self.controller, command)
                assert done.state == "done"
        assert (await self.row())["status"] == how

    async def puts_its_work_down(self, status):
        if token := self.executor.get("lease_token"):
            await self.db.execute(
                "UPDATE run_queue SET state='done' WHERE unit_id=$1 AND lease_token=$2",
                self.owner,
                token,
            )
        await self.db.execute(
            "UPDATE jobs SET status=$2::text,assigned_agent_id=NULL,"
            "lease_expires_at=NULL WHERE id=$1",
            self.owner,
            status,
        )

    async def minutes(self, count=3):
        """What the orchestrator does meanwhile."""
        for _ in range(count):
            await _minutes_pass(self.db, self.owner)
            await self.minute_pass()
            await self.reconciler.tick()

    async def delete(self):
        """What a person gets who deletes the Job."""
        self.person = self.person or await self.db.fetchval(
            "INSERT INTO users(display_name,is_approved) VALUES('person',TRUE) "
            "RETURNING id"
        )
        try:
            answer = await self.controls().delete(
                str(self.owner),
                caller={"id": self.person, "is_admin": True},
                job=await self.row(),
            )
        except HTTPException as refused:
            code = refused.detail
            return refused.status_code, code["code"] if isinstance(code, dict) else code
        return 200, answer["status"]

    async def is_gone(self):
        assert await self.row() is None
        assert not self.controller.vm_present and not self.controller.disk_present
        assert not await _open_admissions(self.db, self.owner)
        return await _tombstone(self.db, self.owner)

    async def as_it_is(self):
        """What a Delete that is refused must leave as it was."""
        row = await self.row()
        return (
            row["status"],
            await _context(self.db, self.owner),
            await self.db.fetch("SELECT state FROM run_queue"),
            await checkpoint_row_counts(self.db, self.owner),
            await _open_admissions(self.db, self.owner),
            self.controller.vm_present,
            self.controller.disk_present,
        )


async def _tombstone(db, owner):
    row = await db.fetchrow(
        "SELECT live_job_id,deletion_receipt FROM vm_job_creation_owners "
        "WHERE job_id=$1 AND deleted_at IS NOT NULL",
        UUID(str(owner)),
    )
    assert row["live_job_id"] is None
    receipt = row["deletion_receipt"]
    receipt = json.loads(receipt) if isinstance(receipt, str) else receipt
    assert receipt["generations"] == []
    return receipt["without_charge"]


async def _job(db, monkeypatch, tmp_path, lane, commands=False):
    job = Job(
        db,
        monkeypatch,
        *await _working_job(db, tmp_path, lane),
        commands=commands,
    )
    await prepare_checkpoint_rows(db, job.owner, checkpoint_count=2)
    return job


# --- the Delete --------------------------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@LANES
@pytest.mark.parametrize("how", ["completed", "failed", "paused", "pending_review"])
async def test_the_first_click_deletes_it(
    db, monkeypatch, tmp_path, how, lane, commands
):
    """Its VM may have gone already, with the disk or without it."""
    job = await _job(db, monkeypatch, tmp_path, lane, commands)
    await job.ends(how)
    await job.minutes()

    assert await job.delete() == DELETED

    known = await job.is_gone()
    generation = job.controller.identity["generation"]
    assert [vm["provision_generation"] for vm in known["vms"]] == [generation]
    assert known["vms"][0]["rootdisk_pvc_uid"] == job.controller.identity["pvc_uid"]
    assert [
        receipt["runtime_incarnation"] for receipt in known["process_zero_receipts"]
    ] == [generation]
    assert known["proof"]["rootdisk"] == "absent"
    assert await checkpoint_row_counts(db, job.owner) == (0, 0, 0)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("before", ["at_once", "disk_kept", "vm_gone"])
async def test_an_approved_job_is_deleted_before_the_background_has_looked(
    db, monkeypatch, tmp_path, before, lane
):
    """Its approval owes the VM a clean-up, which the Delete does instead."""
    job = await _job(db, monkeypatch, tmp_path, lane)
    await job.ends("pending_review")
    if before != "at_once":
        job.store.works = before == "vm_gone"
    await db.execute(
        "UPDATE jobs SET status='completed',"
        f"context={_TERMINAL_VM_APPROVAL_CONTEXT_SQL} WHERE id=$1",
        job.owner,
    )
    assert "_job_terminal_vm_cleanup" in await _context(db, job.owner)
    if before != "at_once":
        complete = db.complete_terminal_vm_cleanup_marker
        # The process dies before it can write that this is done.
        monkeypatch.setattr(
            db, "complete_terminal_vm_cleanup_marker", AsyncMock(return_value=False)
        )
        await job.minutes(7)
        monkeypatch.setattr(db, "complete_terminal_vm_cleanup_marker", complete)
        assert not job.controller.vm_present
        assert job.controller.disk_present is (before == "disk_kept")

    assert await job.delete() == DELETED

    await job.is_gone()


@pytest.mark.asyncio
@COMMANDS
async def test_it_is_deleted_while_a_worker_of_the_shared_pool_has_it(
    db, monkeypatch, tmp_path, commands
):
    """The Delete takes the claim from the worker first."""
    job = await _job(db, monkeypatch, tmp_path, "stateless", commands)

    assert await job.delete() == DELETED

    await job.is_gone()


@pytest.mark.asyncio
async def test_a_job_whose_pinned_agent_died_is_deleted(db, monkeypatch, tmp_path):
    """The row of that agent stays for days, and still names the Job."""
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    await db.execute("UPDATE agents SET status='offline',current_job_id=$1", job.owner)
    # The next sweep takes the Job from it.
    await job.puts_its_work_down("paused")

    assert await job.delete() == DELETED

    await job.is_gone()


@pytest.mark.asyncio
async def test_a_job_on_which_a_pinned_agent_works_is_cancelled_first(
    db, monkeypatch, tmp_path
):
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    before = await job.as_it_is()

    assert await job.delete() == (409, "job_running")

    assert await job.as_it_is() == before


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lane", "left"), [("pinned", "row"), ("stateless", "row"), ("stateless", "vm")]
)
async def test_a_row_that_an_older_delete_left_behind_goes(
    db, monkeypatch, tmp_path, lane, left
):
    """It took everything but the row, or, on the shared pool, cancelled the Job
    and left its VM running."""
    job = await _job(db, monkeypatch, tmp_path, lane)
    await job.ends("completed" if left == "row" else "paused")
    if left == "row":
        await job.archive(str(job.owner), by_person=True)
        assert not job.controller.disk_present
    if lane == "stateless":
        assert await db.prepare_stateless_job_for_delete(str(job.owner))
    await db.delete_checkpoint_thread(str(job.owner), strict=True)
    if left == "row":
        await job.minutes()
    # The other click comes before the next minute, which would free that VM too.
    assert job.controller.vm_present is (left == "vm")

    assert await job.delete() == DELETED

    await job.is_gone()


# --- what is refused, and leaves the Job as it was ---------------------------


async def _is_open(job, claimed_by="tab", kind="ide"):
    """Somebody is connected to its VM."""
    identity = job.controller.identity
    await job.db.execute(
        "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,"
        "provision_generation,vm_uid,kind,claimed_by,expires_at,max_expires_at) "
        "VALUES('job',$1,$2,$3,$5,$4,clock_timestamp()+interval '1 hour',"
        "clock_timestamp()+interval '2 hours')",
        job.owner,
        UUID(identity["generation"]),
        UUID(identity["vm_uid"]),
        claimed_by,
        kind,
    )


async def _connections(job):
    return await job.db.fetchval(
        "SELECT count(*) FROM vm_idle_access_leases "
        "WHERE owner_id=$1 AND closed_at IS NULL",
        job.owner,
    )


async def _is_in_use(job, why):
    if why == "editor":
        # Connected, which is an operation of the IDE. Its tab stays open too.
        await _is_open(job)
        await _is_open(job, "tab:operation:socket")
    elif why == "agent":
        await job.db.execute(
            "INSERT INTO agents(config_name,hostname,status,current_job_id) "
            "VALUES('worker_base','another','working',$1)",
            job.owner,
        )
    else:
        permit = SimpleNamespace(allowed=False, reason="somebody_was_faster")
        job.monkeypatch.setattr(
            without_charge, "acquire_vm_cleanup_permit", AsyncMock(return_value=permit)
        )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lane", "why"),
    [
        ("pinned", "editor"),
        ("pinned", "agent"),
        ("stateless", "editor"),
        ("stateless", "agent"),
        # Refused inside the transaction that ends the Job.
        ("stateless", "clean_up"),
    ],
)
async def test_a_vm_in_use_holds_the_delete(db, monkeypatch, tmp_path, lane, why):
    job = await _job(db, monkeypatch, tmp_path, lane)
    await job.ends("paused")
    await _is_in_use(job, why)
    before = await job.as_it_is()

    told = "job_editor_open" if why == "editor" else "vm_in_use"
    assert await job.delete() == (503, told)

    assert await job.as_it_is() == before
    assert await _connections(job) == (2 if why == "editor" else 0)
    monkeypatch.setattr(without_charge, "acquire_vm_cleanup_permit", REAL_PERMIT)
    await db.execute(
        "UPDATE vm_idle_access_leases SET acquired_at=now()-interval '2 hours',"
        "expires_at=now()-interval '1 minute'"
    )
    await db.execute("UPDATE agents SET current_job_id=NULL")

    assert await job.delete() == DELETED
    await job.is_gone()


@pytest.mark.asyncio
@LANES
async def test_a_tab_without_a_connection_is_closed_before_the_vm_goes(
    db, monkeypatch, tmp_path, lane
):
    job = await _job(db, monkeypatch, tmp_path, lane)
    await job.ends("paused")
    await _is_open(job)
    ends, open_then = JobVMWithoutCharge.ends, []

    async def first_step(*args):
        open_then.append((job.controller.vm_present, await _connections(job)))
        return await ends(*args)

    monkeypatch.setattr(JobVMWithoutCharge, "ends", first_step)

    assert await job.delete() == DELETED

    assert open_then == [(True, 0)]
    await job.is_gone()


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("end", ["cancel", "delete"])
async def test_an_open_editor_holds_a_cancel_and_a_delete_and_both_say_so(
    db, monkeypatch, tmp_path, end, lane
):
    """The socket of the editor is one operation of the IDE for as long as it is
    connected (``ide_proxy_ws``). Nothing has to be written for that."""
    job = await _job(db, monkeypatch, tmp_path, lane)
    await job.ends("paused")
    access, user = VMIdleAccessStore(db), str(uuid4())
    of_the_job = {"owner_kind": "job", "owner_id": str(job.owner)}
    # What the provisioner writes down when the VM is ready.
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',context->'vm'"
        "||jsonb_build_object('status','ready','identity_authenticated',true,"
        "'identity_provision_generation',context->'vm'->>'provision_generation',"
        "'vmi_uid',gen_random_uuid(),'active_pod_uid',gen_random_uuid())) "
        "WHERE id=$1",
        job.owner,
    )
    tab = await access.acquire(**of_the_job, kind="ide", claimant=f"{user}:{uuid4()}")
    before = await job.as_it_is()

    async def cancel():
        return await job.controls().cancel(str(job.owner), job=await job.row())

    async with access.ide_operation(str(tab["id"]), **of_the_job, user_id=user):
        with pytest.raises(HTTPException) as refused:
            await cancel()
        assert refused.value.status_code == 409
        assert refused.value.detail == {
            "code": "job_editor_open",
            "message": "The editor of this job is open. Close it, then try again.",
        }
        assert await job.delete() == (503, "job_editor_open")
        assert await job.as_it_is() == before
        assert await _connections(job) == 2

    # The person closed it. Its tab runs out later, and holds nothing.
    assert await _connections(job) == 1
    if end == "cancel":
        assert (await cancel())["status"] == "cancelled"
        assert await _connections(job) == 0
        # The next sign of life of its agent: it works on nothing.
        await db.execute(
            "UPDATE agents SET current_job_id=NULL WHERE current_job_id=$1", job.owner
        )
    assert await job.delete() == DELETED
    await job.is_gone()


@pytest.mark.asyncio
async def test_a_pinned_cancel_that_comes_too_late_closes_nothing(
    db, monkeypatch, tmp_path
):
    """The Job went on after the person had looked at it."""
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    await job.ends("paused")
    await _is_open(job)
    before = await job.as_it_is()

    assert not await db.linearize_pinned_cancel(
        str(job.owner), expected_status="created"
    )
    assert await job.as_it_is() == before and await _connections(job) == 1

    assert await db.linearize_pinned_cancel(str(job.owner), expected_status="paused")
    assert await _connections(job) == 0


# --- a VM that is still to be made, and the disk of the one before -----------


class Waiting(never_made.Job):
    """The same with the real controller, in front of a faked Kubernetes."""

    #: What the controller says while no VM can be made.
    full = {"status": "waiting_capacity", "running_vms": 3, "max_concurrent_vms": 3}

    async def waits(self, status="waiting_capacity"):
        self.controller._capacity_wait = AsyncMock(
            return_value={**self.full, "status": status}
        )
        await self.start()
        vm = await self.record()
        assert (vm["status"], vm.get("vm_uid")) == (status, None)
        return vm["provision_generation"]

    async def answer(self):
        status, detail = await self.delete()
        return status, detail["code"] if isinstance(detail, dict) else detail

    async def is_gone(self):
        assert await self.row() is None and self.disk_uid is None
        assert not await self.open_clean_ups()
        return await _tombstone(self.db, self.owner)

    async def as_it_is(self):
        return (
            await self.status(),
            await self.context(),
            self.disk_uid,
            await self.open_clean_ups(),
            await self.db.fetch("SELECT state FROM run_queue"),
            await checkpoint_row_counts(self.db, UUID(self.owner)),
        )


@pytest.fixture
def made(db, monkeypatch):
    monkeypatch.setattr(never_made, "Job", Waiting)

    async def make(before="nothing", lane="pinned"):
        job = await never_made._job(db, monkeypatch, before, lane)
        # Of one mind with the controller of this installation.
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "true")
        await prepare_checkpoint_rows(db, UUID(job.owner), checkpoint_count=2)
        return job

    return make


BEFORE = pytest.mark.parametrize("before", never_made.BEFORE)


@pytest.mark.asyncio
@LANES
@BEFORE
@pytest.mark.parametrize("status", ["created", "paused"])
async def test_a_job_that_waits_for_its_vm(db, monkeypatch, made, status, before, lane):
    """The request for it may still be on its way, so it takes two clicks."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 140)
    job = await made(before, lane)
    generation = await job.waits()
    await db.execute("UPDATE jobs SET status=$1::text", status)

    for _ in range(2):
        assert await job.answer() == (503, "vm_stop_unproven")
        assert await job.status() == "cancelled"
        assert (await job.record())["status"] == "retiring_process_zero"
        # What cannot be made again is still there.
        assert await checkpoint_row_counts(db, UUID(job.owner)) != (0, 0, 0)
        assert (job.disk_uid is None) is (before == "nothing")

    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)
    assert await job.answer() == DELETED

    known = await job.is_gone()
    seen = {row["runtime_incarnation"] for row in known["process_zero_receipts"]}
    assert generation in seen and len(seen) == 1 + (before == "a_disk")


@pytest.mark.asyncio
@LANES
@BEFORE
async def test_a_waiting_job_that_an_older_delete_left_behind(db, made, before, lane):
    """That Delete cancelled it, and left a clean-up open that nobody could end."""
    job = await made(before, lane)
    await job.waits()
    if lane == "stateless":
        assert await db.prepare_stateless_job_for_delete(job.owner)
    with pytest.raises(Exception):
        await job.controls().dependencies.archive_and_cleanup_workspace(
            job.owner, by_person=True
        )

    for _ in range(3):
        if (last := await job.answer()) == DELETED:
            break
    assert last == DELETED
    await job.is_gone()


@pytest.mark.asyncio
@LANES
async def test_a_vm_that_was_asked_for_before_the_click_goes_too(
    db, monkeypatch, made, lane
):
    """The controller has the request already and answers after the click."""
    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 140)
    job = await made("nothing", lane)
    await job.waits()

    async def clicked_meanwhile(_name):
        assert await job.answer() == (503, "vm_stop_unproven")

    job.controller._capacity_wait = clicked_meanwhile
    # The dispatcher asks again and again for the same VM.
    await job.provisioner.create_vm(job.owner, fresh=False)
    vm = ("virtualmachines", f"agent-vm-{job.owner}")
    assert vm in job.cluster.objects and job.disk_uid is not None
    assert (await job.record())["status"] == "retiring_process_zero"

    monkeypatch.setattr(legacy, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)
    assert await job.answer() == DELETED
    assert vm not in job.cluster.objects
    await job.is_gone()


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["created", "paused", "failed"])
async def test_the_disk_of_the_vm_before_goes_too(db, made, status, lane):
    """The Job was resumed, and no new VM was asked for yet."""
    job = await made("a_disk", lane)
    disk = job.disk_uid
    context = await job.context()
    assert "vm" not in context and context["last_vm"]["rootdisk"] == "kept"
    await db.execute("UPDATE jobs SET status=$1::text", status)

    assert await job.answer() == DELETED

    known = await job.is_gone()
    assert [vm["rootdisk_pvc_uid"] for vm in known["vms"]] == [disk]
    assert disk in {row["pvc_uid"] for row in known["cleanups"]}


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("now", ["resumed", "waits"])
async def test_a_disk_that_nobody_knows_stays_and_is_named(db, made, caplog, now, lane):
    job = await made("a_disk", lane)
    if now == "waits":
        await job.waits()
    name = f"agent-vm-{job.owner}-rootdisk"
    stranger = str(uuid4())
    job.cluster.disk(job.owner)["metadata"]["uid"] = stranger
    before = await job.as_it_is()

    for _ in range(2):
        status, detail = await job.delete()
        assert (status, detail["code"]) == (409, "vm_disk_unknown")
        assert name in detail["message"]
    assert name in caplog.text and stranger in caplog.text
    assert await job.as_it_is() == before

    for kind in ("pvc", "datavolumes"):
        job.cluster.objects.pop((kind, name), None)
    assert await job.answer() == DELETED
    await job.is_gone()


@pytest.mark.asyncio
@LANES
async def test_nobody_says_what_is_left(db, monkeypatch, made, lane):
    job = await made("a_disk", lane)
    before = await job.as_it_is()
    with monkeypatch.context() as silent:
        silent.setattr(job.provisioner, "_query_http", AsyncMock(return_value=None))

        assert await job.answer() == (503, "vm_check_failed")

    assert await job.as_it_is() == before
    assert await job.answer() == DELETED


@pytest.mark.asyncio
@LANES
@BEFORE
@pytest.mark.parametrize("record", [{}, {"status": "failed", "error": "no image"}])
async def test_a_job_whose_vm_was_only_wanted(db, made, record, before, lane):
    """A person allowed the upgrade, and no VM was asked for."""
    job = await made(before, lane)
    await db.execute(
        "UPDATE jobs SET context=context||$1::jsonb",
        json.dumps({"vm": {"requested": True, "upgrade_from": "container", **record}}),
    )

    assert await job.answer() == DELETED

    await job.is_gone()


@pytest.mark.asyncio
@LANES
async def test_what_comes_between_the_question_and_the_first_step(
    db, monkeypatch, made, lane
):
    """The Job is asked for again under its lock, and nothing was taken."""
    job = await made("nothing", lane)
    await job.waits()
    before = await job.as_it_is()
    takes_over = JobVMWithoutCharge._takes_over

    async def opened_meanwhile(*args):
        await db.execute(
            "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,"
            "provision_generation,vm_uid,kind,claimed_by,expires_at,max_expires_at) "
            "VALUES('job',$1,$2,$2,'ide','tab:operation:socket',"
            "clock_timestamp()+interval '1 hour',clock_timestamp()+interval '2 hours')",
            UUID(job.owner),
            uuid4(),
        )
        return await takes_over(*args)

    monkeypatch.setattr(JobVMWithoutCharge, "_takes_over", opened_meanwhile)

    assert await job.answer() == (503, "job_editor_open")

    assert await job.as_it_is() == before


# --- the last check, under the lock of the row -------------------------------


async def _ended(db, made, **vm):
    """The VM of a Job that has ended is gone, with its disk."""
    job = await made("a_disk")
    context = await job.context()
    context["vm"] = context.pop("last_vm") | vm
    await db.execute(
        "UPDATE jobs SET status='completed',context=$1::jsonb", json.dumps(context)
    )
    generation = context["vm"]["provision_generation"]
    proof = {"provision_generation": generation, "rootdisk": "absent"}
    return job, proof


@pytest.mark.asyncio
async def test_the_row_does_not_go_without_a_proof(db, made):
    """The rule of a VM Job that nobody can account for."""
    job, proof = await _ended(db, made, rootdisk=None)

    for given in (None, {**proof, "provision_generation": str(uuid4())}):
        with pytest.raises(JobVMAuditNotReady, match="nobody has proven"):
            await db.delete_job(job.owner, vm_proof=given)

    assert await job.row() is not None
    assert not await db.fetchval("SELECT count(*) FROM vm_job_creation_owners")
    assert await db.delete_job(job.owner, vm_proof=proof)
    await _tombstone(db, job.owner)


MISSING = {
    "kept": "its disk is kept",
    "receipt": "no receipt",
    "clean_up": "cleanup or access remains open",
    "editor": "cleanup or access remains open",
    "agent": "an agent writer",
    "waits": "not terminal",
    "stops": "active workspace authority",
    "charge": "a charge",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", MISSING)
async def test_what_is_missing_keeps_the_row(db, made, missing):
    job, proof = await _ended(db, made, rootdisk="kept" if missing == "kept" else None)
    owner = UUID(job.owner)
    if missing == "receipt":
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{last_vm}',$1::jsonb)",
            json.dumps({"status": "deleted", "provision_generation": str(uuid4())}),
        )
    elif missing == "clean_up":
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,"
            "pvc_uid,request_id,source,intent_digest) VALUES($2,'job',$1,$2,$2,"
            "'job_terminal_vm_release',repeat('0',64))",
            owner,
            uuid4(),
        )
    elif missing == "editor":
        await db.execute(
            "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,"
            "provision_generation,vm_uid,kind,claimed_by,expires_at,max_expires_at) "
            "VALUES('job',$1,$2,$2,'ide','tab',clock_timestamp()+interval '1 hour',"
            "clock_timestamp()+interval '2 hours')",
            owner,
            uuid4(),
        )
    elif missing == "agent":
        await db.execute(
            "INSERT INTO agents(config_name,hostname,status,current_job_id) "
            "VALUES('worker_base','another','working',$1)",
            owner,
        )
    elif missing == "waits":
        await db.execute("UPDATE jobs SET status='paused'")
    elif missing == "stops":
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm,status}',"
            "'\"retiring_process_zero\"')"
        )
    elif missing == "charge":
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{_vm_creation_pending}','{}')"
        )

    with pytest.raises(JobVMAuditNotReady, match=MISSING[missing]):
        await db.delete_job(job.owner, vm_proof=proof)

    assert await job.row() is not None
    assert not await db.fetchval("SELECT count(*) FROM vm_job_creation_owners")


@pytest.mark.asyncio
async def test_a_child_in_the_vm_of_its_parent_has_no_vm(db, monkeypatch, tmp_path):
    """Its record is a copy. The VM and the parent stay as they are."""
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    await job.ends("pending_review")
    vm = (await _context(db, job.owner))["vm"]
    child = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context) "
        "VALUES('critic','completed','pinned',$1,$2::jsonb) RETURNING id",
        job.owner,
        json.dumps({"inherits_parent_workspace": True, "vm": vm}),
    )
    before = await job.as_it_is()
    parent, job.owner = job.owner, child

    assert await job.delete() == DELETED

    assert await job.row() is None
    assert not await db.fetchval("SELECT count(*) FROM vm_job_creation_owners")
    job.owner = parent
    assert await job.as_it_is() == before
    assert await job.delete() == DELETED
    await job.is_gone()
