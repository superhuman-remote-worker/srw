"""Before a Delete takes anything it asks whether it can finish.

On real PostgreSQL with the real Delete, Resume, "delete VM" and recovery store. The
VM controller, SSH, the snapshot store and the repository server are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import contextlib
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import job_vm_final_save, vm_workspace_recovery_store
from orchestrator.services.vm_idle_lifecycle import VMIdleLifecycleStore
from orchestrator.services.job_controls import JobControlOperations
from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from shared.pinned_vm_creation_retirement import REPLACED_VM_KEY
from tests._vm_delete_audit import only_its_own_disk_went
from tests.test_job_vm_final_save_real_postgres import (
    COMMANDS,
    Killed,
    _background,
    _base_db,  # noqa: F401
    _charged_job,
    _context,
    _controls,
    _db_fixture,  # noqa: F401
    _failed_boot,
    _next_vm_disk,
    _schema_applied,  # noqa: F401
    _set_status,
    _set_vm,
    _start,
    _ticks,
    _time_passes,
    _vm_admissions,
    charged_db,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_vm_idle_native_stop_projection_real_postgres import (
    native_deleted_idle,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _waiting_job,
)
from tests.test_refused_vm_job_delete_real_postgres import (
    LANES,
    _asleep,
    _checkpoints_in_postgres,  # noqa: F401
    _conversation,
    _has_talked,
    _kept_by_the_dispatcher,
    _resume,
)

NEEDS_AN_UPDATE = (409, "job_disk_delete_needs_update")
VM_NEEDS_AN_UPDATE = (409, "job_vm_delete_needs_update")
RUNNING = (409, "job_running")
CANCEL_FIRST = (409, "job_not_cancelled")
IN_USE = (503, "vm_in_use")
KEPT_BY = pytest.mark.parametrize("kept_by", ["reaper", "dispatcher"])


class Person:
    """Somebody at the Delete button. ``took``: what is gone besides VM and disk.

    ``talked``: how many checkpoints its conversation has. A pinned Job that has
    ended has none, and a completed one of the shared pool: its end took them.
    """

    def __init__(self, db, controller, owner, *, talked=1):
        self.db, self.controller, self.owner = db, controller, owner
        self.took: list[str] = []
        self.talked = talked
        operations = _controls(db, controller)
        d = operations.dependencies
        d.snapshot_service = SimpleNamespace(
            is_available=True, delete_snapshot=self._snapshot, delete_blob=AsyncMock()
        )
        d.revoke_and_delete_managed_repository = self._repository
        d.gitea_client = SimpleNamespace(is_initialized=True)
        self.operations = operations
        # The Job has a repository of its own. In its row that would need one.
        get_job = db.get_job

        async def with_repository(job_id):
            job = await get_job(job_id)
            if job is None:
                return None
            return {**job, "repo_name": f"job-{str(job_id)[:8]}", "project_id": None}

        db.get_job = with_repository

    async def _snapshot(self, _job_id):
        self.took.append("snapshot")

    async def _repository(self, *_args):
        self.took.append("repository")
        return True

    async def click(self):
        job = await self.db.get_job(str(self.owner))
        person = await self.db.fetchval(
            "INSERT INTO users(display_name,is_approved) VALUES('person',TRUE) "
            "RETURNING id"
        )
        try:
            answer = await self.operations.delete(
                str(self.owner), caller={"id": person, "is_admin": True}, job=job
            )
        except HTTPException as exc:
            told = exc.detail
            return exc.status_code, told["code"] if isinstance(told, dict) else told
        return answer["status"]

    async def sees(self):
        """All that a Delete takes, and what is open for the VM."""
        row = await self.db.fetchrow("SELECT * FROM jobs WHERE id=$1", self.owner)
        queued = await self.db.fetchrow(
            "SELECT * FROM run_queue WHERE unit_id=$1", self.owner
        )
        return (
            dict(row),
            await _conversation(self.db, self.owner),
            await _vm_admissions(self.db, self.owner),
            None if queued is None else dict(queued),
            self.controller.vm_present,
            self.controller.disk_present,
            list(self.took),
        )

    async def is_refused(self, *answers):
        """Every click says so, and nothing has changed."""
        before = await self.sees()
        assert before[1] == self.talked and before[-1] == []
        for _ in range(2):
            assert await self.click() in answers
            assert await self.sees() == before

    async def gets_through(self, reconciler, *, clicks):
        """The Job is gone after so many clicks, the passes run in between."""
        for left in reversed(range(clicks)):
            answer = await self.click()
            if not left:
                break
            assert answer[0] == 503, answer
            assert self.took == []
            assert await _conversation(self.db, self.owner) == self.talked
            await _background(self.db, self.controller, self.owner, reconciler)
            await _guest_time_passes(self.db, self.owner)
        assert answer == "deleted"
        assert await self.db.get_job(str(self.owner)) is None
        assert await _conversation(self.db, self.owner) == 0
        assert not self.controller.vm_present and not self.controller.disk_present
        assert self.took == ["snapshot", "repository"]
        assert not await self.db.fetchval(
            "SELECT count(*) FROM vm_workspace_cleanup_admissions "
            "WHERE owner_id=$1 AND completed_at IS NULL",
            self.owner,
        )


async def _guest_time_passes(db, owner):
    vm = (await _context(db, owner)).get("vm") or {}
    if vm.get("stop_without_guest"):
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)


async def _kept(db, monkeypatch, kept_by, status, lane):
    if kept_by == "reaper":
        owner, controller = await _asleep(db, monkeypatch, status)
        await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    else:
        owner, controller, _ = await _kept_by_the_dispatcher(
            db, monkeypatch, status, lane, charged=True
        )
    return owner, controller


async def _next_vm(db, owner, controller, how):
    """``recorded``: it was asked for. ``alive``: it runs, on a disk of its own."""
    # On the shared pool the worker of the Resume has put the Job back.
    await db.execute("UPDATE run_queue SET state='done' WHERE unit_id=$1", owner)
    await _next_vm_disk(db, owner)
    if how == "recorded":
        return
    pvc_uid = str(uuid4())
    vm = (await _context(db, owner))["vm"]
    await _set_vm(
        db,
        owner,
        status="ready",
        identity_authenticated=True,
        identity_provision_generation=vm["provision_generation"],
        vm_uid=str(uuid4()),
        rootdisk_pvc_uid=pvc_uid,
        ssh_host="10.42.0.92",
        ssh_port=22,
    )
    controller.vm_present = True


async def _agent(db, *, status="working", works_on=None):
    return await db.fetchval(
        "INSERT INTO agents(config_name,status,current_job_id) VALUES('w',$1,$2) "
        "RETURNING id",
        status,
        works_on,
    )


async def _agent_ends_it(db, owner, status):
    """A pinned agent has worked on the Job and reports its end, or a person cancels
    it. The write is that of the product, and the row goes on naming the agent."""
    agent = await _agent(db, works_on=owner)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET status='processing',assigned_agent_id=$2 WHERE id=$1",
            owner,
            agent,
        )
    if status == "cancelled":
        assert await db.cancel_job(str(owner))
    else:
        assert await db.update_job_status(
            str(owner),
            status=status,
            error_message="it broke" if status == "failed" else None,
        )
        assert (await db.get_job(str(owner)))["assigned_agent_id"] == agent
    assert await _conversation(db, owner) == 0
    await db.execute(
        "UPDATE agents SET status='ready',current_job_id=NULL WHERE id=$1", agent
    )
    return agent


async def _runs(db, monkeypatch, status):
    """A Job whose VM is up. Its controller sees for itself whether it is gone."""
    ended = status in ("completed", "failed", "cancelled")
    owner, controller, reconciler, _store = await _charged_job(
        db, monkeypatch, status="processing" if ended else status
    )
    del controller.attest_vm_cleanup_stop
    controller.vmi_uid = controller.identity["vmi_uid"]
    await _has_talked(db, owner)
    if ended:
        await _agent_ends_it(db, owner, status)
    return owner, controller, reconciler


# --- a VM that the Job had before --------------------------------------------


@pytest.mark.asyncio
@LANES
@KEPT_BY
@COMMANDS
async def test_a_job_that_slept_and_was_resumed_loses_nothing(
    charged_db, monkeypatch, tmp_path, kept_by, lane, commands
):
    """Its next VM is not recorded yet: the record of the one before is ``last_vm``."""
    db = charged_db
    owner, controller = await _kept(db, monkeypatch, kept_by, "waiting_for_reply", lane)
    assert await _resume(db, owner, tmp_path, commands=commands) == "queued"
    assert "vm" not in await _context(db, owner)

    person = Person(db, controller, owner)
    await person.is_refused(NEEDS_AN_UPDATE)

    assert (await db.get_job(str(owner)))["status"] == "paused"


@pytest.mark.asyncio
@LANES
@KEPT_BY
@pytest.mark.parametrize("second", ["recorded", "alive"])
@pytest.mark.parametrize("status", ["paused", "waiting_for_reply", "failed"])
async def test_a_job_with_a_second_vm_loses_nothing(
    charged_db, monkeypatch, tmp_path, kept_by, lane, second, status
):
    db = charged_db
    owner, controller = await _kept(db, monkeypatch, kept_by, "waiting_for_reply", lane)
    assert await _resume(db, owner, tmp_path) == "queued"
    await _next_vm(db, owner, controller, second)
    await _set_status(db, owner, status)

    person = Person(db, controller, owner)
    await person.is_refused(NEEDS_AN_UPDATE)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["waiting_for_reply", "failed"])
async def test_a_job_that_the_idle_release_put_to_sleep_goes_with_its_disk(
    charged_db, monkeypatch, lane, status
):
    """Its Delete ends the sleep first, and then purges the disk of it."""
    db = charged_db
    retry, _, operation, _, evidence = await native_deleted_idle(db, monkeypatch)
    released = await VMIdleLifecycleStore(db).complete_release(
        str(operation["id"]), evidence=evidence
    )
    assert released
    owner = retry["job_id"]
    vm = (await _context(db, owner))["vm"]
    assert (vm["status"], vm["rootdisk"]) == ("suspended", "kept")
    controller = ControllerFake(evidence)
    controller.vm_present = False
    _start(db, controller)
    await _has_talked(db, owner)
    await _set_status(db, owner, status)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)

    person = Person(db, controller, owner)
    assert await person.click() == "deleted"

    assert await db.get_job(str(owner)) is None
    assert controller.deletes == [{"purge_disk": True}]
    await only_its_own_disk_went(db, owner, evidence["pvc_uid"])


@pytest.mark.asyncio
@LANES
async def test_a_disk_that_may_go_goes_with_the_job(charged_db, monkeypatch, lane):
    """The purge of the kept disk proves its VM. So this is no reason to refuse."""
    db = charged_db
    owner, controller, reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "paused", lane, charged=True
    )

    person = Person(db, controller, owner)
    await person.gets_through(reconciler, clicks=1)


@pytest.mark.asyncio
async def test_a_vm_that_was_never_made_does_not_hide_the_disk(charged_db, monkeypatch):
    """It was asked for with ``creationRetryEnabled`` off again. The Delete drops its
    record and finds the kept disk below it."""
    db = charged_db
    owner, _controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "failed", charged=True
    )
    kept = (await _context(db, owner))["vm"]
    failed = {
        "status": "failed",
        "provision_generation": str(uuid4()),
        REPLACED_VM_KEY: kept,
    }
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{vm}',$2::jsonb) WHERE id=$1",
            owner,
            json.dumps(failed),
        )

    await db.refuse_a_delete_that_cannot_finish(str(owner))


@pytest.mark.asyncio
async def test_a_job_that_went_on_after_an_unfinished_delete_can_be_deleted(
    charged_db, monkeypatch, tmp_path
):
    """The Delete had purged the disk and died before the row. That purge is no longer
    the end of the Job, but it still is that of the VM."""
    db = charged_db
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, "paused", charged=True
    )
    person = Person(db, controller, owner)
    with monkeypatch.context() as killed:
        killed.setattr(db, "delete_job", AsyncMock(side_effect=Killed))
        with contextlib.suppress(Killed):
            await person.click()
    assert not controller.disk_present
    disk, purges = controller.identity["pvc_uid"], list(controller.deletes)
    assert await _resume(db, owner, tmp_path) == "queued"
    await _has_talked(db, owner)
    person.took.clear()

    assert await person.click() == "deleted"
    assert await db.get_job(str(owner)) is None
    assert controller.deletes == purges
    await only_its_own_disk_went(db, owner, disk)


# --- a Resume during the Delete ----------------------------------------------


def _resumed_before(
    person, name, monkeypatch, tmp_path, *, commands=False, after=False, works=False
):
    """A Resume lands right before that step (``after``: right after it), once.

    What the Job is then, is in the list. It has a conversation again. ``works``: an
    agent has it already."""
    db, seen = person.db, []
    real = getattr(db, name)

    async def resume():
        if not seen:
            answer = await _resume(db, person.owner, tmp_path, commands=commands)
            assert answer == "queued"
            if not await _conversation(db, person.owner):
                await _has_talked(db, person.owner)
            if works:
                await _set_status(db, person.owner, "processing")
            seen.append(await person.sees())

    async def step(*args, **kwargs):
        if not after:
            await resume()
        answer = await real(*args, **kwargs)
        if after:
            await resume()
        return answer

    monkeypatch.setattr(db, name, step)
    return seen


@pytest.mark.asyncio
@LANES
@COMMANDS
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_job_that_is_resumed_after_the_question_loses_nothing(
    charged_db, monkeypatch, tmp_path, lane, status, commands
):
    """The workspace step finds no VM in the record. It is asked again there."""
    db = charged_db
    owner, controller, _reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, status, lane, charged=True
    )
    person = Person(db, controller, owner)
    seen = _resumed_before(
        person,
        "refuse_a_delete_that_cannot_finish",
        monkeypatch,
        tmp_path,
        commands=commands,
        after=True,
    )

    assert await person.click() in (NEEDS_AN_UPDATE, RUNNING)

    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert await person.sees() == seen[0]
    assert controller.disk_present
    # The next click finds the same.
    await person.is_refused(NEEDS_AN_UPDATE)


@pytest.mark.asyncio
@pytest.mark.parametrize("works", [False, True], ids=["queued", "works"])
@pytest.mark.parametrize(
    "status,before",
    [("paused", "cancel_job"), ("failed", "delete_checkpoint_thread")],
)
async def test_a_job_that_is_resumed_when_its_vm_is_gone_keeps_the_rest(
    charged_db, monkeypatch, tmp_path, status, before, works
):
    db = charged_db
    owner, controller, _reconciler = await _runs(db, monkeypatch, status)
    person = Person(db, controller, owner)
    seen = _resumed_before(person, before, monkeypatch, tmp_path, works=works)

    answer = await person.click()

    if status == "paused" and not works:
        # Nobody has begun with it, so its Delete cancels it again.
        assert answer == "deleted" and await db.get_job(str(owner)) is None
        return
    assert answer == RUNNING
    assert not controller.disk_present
    assert await person.sees() == seen[0]
    assert person.took == [] and await _conversation(db, owner) == 1


@pytest.mark.asyncio
async def test_a_job_that_is_resumed_after_its_conversation_went_keeps_the_rest(
    charged_db, monkeypatch, tmp_path
):
    """The conversation cannot come back, but snapshot and repository are asked for
    once more."""
    db = charged_db
    owner, controller, _reconciler = await _runs(db, monkeypatch, "failed")
    person = Person(db, controller, owner)
    seen = _resumed_before(
        person, "delete_checkpoint_thread", monkeypatch, tmp_path, after=True
    )

    assert await person.click() == RUNNING

    assert await person.sees() == seen[0]
    assert person.took == []


# --- a Job that is not cancelled ---------------------------------------------


@pytest.mark.asyncio
async def test_a_pinned_job_that_works_is_cancelled_first(charged_db, monkeypatch):
    db = charged_db
    owner, controller, _reconciler = await _runs(db, monkeypatch, "processing")
    person = Person(db, controller, owner)

    await person.is_refused(RUNNING)

    await _set_status(db, owner, "cancelled")
    assert await person.click() == "deleted"
    assert await db.get_job(str(owner)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "switch,told", [("false", VM_NEEDS_AN_UPDATE), ("true", CANCEL_FIRST)]
)
@pytest.mark.parametrize(
    "status", ["created", "waiting_for_reply", "paused", "processing"]
)
async def test_a_job_of_the_shared_pool_with_a_vm_is_not_cancelled_by_its_delete(
    charged_db, monkeypatch, status, switch, told
):
    """Only the Cancel gives such a VM back, with ``vmJobCancelRetention`` on. With
    it off nothing does."""
    db = charged_db
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", switch)
    owner, controller, _reconciler = await _runs(db, monkeypatch, status)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)

    await Person(db, controller, owner).is_refused(told)


@pytest.mark.asyncio
@LANES
async def test_a_job_that_is_being_put_to_sleep_is_not_cancelled(
    charged_db, monkeypatch, lane
):
    """The reaper has begun with its VM and goes on by itself."""
    db = charged_db
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, status="waiting_for_reply"
    )
    store.works, store.strict = True, False
    await _has_talked(db, owner)
    with monkeypatch.context() as killed:
        killed.setattr(
            vm_workspace_recovery_store,
            "complete_vm_cleanup_permit",
            AsyncMock(side_effect=Killed),
        )
        with contextlib.suppress(Killed):
            await _ticks(db, owner, reconciler, 1)
    assert await _vm_admissions(db, owner) == [("lifecycle_vm_delete", None)]
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    person = Person(db, controller, owner)

    await person.is_refused(IN_USE)

    await db.execute("UPDATE jobs SET execution_lane='pinned' WHERE id=$1", owner)
    await _ticks(db, owner, reconciler, 1)
    assert await _vm_admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    disk = controller.identity["pvc_uid"]
    assert controller.disk_present
    assert await person.click() == "deleted"
    assert await db.get_job(str(owner)) is None and not controller.disk_present
    await only_its_own_disk_went(db, owner, disk)


@pytest.mark.asyncio
async def test_a_job_of_the_shared_pool_waits_for_the_reaper(charged_db, monkeypatch):
    """It has only begun. The Delete would cancel the Job, and nobody went on."""
    db = charged_db
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, status="waiting_for_reply"
    )
    store.works, store.strict = True, False
    await _has_talked(db, owner)
    controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("killed"))
    await _ticks(db, owner, reconciler, 1)
    assert await _vm_admissions(db, owner) == [("lifecycle_vm_delete", None)]
    assert controller.vm_present
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)

    await Person(db, controller, owner).is_refused(IN_USE)


# --- "delete VM" of a Job ----------------------------------------------------


async def _deletes_vm(db, controller, owner):
    """A person who deletes only the VM of the Job, and its disk."""
    operations = JobControlOperations(
        SimpleNamespace(
            store=db,
            vm_provisioner=controller,
            recovery_store=VMWorkspaceRecoveryStore(db),
        )
    )
    with contextlib.suppress(HTTPException):
        await operations.delete_vm(str(owner))


LEFT_OPEN = (
    409,
    {
        "code": "job_disk_delete_left_open",
        "message": "The job was not resumed: the delete of its VM is not finished. The "
        "job is unchanged. Delete the VM again with DELETE /api/vms/{id}, then resume "
        "the job. If the VM does not answer, this version of SRW cannot finish that: "
        "try again after an update of SRW.",
    },
)


async def _delete_vm_was_left(db, owner):
    """Whoever asked for it is long gone."""
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_workspace_cleanup_admissions "
            "SET admitted_at=admitted_at-interval '20 minutes' "
            "WHERE owner_id=$1 AND source='public_vm_delete'",
            owner,
        )


async def _is_being_deleted(db, owner, tmp_path):
    [*_, last] = await _vm_admissions(db, owner)
    assert last == ("public_vm_delete", None)
    # The Resume says what finishes it.
    refused = await _resume(db, owner, tmp_path)
    assert refused == (
        409,
        {
            "code": "job_disk_being_deleted",
            "message": "The disk of this job is being deleted. Delete the job again "
            "to finish.",
        },
    )


async def _silent(db, monkeypatch, status, *, charged):
    """Its VM ran, and its guest does not answer any more."""
    owner, controller, reconciler = await _failed_boot(db, monkeypatch, charged=charged)
    await _set_vm(db, owner, status="ready", provisioning=None)
    controller.running = True
    controller.vmi_uid = controller.identity.get("vmi_uid", controller.vmi_uid)
    await _set_status(db, owner, status)
    await _has_talked(db, owner)
    return owner, controller, reconciler


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "completed", "failed"])
async def test_the_delete_finishes_what_delete_vm_began(
    charged_db, monkeypatch, tmp_path, status
):
    """Its guest is silent. Only the Delete of the Job may stop it from outside."""
    db = charged_db
    owner, controller, reconciler = await _silent(db, monkeypatch, status, charged=True)
    await _deletes_vm(db, controller, owner)
    await _background(db, controller, owner, reconciler)
    if status == "completed":
        # Nobody resumes it.
        assert (await _vm_admissions(db, owner))[-1] == ("public_vm_delete", None)
    else:
        await _is_being_deleted(db, owner, tmp_path)

    clicks = 3 if status == "paused" else 2
    person = Person(db, controller, owner)
    await person.gets_through(reconciler, clicks=clicks)


@pytest.mark.asyncio
async def test_a_job_of_the_shared_pool_cannot_finish_its_delete_vm(
    charged_db, monkeypatch, tmp_path
):
    """The Delete would cancel it, and PostgreSQL then lets nobody take this over. So
    "again in a minute" is only true while "delete VM" may still be at it."""
    db = charged_db
    owner, controller, _reconciler = await _silent(
        db, monkeypatch, "paused", charged=True
    )
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)
    await _deletes_vm(db, controller, owner)
    person = Person(db, controller, owner)

    await person.is_refused(IN_USE)
    await _is_being_deleted(db, owner, tmp_path)

    await _delete_vm_was_left(db, owner)
    await person.is_refused((409, "job_vm_delete_left_open"))
    assert await _resume(db, owner, tmp_path) == LEFT_OPEN


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_the_delete_finishes_a_delete_vm_that_died(
    charged_db, monkeypatch, tmp_path, status
):
    """VM and disk are gone, and the clean-up is still open."""
    db = charged_db
    owner, controller, reconciler = await _runs(db, monkeypatch, status)
    with monkeypatch.context() as killed:
        killed.setattr(
            job_vm_final_save,
            "complete_vm_cleanup_permit",
            AsyncMock(side_effect=Killed),
        )
        with contextlib.suppress(Killed):
            await _deletes_vm(db, controller, owner)
    assert not controller.disk_present
    await _is_being_deleted(db, owner, tmp_path)

    talked = 1 if status == "paused" else 0
    person = Person(db, controller, owner, talked=talked)
    await person.gets_through(reconciler, clicks=1)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_the_delete_finishes_what_delete_vm_began_uncharged(
    db, monkeypatch, tmp_path, status
):
    owner, controller, reconciler = await _silent(
        db, monkeypatch, status, charged=False
    )
    await _deletes_vm(db, controller, owner)
    await _background(db, controller, owner, reconciler)
    await _is_being_deleted(db, owner, tmp_path)

    clicks = 3 if status == "paused" else 2
    person = Person(db, controller, owner)
    await person.gets_through(reconciler, clicks=clicks)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_refused_delete_vm_holds_the_resume_and_not_the_delete(
    db, monkeypatch, tmp_path, lane, status
):
    """The disk was kept. The controller refuses its purge once."""
    owner, controller, reconciler = await _kept_by_the_dispatcher(
        db, monkeypatch, status, lane, charged=False
    )
    controller.accepts = False
    await _deletes_vm(db, controller, owner)
    controller.accepts = True
    assert controller.disk_present
    await _is_being_deleted(db, owner, tmp_path)

    person = Person(db, controller, owner)
    await person.gets_through(reconciler, clicks=1)


@pytest.mark.asyncio
@LANES
async def test_a_resumed_job_whose_vm_and_disk_went_goes_at_once(
    charged_db, monkeypatch, tmp_path, lane
):
    """Its record is in ``last_vm``, and everything about it is proven."""
    db = charged_db
    owner, controller, _reconciler = await _runs(db, monkeypatch, "paused")
    await _deletes_vm(db, controller, owner)
    assert not controller.disk_present
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    assert await _resume(db, owner, tmp_path) == "queued"

    person = Person(db, controller, owner)
    assert await person.click() == "deleted"
    assert await db.get_job(str(owner)) is None


# --- a VM that was recorded and not charged ----------------------------------


async def _recorded_only(db, status, lane="pinned"):
    """``creationRetryEnabled`` without ``vm.resourceAdmission``."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _start(db, controller)
    await _has_talked(db, owner)
    await _set_status(db, owner, status)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    return owner, controller


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("status", ["paused", "completed", "failed"])
async def test_a_job_whose_vm_was_only_recorded_loses_nothing(db, status, lane):
    """PostgreSQL has no proof for such a VM, however it ended."""
    owner, controller = await _recorded_only(db, status, lane)

    person = Person(db, controller, owner)
    await person.is_refused(VM_NEEDS_AN_UPDATE)


@pytest.mark.asyncio
async def test_a_person_can_still_give_up_the_vm_that_was_only_recorded(
    db, monkeypatch, tmp_path
):
    """ "Delete VM" did not get through. The Delete finishes that, and no more."""
    owner, controller = await _recorded_only(db, "paused")
    controller.accepts = False
    await _deletes_vm(db, controller, owner)
    controller.accepts = True
    await _is_being_deleted(db, owner, tmp_path)
    person = Person(db, controller, owner)

    assert (await person.click())[0] == 503

    assert not controller.vm_present and not controller.disk_present
    assert (await db.get_job(str(owner)))["status"] == "paused"
    assert person.took == [] and await _conversation(db, owner) == 1
    assert await _resume(db, owner, tmp_path) == "queued"
    await person.is_refused(VM_NEEDS_AN_UPDATE)
