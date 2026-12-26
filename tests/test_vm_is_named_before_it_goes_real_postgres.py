"""A clean-up ends although the VM's record did not say which VM it is.

The record does not say it when the answer to the create was lost. Once the VM is gone
nobody can say it any more, and a clean-up goes on only for exactly the VM that it was
admitted for. On real PostgreSQL; the VM controller, SSH and the store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest

from orchestrator.services import vm_workspace_recovery_store as recovery
from orchestrator.services.vm_provisioner import VMTeardownIdentity
from orchestrator.services.vm_workspace_recovery_store import (
    CleanupPermit,
    VMWorkspaceRecoveryStore,
    bind_vm_cleanup_permit,
    prepare_vm_cleanup_resource,
    vm_cleanup_request_identity,
)
from tests.test_job_end_saves_first_real_postgres import (
    _command,
    _finalize,
    _minutes_pass,
    _unchecked,
)
from tests.test_job_vm_final_save_real_postgres import (
    _all_admissions,
    _base_db,  # noqa: F401
    _charged_job,
    _controls,
    _db_fixture,  # noqa: F401
    _delete_by_person,
    _ended_job,
    _start,
    _ticks,
    charged_db,  # noqa: F401
    runtime_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_silent_vm_replaced_real_postgres import Clock
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _admissions,
    _build,
    _session,
    _set_vm,
    _vm,
    _waiting_job,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

RELEASE = "job_terminal_vm_release"
# Without the last one nobody has the key of its guest either. It cannot be saved, and
# that it has stopped is proven from outside, which takes some minutes.
MISSING = pytest.mark.parametrize(
    "missing", ["vm_uid", "rootdisk_pvc_uid", "identity_authenticated"]
)


async def _the_answer_was_lost(db, owner, missing, record=("jobs", "context")):
    table, column = record
    await _unchecked(
        db,
        f"UPDATE {table} SET {column}={column}#-ARRAY['vm',$2::text] WHERE id=$1",
        owner,
        missing,
    )


async def _proven_gone(db, kind, owner, identity):
    """The receipt: no process of the VM is left."""
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts(owner_kind,owner_id,scope,"
        "provisioner,runtime_incarnation) VALUES($1,$2,'vm','vm',$3)",
        kind,
        owner,
        identity["generation"],
    )


async def _session_vm(db, thread):
    metadata = await db.fetchval("SELECT metadata FROM threads WHERE id=$1", thread)
    return (json.loads(metadata) if isinstance(metadata, str) else metadata)["vm"]


def _names(vm, identity):
    return (vm.get("vm_uid"), vm.get("rootdisk_pvc_uid")) == (
        identity["vm_uid"],
        identity["pvc_uid"],
    )


async def _background(db, controller, owner, reconciler, count=1, clock=None):
    """What looks after an ended Job: the reaper, and the pass every minute."""
    for _ in range(count):
        if clock is not None:
            clock.now += 600
        await _ticks(db, owner, reconciler, 1)
        await _minutes_pass(db, owner)
        await _controls(db, controller).reconcile_terminal_vm_cleanups()


# --- the reaper's own clean-up -----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["vm_uid", "rootdisk_pvc_uid"])
async def test_the_keep_of_a_waiting_job_ends(db, missing):
    owner, _route, identity = await _waiting_job(db)
    await _the_answer_was_lost(db, owner, missing)
    controller = ControllerFake(identity, terminating=2)
    _manager, reconciler, _saves = _build(db, controller)

    for _ in range(4):
        await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}]
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    vm = await _vm(db, owner)
    # The Job's next VM gets this disk.
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert _names(vm, identity)


@pytest.mark.asyncio
@MISSING
async def test_the_keep_of_an_ended_session_ends(db, monkeypatch, missing):
    clock = Clock(monkeypatch)
    thread, identity = await _session(db)
    await _the_answer_was_lost(db, thread, missing, ("threads", "metadata"))
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,snapshot_attempts}','5') "
        "WHERE id=$1",
        thread,
    )
    controller = ControllerFake(identity, terminating=2)
    manager, reconciler, _saves = _build(db, controller)
    manager._tcp_probe = AsyncMock(return_value=False)

    for _ in range(4):
        clock.now += 600
        await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}]
    assert await _admissions(db, thread) == [("lifecycle_vm_delete", "completed")]
    vm = await _session_vm(db, thread)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert _names(vm, identity)


# --- the end of a Job ---------------------------------------------------------


@pytest.mark.asyncio
@MISSING
@pytest.mark.parametrize("saved", [True, False], ids=["purge", "keep"])
async def test_the_release_of_an_ended_job_ends(db, monkeypatch, missing, saved):
    clock = Clock(monkeypatch)
    owner, _identity, controller = await _ended_job(db)
    await _the_answer_was_lost(db, owner, missing)
    controller.terminating = 2
    _manager, reconciler, store = _start(db, controller)
    store.works = saved
    purged = saved and missing != "identity_authenticated"

    # Without a save it is given up after five tries, and the disk stays.
    await _background(db, controller, owner, reconciler, 4 if purged else 9, clock)

    assert controller.deletes == [{"purge_disk": purged}]
    [(_source, outcome)] = await _all_admissions(db, owner)
    assert outcome == "completed"
    assert (await _vm(db, owner))["status"] == "deleted"
    assert controller.disk_present is not purged


@pytest.mark.asyncio
async def test_a_delete_goes_on_where_the_background_began(db):
    owner, _identity, controller = await _ended_job(db)
    await _the_answer_was_lost(db, owner, "vm_uid")
    controller.terminating = 10**6
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    await _background(db, controller, owner, reconciler, 6)
    assert controller.deletes == [{"purge_disk": False}]
    assert None in [outcome for _source, outcome in await _all_admissions(db, owner)]
    controller.terminating = 0

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"

    assert await db.get_job(str(owner)) is None
    assert not controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("began", ["here", "in an older version"])
async def test_a_charged_clean_up_ends_too(charged_db, monkeypatch, began):
    """The check of the charge wants the names in the record, before the delete."""
    db = charged_db
    owner, controller, reconciler, _store = await _charged_job(db, monkeypatch)
    await _the_answer_was_lost(db, owner, "vm_uid")
    if began == "in an older version":
        with monkeypatch.context() as older:
            older.setattr(recovery, "_name_the_vm", AsyncMock())
            await _ticks(db, owner, reconciler, 6)
        assert await _all_admissions(db, owner) == [(RELEASE, None)]
        assert controller.deletes == []

    await _ticks(db, owner, reconciler, 6)

    assert await _all_admissions(db, owner) == [(RELEASE, "completed")]
    assert controller.deletes == [{"purge_disk": False}]


# --- the last step of a report, which has the VM's name from before ------------


@pytest.mark.asyncio
@pytest.mark.parametrize("version", ["this", "the one before"])
async def test_what_the_report_began_another_can_finish(db, monkeypatch, version):
    """Its journal names the VM. Nobody else reads that."""
    owner, identity, controller = await _ended_job(db)
    _manager, reconciler, _store = _start(db, controller)
    await _the_answer_was_lost(db, owner, "vm_uid")
    controller.terminating = 10**6
    if version == "the one before":
        # It admitted the purge under a request of its own, and this one repeats it.
        monkeypatch.setattr(
            VMWorkspaceRecoveryStore,
            "cleanup_was_admitted",
            AsyncMock(return_value=True),
        )
    command = await _command(db, owner)

    result = await _finalize(db, owner, controller, command)

    assert result.state != "done"
    assert controller.deletes == [{"purge_disk": True}]
    source = RELEASE if version == "this" else "completion_workspace_teardown"
    assert await _all_admissions(db, owner) == [(source, None)]
    assert _names(await _vm(db, owner), identity)
    if version == "the one before":
        return

    controller.terminating = 0
    await _background(db, controller, owner, reconciler)

    assert await _all_admissions(db, owner) == [(RELEASE, "completed")]
    assert controller.deletes == [{"purge_disk": True}]


# --- what is written, and what is not ------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("crash", ["before the names", "after the names"])
async def test_after_a_crash_the_same_clean_up_goes_on(db, monkeypatch, crash):
    """Nothing was sent yet, so the VM is still there."""
    owner, identity, controller = await _ended_job(db)
    await _the_answer_was_lost(db, owner, "vm_uid")
    _manager, reconciler, _store = _start(db, controller)
    named = crash == "after the names"
    with monkeypatch.context() as killed:
        killed.setattr(
            *(
                (controller, "release_vm_captured")
                if named
                else (recovery, "_name_the_vm")
            ),
            AsyncMock(side_effect=RuntimeError("killed here")),
        )
        await _background(db, controller, owner, reconciler)
    assert controller.deletes == []
    [(source, outcome)] = await _all_admissions(db, owner)
    assert outcome is None
    assert _names(await _vm(db, owner), identity) is named

    controller.terminating = 1
    await _background(db, controller, owner, reconciler, 3)

    assert await _all_admissions(db, owner) == [(source, "completed")]
    assert _names(await _vm(db, owner), identity)
    assert not controller.disk_present


@pytest.mark.asyncio
async def test_another_vm_under_the_name_does_not_get_into_the_record(db, monkeypatch):
    """After the crash somebody else's VM has the name. The clean-up is not for it."""
    owner, identity, controller = await _ended_job(db)
    await _the_answer_was_lost(db, owner, "vm_uid")
    _manager, reconciler, _store = _start(db, controller)
    with monkeypatch.context() as killed:
        killed.setattr(
            controller,
            "release_vm_captured",
            AsyncMock(side_effect=RuntimeError("killed here")),
        )
        await _background(db, controller, owner, reconciler)
    controller.identity = identity | {"vm_uid": str(uuid4())}

    await _background(db, controller, owner, reconciler, 2)

    assert controller.deletes == [] and controller.vm_present
    assert _names(await _vm(db, owner), identity)


async def _prepare(db, owner, identity, kind="job", conn=None, **changed):
    """What every clean-up does between its permit and the delete."""
    captured = VMTeardownIdentity(
        identity["generation"], identity["vm_uid"], identity["pvc_uid"]
    )
    _owner, _pvc, request_id, _digest, intent = vm_cleanup_request_identity(
        owner_kind=kind,
        owner_id=str(owner),
        identity=captured,
        source=RELEASE,
        purge_disk=False,
    )
    permit = bind_vm_cleanup_permit(
        CleanupPermit(allowed=True, admission_id=request_id, **changed),
        request_id=request_id,
        intent=intent,
    )
    await prepare_vm_cleanup_resource(VMWorkspaceRecoveryStore(db), permit, _conn=conn)


@pytest.mark.asyncio
async def test_only_a_record_that_does_not_name_its_vm_is_changed(db):
    owner, identity, _controller = await _ended_job(db)
    row = "SELECT to_jsonb(jobs) FROM jobs WHERE id=$1"
    another = {key: str(uuid4()) for key in identity}

    # It names this VM. Or a second creation has written its own names meanwhile.
    before = await db.fetchval(row, owner)
    await _prepare(db, owner, identity)
    await _prepare(db, owner, another)
    await _prepare(db, owner, identity | {"vm_uid": another["vm_uid"]})
    assert await db.fetchval(row, owner) == before

    # Half of it is known, and that half is not of this VM.
    await _the_answer_was_lost(db, owner, "vm_uid")
    before = await db.fetchval(row, owner)
    await _prepare(db, owner, identity | {"pvc_uid": another["pvc_uid"]})
    # The clean-up was done long ago.
    await _prepare(db, owner, identity, completed_outcome="completed")
    assert await db.fetchval(row, owner) == before

    # A disk that somebody put there does not become the Job's own.
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{vm,rootdisk_found}','true') "
        "WHERE id=$1",
        owner,
    )
    before = await _vm(db, owner)
    await _prepare(db, owner, identity)
    assert await _vm(db, owner) == before | {"vm_uid": identity["vm_uid"]}

    # What nobody has confirmed does not count: the admitted names are written.
    await _set_vm(db, owner, identity_authenticated=False, vm_uid=another["vm_uid"])
    await _prepare(db, owner, identity)
    assert await _vm(db, owner) == before | {"vm_uid": identity["vm_uid"]}


# --- the VM is proven gone ----------------------------------------------------


async def _is_refused(db, statement, *args):
    """What PostgreSQL says to this write, which does not stay."""
    async with db.acquire() as conn:
        tried = conn.transaction()
        await tried.start()
        try:
            await conn.execute(statement, *args)
        except asyncpg.CheckViolationError as refusal:
            assert "process-zero VM runtime" in str(refusal)
            return True
        finally:
            await tried.rollback()
    return False


@pytest.mark.asyncio
@pytest.mark.parametrize("kind", ["job", "thread"])
@pytest.mark.parametrize(
    ("status", "named"),
    [
        ("ready", False),
        ("deleting", False),
        ("retiring_process_zero", True),
        ("deleted", True),
    ],
)
async def test_the_names_are_left_out_where_postgresql_refuses_them(
    db, kind, status, named
):
    """It takes no write to a record that still calls a VM alive after its receipt."""
    if kind == "job":
        owner, identity, _controller = await _ended_job(db)
        table, column = "jobs", "context"
    else:
        owner, identity = await _session(db)
        table, column = "threads", "metadata"
    await _the_answer_was_lost(db, owner, "vm_uid", (table, column))
    await _proven_gone(db, kind, owner, identity)
    await _unchecked(
        db,
        f"UPDATE {table} SET {column}=jsonb_set({column},'{{vm,status}}',"
        "to_jsonb($2::text)) WHERE id=$1",
        owner,
        status,
    )
    the_name = (
        f"UPDATE {table} SET {column}=jsonb_set({column},'{{vm,vm_uid}}',"
        "to_jsonb($2::text)) WHERE id=$1"
    )
    assert await _is_refused(db, the_name, owner, identity["vm_uid"]) is not named

    async with db.acquire() as conn, conn.transaction():
        await _prepare(db, owner, identity, kind, conn)
        # A refusal would have ended the caller's transaction as well.
        assert await conn.fetchval("SELECT 1") == 1

    vm = await (_vm if kind == "job" else _session_vm)(db, owner)
    assert _names(vm, identity) is named
    assert vm["status"] == status


@pytest.mark.asyncio
async def test_a_vm_that_was_never_made_is_named_when_it_appears(db):
    """Its Job counts as one without a VM, and PostgreSQL takes the names."""
    owner, identity, _controller = await _ended_job(db)
    generation = identity["generation"]
    await _unchecked(
        db,
        "UPDATE jobs SET context=jsonb_set(context #- '{vm,vm_uid}' #- '{vm,vmi_uid}' "
        "#- '{vm,active_pod_uid}','{vm,creation_preflight}',$2::jsonb) WHERE id=$1",
        owner,
        json.dumps(
            {
                "state": "settled",
                "reason": "creation_cancelled_before_issuance",
                "job_id": str(owner),
                "request": {"provision_generation": generation},
            }
        ),
    )
    for question in (
        "managed_repository_process_zero_receipt_exists('job',$1,'vm','vm',$2)",
        "vm_job_vm_was_never_made($1,$2)",
    ):
        assert await db.fetchval(f"SELECT public.{question}", owner, generation)

    await _prepare(db, owner, identity)

    assert _names(await _vm(db, owner), identity)


@pytest.mark.asyncio
async def test_the_clean_up_of_a_session_goes_on_without_the_names(db, monkeypatch):
    """That of a Job: test_vm_resource_job_runtime, the cases with exact_cleanup_stop."""
    clock = Clock(monkeypatch)
    owner, identity = await _session(db)
    await _the_answer_was_lost(db, owner, "vm_uid", ("threads", "metadata"))
    await _proven_gone(db, "thread", owner, identity)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller)

    for _ in range(4):
        clock.now += 600
        await reconciler.tick()

    assert (await _session_vm(db, owner))["status"] == "deleted"
    assert [outcome for _, outcome in await _admissions(db, owner)] == ["completed"]
    assert controller.deletes == [{"purge_disk": False}]
