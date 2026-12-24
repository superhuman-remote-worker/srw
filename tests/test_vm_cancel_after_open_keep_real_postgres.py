"""A Cancel that finds the keep of the Job's end still open.

The save failed for good, the end admitted "VM goes, disk stays" and the
orchestrator died there. Then a person cancels the failed Job. On real
PostgreSQL with the real cancel, archive, recovery store, provisioner and Delete.
Only the VM controller, SSH and the snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

from unittest.mock import AsyncMock
from uuid import UUID

import pytest
from fastapi import HTTPException

from orchestrator.services import job_vm_final_save
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.job_vm_final_save import claim_digest
from orchestrator.services.vm_job_cancel_retention import acquire_cancel_retention
from orchestrator.services.vm_provisioner import STOP_WITHOUT_GUEST_SETTLE_S
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from tests.test_job_end_saves_first_real_postgres import (
    RELEASE,
    Killed,
    _admissions,
    _archive_route,
    _open_admissions,
)
from tests.test_job_vm_final_save_real_postgres import (
    _context,
    _controls,
    _delete_by_person,
    _start,
)
from tests.test_vm_job_initial_ready_retention_real_postgres import (
    _base_db,  # noqa: F401
    _db_fixture,  # noqa: F401
    _pre_ssh_db,  # noqa: F401
    _resume_db,  # noqa: F401
    _retention_db,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    enabled,  # noqa: F401
    initial_ready_schema,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    pre_ssh_schema,  # noqa: F401
    ready_root_witness,
    resume_schema,  # noqa: F401
    retention_schema,  # noqa: F401
    whole_schema,  # noqa: F401
)
from tests.test_vm_job_retained_late_purge_real_postgres import _controller_scope
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _set_vm,
    _time_passes,
    _vm,
    controller_settings,  # noqa: F401
)
from tests.test_vm_pre_ssh_stop_real_postgres import seeded_stop


async def _failed_unsaved_job(db):
    """A failed Job of the shared pool, with a charged VM no save has worked on."""
    state = await seeded_stop(db, cleanup_source=None, retiring=False)
    owner, frozen = UUID(state["job_id"]), state["frozen"]
    request = await db.fetchval(
        "UPDATE vm_creation_retries SET ready_at=clock_timestamp() WHERE job_id=$1 "
        "RETURNING request_id",
        owner,
    )
    await _set_vm(
        db,
        owner,
        status="ready",
        workspace_storage=None,
        ssh_host="10.42.0.91",
        ssh_port=22,
        ssh_host_key_fingerprint="SHA256:" + "A" * 43,
    )
    await db.execute(
        "UPDATE jobs SET status='failed',assigned_agent_id=NULL,"
        'context=context||\'{"_workspace_dispatch_authority":{"version":1}}\' '
        "WHERE id=$1",
        owner,
    )
    await db.execute(
        "UPDATE run_queue SET state='done',leased_by=NULL,leased_until=NULL "
        "WHERE unit_id=$1",
        owner,
    )
    controller = ControllerFake(
        {
            "generation": state["generation"],
            "vm_uid": frozen["vm_uid"],
            "pvc_uid": frozen["pvc_uid"],
        }
    )
    controller.vmi_uid = frozen["vmi_uid"]
    _manager, _reconciler, store = _start(db, controller)
    store.works = False

    async def attest(candidate):
        purged = not controller.disk_present
        return {
            "version": 1,
            "kind": "vm_cleanup_physical_stop",
            "job_id": state["job_id"],
            "provision_generation": state["generation"],
            **{
                key: frozen[key]
                for key in ("vm_uid", "vmi_uid", "launcher_uid", "pvc_uid")
            },
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "same_generation_replacement": False,
            "pvc_disposition": "purged" if purged else "retained",
            "controller_authenticated": True,
            **(
                {"controller_scope": await _controller_scope(db, request)}
                if purged and "controller_scope" in candidate
                else {}
            ),
        }

    controller.attest_vm_cleanup_stop = attest
    controller.qualify_retained_ready_stop = AsyncMock(side_effect=ready_root_witness)
    await _set_vm(
        db,
        owner,
        snapshot_attempts=5,
        snapshot_attempts_claim=claim_digest(await _context(db, owner)),
    )
    return owner, controller


async def _dies(db, monkeypatch, owner, controller, crash):
    async def killed(*_args, **_kwargs):
        raise Killed

    with monkeypatch.context() as once:
        if crash == "admitted":
            once.setattr(controller, "release_vm_captured", killed)
        elif crash == "retiring":
            once.setattr(controller, "_delete_http", killed)
        elif crash == "deleted":
            once.setattr(controller, "rootdisk_went_with_vm", killed)
        else:
            once.setattr(job_vm_final_save, "complete_vm_cleanup_permit", killed)
        with pytest.raises(Killed):
            await _archive_route(db, controller)(str(owner))


CRASHES = pytest.mark.parametrize(
    "crash", ["admitted", "retiring", "deleted", "recorded"]
)


async def _deleted(db, controller, owner):
    """A person's Delete. False: it is refused now and may be repeated."""
    try:
        done = await _delete_by_person(db, controller, owner)
    except HTTPException:
        return False
    assert done["status"] == "deleted"
    return True


async def _is_gone(db, owner):
    return not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)


@pytest.mark.asyncio
@CRASHES
@pytest.mark.parametrize("retention", ["true", "false"])
async def test_the_minute_pass_finishes_the_keep_of_a_cancelled_job(
    db, monkeypatch, crash, retention
):
    owner, controller = await _failed_unsaved_job(db)
    await _dies(db, monkeypatch, owner, controller, crash)
    assert await _open_admissions(db, owner) == [(RELEASE, None)]
    monkeypatch.setenv("VM_JOB_CANCEL_RETENTION_ENABLED", retention)
    assert (await db.cancel_stateless_job(str(owner)))[0]

    assert await _controls(db, controller).reconcile_terminal_vm_cleanups() == 1

    # Once, as what it was: the VM goes and the only copy of the files stays.
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert (RELEASE, "completed") in await _admissions(db, owner)
    assert await _open_admissions(db, owner) == []
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert "_stateless_cancel_cleanup_pending" not in await _context(db, owner)

    # And a person can give the files up.
    assert await _deleted(db, controller, owner)
    assert not controller.disk_present
    assert await _is_gone(db, owner)


@pytest.mark.asyncio
@CRASHES
@pytest.mark.parametrize("cancelled", [True, False])
async def test_a_delete_before_the_minute_pass_ends_after_it(
    db, monkeypatch, crash, cancelled
):
    owner, controller = await _failed_unsaved_job(db)
    await _dies(db, monkeypatch, owner, controller, crash)
    if cancelled:
        assert (await db.cancel_stateless_job(str(owner)))[0]

    if not await _deleted(db, controller, owner):
        await _controls(db, controller).reconcile_terminal_vm_cleanups()
        assert await _deleted(db, controller, owner)

    assert not controller.vm_present and not controller.disk_present
    assert await _is_gone(db, owner)


@pytest.mark.asyncio
async def test_a_delete_ends_also_when_the_vm_does_not_answer(db, monkeypatch):
    owner, controller = await _failed_unsaved_job(db)
    await _dies(db, monkeypatch, owner, controller, "admitted")
    assert (await db.cancel_stateless_job(str(owner)))[0]
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    background = _controls(db, controller).reconcile_terminal_vm_cleanups

    assert not await _deleted(db, controller, owner)
    assert await background() == 0
    assert controller.disk_present
    # Its stop is proven from outside: gone for that long after the delete.
    for _ in range(2):
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
        await background()

    assert await _deleted(db, controller, owner)
    assert not controller.disk_present
    assert await _is_gone(db, owner)


@pytest.mark.asyncio
async def test_a_delete_goes_on_while_the_kept_disk_is_still_being_deleted(
    db, monkeypatch
):
    """The open purge of that disk holds back the prune of the checkpoints."""
    owner, controller = await _failed_unsaved_job(db)
    await _dies(db, monkeypatch, owner, controller, "recorded")
    await _controls(db, controller).reconcile_terminal_vm_cleanups()
    assert await _open_admissions(db, owner) == [] and controller.disk_present
    attest = controller.attest_vm_cleanup_stop
    controller.attest_vm_cleanup_stop = AsyncMock(return_value=None)

    for _ in range(2):
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        assert refused.value.status_code == 503, refused.value.detail
        assert [source for source, _outcome in await _open_admissions(db, owner)] == [
            "public_vm_delete"
        ]
    controller.attest_vm_cleanup_stop = attest

    assert await _deleted(db, controller, owner)
    assert not controller.disk_present and await _is_gone(db, owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("sent", [False, True])
async def test_an_open_purge_goes_on_only_when_it_was_sent(db, monkeypatch, sent):
    """The Cancel keeps the disk for a while. A purge that did nothing yet does not
    take that away; the keep above goes on from wherever it is."""
    owner, controller = await _failed_unsaved_job(db)
    controller.snapshot_service.works = True
    await _set_vm(db, owner, snapshot_attempts=0)
    await _dies(db, monkeypatch, owner, controller, "retiring" if sent else "admitted")
    assert await _open_admissions(db, owner) == [(RELEASE, None)]
    assert (await db.cancel_stateless_job(str(owner)))[0]
    identity = await controller.capture_vm_teardown_identity(
        str(owner), entity_type="job"
    )

    permit = await acquire_cancel_retention(
        VMWorkspaceRecoveryStore(db), job_id=str(owner), identity=identity
    )

    # None: not the retention's business, so the open admission goes on.
    assert (permit is None) is sent
