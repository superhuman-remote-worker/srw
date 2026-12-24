"""Whether a disk outlives its VM could not be read. That is no answer: nothing is
recorded from it, and no disk is lost by it."""

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest

from orchestrator.services.vm_idle_lifecycle import (
    DISK_GOES_WITH_VM,
    DISK_UNCONFIRMED,
    VMIdleLifecycleService,
    VMIdleLifecycleStore,
)
from orchestrator.services.vm_provisioner import VMTeardownResult
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from tests.test_job_vm_final_save_real_postgres import (
    COMMANDS,
    _ended_job,
    _start,
    _ticks,
)
from tests.test_vm_idle_lifecycle_real_postgres import _schema
from tests.test_vm_idle_terminal_review_real_postgres import (
    _quiet_forge,
    controls_for,
    seed_final_review,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _release,
    _schema_applied,  # noqa: F401
    _set_status,
    _set_vm,
    _switched_off,
    _vm,
    _waiting_job,
    _warnings,
    controller_settings,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

pytestmark = pytest.mark.asyncio
db = _db_fixture


@pytest.fixture(autouse=True)
def _durable_creation(monkeypatch):
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    monkeypatch.setenv("VM_REMOTE_OPERATION_PROTOCOL_ENABLED", "true")


async def _the_read_fails(controller):
    """From now on the VM controller cannot read the disk. Returns the way back."""
    from vm_controller.controller import VMController

    said = await VMController._rootdisk_outlives_vm(
        SimpleNamespace(_get_dv=AsyncMock(side_effect=RuntimeError("no answer"))),
        {},
        "vm-uid",
        "disk",
    )
    ask = controller._query_http

    async def query(*args, **kwargs):
        answer = await ask(*args, **kwargs)
        if "rootdisk_outlives_vm" in answer:
            answer["rootdisk_outlives_vm"] = said
        return answer

    controller._query_http = query

    def works_again():
        controller._query_http = ask

    return works_again


async def test_a_failed_read_before_a_keep_does_not_forget_the_disk(db):
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _store = _start(db, controller)
    works_again = await _the_read_fails(controller)

    async def the_read_works_again():
        works_again()

    controller.before_delete = the_read_works_again
    await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert vm.get("rootdisk_goes_with_vm") is None

    # Its files were saved, so the disk is found and freed after the end.
    await _set_status(db, owner, "completed")
    await _ticks(db, owner, reconciler, 1)
    assert not controller.disk_present


@COMMANDS
@pytest.mark.parametrize("route", [True, False], ids=["reachable", "no_route"])
async def test_an_ended_job_is_saved_though_nobody_says_whether_its_disk_stays(
    db, monkeypatch, caplog, commands, route
):
    """An older controller never says it. Its VM is saved, not left alone."""
    owner, _identity, controller = await _ended_job(db)
    controller.hides = {"rootdisk_outlives_vm"}
    _manager, reconciler, store = _start(
        db, controller, commands=commands, reachable=route
    )
    store.works = False
    if not route:
        monkeypatch.delenv("ORCHESTRATOR_HAS_TAILNET_ROUTE", raising=False)
        await _set_vm(db, owner, ssh_host="100.64.23.194")

    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 8)
        # Between two tries it waits.
        await reconciler.tick()

        assert controller.deletes == [] and controller.vm_present
        # Every try is a whole save, also after the fifth.
        assert len(store.saves) == (8 if route else 0)
        assert (await _vm(db, owner))["snapshot_attempts"] == 8
        [said] = _warnings(caplog, "its files could not be saved")
        assert str(owner) in said and "older" in said

        store.works = True
        await _ticks(db, owner, reconciler, 1)

    assert controller.deletes == ([{"purge_disk": True}] if route else [])
    assert controller.vm_present is not route
    assert len(_warnings(caplog, "its files could not be saved")) == 1


async def _approved(db, monkeypatch, tmp_path):
    """A Job whose approval released its VM with the disk kept."""
    await _schema(db)
    owner, _episode, identity, _command = await seed_final_review(db)
    controls = await controls_for(db, monkeypatch, tmp_path, takes_its_disk=False)
    monkeypatch.setattr(type(controls), "publish_terminal_review", AsyncMock())
    _quiet_forge(controls, monkeypatch)
    result = await controls.approve_job(
        str(owner),
        user={"id": "reviewer"},
        job=await db.get_job(str(owner)),
        request=None,
    )
    assert result["status"] == "approved"
    controller = ControllerFake(identity)
    controller.connect(db)
    service = VMIdleLifecycleService(
        db, controller, VMWorkspaceRecoveryStore(db), claimant="approved"
    )

    async def one_pass():
        service._operation_cursor = None
        await db.execute("UPDATE vm_idle_operations SET retry_after=NULL")
        await service.reconcile_once(limit=4)
        return tuple(await db.fetchrow("SELECT phase,reason FROM vm_idle_operations"))

    return owner, controller, one_pass


async def test_a_failed_read_does_not_send_an_approved_job_to_the_end_that_purges(
    db,
    monkeypatch,
    tmp_path,
):
    from tests.test_job_terminal_vm_cleanup import controls

    owner, controller, one_pass = await _approved(db, monkeypatch, tmp_path)
    works_again = await _the_read_fails(controller)

    assert (await one_pass())[1] == DISK_UNCONFIRMED

    # That end saves first. Its save fails, and it is not even asked.
    archive = AsyncMock(side_effect=RuntimeError("the save failed"))
    await controls(store=db, archive=archive).reconcile_terminal_vm_cleanups()
    archive.assert_not_awaited()
    assert controller.vm_present and controller.disk_present

    works_again()
    assert (await one_pass())[0] == "suspended"
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert "_job_terminal_vm_cleanup" not in json.loads(
        await db.fetchval("SELECT context FROM jobs WHERE id=$1", owner)
    )


@pytest.mark.parametrize("left", [True, False], ids=["left_its_hold", "asleep"])
async def test_the_sweep_sees_the_disk_of_a_release_that_left_its_hold(
    db,
    monkeypatch,
    tmp_path,
    left,
):
    """What an approved Job kept in its sleep stays out of the sweep."""
    owner, controller, one_pass = await _approved(db, monkeypatch, tmp_path)
    controller.owns_disk = left
    assert await one_pass() == (
        ("superseded", DISK_GOES_WITH_VM) if left else ("suspended", None)
    )
    # The VM went later without its disk, and nothing proves a save.
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2) ON CONFLICT DO NOTHING",
        owner,
        controller.identity["generation"],
    )
    await _set_vm(db, owner, status="deleted", rootdisk="kept")
    await db.execute("UPDATE jobs SET execution_lane='pinned' WHERE id=$1", owner)
    manager, _reconciler, _store = _start(db, controller)

    assert [row["id"] for row in await manager._kept_disks()] == (
        [str(owner)] if left else []
    )
    operation = await VMIdleLifecycleStore(db).get_open_for_owner(str(owner))
    assert (operation is None) is left


@pytest.mark.parametrize(
    ("machine", "purge_disk"), [("off", False), ("off", True), ("running", True)]
)
async def test_a_silent_vm_whose_disk_could_not_be_read_is_only_asked_again(
    db,
    monkeypatch,
    machine,
    purge_disk,
):
    """Nobody is told to switch it off, and no delete is sent: it may own its disk."""
    from orchestrator.services import vm_provisioner

    owner, _route, _identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    controller.vmi_present = machine == "running"
    monkeypatch.setattr(
        vm_provisioner,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    await _set_status(db, owner, "completed")
    works_again = await _the_read_fails(controller)

    async def release():
        return await _release(
            controller, owner, purge_disk=purge_disk, stop_without_guest=True
        )

    outcome = await release()

    assert outcome.deleted is False and outcome.by_hand is None
    assert controller.deletes == [] and controller.disk_present

    works_again()
    outcome = await release()
    assert outcome == VMTeardownResult("retry_pending", False)
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
