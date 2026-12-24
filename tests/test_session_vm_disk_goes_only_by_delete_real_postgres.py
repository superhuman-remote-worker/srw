"""Only a person's Delete takes the disk of a Session's VM, on real PostgreSQL.

The lifecycle reaper and the VM controller's own sweep of disks are not a
person. An ended Session can be resumed, and its disk is where its files are.
Which parts are faked: see ``test_vm_lifecycle_cleanup_real_postgres``.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest

from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.pinned_retirement import PinnedRetirementOperations
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    COMMANDS,
    ControllerFake,
    _admissions,
    _admit,
    _build,
    _schema_applied,  # noqa: F401
    _session,
    _thread_vm,
    _warnings,
    controller_settings,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

db = _db_fixture


async def _ticks(reconciler, count):
    for _ in range(count):
        await reconciler.tick()


async def _retire(db, controller, thread, *, permanent):
    """What End (soft) and Delete (permanent) do with the VM of a Session."""
    retirement = await db.begin_pinned_thread_retirement(
        str(thread), permanent=permanent
    )
    assert retirement["state"] == "pending", retirement
    assert await db.authorize_pinned_thread_retirement(
        str(thread),
        token=retirement["token"],
        generation=retirement["generation"],
        settle_status="ended",
    )
    await PinnedRetirementOperations(
        SimpleNamespace(
            store=db,
            vm_provisioner=controller,
            agent_provisioner=SimpleNamespace(is_available=True),
            session_router=SimpleNamespace(),
            recovery_store=VMWorkspaceRecoveryStore(db),
            logger=logging.getLogger(__name__),
        )
    ).cleanup_pinned_thread_retirement(retirement, cleanup_agent_pod=False)
    return retirement


async def _asks_for_the_kept_disk(db, controller, thread):
    """Resume the Session. Whether it asks for its VM back, on the kept disk."""
    from orchestrator.services.session_provisioner import ensure_session_workspace

    assert await db.resume_thread(str(thread))
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{config_override}',"
        '\'{"workspace":{"backend":"vm"}}\') WHERE id=$1',
        thread,
    )
    suspension = SimpleNamespace(
        _vm_provisioner=controller, restore=AsyncMock(return_value=True)
    )
    await ensure_session_workspace(
        str(thread), db=db, provisioner=SimpleNamespace(), suspension=suspension
    )
    return suspension.restore.await_count == 1


# --- the reaper --------------------------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("save", ["saved", "clean", "fails", "silent"])
async def test_the_background_keeps_the_disk_of_an_ended_session(
    db, monkeypatch, commands, save
):
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    manager, reconciler, saves = _build(db, controller, commands=commands)
    if save == "clean":
        await db.execute("UPDATE threads SET total_turns=0 WHERE id=$1", thread)
    elif save == "fails":
        manager._snapshot.capture_vm_snapshot = AsyncMock(return_value=False)
    elif save == "silent":
        await controller.query_status(str(thread), entity_type="thread")
        controller.vmi_present = False
        manager._tcp_probe = AsyncMock(return_value=False)
        monkeypatch.setattr(
            vm_provisioner_module,
            "retire_managed_repository_processes",
            AsyncMock(return_value=False),
        )
        # The guest was seen gone long enough ago.
        monkeypatch.setattr(vm_provisioner_module, "STOP_WITHOUT_GUEST_SETTLE_S", 0)

    await _ticks(reconciler, 8)

    assert controller.disk_present
    assert {"purge_disk": True} not in controller.deletes
    if save == "fails":
        # It answers, so it runs on and is saved again, as before.
        assert controller.vm_present and controller.deletes == []
        return
    assert not controller.vm_present
    assert len(saves) == (save == "saved")
    vm = await _thread_vm(db, thread)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _admissions(db, thread) == [("lifecycle_vm_delete", "completed")]


@pytest.mark.asyncio
async def test_after_that_it_can_be_resumed(db):
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller)
    await _ticks(reconciler, 3)
    assert not controller.vm_present

    assert await _asks_for_the_kept_disk(db, controller, thread)


@pytest.mark.asyncio
async def test_after_that_it_can_be_deleted(db):
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller)
    await _ticks(reconciler, 3)
    assert controller.disk_present and not controller.vm_present

    retirement = await _retire(db, controller, thread, permanent=True)
    assert not controller.disk_present
    await db.delete_thread(
        str(thread),
        expected_runtime_retirement_token=retirement["token"],
        expected_runtime_generation=retirement["generation"],
    )
    assert await db.get_thread(str(thread)) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["owned", "no_answer"])
@pytest.mark.parametrize("vm", ["answers", "silent"])
async def test_the_background_leaves_a_vm_that_owns_its_disk(db, caplog, disk, vm):
    """The delete of such a VM takes the disk, whatever it is asked to do."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    if disk == "owned":
        controller.owns_disk = True
    else:
        controller.hides = {"rootdisk_outlives_vm"}
    manager, reconciler, _saves = _build(db, controller)
    if vm == "silent":
        manager._tcp_probe = AsyncMock(return_value=False)

    await _ticks(reconciler, 8)

    assert controller.vm_present and controller.disk_present
    assert controller.deletes == [] and await _admissions(db, thread) == []
    assert len(_warnings(caplog, "stays")) == 1, _warnings(caplog, "")
    assert (await _thread_vm(db, thread)).get("rootdisk") is None

    # A person's Delete still takes both.
    await _retire(db, controller, thread, permanent=True)
    assert not controller.vm_present and not controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("vm", ["answers", "silent"])
async def test_a_keep_that_an_older_version_left_open_does_not_block_delete(db, vm):
    """It gave up a silent VM, and then saw that the disk would go along."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    controller.owns_disk = True
    manager, reconciler, _saves = _build(db, controller)
    if vm == "silent":
        manager._tcp_probe = AsyncMock(return_value=False)
        await db.merge_thread_vm_context(str(thread), {"snapshot_attempts": 5})
    assert (
        await _admit(db, thread, identity, purge_disk=False, owner_kind="thread")
    ).allowed

    await _ticks(reconciler, 2)

    assert await _admissions(db, thread) == [] and controller.vm_present
    await _retire(db, controller, thread, permanent=True)
    assert not controller.vm_present and not controller.disk_present


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("purge", ["not_sent", "sent"])
async def test_a_purge_that_an_older_version_left_open(db, commands, purge):
    """One that was never sent is taken back. One that was sent is finished:
    the controller may have begun, and an open clean-up blocks the Session."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller, commands=commands)
    permit = await _admit(
        db,
        thread,
        identity,
        purge_disk=True,
        owner_kind="thread",
        ended_owner_only=True,
    )
    assert permit.allowed
    if purge == "sent":
        controller.vm_present = False
        await db.execute(
            "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,status}',"
            "'\"retiring_process_zero\"') WHERE id=$1",
            thread,
        )

    await _ticks(reconciler, 4)

    assert controller.disk_present is (purge == "not_sent")
    assert not controller.vm_present
    vm = await _thread_vm(db, thread)
    assert vm["status"] == "deleted"
    assert vm.get("rootdisk") == ("kept" if purge == "not_sent" else None)
    assert [outcome for _source, outcome in await _admissions(db, thread)] == [
        "completed"
    ]


# --- the controller's own sweep ----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("session", ["ended", "suspended", "active", "no_row"])
async def test_the_controllers_sweep_never_takes_a_sessions_disk(
    db, monkeypatch, session
):
    """``VM_ROOTDISK_GC_ENABLED``: it takes every disk that had no VM for days."""
    from orchestrator.routers import vm_workspace_cleanup_authority as authority
    from orchestrator.services.vm_lifecycle_auth import configured_secret, sign_payload

    thread, identity = await _session(db, "ended" if session == "no_row" else session)
    monkeypatch.setattr(
        authority, "_store_factory", lambda: VMWorkspaceRecoveryStore(db)
    )
    request = sign_payload(
        {
            "source": "controller_rootdisk_delete",
            "owner_kind": "thread",
            "owner_id": str(uuid4() if session == "no_row" else thread),
            "pvc_uid": identity["pvc_uid"],
            "dv_uid": "the-disk",
            "provision_generation": identity["generation"],
            "request_id": "00000000-0000-4000-8000-000000000511",
        },
        direction="request",
        operation="recovery-cleanup-acquire",
        secret=configured_secret(),
    )

    answer = json.loads(
        (
            await authority.acquire(
                SimpleNamespace(json=AsyncMock(return_value=request))
            )
        ).body
    )

    if session == "no_row":
        assert answer["allowed"] is True
    else:
        assert (answer["allowed"], answer["reason"]) == (False, "session_not_deleted")
    assert (
        await db.fetchval(
            "SELECT count(*) FROM vm_workspace_cleanup_admissions WHERE owner_id=$1",
            thread,
        )
        == 0
    )


# --- End, which was right before ---------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("store", ["works", "fails", "raises", "none"])
async def test_end_keeps_a_lasting_disk(db, store):
    """Green before Task 5.11c as well."""
    thread, identity = await _session(db, "active")
    controller = ControllerFake(identity)
    capture = AsyncMock(
        return_value=store == "works",
        side_effect=OSError("store") if store == "raises" else None,
    )
    controller.connect(
        db,
        None
        if store == "none"
        else SimpleNamespace(is_available=True, capture_vm_snapshot=capture),
    )
    await controller.query_status(str(thread), entity_type="thread")

    await _retire(db, controller, thread, permanent=False)

    assert not controller.vm_present and controller.disk_present
