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
from uuid import UUID, uuid4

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


async def _an_operator_deletes_its_vm(
    db, monkeypatch, *, owns_disk=True, disk_left=False
):
    """The background had left that VM alone. The reaper remembers for 30 s that a VM
    answered (``_reach_ttl_s``). So long it tries to save this one, then it gives up."""
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false" if owns_disk else "true")
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    controller.owns_disk = owns_disk
    manager, reconciler, _saves = _build(db, controller)
    # Start on a whole second so advancing the fake clock by exactly one TTL
    # cannot round the elapsed time down and keep the cached probe alive.
    now = 1000.0
    manager._clock = lambda: now
    await controller.query_status(str(thread), entity_type="thread")
    if owns_disk:
        await _ticks(reconciler, 2)
        assert controller.vm_present and await _admissions(db, thread) == []

    controller.vm_present, controller.disk_present = False, disk_left
    _goes_silent(monkeypatch, controller, manager)

    async def passes():
        await _ticks(reconciler, 8)
        manager._clock = lambda: now + manager._reach_ttl_s
        await _ticks(reconciler, 6)

    return thread, controller, passes


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["goes_with_the_vm", "is_left"])
async def test_an_ended_session_goes_on_after_an_operator_deleted_its_vm(
    db, monkeypatch, disk
):
    """Without that VM the clean-up can finish, or the Session would never get its next
    one."""
    left = disk == "is_left"
    thread, controller, passes = await _an_operator_deletes_its_vm(
        db, monkeypatch, disk_left=left
    )

    await passes()

    assert await _admissions(db, thread) == [("lifecycle_vm_delete", "completed")]
    vm = await _thread_vm(db, thread)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept" if left else "gone")
    assert await _asks_for_the_kept_disk(db, controller, thread) is left


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["it_was_to_stay", "nobody_can_tell", "asleep"])
async def test_a_missing_disk_holds_the_clean_up(db, monkeypatch, caplog, why):
    """Somebody misses the files of a lasting disk, and a sleep needs its disk. A
    controller that cannot read the disk has not said that it is gone."""
    lasts = why == "it_was_to_stay"
    thread, controller, passes = await _an_operator_deletes_its_vm(
        db, monkeypatch, owns_disk=not lasts
    )
    if not lasts:
        controller.hides.add("rootdisk_identity_known")

    await passes()

    if why == "asleep":
        # A person has resumed it meanwhile, and nobody came back.
        assert await db.resume_thread(str(thread))
        await db.execute("UPDATE threads SET status='suspended' WHERE id=$1", thread)
        controller.hides.clear()
        await passes()
    assert await _admissions(db, thread) == [("lifecycle_vm_delete", None)]
    vm = await _thread_vm(db, thread)
    assert vm["status"] == "retiring_process_zero" and vm.get("rootdisk") is None
    named = f"its disk {controller.identity['pvc_uid']} is missing"
    assert (named in caplog.text) is (why != "nobody_can_tell")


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


async def _older_purge(db, thread, identity, *, claimed, child=False):
    """What an older version admitted for an ended Session and did not finish.

    ``claimed``: it recorded that the VM retires. ``child``: the controller
    asked for its part, so it has the order.
    """
    permit = await _admit(
        db,
        thread,
        identity,
        purge_disk=True,
        owner_kind="thread",
        ended_owner_only=True,
    )
    assert permit.allowed
    if claimed:
        await db.merge_thread_vm_context(
            str(thread), {"status": "retiring_process_zero"}
        )
    if child:
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions(id,owner_kind,owner_id,"
            "pvc_uid,source,request_id,intent_digest,parent_admission_id) VALUES("
            "gen_random_uuid(),'thread',$1,$2,'controller_rootdisk_delete',"
            "gen_random_uuid(),'sha256:child',$3)",
            thread,
            UUID(identity["pvc_uid"]),
            permit.admission_id,
        )


def _goes_silent(monkeypatch, controller, manager):
    """The guest does not answer, and was seen gone long enough ago."""
    controller.vmi_present = False
    manager._tcp_probe = AsyncMock(return_value=False)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    monkeypatch.setattr(vm_provisioner_module, "STOP_WITHOUT_GUEST_SETTLE_S", 0)


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("purge", ["not_sent", "claimed", "vm_gone", "taken"])
async def test_a_purge_that_an_older_version_left_open(
    db, monkeypatch, commands, purge
):
    """The disk stays, unless the controller already has the order for it. An
    open clean-up blocks the Session, so in every case it comes to an end."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller, commands=commands)
    if purge == "vm_gone":
        # Its machine was seen, so its node can say that it stopped.
        await controller.query_status(str(thread), entity_type="thread")
        monkeypatch.setattr(vm_provisioner_module, "STOP_WITHOUT_GUEST_SETTLE_S", 0)
    await _older_purge(
        db, thread, identity, claimed=purge != "not_sent", child=purge == "taken"
    )
    controller.vm_present = purge in {"not_sent", "claimed"}

    await _ticks(reconciler, 4)

    assert controller.disk_present is (purge != "taken")
    assert not controller.vm_present
    vm = await _thread_vm(db, thread)
    assert vm["status"] == "deleted"
    assert vm.get("rootdisk") == (None if purge == "taken" else "kept")
    assert await _admissions(db, thread) == [("lifecycle_vm_delete", "completed")]


@pytest.mark.asyncio
async def test_an_older_purge_is_never_sent_while_its_vm_does_not_retire(db):
    """The controller has the order for the disk, but nobody stopped the VM."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller)
    await _older_purge(db, thread, identity, claimed=False, child=True)

    await _ticks(reconciler, 4)

    assert controller.deletes == []
    assert controller.vm_present and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("guest", ["answers", "silent"])
async def test_an_older_purge_of_a_vm_that_owns_its_disk_waits_for_a_person(
    db, monkeypatch, caplog, guest
):
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    controller.owns_disk = True
    manager, reconciler, _saves = _build(db, controller)
    await controller.query_status(str(thread), entity_type="thread")
    if guest == "silent":
        _goes_silent(monkeypatch, controller, manager)
    await _older_purge(db, thread, identity, claimed=True)

    await _ticks(reconciler, 8)

    assert controller.deletes == [] and await _admissions(db, thread) == []
    assert controller.vm_present and controller.disk_present
    assert len(_warnings(caplog, "stays")) == 1, _warnings(caplog, "")
    await _delete_clicks(db, controller, thread, most=1 if guest == "answers" else 2)
    assert not controller.vm_present and not controller.disk_present


@pytest.mark.asyncio
async def test_an_older_purge_waits_until_the_controller_says_whose_disk_it_is(db):
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    controller.hides = {"rootdisk_outlives_vm"}
    _manager, reconciler, _saves = _build(db, controller)
    await _older_purge(db, thread, identity, claimed=True)

    await _ticks(reconciler, 4)
    assert controller.deletes == [] and controller.vm_present

    controller.hides = set()
    await _ticks(reconciler, 4)
    assert not controller.vm_present and controller.disk_present
    assert (await _thread_vm(db, thread))["rootdisk"] == "kept"


async def _delete_clicks(db, controller, thread, *, most):
    """Delete, and again while the node has not confirmed that the VM stopped."""
    for click in range(1, most + 1):
        try:
            await _retire(db, controller, thread, permanent=True)
            return click
        except RuntimeError as exc:
            assert str(exc) == "exact VM cleanup is retryable"
    raise AssertionError("Delete does not get through")


@pytest.mark.asyncio
@pytest.mark.parametrize("begun", ["purge", "keep"])
@pytest.mark.parametrize("passes", [0, 4])
async def test_delete_gets_through_what_the_reaper_began_for_a_silent_vm(
    db, monkeypatch, begun, passes
):
    """Before a minute pass finished that clean-up, and after."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    manager, reconciler, _saves = _build(db, controller)
    await controller.query_status(str(thread), entity_type="thread")
    _goes_silent(monkeypatch, controller, manager)
    if begun == "purge":
        await _older_purge(db, thread, identity, claimed=True)
    else:
        assert (
            await _admit(db, thread, identity, purge_disk=False, owner_kind="thread")
        ).allowed
        await db.merge_thread_vm_context(
            str(thread), {"status": "retiring_process_zero"}
        )

    await _ticks(reconciler, passes)

    assert controller.disk_present
    assert controller.vm_present is (passes == 0)
    await _delete_clicks(db, controller, thread, most=2)
    assert not controller.vm_present and not controller.disk_present


@pytest.mark.asyncio
async def test_a_vm_that_stays_is_named_again_when_something_is_new(db, caplog):
    """Another answer about its disk, or another VM of the same Session."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)
    controller.hides = {"rootdisk_outlives_vm"}
    _manager, reconciler, _saves = _build(db, controller)

    await _ticks(reconciler, 3)
    assert len(_warnings(caplog, "nobody says")) == 1

    controller.hides, controller.owns_disk = set(), True
    await _ticks(reconciler, 3)
    assert len(_warnings(caplog, "Delete the session to free")) == 1

    receipt = {
        "owner_kind": "thread",
        "scope": "vm",
        "provisioner": "vm",
        "runtime_incarnation": identity["generation"],
    }
    assert await db.claim_managed_repository_workspace_retirement(
        str(thread), **receipt
    )
    assert await db.record_managed_repository_workspace_process_zero(
        str(thread), **receipt
    )
    identity["generation"] = str(uuid4())
    await db.merge_thread_vm_context(
        str(thread),
        {
            "provision_generation": identity["generation"],
            "identity_provision_generation": identity["generation"],
        },
    )
    await _ticks(reconciler, 3)
    assert len(_warnings(caplog, "Delete the session to free")) == 2
    assert controller.deletes == []


@pytest.mark.asyncio
async def test_a_disk_that_nobody_can_ask_for_is_one_line_in_the_log(db, caplog):
    _thread, identity = await _session(db)
    controller = ControllerFake(identity)
    controller.vm_takes_its_disk = AsyncMock(side_effect=OSError("no route"))
    _manager, reconciler, _saves = _build(db, controller)

    await _ticks(reconciler, 2)

    said = [r for r in caplog.records if "could not be asked for" in r.getMessage()]
    assert said and all(record.exc_info is None for record in said)
    assert all("no route" in record.getMessage() for record in said)
    assert controller.deletes == []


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
