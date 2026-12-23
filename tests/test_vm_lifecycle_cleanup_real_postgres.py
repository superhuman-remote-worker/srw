"""The lifecycle clean-up of a pinned VM, on real PostgreSQL.

The database, the recovery store, the manager, the reconciler and the release
path are the real ones. Only the VM controller (probe and delete), the process
stop over SSH, the TCP probe and the upload of the save are faked.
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
from orchestrator.services.lifecycle import (
    InstanceLifecycleReconciler,
    VMInstanceManager,
)
from orchestrator.services.vm_provisioner import (
    VMProvisioner,
    VMTeardownIdentity,
    _VMTeardownProbe,
)
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    cleanup_intent_digest,
    lifecycle_vm_cleanup_identity,
)
from tests.test_pinned_job_delivery_real_postgres import (
    _pinned_claim,
    _schema,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

db = _db_fixture

COMMANDS = pytest.mark.parametrize(
    "commands", [False, True], ids=["commands_off", "commands_on"]
)


@pytest.fixture(autouse=True)
def controller_settings(monkeypatch):
    """The provisioner reads these when it is created."""
    monkeypatch.setenv("VM_MODE", "same-cluster")
    monkeypatch.setenv("VM_CONTROLLER_URL", "http://controller.invalid")
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "true")
    monkeypatch.setenv("VM_LIFECYCLE_HMAC_SECRET", "x" * 64)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=True),
    )


class ControllerFake(VMProvisioner):
    """The real provisioner in front of one faked VM.

    ``terminating`` counts the probes after an accepted delete that still see
    the machine: the controller answers 200 when Kubernetes accepted the
    delete, not when the machine is gone.
    """

    def __init__(self, identity: dict, *, terminating: int = 0):
        super().__init__()
        self.identity = identity
        self.vm_present = True
        self.disk_present = True
        self.terminating = terminating
        self.deletes: list[dict] = []
        self.before_delete = None

    async def list_vms(self, **_kwargs):
        return None

    async def _probe_vm_teardown_identity(self, _owner, generation, **_kwargs):
        disk = self.identity["pvc_uid"] if self.disk_present else None
        assert generation == self.identity["generation"]
        if not self.vm_present and self.terminating:
            self.terminating -= 1
            return _VMTeardownProbe(
                "absent",
                VMTeardownIdentity(generation, None, disk),
                rootdisk_identity_known=True,
            )
        if self.vm_present:
            return _VMTeardownProbe(
                "present",
                VMTeardownIdentity(
                    generation,
                    self.identity["vm_uid"],
                    disk,
                    ssh_host="10.42.0.91",
                    ssh_port=22,
                    credential_runtime_started=True,
                ),
                rootdisk_identity_known=True,
            )
        return _VMTeardownProbe(
            "absent",
            VMTeardownIdentity(generation, None, disk),
            rootdisk_identity_known=True,
            runtime_absence_known=True,
            vmi_absent=True,
            launcher_absent=True,
        )

    async def _delete_http(
        self,
        job_id,
        entity_type="job",
        purge_disk=True,
        provision_generation=None,
        record_deleted_status=True,
        **_kwargs,
    ):
        if self.before_delete is not None:
            await self.before_delete()
        self.deletes.append({"purge_disk": purge_disk})
        self.vm_present = False
        if purge_disk:
            self.disk_present = False
        if record_deleted_status:
            await self._set_context_if_generation(
                entity_type, job_id, provision_generation, {"status": "deleted"}
            )
        return True


async def _waiting_job(db):
    """A pinned VM Job that waits for a person's reply."""
    await _schema(db)
    owner, _agent, _generation, _pod, identity = await _pinned_claim(db)
    route = uuid4()
    await db.execute(
        "UPDATE jobs SET status='waiting_for_reply',"
        "freeze_data=jsonb_build_object('route_id',$2::text,'thread_id','t1') "
        "WHERE id=$1",
        owner,
        str(route),
    )
    return owner, route, identity


async def _session(db, status="ended"):
    """A pinned VM Session from before durable creation, with turns."""
    await _schema(db)
    thread = uuid4()
    user = await db.fetchval(
        "INSERT INTO users(display_name,is_approved) VALUES('cleanup',TRUE) "
        "RETURNING id"
    )
    identity = {
        "generation": str(uuid4()),
        "vm_uid": str(uuid4()),
        "pvc_uid": str(uuid4()),
    }
    vm = {
        "status": "ready",
        "provision_generation": identity["generation"],
        "identity_authenticated": True,
        "identity_provision_generation": identity["generation"],
        "vm_uid": identity["vm_uid"],
        "rootdisk_pvc_uid": identity["pvc_uid"],
        "ssh_host": "10.42.0.91",
        "ssh_port": 22,
        "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
    }
    await db.execute(
        "INSERT INTO threads(id,status,user_id,execution_lane,total_turns,metadata) "
        "VALUES($1,$4,$2,'pinned',3,$3::jsonb)",
        thread,
        user,
        json.dumps({"vm": vm}),
        status,
    )
    return thread, identity


async def _reply(db, owner, route):
    """The real write of a reply. The Job is dispatchable afterwards."""
    assert await db.queue_job_for_resume(
        str(owner),
        {"queued_feedback": "the answer"},
        expected_status="waiting_for_reply",
        expected_route_id=str(route),
    )


async def _set_status(db, owner, status):
    await db.execute(
        "UPDATE jobs SET status=$2::text,freeze_data=NULL,"
        "assigned_agent_id=CASE WHEN $2::text='processing' "
        "THEN assigned_agent_id END WHERE id=$1",
        owner,
        status,
    )


def _build(db, controller, *, commands=False, during_save=None):
    controller.connect(db)
    saves = []

    async def capture(**kwargs):
        saves.append(await kwargs["capture_authority"]())
        if during_save is not None:
            await during_save()
        return True

    manager = VMInstanceManager(
        controller,
        None,
        SimpleNamespace(is_available=True, capture_vm_snapshot=capture),
        db,
        completion_commands_enabled=commands,
        completion_router=AsyncMock() if commands else None,
    )
    manager._tcp_probe = AsyncMock(return_value=True)
    return manager, InstanceLifecycleReconciler([manager]), saves


async def _vm(db, owner):
    context = await db.fetchval("SELECT context FROM jobs WHERE id=$1", owner)
    return (json.loads(context) if isinstance(context, str) else context)["vm"]


async def _admissions(db, owner):
    return [
        (row["source"], row["outcome"])
        for row in await db.fetch(
            "SELECT source,outcome FROM vm_workspace_cleanup_admissions "
            "WHERE owner_id=$1 AND source LIKE 'lifecycle_vm_%' ORDER BY admitted_at",
            owner,
        )
    ]


async def _admit(db, owner, identity, *, purge_disk, owner_kind="job", **kwargs):
    """Ask for the permit exactly as the lifecycle manager does."""
    captured = VMTeardownIdentity(
        identity["generation"], identity["vm_uid"], identity["pvc_uid"]
    )
    owner_id, pvc_uid, request_id, intent = lifecycle_vm_cleanup_identity(
        owner_kind=owner_kind,
        owner_id=str(owner),
        identity=captured,
        source="delete",
        purge_disk=purge_disk,
    )
    return await VMWorkspaceRecoveryStore(db).acquire_cleanup_permit(
        owner_kind=owner_kind,
        owner_id=owner_id,
        pvc_uid=pvc_uid,
        request_id=request_id,
        source="lifecycle_vm_delete",
        intent_digest=cleanup_intent_digest(intent),
        **kwargs,
    )


# --- the permit re-reads the owner -----------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "allowed"),
    [
        ("processing", False),
        ("created", False),
        ("paused", False),
        ("completed", True),
        ("pending_review", True),
        ("waiting_for_reply", True),
    ],
)
async def test_legacy_cleanup_rechecks_owner_after_original_reply(db, status, allowed):
    owner, _route, identity = await _waiting_job(db)
    if status != "waiting_for_reply":
        await _set_status(db, owner, status)

    permit = await _admit(db, owner, identity, purge_disk=False)

    assert permit.allowed is allowed
    assert permit.reason == (None if allowed else "job_not_reapable")
    assert len(await _admissions(db, owner)) == (1 if allowed else 0)


@pytest.mark.asyncio
async def test_frozen_paused_job_may_still_be_cleaned_up(db):
    """Paused with freeze data waits for a person; the dispatcher leaves it alone."""
    owner, _route, identity = await _waiting_job(db)
    await db.execute(
        "UPDATE jobs SET status='paused',assigned_agent_id=NULL WHERE id=$1", owner
    )
    assert (await _admit(db, owner, identity, purge_disk=False)).allowed


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "allowed"),
    [("created", False), ("active", False), ("ended", True)],
)
async def test_legacy_cleanup_rechecks_the_session(db, status, allowed):
    thread, identity = await _session(db, status)

    permit = await _admit(db, thread, identity, purge_disk=True, owner_kind="thread")

    assert permit.allowed is allowed
    assert permit.reason == (None if allowed else "thread_not_reapable")
    assert len(await _admissions(db, thread)) == (1 if allowed else 0)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("status", "allowed"),
    [("waiting_for_reply", False), ("pending_review", False), ("completed", True)],
)
async def test_a_purge_needs_an_owner_that_has_ended_by_now(db, status, allowed):
    """The listing the reaper acts on can be minutes old after a save."""
    owner, _route, identity = await _waiting_job(db)
    if status != "waiting_for_reply":
        await _set_status(db, owner, status)

    permit = await _admit(db, owner, identity, purge_disk=True, ended_owner_only=True)

    assert permit.allowed is allowed
    assert permit.reason == (None if allowed else "job_not_ended")
    assert len(await _admissions(db, owner)) == (1 if allowed else 0)


# --- a reply or a resume during the save -----------------------------------


@pytest.mark.asyncio
async def test_reply_during_the_save_keeps_the_vm(db):
    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, saves = _build(
        db, controller, during_save=lambda: _reply(db, owner, route)
    )

    report = await reconciler.tick()

    assert saves == [True]
    assert controller.deletes == []
    assert (await _vm(db, owner))["status"] == "ready"
    assert await _admissions(db, owner) == []
    assert report["vm"]["reaped"] == 0


@pytest.mark.asyncio
@COMMANDS
async def test_session_resumed_during_the_save_keeps_its_vm(db, commands):
    thread, identity = await _session(db)
    controller = ControllerFake(identity)

    async def resume():
        assert await db.resume_thread(str(thread))

    _manager, reconciler, saves = _build(
        db, controller, commands=commands, during_save=resume
    )

    report = await reconciler.tick()

    assert saves == [True]
    assert controller.deletes == []
    assert await _admissions(db, thread) == []
    assert report["vm"]["reaped"] == 0


@pytest.mark.asyncio
async def test_a_refused_give_up_does_not_record_a_kept_disk(db):
    """A reply lands while the last probe of an unreachable VM runs."""
    owner, route, identity = await _waiting_job(db)
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm,snapshot_attempts}','5') "
        "WHERE id=$1",
        owner,
    )
    controller = ControllerFake(identity)
    manager, reconciler, _saves = _build(db, controller)

    async def unreachable(_host, _port):
        await _reply(db, owner, route)
        return False

    manager._tcp_probe = unreachable

    report = await reconciler.tick()

    assert controller.deletes == []
    assert "rootdisk" not in await _vm(db, owner)
    assert report["vm"]["reap_forced"] == 0


# --- the disk of unfinished work -------------------------------------------


@pytest.mark.asyncio
@COMMANDS
async def test_cleanup_of_unfinished_job_keeps_the_disk(db, commands):
    from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
    from tests.test_vm_creation_preflight_real_postgres import candidate

    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, saves = _build(db, controller, commands=commands)

    report = await reconciler.tick()

    assert saves == [True]
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    assert report["vm"]["reaped"] == 1
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", "completed")]

    # Resume starts the next machine on exactly this disk.
    await _reply(db, owner, route)
    request, fresh = candidate(owner)
    value = await VMCreationPreflightStore(db).begin(
        job_id=str(owner), request=request, fresh_context=fresh
    )
    assert value["expected_pvc_uid"] == identity["pvc_uid"]


@pytest.mark.asyncio
@COMMANDS
async def test_cleanup_of_ended_job_still_purges(db, commands):
    owner, _route, identity = await _waiting_job(db)
    await _set_status(db, owner, "completed")
    controller = ControllerFake(identity)
    _manager, reconciler, saves = _build(db, controller, commands=commands)

    report = await reconciler.tick()

    assert saves == [True]
    assert controller.deletes == [{"purge_disk": True}]
    assert not controller.disk_present
    assert report["vm"]["reaped"] == 1
    assert "rootdisk" not in await _vm(db, owner)


# --- a clean-up that did not finish at once --------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("next_step", ["still_waiting", "replied", "completed"])
async def test_a_keep_is_finished_once_the_machine_is_gone(db, commands, next_step):
    """The controller accepts a delete long before the machine is gone."""
    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity, terminating=2)
    _manager, reconciler, _saves = _build(db, controller, commands=commands)

    first = await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}]
    vm = await _vm(db, owner)
    # Not "deleted": the dispatcher would start a second machine beside it.
    assert vm["status"] == "retiring_process_zero"
    assert "rootdisk" not in vm
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]
    assert first["vm"]["reaped"] == 0

    if next_step == "replied":
        await _reply(db, owner, route)
    elif next_step == "completed":
        await _set_status(db, owner, "completed")

    for _ in range(3):
        await reconciler.tick()

    vm = await _vm(db, owner)
    assert vm["status"] == "deleted"
    admissions = await _admissions(db, owner)
    assert admissions[0] == ("lifecycle_vm_delete", "completed")
    if next_step == "completed":
        # The Job ended meanwhile: the kept-disk sweep takes the disk.
        assert admissions[1:] == [("lifecycle_vm_kept_disk", "completed")]
        assert not controller.disk_present
    else:
        assert admissions[1:] == []
        assert vm["rootdisk"] == "kept"
        assert controller.disk_present


@pytest.mark.asyncio
async def test_reply_while_the_machine_goes_starts_on_the_kept_disk(db):
    """The dispatcher wants to recycle the same VM and must wait its turn."""
    from orchestrator.services.dispatch_guards import (
        VM_PROVISION,
        vm_provisioning_decision,
    )
    from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
    from orchestrator.services.vm_provisioning_cleanup import recycle_provisioning_vm
    from tests.test_vm_creation_preflight_real_postgres import candidate

    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity, terminating=2)
    _manager, reconciler, _saves = _build(db, controller)

    async def dispatch(now):
        return await recycle_provisioning_vm(
            str(owner),
            await _vm(db, owner),
            db=db,
            provisioner=controller,
            recovery_store=VMWorkspaceRecoveryStore(db),
            now=now,
        )

    await reconciler.tick()
    await _reply(db, owner, route)
    assert await dispatch(1000.0) == "recovery_held"
    for _ in range(2):
        await reconciler.tick()
    assert await dispatch(2000.0) == "completed"

    vm = await _vm(db, owner)
    assert controller.deletes == [{"purge_disk": False}]
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert (
        vm_provisioning_decision(
            vm,
            provision_attempts=0,
            max_provision_attempts=3,
            now=2000.0,
            timeout_s=600,
        )
        == VM_PROVISION
    )
    request, fresh = candidate(owner)
    value = await VMCreationPreflightStore(db).begin(
        job_id=str(owner), request=request, fresh_context=fresh
    )
    assert value["expected_pvc_uid"] == identity["pvc_uid"]


@pytest.mark.asyncio
async def test_a_record_whose_owner_was_deleted_is_left_alone_quietly(db, caplog):
    """Nothing can be proven for it, so it must not fail again every minute."""
    owner, _route, identity = await _waiting_job(db)
    assert (await _admit(db, owner, identity, purge_disk=False)).allowed
    await db.execute(
        "UPDATE vm_workspace_cleanup_admissions SET owner_id=$2 WHERE owner_id=$1",
        owner,
        uuid4(),
    )
    controller = ControllerFake(identity)
    manager, _reconciler, _saves = _build(db, controller)

    with caplog.at_level(logging.WARNING):
        assert await manager.settle_open_deletes() == 0

    assert controller.deletes == []
    assert [r for r in caplog.records if r.levelno >= logging.WARNING] == []


@pytest.mark.asyncio
@COMMANDS
async def test_a_session_keep_is_finished_once_the_machine_is_gone(db, commands):
    """An ended Session whose VM cannot be reached for a save keeps its disk."""
    thread, identity = await _session(db)
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,snapshot_attempts}','5') "
        "WHERE id=$1",
        thread,
    )
    controller = ControllerFake(identity, terminating=2)
    manager, reconciler, _saves = _build(db, controller, commands=commands)
    manager._tcp_probe = AsyncMock(return_value=False)

    async def vm():
        metadata = await db.fetchval("SELECT metadata FROM threads WHERE id=$1", thread)
        return (json.loads(metadata) if isinstance(metadata, str) else metadata)["vm"]

    await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}]
    assert (await vm())["status"] == "retiring_process_zero"

    for _ in range(3):
        await reconciler.tick()

    record = await vm()
    assert (record["status"], record["rootdisk"]) == ("deleted", "kept")
    assert await _admissions(db, thread) == [("lifecycle_vm_delete", "completed")]
    assert controller.disk_present


@pytest.mark.asyncio
@COMMANDS
async def test_an_open_keep_stays_a_keep_when_the_job_ends(db, commands):
    """A keep was admitted but the machine was busy, so nothing was sent."""
    owner, _route, identity = await _waiting_job(db)
    assert (await _admit(db, owner, identity, purge_disk=False)).allowed
    await _set_status(db, owner, "completed")
    controller = ControllerFake(identity)
    _manager, reconciler, saves = _build(db, controller, commands=commands)

    for _ in range(2):
        await reconciler.tick()

    # The Job ran on since that keep was admitted, so it is saved again.
    assert saves == [True]
    assert controller.deletes[0] == {"purge_disk": False}
    assert await _admissions(db, owner) == [
        ("lifecycle_vm_delete", "completed"),
        ("lifecycle_vm_kept_disk", "completed"),
    ]
    assert not controller.disk_present


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("status", ["processing", "waiting_for_reply"])
async def test_an_admitted_purge_is_not_sent_again_once_the_job_runs(
    db, caplog, commands, status
):
    owner, route, identity = await _waiting_job(db)
    await _set_status(db, owner, "completed")
    admitted = await _admit(db, owner, identity, purge_disk=True)
    assert admitted.allowed
    if status == "processing":
        await _set_status(db, owner, "processing")
    else:
        await db.execute(
            "UPDATE jobs SET status='waiting_for_reply',"
            "freeze_data=jsonb_build_object('route_id',$2::text) WHERE id=$1",
            owner,
            str(route),
        )
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller, commands=commands)

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reconciler.tick()

    assert controller.deletes == []
    assert controller.disk_present
    named = [
        record
        for record in caplog.records
        if record.levelno == logging.WARNING
        and str(admitted.admission_id) in record.getMessage()
    ]
    assert len(named) == 1
    assert str(owner) in named[0].getMessage()


def test_the_fake_controller_keeps_the_real_signature():
    """A renamed argument must break this file, not pass through ``**kwargs``."""
    import inspect

    real = inspect.signature(VMProvisioner._delete_http).parameters
    fake = inspect.signature(ControllerFake._delete_http).parameters
    assert {name for name in fake if name != "_kwargs"} <= set(real)
