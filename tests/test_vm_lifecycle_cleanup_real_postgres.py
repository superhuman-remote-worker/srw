"""The lifecycle clean-up of a pinned VM, on real PostgreSQL.

The database, the recovery store, the manager, the reconciler and the release
path are the real ones. Only the VM controller (probe and delete), the process
stop over SSH, the TCP probe and the upload of the save are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import dataclasses
import json
import logging
import time
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.completion_control import COMPLETION_CONTROL_CLAIM_KEY
from orchestrator.services.lifecycle import (
    InstanceLifecycleReconciler,
    VMInstanceManager,
)
from orchestrator.services.vm_provisioner import (
    STOP_WITHOUT_GUEST_SETTLE_S,
    VMProvisioner,
    VMTeardownIdentity,
    VMTeardownResult,
)
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    cleanup_intent_digest,
    lifecycle_vm_cleanup_identity,
)
from tests._vm_job_delete import the_row_may_go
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

    Only the controller's raw answers and its delete are faked.

    ``terminating`` counts the probes after an accepted delete that still see
    the machine: the controller answers 200 when Kubernetes accepted the
    delete, not when the machine is gone. ``ready_for_s`` is how long ``node``
    says it has been in contact with the cluster. ``vmi_present=False``: the VM
    object is there without its machine. ``unscheduled``: the machine waits for
    a node. ``running=False``: it has one, but no guest runs yet. ``owns_disk``:
    the disk goes with the VM. ``accepts=False``: the delete is refused.
    ``disk_lingers`` counts the probes after a purge that still see the disk.
    ``hides`` names fields that the controller does not answer. ``started`` is
    when KubeVirt made the machine. ``leftover`` is the node of a launcher that
    is still there without its machine, ``lost`` the names of nodes without
    contact; any other node that is asked for is Ready. ``removed`` names nodes
    that the cluster does not have any more, ``unread`` nodes that cannot be
    read. A purge is not confirmed while the machine is still there.
    """

    def __init__(self, identity: dict, *, terminating: int = 0):
        super().__init__()
        self.identity = identity
        self.vm_present = True
        self.disk_present = True
        self.terminating = terminating
        self.deletes: list[dict] = []
        self.before_delete = None
        self.node: dict | None = {"name": "node-a", "uid": str(uuid4())}
        self.ready_for_s = 86400
        self.vmi_present = True
        self.vmi_uid = str(uuid4())
        self.running = True
        self.unscheduled = False
        self.ran_before = True
        self.owns_disk = False
        self.accepts = True
        self.disk_lingers = 0
        self.hides: set[str] = set()
        self.started = "2026-12-23T10:00:00Z"
        self.leftover: dict | None = None
        self.lost: set[str] | None = None
        self.removed: set[str] = set()
        self.unread: set[str] = set()

    async def list_vms(self, **_kwargs):
        return None

    async def _query_http(
        self,
        job_id,
        timeout=5.0,
        provision_generation=None,
        *,
        exact_absence=False,
        launcher_node=None,
        **_kwargs,
    ):
        assert provision_generation == self.identity["generation"]
        answer = {
            "_identity_authenticated": True,
            "job_id": job_id,
            "provision_generation": provision_generation,
        }
        if exact_absence:
            answer["rootdisk_identity_known"] = True
        if self.disk_present or self.disk_lingers:
            self.disk_lingers -= not self.disk_present
            answer["rootdisk_pvc_uid"] = self.identity["pvc_uid"]
        if not self.vm_present:
            gone = not self.terminating
            self.terminating -= not gone
            answer |= {
                "status": "not_found",
                "vmi_absent": gone,
                "launcher_absent": gone,
                "runtime_absence_known": gone,
            }
        else:
            gone = not self.vmi_present
            running = self.running and not self.unscheduled and not gone
            answer |= {
                "vm_uid": self.identity["vm_uid"],
                "ready": running,
                "credential_runtime_started": self.vmi_present,
            }
            if self.vmi_present:
                answer |= {"vmi_uid": self.vmi_uid, "vmi_created_at": self.started}
                if self.unscheduled:
                    answer["launcher_unscheduled"] = True
                elif self.node is not None:
                    answer["launcher_node"] = self.node
            if running:
                answer |= {"pod_ip": "10.42.0.91", "active_pod_uid": str(uuid4())}
            if exact_absence:
                answer |= {
                    "ran_before": self.ran_before,
                    "rootdisk_outlives_vm": not self.owns_disk,
                    "vmi_absent": gone,
                    "launcher_absent": gone,
                }
        if self.leftover is not None and gone and exact_absence:
            gone = False
            answer |= {"launcher_absent": False, "launcher_node": self.leftover}
            if "runtime_absence_known" in answer:
                answer["runtime_absence_known"] = False
        if launcher_node is not None and launcher_node["name"] not in self.unread:
            name, ready = launcher_node["name"], launcher_node == self.node
            if self.lost is not None:
                ready = name not in self.lost
            another = self.node and self.node["name"] == name and not ready
            if name in self.removed or (another and self.node != launcher_node):
                answer["launcher_node_removed"] = True
            else:
                answer["launcher_node_ready_for_s"] = self.ready_for_s if ready else 0
        return {key: value for key, value in answer.items() if key not in self.hides}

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
        if not self.accepts:
            return False
        self.deletes.append({"purge_disk": purge_disk})
        self.vm_present = False
        if purge_disk or self.owns_disk:
            self.disk_present = False
        if record_deleted_status:
            await self._set_context_if_generation(
                entity_type, job_id, provision_generation, {"status": "deleted"}
            )
        return not (purge_disk and self.terminating)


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


async def _run_again(db, owner):
    """The real claim: the Job works on, on the VM it still has."""
    agent = await db.fetchval("SELECT id FROM agents WHERE hostname='pinned-agent'")
    assert await db.claim_job_for_agent(str(owner), str(agent))


async def _resume_ended(db, owner, status):
    assert await db.queue_job_for_resume(
        str(owner), {"queued_feedback": "go on"}, expected_status=status
    )


async def _dispatch(db, controller, owner, now):
    """What the dispatcher does before it starts the owner's next VM."""
    from orchestrator.services.vm_provisioning_cleanup import recycle_provisioning_vm

    return await recycle_provisioning_vm(
        str(owner),
        await _vm(db, owner),
        db=db,
        provisioner=controller,
        recovery_store=VMWorkspaceRecoveryStore(db),
        now=now,
    )


async def _set_vm(db, owner, **values):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{vm}',"
        "context->'vm' || $2::jsonb) WHERE id=$1",
        owner,
        json.dumps(values),
    )


async def _claim_runs_out(db, owner):
    """The reaper's own claim on the Job outlives a crash and a refused delete."""
    await db.execute(
        "UPDATE jobs SET context=context-$2::text WHERE id=$1",
        owner,
        COMPLETION_CONTROL_CLAIM_KEY,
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
        if kwargs.get("entity_type") != "threads":
            await db.merge_snapshot_context(
                kwargs["job_id"],
                {
                    "status": "available",
                    "source_type": "vm",
                    "phase_number": None,
                    "created_at": datetime.now(timezone.utc).isoformat(),
                },
            )
        if during_save is not None:
            await during_save()
        return True

    manager = VMInstanceManager(
        controller,
        None,
        SimpleNamespace(
            is_available=True,
            capture_vm_snapshot=capture,
            snapshot_is_stored=AsyncMock(return_value=True),
            keep_archive_of_volume=AsyncMock(return_value=True),
        ),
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
    [
        ("created", False),
        ("active", False),
        ("awaiting_user", False),
        ("idle", False),
        ("suspended", False),
        ("ended", True),
    ],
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
@pytest.mark.parametrize("status", [None, "awaiting_user", "idle", "suspended"])
async def test_session_resumed_during_the_save_keeps_its_vm(db, commands, status):
    """After its first turn a resumed Session waits for the person."""
    thread, identity = await _session(db)
    controller = ControllerFake(identity)

    async def resume():
        assert await db.resume_thread(str(thread))
        if status is not None:
            await db.execute("UPDATE threads SET status=$2 WHERE id=$1", thread, status)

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
    from tests.test_vm_creation_preflight_real_postgres import candidate

    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity, terminating=2)
    _manager, reconciler, _saves = _build(db, controller)

    await reconciler.tick()
    await _reply(db, owner, route)
    assert await _dispatch(db, controller, owner, 1000.0) == "recovery_held"
    for _ in range(2):
        await reconciler.tick()
    assert await _dispatch(db, controller, owner, 2000.0) == "completed"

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
    """An ended Session whose VM could not be saved keeps its disk."""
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
async def test_a_purge_that_was_never_sent_is_withdrawn(db, commands, status):
    """The Job was resumed. Its VM and disk hold newer work than the purge."""
    owner, route, identity = await _waiting_job(db)
    await _set_status(db, owner, "failed")
    assert (await _admit(db, owner, identity, purge_disk=True)).allowed
    await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)
    if status == "waiting_for_reply":
        await db.execute(
            "UPDATE jobs SET status='waiting_for_reply',assigned_agent_id=NULL,"
            "freeze_data=jsonb_build_object('route_id',$2::text) WHERE id=$1",
            owner,
            str(route),
        )
    controller = ControllerFake(identity)
    _manager, reconciler, saves = _build(db, controller, commands=commands)

    await reconciler.tick()

    assert controller.deletes == []
    assert await _admissions(db, owner) == []

    await reconciler.tick()

    assert controller.disk_present
    if status == "processing":
        assert (saves, controller.deletes) == ([], [])
    else:
        assert (saves, controller.deletes) == ([True], [{"purge_disk": False}])


@pytest.mark.asyncio
@COMMANDS
async def test_a_purge_that_was_never_sent_saves_the_newer_work_first(db, commands):
    """Failed, resumed on the same VM, ended again, all between two ticks."""
    owner, _route, identity = await _waiting_job(db)
    await _set_status(db, owner, "failed")
    controller = ControllerFake(identity)
    _manager, reconciler, saves = _build(db, controller, commands=commands)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(
        return_value=VMTeardownResult("remote_operation_busy", False)
    )
    await reconciler.tick()
    assert (saves, controller.deletes) == ([True], [])
    controller.release_vm_captured = release

    await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)
    await _set_status(db, owner, "completed")
    for _ in range(3):
        await reconciler.tick()

    assert saves == [True, True]
    assert controller.deletes[0] == {"purge_disk": True}
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", "completed")]


@pytest.mark.asyncio
@COMMANDS
async def test_a_keep_that_was_never_sent_does_not_block_the_running_job(db, commands):
    """While its record is open, nobody can open the VM and nothing else can end it."""
    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _saves = _build(db, controller, commands=commands)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(
        return_value=VMTeardownResult("remote_operation_busy", False)
    )
    await reconciler.tick()
    controller.release_vm_captured = release
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]

    await _reply(db, owner, route)
    await _run_again(db, owner)
    await reconciler.tick()

    assert await _admissions(db, owner) == []
    assert controller.deletes == []
    assert (await _vm(db, owner))["status"] == "ready"


@pytest.mark.asyncio
@pytest.mark.parametrize("evidence", ["process_stop", "controller_child"])
async def test_a_clean_up_that_was_sent_is_never_withdrawn(db, evidence):
    owner, route, identity = await _waiting_job(db)
    admitted = await _admit(db, owner, identity, purge_disk=False)
    await _reply(db, owner, route)
    if evidence == "process_stop":
        await _set_vm(db, owner, status="retiring_process_zero")
    else:
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions "
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,"
            "parent_admission_id) VALUES($1,'job',$2,$3::uuid,"
            "'controller_rootdisk_delete',$4,'sha256:child',$5)",
            uuid4(),
            owner,
            identity["pvc_uid"],
            uuid4(),
            admitted.admission_id,
        )
    store = VMWorkspaceRecoveryStore(db)

    assert not await store.withdraw_unsent_lifecycle_vm_delete(
        admitted.admission_id, purge_disk=False
    )

    assert ("lifecycle_vm_delete", None) in await _admissions(db, owner)


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("owner_now", ["resumed", "still_waiting"])
async def test_a_purge_that_is_done_is_closed_whatever_the_job_does(
    db, commands, owner_now
):
    """The VM and the disk are gone. Only the record was never closed.

    The previous version also purged Jobs that only waited, so such records
    exist for Jobs that have not ended.
    """
    owner, route, identity = await _waiting_job(db)
    assert (await _admit(db, owner, identity, purge_disk=True)).allowed
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2)",
        owner,
        identity["generation"],
    )
    await _set_vm(db, owner, status="retiring_process_zero")
    controller = ControllerFake(identity)
    controller.vm_present = controller.disk_present = False
    _manager, reconciler, _saves = _build(db, controller, commands=commands)
    if owner_now == "resumed":
        await _reply(db, owner, route)

    await reconciler.tick()

    assert controller.deletes == []
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    vm = await _vm(db, owner)
    assert (vm["status"], vm.get("rootdisk")) == ("deleted", None)
    if owner_now == "resumed":
        assert await _dispatch(db, controller, owner, 1000.0) == "completed"


@pytest.mark.asyncio
@COMMANDS
async def test_a_half_done_purge_never_takes_the_disk_of_a_resumed_job(
    db, caplog, commands
):
    """The VM is gone and the disk is not. Nothing here may delete it."""
    owner, route, identity = await _waiting_job(db)
    admitted = await _admit(db, owner, identity, purge_disk=True)
    await _set_vm(db, owner, status="retiring_process_zero")
    await _reply(db, owner, route)
    controller = ControllerFake(identity)
    controller.vm_present = False
    _manager, reconciler, _saves = _build(db, controller, commands=commands)

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reconciler.tick()

    assert controller.deletes == []
    assert controller.disk_present
    named = [
        record.getMessage()
        for record in caplog.records
        if str(admitted.admission_id) in record.getMessage()
    ]
    assert len(named) == 1
    assert str(owner) in named[0]


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("step", ["_record_kept_disk", "_complete_destructive_cleanup"])
async def test_a_crash_after_the_vm_is_gone_leaks_no_disk(db, caplog, commands, step):
    """Killed before the owner's record, or between it and the close."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    crashed, reconciler, _saves = _build(db, controller, commands=commands)
    setattr(crashed, step, AsyncMock(side_effect=RuntimeError("killed here")))
    crashed.settle_open_deletes = AsyncMock(return_value=0)
    await reconciler.tick()
    await _claim_runs_out(db, owner)

    await _set_status(db, owner, "completed")
    _manager, reconciler, _saves = _build(db, controller, commands=commands)
    caplog.clear()
    with caplog.at_level(logging.ERROR):
        for _ in range(3):
            await reconciler.tick()

    assert [r.getMessage() for r in caplog.records] == []
    assert await _admissions(db, owner) == [
        ("lifecycle_vm_delete", "completed"),
        ("lifecycle_vm_kept_disk", "completed"),
    ]
    assert not controller.disk_present


# --- the kept-disk sweep and the save of the last run ----------------------


@pytest.mark.asyncio
@COMMANDS
async def test_the_kept_disk_sweep_leaves_a_live_vm_to_the_reaper(db, commands):
    """The mark of the earlier VM is still there when the Job runs on the next one."""
    owner, _route, identity = await _waiting_job(db)
    await _set_vm(db, owner, rootdisk="kept")
    await _set_status(db, owner, "completed")
    controller = ControllerFake(identity)
    manager, reconciler, saves = _build(db, controller, commands=commands)
    manager._tcp_probe = AsyncMock(return_value=False)

    await reconciler.tick()

    assert controller.deletes == []
    assert controller.disk_present

    # Reachable again, and the pause is over: saved first, then taken.
    manager._tcp_probe = AsyncMock(return_value=True)
    manager._reach_cache.clear()
    await _set_vm(db, owner, save_retry_at=0)
    await reconciler.tick()

    assert saves == [True]
    assert controller.deletes == [{"purge_disk": True}]
    assert (await _vm(db, owner))["rootdisk"] is None


@pytest.mark.asyncio
@COMMANDS
async def test_a_save_from_before_the_last_run_is_not_the_final_one(db, commands):
    """A reply landed during the save, so the Job worked on afterwards."""
    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)

    async def reply_once():
        if (await db.get_job(str(owner)))["status"] == "waiting_for_reply":
            await _reply(db, owner, route)

    _manager, reconciler, saves = _build(
        db, controller, commands=commands, during_save=reply_once
    )
    await reconciler.tick()
    assert (saves, controller.deletes) == ([True], [])

    await _run_again(db, owner)
    await _set_status(db, owner, "completed")

    # The release at the end of a Job, and the reaper's own path.
    assert not await controller._terminal_snapshot_already_captured(str(owner))
    await _claim_runs_out(db, owner)
    await reconciler.tick()
    assert saves == [True, True]
    assert controller.deletes == [{"purge_disk": True}]


# --- a VM that nothing reaches any more ------------------------------------


async def _unreachable(db, monkeypatch, *, commands=False, **controller):
    """A waiting Job. Five saves of its VM have failed and SSH does not answer."""
    owner, route, identity = await _waiting_job(db)
    await _set_vm(db, owner, snapshot_attempts=5)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    fake = ControllerFake(identity, **controller)
    manager, reconciler, _saves = _build(db, fake, commands=commands)
    manager._tcp_probe = AsyncMock(return_value=False)
    return owner, route, identity, fake, manager, reconciler


async def _marker(db, owner):
    return (await _vm(db, owner)).get("stop_without_guest")


async def _time_passes(db, owner, seconds):
    marker = await _marker(db, owner)
    for key in ("sent_at", "gone_at", "removed_at"):
        if marker.get(key) is not None:
            marker[key] -= seconds
    await _set_vm(db, owner, stop_without_guest=marker)


async def _receipt(db, owner, identity, owner_kind="job"):
    return await db.managed_repository_workspace_process_zero_is_current(
        str(owner),
        owner_kind=owner_kind,
        scope="vm",
        provisioner="vm",
        runtime_incarnation=identity["generation"],
    )


async def _remember_receipt(db, owner, identity, proven):
    proven.append(await _receipt(db, owner, identity))


async def _release(controller, owner, *, purge_disk, **kwargs):
    return await controller.release_vm_captured(
        str(owner),
        await controller.capture_vm_teardown_identity(str(owner)),
        purge_disk=purge_disk,
        capture_snapshot=False,
        **kwargs,
    )


def _warnings(caplog, text):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno >= logging.WARNING and text in record.getMessage()
    ]


@pytest.mark.asyncio
@COMMANDS
async def test_an_unreachable_vm_is_freed_and_its_disk_kept(
    db, monkeypatch, caplog, commands
):
    from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
    from tests.test_vm_creation_preflight_real_postgres import candidate

    owner, route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch, commands=commands
    )
    before = []

    async def remember():
        before.append(await _marker(db, owner))

    controller.before_delete = remember

    await reconciler.tick()

    assert "deleted nothing" not in caplog.text
    assert controller.deletes == [{"purge_disk": False}]
    # Written before the delete was sent, or a crash would forget the node.
    assert before == [
        {
            "version": 1,
            "generation": identity["generation"],
            "vm_uid": identity["vm_uid"],
            "node": controller.node,
            "shutdown_s": None,
            "sent_at": before[0]["sent_at"],
            "gone_at": None,
        }
    ]
    assert before[0]["sent_at"] == pytest.approx(time.time(), abs=60)
    await _reply(db, owner, route)
    for _ in range(2):
        assert await manager.settle_open_deletes() == 0
    assert not await _receipt(db, owner, identity)
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]
    assert (await _vm(db, owner))["status"] == "retiring_process_zero"
    assert await _dispatch(db, controller, owner, 1000.0) == "recovery_held"

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    assert await manager.settle_open_deletes() == 1
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _receipt(db, owner, identity)
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    assert controller.deletes == [{"purge_disk": False}]
    assert await _dispatch(db, controller, owner, 2000.0) == "completed"
    request, fresh = candidate(owner)
    value = await VMCreationPreflightStore(db).begin(
        job_id=str(owner), request=request, fresh_context=fresh
    )
    assert value["expected_pvc_uid"] == identity["pvc_uid"]


@pytest.mark.asyncio
async def test_an_unreachable_vm_of_an_ended_session_is_freed(db, monkeypatch):
    thread, identity = await _session(db)
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm,snapshot_attempts}','5') "
        "WHERE id=$1",
        thread,
    )
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    controller = ControllerFake(identity)
    manager, reconciler, _saves = _build(db, controller)
    manager._tcp_probe = AsyncMock(return_value=False)

    await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}]
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{vm,stop_without_guest,gone_at}','1000') WHERE id=$1",
        thread,
    )

    assert await manager.settle_open_deletes() == 1
    metadata = await db.fetchval("SELECT metadata FROM threads WHERE id=$1", thread)
    vm = (json.loads(metadata) if isinstance(metadata, str) else metadata)["vm"]
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("node", ["not_ready", "other_uid"])
@pytest.mark.parametrize("runtime", ["gone", "terminating"])
async def test_a_vm_on_a_lost_node_is_never_called_stopped(
    db, monkeypatch, caplog, node, runtime
):
    """A Pod stays Terminating there, unless a person forces it away."""
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch, terminating=100 if runtime == "terminating" else 0
    )

    with caplog.at_level(logging.WARNING):
        await reconciler.tick()
        if node == "not_ready":
            controller.ready_for_s = 0
        else:
            controller.node = {"name": "node-a", "uid": str(uuid4())}
        assert _warnings(caplog, "node-a") == []
        await _time_passes(db, owner, 3600)
        for _ in range(3):
            assert await manager.settle_open_deletes() == 0

    assert not await _receipt(db, owner, identity)
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]
    assert len(_warnings(caplog, "node-a")) == 1
    assert str(owner) in _warnings(caplog, "node-a")[0]
    # A machine with another UID never comes back as this one.
    assert "until" not in _warnings(caplog, "node-a")[0]
    assert controller.disk_present
    assert "rootdisk" not in await _vm(db, owner)


@pytest.mark.asyncio
async def test_a_node_that_has_just_come_back_proves_nothing_yet(
    db, monkeypatch, caplog
):
    """The Pod was deleted by force while the node had no contact.

    The guest ran on. The node is Ready again before its kubelet has stopped
    the containers of a Pod the API no longer knows.
    """
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    await reconciler.tick()
    await _time_passes(db, owner, 3600)

    with caplog.at_level(logging.WARNING):
        for ready_for_s in (10, STOP_WITHOUT_GUEST_SETTLE_S - 1):
            controller.ready_for_s = ready_for_s
            assert await manager.settle_open_deletes() == 0
            assert not await _receipt(db, owner, identity)
    assert _warnings(caplog, "node-a") == []

    controller.ready_for_s = STOP_WITHOUT_GUEST_SETTLE_S
    assert await manager.settle_open_deletes() == 1
    assert await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_the_wait_starts_again_when_the_machine_is_seen_again(db, monkeypatch):
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    await reconciler.tick()
    await _time_passes(db, owner, 3600)

    controller.terminating = 1
    assert await manager.settle_open_deletes() == 0
    assert (await _marker(db, owner))["gone_at"] is None

    assert await manager.settle_open_deletes() == 0
    assert (await _marker(db, owner))["gone_at"] == pytest.approx(time.time(), abs=60)
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
@pytest.mark.parametrize("seen_away", [True, False])
async def test_a_late_node_clock_does_not_shorten_the_wait(db, monkeypatch, seen_away):
    """The node is back since a second. By its own clock that was an hour ago."""
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch, terminating=0 if seen_away else 100
    )
    await reconciler.tick()
    if seen_away:
        controller.ready_for_s = 0
        await _time_passes(db, owner, 3600)
        assert await manager.settle_open_deletes() == 0
        assert (await _marker(db, owner))["gone_at"] is None
    else:
        # Nobody looked while the node was away and the Pod was forced off it.
        controller.terminating = 0
        await _time_passes(db, owner, 3600)

    controller.ready_for_s = 3600
    for _ in range(2):
        assert await manager.settle_open_deletes() == 0
    assert not await _receipt(db, owner, identity)

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await manager.settle_open_deletes() == 1
    assert await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_no_delete_is_sent_when_the_node_is_unknown(db, monkeypatch, caplog):
    owner, _route, _identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.node = None

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reconciler.tick()
            assert await manager.settle_open_deletes() == 0

    assert controller.deletes == []
    assert await _marker(db, owner) is None
    named = _warnings(caplog, "node it runs on is unknown")
    assert len(named) == 1 and str(owner) in named[0]


@pytest.mark.asyncio
async def test_a_refused_delete_is_not_called_deleted(db, monkeypatch, caplog):
    owner, _route, _identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.accepts = False

    with caplog.at_level(logging.WARNING):
        await reconciler.tick()
        await _time_passes(db, owner, 3600)
        for _ in range(2):
            assert await manager.settle_open_deletes() == 0

    assert _warnings(caplog, "was deleted") == []
    named = _warnings(caplog, "was not accepted")
    assert len(named) == 1 and str(owner) in named[0]

    controller.accepts = True
    assert await manager.settle_open_deletes() == 0
    assert controller.deletes == [{"purge_disk": False}]


@pytest.mark.asyncio
@pytest.mark.parametrize("case", ["switched_off", "older_vm", "marked"])
async def test_a_disk_the_vm_owns_is_never_taken_from_outside(
    db, monkeypatch, caplog, case
):
    """``persistentRootdisk`` is off, or was when the VM was made.

    Kubernetes then removes the disk with the VM, whatever the delete says.
    """
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    if case == "marked":
        controller.accepts = False
        await reconciler.tick()
        assert await _marker(db, owner) is not None
        controller.accepts = True
    controller.owns_disk = True
    if case == "switched_off":
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reconciler.tick()
            assert await manager.settle_open_deletes() == 0

    assert controller.deletes == [] and controller.disk_present
    assert not await _receipt(db, owner, identity)
    named = _warnings(caplog, "its disk may go with it")
    assert len(named) == 1 and str(owner) in named[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("purge_disk", [False, True])
@pytest.mark.parametrize("sign", ["marker", "address", "phases", "kubevirt"])
async def test_a_vm_that_ran_is_never_called_never_started(
    db, monkeypatch, sign, purge_disk
):
    """The VM is still there and its machine is not, on a node without contact.

    KubeVirt says ``created: false`` then, as for a VM that never ran.
    """
    owner, _route, identity, controller, _manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    if sign == "marker":
        await reconciler.tick()
        controller.vm_present = True
        controller.deletes.clear()
    # Only one sign is left.
    if sign != "address":
        await _set_vm(db, owner, ssh_host=None)
    phases = {"identity": {"vmi_uid": str(uuid4())}} if sign == "phases" else None
    await _set_vm(db, owner, provisioning=phases)
    controller.ran_before = sign == "kubevirt"
    controller.vmi_present = False
    controller.ready_for_s = 0

    for _ in range(2):
        outcome = await controller.release_vm_captured(
            str(owner),
            await controller.capture_vm_teardown_identity(str(owner)),
            purge_disk=purge_disk,
            capture_snapshot=False,
            record_deleted_status=False,
        )
        assert outcome.deleted is False
        assert not await _receipt(db, owner, identity)
    assert {"purge_disk": True} not in controller.deletes
    assert controller.disk_present


@pytest.mark.asyncio
async def test_a_job_cancelled_during_the_outside_stop_waits_for_the_proof(
    db, monkeypatch
):
    owner, _route, identity, controller, _manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    await reconciler.tick()
    await _set_status(db, owner, "cancelled")
    controller.ready_for_s = 0
    await _time_passes(db, owner, 3600)

    for _ in range(3):
        await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    assert not await _receipt(db, owner, identity)
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]

    proven = []

    async def remember():
        proven.append(await _receipt(db, owner, identity))

    controller.before_delete = remember
    controller.ready_for_s = 86400
    await reconciler.tick()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    for _ in range(3):
        await reconciler.tick()
    assert await _receipt(db, owner, identity)
    assert ("lifecycle_vm_delete", "completed") in await _admissions(db, owner)
    # Whatever becomes of the disk of an ended Job, it is after the proof.
    assert all(proven)


@pytest.mark.asyncio
async def test_a_stop_that_holds_the_launcher_is_left_to_finish(db, monkeypatch):
    from orchestrator.services.vm_pre_ssh_stop_store import VMPreSSHStopStore

    owner, _route, _identity, controller, _manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    monkeypatch.setattr(VMPreSSHStopStore, "has_intent", AsyncMock(return_value=True))

    await reconciler.tick()

    assert controller.deletes == []
    assert await _marker(db, owner) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("marked", [False, True])
async def test_a_purge_that_names_no_clean_up_does_not_stop_a_running_vm(
    db, monkeypatch, marked
):
    """A person's does, and the clean-up of a Job's end once nothing is lost."""
    owner, _route, identity, controller, _manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    if marked:
        await reconciler.tick()
        controller.vm_present = True
        controller.deletes.clear()

    outcome = await _release(controller, owner, purge_disk=True)

    assert outcome == VMTeardownResult("process_zero_unproven", False)
    assert controller.deletes == []
    assert not await _receipt(db, owner, identity)

    proven = []
    controller.before_delete = lambda: _remember_receipt(db, owner, identity, proven)
    for _ in range(2):
        outcome = await _release(
            controller, owner, purge_disk=True, stop_without_guest=True
        )
        assert outcome == VMTeardownResult("retry_pending", False)
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    outcome = await _release(
        controller, owner, purge_disk=True, stop_without_guest=True
    )
    assert outcome == VMTeardownResult("completed", True)
    assert controller.deletes == [{"purge_disk": False}, {"purge_disk": True}]
    assert proven == [False, True]


@pytest.mark.asyncio
async def test_a_restart_between_marker_and_delete_goes_on(db, monkeypatch):
    owner, _route, _identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.before_delete = AsyncMock(side_effect=RuntimeError("killed here"))
    await reconciler.tick()
    marker = await _marker(db, owner)
    assert controller.deletes == [] and marker is not None
    controller.before_delete = None
    await _time_passes(db, owner, 60)

    # Whoever comes next goes on from the marker, also without the argument.
    outcome = await controller.release_vm_captured(
        str(owner),
        await controller.capture_vm_teardown_identity(str(owner)),
        purge_disk=False,
        capture_snapshot=False,
        record_deleted_status=False,
    )

    assert outcome == VMTeardownResult("retry_pending", False)
    assert controller.deletes == [{"purge_disk": False}]
    assert (await _marker(db, owner))["sent_at"] == marker["sent_at"] - 60


@pytest.mark.asyncio
async def test_the_marker_follows_the_vm_to_another_node(db, monkeypatch):
    """KubeVirt started it again elsewhere before the delete was sent."""
    owner, _route, _identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    await reconciler.tick()
    await _time_passes(db, owner, 3600)
    assert (await _marker(db, owner))["gone_at"] is not None
    controller.vm_present = True
    controller.node = {"name": "node-b", "uid": str(uuid4())}
    controller.before_delete = AsyncMock(side_effect=RuntimeError("not accepted"))

    with pytest.raises(RuntimeError):
        await controller.release_vm_captured(
            str(owner),
            await controller.capture_vm_teardown_identity(str(owner)),
            purge_disk=False,
            capture_snapshot=False,
            record_deleted_status=False,
        )

    marker = await _marker(db, owner)
    assert marker["node"] == controller.node
    assert marker["gone_at"] is None
    assert marker["sent_at"] == pytest.approx(time.time(), abs=60)
    controller.before_delete = None
    assert await manager.settle_open_deletes() == 0
    assert controller.deletes == [{"purge_disk": False}] * 2


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["missing", "another"])
async def test_a_missing_disk_is_not_recorded_as_kept(db, monkeypatch, caplog, disk):
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    await reconciler.tick()
    await _time_passes(db, owner, 3600)
    if disk == "missing":
        controller.disk_present = False
    else:
        controller.identity = {**identity, "pvc_uid": str(uuid4())}

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            assert await manager.settle_open_deletes() == 0

    assert not await _receipt(db, owner, identity)
    assert "rootdisk" not in await _vm(db, owner)
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]
    named = _warnings(caplog, "is missing")
    assert len(named) == 1
    assert str(owner) in named[0] and identity["pvc_uid"] in named[0]


@pytest.mark.asyncio
async def test_a_disk_nobody_captured_proves_nothing(db, monkeypatch):
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    await reconciler.tick()
    assert await manager.settle_open_deletes() == 0
    await _time_passes(db, owner, 3600)
    controller.disk_present = False
    captured = await controller.capture_vm_teardown_identity(str(owner))

    outcome = await controller.release_vm_captured(
        str(owner),
        dataclasses.replace(captured, rootdisk_pvc_uid=None),
        purge_disk=False,
        capture_snapshot=False,
        record_deleted_status=False,
    )

    assert outcome.deleted is False
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_a_reachable_vm_is_stopped_over_ssh_as_before(db):
    owner, _route, identity = await _waiting_job(db)
    await _set_vm(db, owner, snapshot_attempts=5)
    controller = ControllerFake(identity)
    manager, reconciler, _saves = _build(db, controller)
    manager._tcp_probe = AsyncMock(return_value=False)

    await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}]
    assert await _marker(db, owner) is None
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    assert await _receipt(db, owner, identity)


# --- a VM that was switched off from inside ---------------------------------


async def _switched_off(db, monkeypatch, *, seen=True, **kwargs):
    """The guest shut itself down: KubeVirt removes the machine for good.

    ``seen``: the orchestrator asked for the VM's status while it ran.
    """
    found = await _unreachable(db, monkeypatch, **kwargs)
    owner, controller = found[0], found[3]
    if seen:
        await controller.query_status(str(owner))
    controller.vmi_present = False
    return found


async def _note(db, owner):
    return (await _vm(db, owner)).get("last_launcher")


@pytest.mark.asyncio
@COMMANDS
async def test_a_vm_switched_off_from_inside_is_freed_and_its_disk_kept(
    db, monkeypatch, commands
):
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch, commands=commands
    )

    await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}]
    assert (await _marker(db, owner))["node"] == controller.node
    assert await manager.settle_open_deletes() == 0
    assert not await _receipt(db, owner, identity)

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await manager.settle_open_deletes() == 1
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _receipt(db, owner, identity)
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    assert controller.deletes == [{"purge_disk": False}]


@pytest.mark.asyncio
async def test_a_switched_off_vm_proves_nothing_faster(db, monkeypatch):
    """Its node lost contact, and somebody forced the Pod away."""
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch
    )
    controller.ready_for_s = 0

    await reconciler.tick()
    await _time_passes(db, owner, 3600)
    for _ in range(3):
        assert await manager.settle_open_deletes() == 0

    assert not await _receipt(db, owner, identity)
    assert controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("by_person", [False, True])
async def test_an_ended_owner_with_a_switched_off_vm_is_purged_after_the_proof(
    db, monkeypatch, by_person
):
    """Its completion or cancel holds the clean-up, so no reaper can help."""
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    await _set_status(db, owner, "completed")
    proven = []
    controller.before_delete = lambda: _remember_receipt(db, owner, identity, proven)
    person = {"stop_without_guest": True} if by_person else {}

    for _ in range(3):
        outcome = await _release(controller, owner, purge_disk=True, **person)
        assert outcome == VMTeardownResult("retry_pending", False)
        # "deleted" would hide the disk from the next clean-up.
        assert (await _vm(db, owner))["status"] != "deleted"
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    delete = controller._delete_http
    monkeypatch.setattr(controller, "_delete_http", AsyncMock(side_effect=OSError))
    with pytest.raises(OSError):
        await _release(controller, owner, purge_disk=True, **person)
    # Proven, but the disk is still there: the next clean-up must see it.
    assert (await _vm(db, owner))["status"] != "deleted"
    monkeypatch.setattr(controller, "_delete_http", delete)
    controller.disk_lingers = 1
    outcome = await _release(controller, owner, purge_disk=True, **person)
    assert outcome == VMTeardownResult("retry_pending", False)
    outcome = await _release(controller, owner, purge_disk=True, **person)

    assert outcome == VMTeardownResult("completed", True)
    assert controller.deletes == [{"purge_disk": False}, {"purge_disk": True}]
    assert proven == [False, True]
    assert not controller.disk_present


async def _job_delete(db, controller, owner):
    """The real controls of a Job, and a person's click on Delete."""
    from contextlib import asynccontextmanager
    from functools import partial

    from orchestrator.services import thread_retirement
    from orchestrator.services.job_mutation_controls import JobControlOperations
    from orchestrator.services.job_vm_without_charge import JobVMWithoutCharge
    from orchestrator.services.vm_workspace_policy import vm_needs_release

    person = await db.fetchval(
        "INSERT INTO users(display_name,is_approved) VALUES('person',TRUE) RETURNING id"
    )

    @asynccontextmanager
    async def vector_connection():
        yield SimpleNamespace(execute=AsyncMock())

    archive = SimpleNamespace(
        store=db,
        vm_provisioner=controller,
        recovery_store=VMWorkspaceRecoveryStore(db),
        container_provisioner=None,
        docker_provisioner=None,
        get_container_context=lambda _job: {},
        get_vm_context=lambda job: vm_provisioner_module._extract_vm_context(job),
        vm_needs_release=vm_needs_release,
    )
    control = JobControlOperations(
        SimpleNamespace(
            store=db,
            logger=logging.getLogger(__name__),
            archive_and_cleanup_workspace=partial(
                thread_retirement.archive_and_cleanup_workspace, dependencies=archive
            ),
            snapshot_service=SimpleNamespace(is_available=False),
            vector_db=SimpleNamespace(acquire=vector_connection),
            resolve_job_notifications=AsyncMock(),
            job_vm_without_charge=JobVMWithoutCharge(
                db, VMWorkspaceRecoveryStore(db), controller
            ),
        )
    )

    async def delete():
        job = await db.get_job(str(owner))
        caller = {"id": person, "is_admin": True}
        return await control.delete(str(owner), caller=caller, job=job)

    return control, delete


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
async def test_the_permanent_delete_of_a_job_gets_through(db, monkeypatch, owns_disk):
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    controller.owns_disk = owns_disk
    await _set_status(db, owner, "completed")
    _control, delete = await _job_delete(db, controller, owner)
    row = the_row_may_go(db, monkeypatch)
    proven = []
    controller.before_delete = lambda: _remember_receipt(db, owner, identity, proven)

    for _ in range(3):
        with pytest.raises(HTTPException) as refused:
            await delete()
        assert refused.value.status_code == 503
        assert refused.value.detail["code"] == "vm_stop_unproven"
    # A VM that owns its disk goes together with it, at the click.
    assert controller.deletes == [{"purge_disk": owns_disk}]
    assert controller.disk_present is not owns_disk
    assert not await _receipt(db, owner, identity)

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert (await delete())["status"] == "deleted"
    row.assert_awaited_once()
    assert not controller.disk_present and await _receipt(db, owner, identity)
    assert controller.deletes[1:] == [{"purge_disk": True}] * (not owns_disk)
    assert proven == [False] + [True] * (not owns_disk)


async def _thread_vm(db, thread):
    metadata = await db.fetchval("SELECT metadata FROM threads WHERE id=$1", thread)
    return (json.loads(metadata) if isinstance(metadata, str) else metadata)["vm"]


async def _session_time_passes(db, thread, seconds):
    marker = (await _thread_vm(db, thread))["stop_without_guest"]
    for key in ("sent_at", "gone_at", "removed_at"):
        if marker.get(key) is not None:
            marker[key] -= seconds
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,"
        "'{vm,stop_without_guest}',$2::jsonb) WHERE id=$1",
        thread,
        json.dumps(marker),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("machine", ["off", "unreachable", "node_removed"])
@pytest.mark.parametrize("permanent", [False, True])
@pytest.mark.parametrize("owns_disk", [False, True])
async def test_the_end_of_a_pinned_session_gets_through(
    db, monkeypatch, permanent, machine, owns_disk
):
    from orchestrator.services.pinned_retirement import PinnedRetirementOperations

    thread, identity = await _session(db, "active")
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    controller = ControllerFake(identity)
    controller.connect(db)
    await controller.query_status(str(thread), entity_type="thread")
    controller.vmi_present = machine != "off"
    controller.removed = {"node-a"} if machine == "node_removed" else set()
    controller.owns_disk = owns_disk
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
    operations = PinnedRetirementOperations(
        SimpleNamespace(
            store=db,
            vm_provisioner=controller,
            agent_provisioner=SimpleNamespace(is_available=True),
            session_router=SimpleNamespace(),
            recovery_store=VMWorkspaceRecoveryStore(db),
            logger=logging.getLogger(__name__),
        )
    )

    for _ in range(3):
        with pytest.raises(RuntimeError, match="exact VM cleanup is retryable"):
            await operations.cleanup_pinned_thread_retirement(
                retirement, cleanup_agent_pod=False
            )
    at_once = permanent and owns_disk
    assert controller.disk_present is not at_once
    if not permanent and (machine != "off" or owns_disk):
        # A soft End waits for the guest, as before, and never takes a disk.
        assert controller.deletes == []
        return
    assert controller.deletes == [{"purge_disk": at_once}]
    assert not await _receipt(db, thread, identity, "thread")

    await _session_time_passes(db, thread, STOP_WITHOUT_GUEST_SETTLE_S)
    await operations.cleanup_pinned_thread_retirement(
        retirement, cleanup_agent_pod=False
    )
    assert controller.disk_present is not permanent
    assert controller.deletes[1:] == [{"purge_disk": True}] * (
        permanent and not owns_disk
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("other", ["generation", "vm_uid", "unknown"])
async def test_a_node_noted_for_another_vm_is_not_used(db, monkeypatch, caplog, other):
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch
    )
    note = await _note(db, owner)
    assert note["node"] == controller.node
    if other == "unknown":
        note["node"] = None
    else:
        note[other] = str(uuid4())
    await _set_vm(db, owner, last_launcher=note)

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reconciler.tick()
            await manager.settle_open_deletes()

    assert controller.deletes == [] and await _marker(db, owner) is None
    assert not await _receipt(db, owner, identity)
    assert len(_warnings(caplog, "virtctl start")) == 1


@pytest.mark.asyncio
async def test_the_note_follows_every_answer_that_names_another_machine(
    db, monkeypatch
):
    owner, _route, identity, controller, _manager, _reconciler = await _unreachable(
        db, monkeypatch
    )
    writes = []
    write = controller._set_context_if_generation

    async def counted(*args, **kwargs):
        writes.extend(key for key in args[3] if key == "last_launcher")
        return await write(*args, **kwargs)

    monkeypatch.setattr(controller, "_set_context_if_generation", counted)

    async def ask(**values):
        for key, value in values.items():
            setattr(controller, key, value)
        await controller.query_status(str(owner))
        return await _note(db, owner)

    first = await ask()
    assert first == {
        "generation": identity["generation"],
        "vm_uid": identity["vm_uid"],
        "vmi_uid": controller.vmi_uid,
        "started": controller.started,
        "node": controller.node,
        "unscheduled": False,
    }
    # The same machine again, also with an answer that cannot name its node.
    assert await ask() == first
    assert await ask(hides={"launcher_node"}) == first
    # Without a machine nothing is known better.
    assert await ask(hides=set(), vmi_present=False) == first
    assert writes == ["last_launcher"]
    # Another machine that waits for a node has run nothing yet.
    another = str(uuid4())
    assert await ask(vmi_present=True, vmi_uid=another, unscheduled=True) == first
    # One whose node cannot be named has: the older node says nothing now.
    unnamed = await ask(unscheduled=False, hides={"launcher_node"})
    assert (unnamed["vmi_uid"], unnamed["node"]) == (another, None)
    node_b = {"name": "node-b", "uid": str(uuid4())}
    moved = await ask(hides=set(), node=node_b)
    assert (moved["vmi_uid"], moved["node"]) == (another, node_b)
    assert len(writes) == 3
    # An answer about an older machine that arrives now changes nothing.
    late = {"vmi_uid": str(uuid4()), "node": first["node"]}
    assert await ask(started="2026-12-23T09:59:59Z", **late) == moved
    assert len(writes) == 3


@pytest.mark.asyncio
async def test_the_last_node_counts_not_the_first(db, monkeypatch):
    """It ran on node A, was started again on node B, and was switched off."""
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch
    )
    node_a = controller.node
    controller.vmi_present, controller.vmi_uid = True, str(uuid4())
    controller.node = {"name": "node-b", "uid": str(uuid4())}
    await controller.query_status(str(owner))
    controller.vmi_present = False

    await reconciler.tick()
    assert (await _marker(db, owner))["node"] == controller.node

    # A marker from before that start names the older node. It proves nothing.
    marker = await _marker(db, owner)
    await _set_vm(
        db, owner, stop_without_guest={**marker, "node": node_a, "gone_at": 1000.0}
    )
    asked = []
    answer = controller._query_http

    async def every_node_is_ready(*args, launcher_node=None, **kwargs):
        asked.append(launcher_node)
        reply = await answer(*args, launcher_node=launcher_node, **kwargs)
        return {**reply, "launcher_node_ready_for_s": 86400}

    monkeypatch.setattr(controller, "_query_http", every_node_is_ready)
    assert await manager.settle_open_deletes() == 0
    assert (await _marker(db, owner))["node"] == controller.node
    assert (await _marker(db, owner))["gone_at"] is None
    assert not await _receipt(db, owner, identity)
    assert await manager.settle_open_deletes() == 0
    assert asked[-1] == controller.node


NODE_B = {"name": "node-b", "uid": "bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb"}


@pytest.mark.asyncio
async def test_nothing_is_deleted_when_the_new_node_could_not_be_noted(db, monkeypatch):
    """The second look of one pass finds another machine, on another node."""
    owner, _route, _identity, controller, _manager, _reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.accepts = False
    await _release(controller, owner, purge_disk=False, stop_without_guest=True)
    assert (await _marker(db, owner))["node"]["name"] == "node-a"
    controller.accepts = True
    captured = await controller.capture_vm_teardown_identity(str(owner))
    answer = controller._query_http

    async def restarted(*args, **kwargs):
        reply = await answer(*args, **kwargs)
        controller.vmi_uid, controller.node = str(uuid4()), NODE_B
        return reply

    monkeypatch.setattr(controller, "_query_http", restarted)
    monkeypatch.setattr(
        controller, "_set_context_if_generation", AsyncMock(return_value=False)
    )
    outcome = await controller.release_vm_captured(
        str(owner),
        captured,
        purge_disk=False,
        capture_snapshot=False,
        stop_without_guest=True,
    )

    assert outcome == VMTeardownResult("process_zero_unproven", False)
    assert controller.deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize("purge_disk", [False, True])
@pytest.mark.parametrize("seen", ["before_the_delete", "after_the_delete"])
async def test_a_launcher_without_its_machine_names_the_node_that_counts(
    db, monkeypatch, seen, purge_disk
):
    """It ran on node A, was started on node B unseen, and node B was lost.

    KubeVirt removed the machine. The launcher Pod on B is still there when the
    clean-up looks; later somebody forces it away.
    """
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    assert controller.node["name"] == "node-a"
    controller.lost = {"node-b"}
    if purge_disk:
        await _set_status(db, owner, "completed")
    if seen == "after_the_delete":
        await _release(controller, owner, purge_disk=purge_disk)
        assert (await _marker(db, owner))["node"]["name"] == "node-a"
    controller.leftover = NODE_B
    for _ in range(2):
        outcome = await _release(
            controller, owner, purge_disk=purge_disk, stop_without_guest=not purge_disk
        )
        assert outcome.deleted is False
        assert (await _note(db, owner))["node"] == NODE_B
    if seen == "after_the_delete":
        assert (await _marker(db, owner))["node"] == NODE_B

    controller.leftover = None
    for _ in range(3):
        await _release(controller, owner, purge_disk=purge_disk)
        assert (await _marker(db, owner))["node"] == NODE_B
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert not await _receipt(db, owner, identity)
    assert controller.disk_present

    controller.lost = set()
    assert (await _release(controller, owner, purge_disk=purge_disk)).deleted is False
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    outcome = await _release(controller, owner, purge_disk=purge_disk)
    assert outcome == VMTeardownResult("completed", True)
    assert await _receipt(db, owner, identity)
    assert controller.disk_present is not purge_disk


@pytest.mark.asyncio
async def test_a_late_answer_does_not_take_the_newer_node_back(db, monkeypatch):
    owner, _route, _identity, controller, _manager, _reconciler = await _unreachable(
        db, monkeypatch
    )
    await controller.query_status(str(owner))
    answer = controller._query_http

    async def overtaken(*args, **kwargs):
        reply = await answer(*args, **kwargs)
        monkeypatch.setattr(controller, "_query_http", answer)
        controller.vmi_uid, controller.node = str(uuid4()), NODE_B
        controller.started = "2026-12-23T11:00:00Z"
        await controller.query_status(str(owner))
        return reply

    monkeypatch.setattr(controller, "_query_http", overtaken)
    await controller.query_status(str(owner))

    note = await _note(db, owner)
    assert (note["vmi_uid"], note["node"]) == (controller.vmi_uid, NODE_B)


@pytest.mark.asyncio
async def test_an_answer_about_another_node_starts_no_wait(db, monkeypatch):
    """The clean-up asked about node A, and the VM turns out to be on node B."""
    owner, _route, _identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    await _release(controller, owner, purge_disk=False)
    assert controller.vm_present is False
    answer = controller._query_http

    async def overtaken(*args, **kwargs):
        reply = await answer(*args, **kwargs)
        monkeypatch.setattr(controller, "_query_http", answer)
        assert reply["launcher_node_ready_for_s"] > 0
        controller.leftover = NODE_B
        await _release(controller, owner, purge_disk=False)
        controller.leftover = None
        return reply

    captured = await controller.capture_vm_teardown_identity(str(owner))
    monkeypatch.setattr(controller, "_query_http", overtaken)
    await controller.release_vm_captured(
        str(owner), captured, purge_disk=False, capture_snapshot=False
    )

    marker = await _marker(db, owner)
    assert (marker["node"], marker["gone_at"]) == (NODE_B, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("purge_disk", [False, True])
async def test_a_machine_seen_while_the_proof_is_judged_stops_it(
    db, monkeypatch, purge_disk
):
    """The answer that says "gone" is older than what another pass sees.

    A Job that is being released is not polled, so the other one is a pass.
    """
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    if purge_disk:
        controller.owns_disk = True
        await _set_status(db, owner, "completed")
    how = {"purge_disk": purge_disk, "stop_without_guest": purge_disk}
    for _ in range(2):
        await _release(controller, owner, **how)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    captured = await controller.capture_vm_teardown_identity(str(owner))
    current = db.managed_repository_workspace_process_zero_is_current

    async def started_meanwhile(*args, **kwargs):
        monkeypatch.setattr(
            db, "managed_repository_workspace_process_zero_is_current", current
        )
        controller.vm_present = controller.vmi_present = True
        controller.vmi_uid, controller.started = str(uuid4()), "2026-12-23T11:00:00Z"
        await _release(controller, owner, purge_disk=purge_disk)
        controller.vm_present = controller.vmi_present = False
        return await current(*args, **kwargs)

    monkeypatch.setattr(
        db, "managed_repository_workspace_process_zero_is_current", started_meanwhile
    )
    outcome = await controller.release_vm_captured(
        str(owner), captured, capture_snapshot=False, **how
    )

    assert outcome.deleted is False
    assert not await _receipt(db, owner, identity)
    assert (await _marker(db, owner))["gone_at"] is None


@pytest.mark.asyncio
async def test_a_pass_of_the_background_leaves_the_wait_alone(db, monkeypatch):
    """No person is named in this marker. The background asks like a person."""
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    controller.owns_disk = True
    await _set_status(db, owner, "completed")
    for _ in range(2):
        await _release(controller, owner, purge_disk=True, stop_without_guest=True)
    waiting = await _marker(db, owner)
    assert waiting["gone_at"] is not None and "deleted_by_person" not in waiting

    for flag in ("true", "false"):
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", flag)
        outcome = await _release(controller, owner, purge_disk=True)
        assert outcome == VMTeardownResult("retry_pending", False)
    assert await _marker(db, owner) == waiting
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
@pytest.mark.parametrize("node", ["the_same", "another"])
async def test_a_status_answer_with_a_new_machine_resets_the_wait(
    db, monkeypatch, node
):
    """An answer from before the delete that comes in late."""
    thread, identity = await _session(db)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    controller = ControllerFake(identity)
    controller.connect(db)
    await controller.query_status(str(thread), entity_type="thread")
    controller.vmi_present = False

    async def delete():
        return await controller.release_vm_captured(
            str(thread),
            await controller.capture_vm_teardown_identity(
                str(thread), entity_type="thread"
            ),
            entity_type="thread",
            purge_disk=True,
            stop_without_guest=True,
            capture_snapshot=False,
        )

    for _ in range(2):
        assert await delete() == VMTeardownResult("retry_pending", False)
    waiting = (await _thread_vm(db, thread))["stop_without_guest"]
    assert waiting["gone_at"] is not None
    # A poll that shows no machine is asked about no node: the wait goes on.
    await controller.query_status(str(thread), entity_type="thread")
    assert (await _thread_vm(db, thread))["stop_without_guest"] == waiting

    writes = []
    write = controller._set_context_if_generation

    async def remembered(*args, **kwargs):
        writes.append(set(args[3]) & {"last_launcher", "stop_without_guest"})
        return await write(*args, **kwargs)

    monkeypatch.setattr(controller, "_set_context_if_generation", remembered)
    controller.vm_present = controller.vmi_present = True
    controller.vmi_uid = str(uuid4())
    controller.started = "2026-12-23T11:00:00Z"
    if node == "another":
        controller.node = NODE_B
    await controller.query_status(str(thread), entity_type="thread")
    # In one write: nobody may see the new node with the old wait.
    assert {"last_launcher", "stop_without_guest"} in writes
    marker = (await _thread_vm(db, thread))["stop_without_guest"]
    assert (marker["node"], marker["gone_at"]) == (controller.node, None)

    controller.vm_present = controller.vmi_present = False
    await _session_time_passes(db, thread, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await delete() == VMTeardownResult("retry_pending", False)
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present


# --- a person's Delete of a Job ---------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["outlives", "owned", "switch_off"])
@pytest.mark.parametrize("machine", ["off", "unreachable"])
async def test_the_background_finishes_what_a_person_deleted(
    db, monkeypatch, disk, machine
):
    """One click. Everything until the disk is gone comes from the background."""
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    controller.vmi_present = machine == "unreachable"
    controller.owns_disk = disk == "owned"
    if disk == "switch_off":
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")
    await _set_status(db, owner, "completed")
    control, delete = await _job_delete(db, controller, owner)
    the_row_may_go(db, monkeypatch)
    proven = []
    controller.before_delete = lambda: _remember_receipt(db, owner, identity, proven)

    with pytest.raises(HTTPException) as refused:
        await delete()
    assert refused.value.status_code == 503
    assert refused.value.detail["code"] == "vm_stop_unproven"
    # A machine that is still there has 180 s and its launcher 30 s to end.
    minutes = "about 6 minutes" if machine == "off" else "about 10 minutes"
    assert minutes in refused.value.detail["message"]
    # A person gave the files up: a disk that the VM owns goes with it.
    at_once = disk != "outlives"
    assert controller.deletes == [{"purge_disk": at_once}]

    for _ in range(3):
        assert await control.reconcile_terminal_vm_cleanups(limit=50) == 0
    assert controller.disk_present is not at_once
    assert not await _receipt(db, owner, identity)
    assert (await _marker(db, owner))["gone_at"] is not None
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S - 100)
    with pytest.raises(HTTPException) as refused:
        await delete()
    assert "2 minutes" in refused.value.detail["message"]
    await _time_passes(db, owner, 100)
    assert await control.reconcile_terminal_vm_cleanups(limit=50) == 1

    assert not controller.disk_present and await _receipt(db, owner, identity)
    assert controller.deletes[1:] == [{"purge_disk": True}] * (not at_once)
    assert proven == [False] + [True] * (not at_once)
    assert (await delete())["status"] == "deleted"


@pytest.mark.asyncio
async def test_the_background_stops_a_vm_that_came_back_after_the_click(
    db, monkeypatch
):
    """KubeVirt refused the first delete, and only the background is left."""
    owner, _route, _identity, controller, _manager, _reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.accepts = False
    await _set_status(db, owner, "completed")
    control, delete = await _job_delete(db, controller, owner)
    the_row_may_go(db, monkeypatch)
    with pytest.raises(HTTPException):
        await delete()
    assert controller.deletes == []

    controller.accepts = True
    await control.reconcile_terminal_vm_cleanups(limit=50)
    assert controller.deletes == [{"purge_disk": False}]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "case", ["alive", "alive_seen", "other_cleanup", "keep", "no_cleanup"]
)
async def test_the_mark_of_a_persons_delete_ends_with_it(db, monkeypatch, case):
    """It is for this clean-up of this Job, and only while the Job is ended."""
    owner, _route, _identity, controller, _manager, _reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.accepts = False
    await _set_status(db, owner, "completed")
    _control, delete = await _job_delete(db, controller, owner)
    the_row_may_go(db, monkeypatch)
    with pytest.raises(HTTPException):
        await delete()
    marker = await _marker(db, owner)
    admission = await db.fetchval(
        "SELECT id::text FROM vm_workspace_cleanup_admissions "
        "WHERE owner_id=$1 AND source='job_terminal_vm_release'",
        owner,
    )
    assert marker["deleted_by_person"] == admission
    controller.accepts = True
    how = {"purge_disk": True, "parent_cleanup": {"admission_id": admission}}
    if case.startswith("alive"):
        await _set_status(db, owner, "processing")
        if case == "alive_seen":
            await _release(controller, owner, purge_disk=True)
            assert "deleted_by_person" not in await _marker(db, owner)
            await _set_status(db, owner, "completed")
    elif case == "other_cleanup":
        how["parent_cleanup"] = {"admission_id": str(uuid4())}
    elif case == "no_cleanup":
        del how["parent_cleanup"]
    else:
        # Nor may another clean-up that keeps the disk of a VM that owns it.
        controller.owns_disk, controller.vmi_present = True, False
        how = {"purge_disk": False, "parent_cleanup": {"admission_id": str(uuid4())}}

    outcome = await _release(controller, owner, **how)

    assert outcome == VMTeardownResult("process_zero_unproven", False)
    assert controller.deletes == [] and controller.disk_present


@pytest.mark.asyncio
async def test_a_person_is_told_when_the_delete_needs_help(db, monkeypatch):
    owner, _route, _identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch, seen=False
    )
    await _set_status(db, owner, "completed")
    _control, delete = await _job_delete(db, controller, owner)
    the_row_may_go(db, monkeypatch)

    for _ in range(2):
        with pytest.raises(HTTPException) as refused:
            await delete()
        assert refused.value.status_code == 409
        assert refused.value.detail["code"] == "vm_stop_needs_help"
        assert f"virtctl start agent-vm-{owner}" in refused.value.detail["message"]
    assert controller.deletes == []


@pytest.mark.asyncio
async def test_a_switched_off_vm_without_a_note_waits_for_a_person(
    db, monkeypatch, caplog
):
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch, seen=False
    )

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await reconciler.tick()
            assert await manager.settle_open_deletes() == 0

    assert controller.deletes == []
    named = _warnings(caplog, f"virtctl start agent-vm-{owner}")
    assert len(named) == 1
    assert not await _receipt(db, owner, identity)

    # What the message says helps: its node is known then.
    controller.vmi_present = True
    await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}]
    assert (await _marker(db, owner))["node"] == controller.node


@pytest.mark.asyncio
async def test_a_marker_from_before_the_note_still_names_the_node(db, monkeypatch):
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    controller.accepts = False
    await reconciler.tick()
    assert (await _marker(db, owner))["node"] == controller.node
    await _set_vm(db, owner, last_launcher=None)
    controller.accepts, controller.vmi_present = True, False

    assert await manager.settle_open_deletes() == 0
    assert controller.deletes == [{"purge_disk": False}]
    assert await manager.settle_open_deletes() == 0
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await manager.settle_open_deletes() == 1
    assert await _receipt(db, owner, identity)


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["template", "switched_off"])
async def test_only_a_persons_delete_takes_a_disk_the_vm_owns(
    db, monkeypatch, caplog, why
):
    owner, _route, identity, controller, _manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    if why == "template":
        controller.owns_disk = True
    else:
        monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")
    await _set_status(db, owner, "completed")
    proven = []
    controller.before_delete = lambda: _remember_receipt(db, owner, identity, proven)

    with caplog.at_level(logging.WARNING):
        for purge_disk in (False, True):
            for _ in range(2):
                outcome = await _release(controller, owner, purge_disk=purge_disk)
                assert outcome.deleted is False
    assert controller.deletes == [] and await _marker(db, owner) is None
    assert len(_warnings(caplog, "its disk may go with it")) == 1

    for _ in range(3):
        outcome = await _release(
            controller, owner, purge_disk=True, stop_without_guest=True
        )
        assert outcome == VMTeardownResult("retry_pending", False)
        assert not await _receipt(db, owner, identity)
        assert (await _vm(db, owner))["status"] != "deleted"
    assert controller.deletes == [{"purge_disk": True}] and proven == [False]

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    outcome = await _release(
        controller, owner, purge_disk=True, stop_without_guest=True
    )
    assert outcome == VMTeardownResult("completed", True)
    assert controller.deletes == [{"purge_disk": True}]
    assert await _receipt(db, owner, identity)
    assert (await _vm(db, owner))["status"] == "deleted"


# --- a person's Delete always comes to an end -------------------------------


async def _clicked(db, monkeypatch, *, seen=True, owns_disk=False, **vm):
    """An ended Job whose VM does not answer, and what a click on Delete says."""
    found = await _unreachable(db, monkeypatch, **vm)
    owner, controller = found[0], found[3]
    if seen:
        await controller.query_status(str(owner))
    controller.owns_disk = owns_disk
    await _set_status(db, owner, "completed")
    control, delete = await _job_delete(db, controller, owner)
    the_row_may_go(db, monkeypatch)

    async def click():
        try:
            return (await delete())["status"], None, ""
        except HTTPException as exc:
            told = exc.detail if isinstance(exc.detail, dict) else {"message": ""}
            return exc.status_code, told.get("code"), told["message"]

    return (*found, control, click)


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
@pytest.mark.parametrize("machine", ["there", "gone"])
async def test_a_delete_promises_no_minutes_for_a_lost_node(
    db, monkeypatch, caplog, owns_disk, machine
):
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        control,
        click,
    ) = await _clicked(
        db,
        monkeypatch,
        owns_disk=owns_disk,
        terminating=100 if machine == "there" else 0,
    )
    controller.lost = {"node-a"}

    status, code, said = await click()
    assert (status, code) == (503, "vm_stop_unproven") and "minutes" in said
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await control.reconcile_terminal_vm_cleanups(limit=50)
            status, code, said = await click()
            assert (status, code) == (409, "vm_stop_needs_help")
            assert "its node node-a does not confirm it" in said
            assert "kubectl delete node node-a" in said and "minutes to" not in said
    assert len(_warnings(caplog, "its node node-a does not confirm")) == 1
    assert not await _receipt(db, owner, identity)

    # The node is back: the ordinary proof, with true minutes.
    controller.lost, controller.terminating = set(), 0
    status, code, said = await click()
    assert (status, code) == (503, "vm_stop_unproven") and "about 6 minutes" in said
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    # Its contact broke off in between: the wait is as long as it is back.
    controller.ready_for_s = 60
    assert "about 5 minutes" in (await click())[2]
    controller.ready_for_s = STOP_WITHOUT_GUEST_SETTLE_S
    assert (await click())[0] == "deleted"
    assert await _receipt(db, owner, identity) and not controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("machine", ["there", "gone"])
async def test_a_delete_with_a_node_that_cannot_be_read(db, monkeypatch, machine):
    """Only when the machine is gone the node is what is missing."""
    owner, *_, controller, _manager, _reconciler, _control, click = await _clicked(
        db, monkeypatch, terminating=100 if machine == "there" else 0
    )
    controller.unread = {"node-a"}
    await click()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    if machine == "gone":
        # Nobody is told to remove a node that may be there.
        status, code, said = await click()
        assert (status, code) == (503, "vm_stop_unproven")
        assert "whether its node node-a is still there" in said
        assert "kubectl" not in said
        # It can be read again. The wait counts from there.
        controller.unread = set()
        assert "about 6 minutes" in (await click())[2]
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
        assert (await click())[0] == "deleted"
        return
    assert await click() == (503, None, "")
    # Nor is anybody told to remove a node that answers.
    controller.unread = set()
    assert await click() == (503, None, "")


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
@pytest.mark.parametrize("how", ["not_found", "another_uid"])
async def test_a_node_an_operator_removed_ends_a_persons_delete(
    db, monkeypatch, how, owns_disk
):
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        control,
        click,
    ) = await _clicked(db, monkeypatch, owns_disk=owns_disk)
    controller.lost = {"node-a"}
    await click()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert (await click())[1] == "vm_stop_needs_help"

    async def background():
        return await control.reconcile_terminal_vm_cleanups(limit=50)

    here = controller.node
    if how == "not_found":
        controller.removed = {"node-a"}
    else:
        controller.node = {"name": "node-a", "uid": str(uuid4())}
    status, code, said = await click()
    assert (status, code) == (503, "vm_stop_unproven") and "about 6 minutes" in said
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S - 10)
    assert await background() == 0 and not await _receipt(db, owner, identity)

    # An answer that cannot say it, or says otherwise: the wait starts again.
    for otherwise in ("unread", "there"):
        controller.unread = {"node-a"} if otherwise == "unread" else set()
        removed, other = controller.removed, controller.node
        if otherwise == "there":
            controller.removed, controller.node = set(), here
        assert await background() == 0
        assert "removed_at" not in await _marker(db, owner)
        controller.unread, controller.removed, controller.node = set(), removed, other
        assert await background() == 0
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S - 10)
        assert await background() == 0 and not await _receipt(db, owner, identity)

    await _time_passes(db, owner, 10)
    assert await background() == 1
    assert await _receipt(db, owner, identity) and not controller.disk_present
    assert (await click())[0] == "deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize("machine", ["vmi", "launcher"])
async def test_a_removed_node_proves_nothing_while_the_machine_is_listed(
    db, monkeypatch, machine
):
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        control,
        click,
    ) = await _clicked(db, monkeypatch, terminating=1000 if machine == "vmi" else 0)
    if machine == "launcher":
        controller.leftover = controller.node
    controller.removed = {"node-a"}
    for _ in range(2):
        await click()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    assert await control.reconcile_terminal_vm_cleanups(limit=50) == 0
    assert (await click())[:2] == (503, None)
    assert not await _receipt(db, owner, identity) and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["reaper", "background"])
async def test_a_removed_node_proves_nothing_without_a_person(db, monkeypatch, who):
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch
    )
    if who == "background":
        await _set_status(db, owner, "completed")

    async def tries():
        if who == "reaper":
            await reconciler.tick()
            return await manager.settle_open_deletes()
        return (await _release(controller, owner, purge_disk=True)).deleted

    await tries()
    controller.removed = {"node-a"}
    for _ in range(3):
        assert not await tries()
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert controller.deletes == [{"purge_disk": False}]
    assert not await _receipt(db, owner, identity) and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["outlives", "went"])
async def test_a_vm_object_deleted_by_hand_is_proven_from_the_note(
    db, monkeypatch, disk
):
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        control,
        click,
    ) = await _clicked(db, monkeypatch, owns_disk=disk == "went")
    controller.vm_present = False
    controller.disk_present = disk == "outlives"

    status, code, said = await click()
    assert (status, code) == (503, "vm_stop_unproven") and "about 6 minutes" in said
    assert (await _marker(db, owner))["node"] == controller.node
    for _ in range(2):
        assert await control.reconcile_terminal_vm_cleanups(limit=50) == 0
    assert controller.deletes == [] and not await _receipt(db, owner, identity)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await control.reconcile_terminal_vm_cleanups(limit=50) == 1

    assert await _receipt(db, owner, identity) and not controller.disk_present
    assert controller.deletes == [{"purge_disk": True}] * (disk == "outlives")
    assert (await click())[0] == "deleted"


@pytest.mark.asyncio
async def test_the_reaper_keeps_the_disk_of_a_vm_deleted_by_hand(db, monkeypatch):
    owner, _route, identity, controller, manager, _reconciler = await _switched_off(
        db, monkeypatch
    )
    controller.vm_present = False
    for _ in range(3):
        outcome = await _release(controller, owner, purge_disk=False)
        assert outcome == VMTeardownResult("retry_pending", False)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    outcome = await _release(controller, owner, purge_disk=False)

    assert outcome == VMTeardownResult("completed", True)
    assert await _receipt(db, owner, identity)
    assert controller.deletes == [] and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["outlives", "went"])
async def test_a_vm_that_is_gone_and_whose_node_nobody_knows_needs_an_operator(
    db, monkeypatch, caplog, disk
):
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        control,
        click,
    ) = await _clicked(db, monkeypatch, seen=False)
    controller.vm_present = False
    controller.disk_present = disk == "outlives"

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            status, code, said = await click()
            assert (status, code) == (409, "vm_stop_needs_help")
            assert "not known on which node" in said and "virtctl" not in said
            await control.reconcile_terminal_vm_cleanups(limit=50)
    assert len(_warnings(caplog, "not known on which node it last ran")) == 1
    assert await _marker(db, owner) is None and controller.deletes == []
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_a_switched_off_vm_that_owns_its_disk_is_started_once(db, monkeypatch):
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        control,
        click,
    ) = await _clicked(db, monkeypatch, seen=False, owns_disk=True)
    controller.vmi_present = False
    for _ in range(3):
        status, code, said = await click()
        assert (status, code) == (409, "vm_stop_needs_help")
        assert f"virtctl start agent-vm-{owner}" in said
        assert "its disk is deleted" in said
    assert controller.deletes == [] and controller.disk_present

    # As the answer says: the VM answers, and nobody clicks again.
    controller.vmi_present = True
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=True),
    )
    assert await control.reconcile_terminal_vm_cleanups(limit=50) == 1
    assert controller.deletes == [{"purge_disk": True}]
    assert await _receipt(db, owner, identity)
    assert (await click())[0] == "deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
async def test_a_new_machine_whose_node_is_not_named_needs_a_start_again(
    db, monkeypatch, owns_disk
):
    """The marker names the first node, the note says that there was another."""
    owner, *_, controller, _manager, _reconciler, _control, click = await _clicked(
        db, monkeypatch, owns_disk=owns_disk
    )
    controller.accepts = False
    await click()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    # Started again, and nobody saw on which node before it was off again.
    controller.vmi_uid, controller.started = str(uuid4()), "2026-12-23T12:00:00Z"
    here, controller.node = controller.node, None
    await click()
    controller.node, controller.vmi_present = here, False

    for _ in range(2):
        status, code, said = await click()
        assert (status, code) == (409, "vm_stop_needs_help")
        assert f"virtctl start agent-vm-{owner}" in said


async def _open_clean_ups(db, owner):
    return await db.fetch(
        "SELECT id,source FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
        "AND parent_admission_id IS NULL AND completed_at IS NULL",
        owner,
    )


async def _reaper_began(db, monkeypatch, *, seen=True, **vm):
    """The reaper gave the VM up while the Job waited. Then the Job failed."""
    owner, _route, identity, controller, manager, reconciler = await _unreachable(
        db, monkeypatch
    )
    if seen:
        await controller.query_status(str(owner))
    for name, value in vm.items():
        setattr(controller, name, value)
    await reconciler.tick()
    assert await _admissions(db, owner) == [("lifecycle_vm_delete", None)]
    await _set_status(db, owner, "failed")
    _control, delete = await _job_delete(db, controller, owner)
    the_row_may_go(db, monkeypatch)

    async def click():
        try:
            return (await delete())["status"], ""
        except HTTPException as exc:
            told = exc.detail if isinstance(exc.detail, dict) else {}
            return told.get("code"), told.get("message", exc.detail)

    return owner, identity, controller, manager, click


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["outlives", "owned"])
@pytest.mark.parametrize("node", ["fine", "removed"])
async def test_a_delete_goes_on_where_the_reaper_began(db, monkeypatch, node, disk):
    """The reaper would keep the disk. The person's own clean-up takes over."""
    owner, identity, controller, manager, click = await _reaper_began(
        db, monkeypatch, owns_disk=disk == "owned"
    )
    # The reaper sends nothing when the disk would go with the VM.
    assert controller.deletes == [{"purge_disk": False}] * (disk == "outlives")
    if node == "removed":
        controller.lost = {"node-a"}

    code, said = await click()
    assert code == "vm_stop_unproven" and "minutes to finish" in said
    [open_one] = await _open_clean_ups(db, owner)
    assert open_one["source"] == "job_terminal_vm_release"
    if node == "removed":
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
        code, said = await click()
        assert code == "vm_stop_needs_help" and "kubectl delete node node-a" in said
        controller.removed = {"node-a"}
    assert "about 6 minutes" in (await click())[1]
    assert await manager.settle_open_deletes() == 0
    assert not await _receipt(db, owner, identity)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    assert (await click())[0] == "deleted"
    assert await _receipt(db, owner, identity) and not controller.disk_present
    assert await _open_clean_ups(db, owner) == []


@pytest.mark.asyncio
@pytest.mark.parametrize("vm", ["off", "gone"])
async def test_a_delete_after_the_reaper_began_says_who_must_help(db, monkeypatch, vm):
    owner, _identity, controller, manager, click = await _reaper_began(
        db, monkeypatch, seen=False, vmi_present=False
    )
    controller.vm_present = vm == "off"

    for _ in range(3):
        code, said = await click()
        assert code == "vm_stop_needs_help"
        assert (f"virtctl start agent-vm-{owner}" in said) is (vm == "off")
        assert await manager.settle_open_deletes() == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("bound", ["child", "another_vm", "alive"])
async def test_a_begun_clean_up_is_not_always_taken_back(db, monkeypatch, bound):
    owner, identity, controller, _manager, _click = await _reaper_began(db, monkeypatch)
    store = VMWorkspaceRecoveryStore(db)
    captured = await controller.capture_vm_teardown_identity(str(owner))
    [(admission, source)] = await _open_clean_ups(db, owner)
    if bound == "child":
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions "
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,"
            "parent_admission_id) VALUES(gen_random_uuid(),'job',$1,$2::uuid,"
            "'controller_rootdisk_delete',gen_random_uuid(),'sha256:child',$3)",
            owner,
            identity["pvc_uid"],
            admission,
        )
    elif bound == "another_vm":
        captured = dataclasses.replace(captured, vm_uid=str(uuid4()))
    else:
        await _set_status(db, owner, "processing")

    assert not await store.take_back_job_vm_cleanup(str(owner), captured)

    assert await _open_clean_ups(db, owner) == [(admission, source)]


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
async def test_a_named_disk_outlives_the_job_that_a_person_deletes(
    db, monkeypatch, owns_disk
):
    """The next Job uses it, so a node that was removed proves nothing for it."""
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        _control,
        click,
    ) = await _clicked(db, monkeypatch, owns_disk=owns_disk)
    named = {
        "uid": str(uuid4()),
        "generation": 1,
        "pvc_uid": identity["pvc_uid"],
        "owner_id": str(owner),
        "owner_kind": "job",
    }
    ask = controller._query_http

    async def answer(*args, **kwargs):
        return {**await ask(*args, **kwargs), "retained_storage_probe": named}

    monkeypatch.setattr(controller, "_query_http", answer)
    monkeypatch.setattr(controller, "_storage_context", AsyncMock(return_value=named))
    monkeypatch.setattr(controller, "_record_retained_detach", AsyncMock())
    controller.removed = {"node-a"}

    for _ in range(3):
        code, _kind, said = await click()
        if await _marker(db, owner):
            await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    # Nor would it help to remove the node.
    if not owns_disk:
        assert code == 409 and said.endswith("again when the node is back.")
    assert {"purge_disk": True} not in controller.deletes
    assert not await _receipt(db, owner, identity) and controller.disk_present


@pytest.mark.asyncio
async def test_a_job_whose_delete_counted_a_removed_node_does_not_go_on(
    db, monkeypatch
):
    """Its VM may still write to the disk there. Here the purge did not get through."""
    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        _control,
        click,
    ) = await _clicked(db, monkeypatch)
    await click()
    controller.removed = {"node-a"}
    await click()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    controller.accepts = False
    assert (await click())[0] == 503
    assert await _receipt(db, owner, identity) and controller.disk_present
    before = await _vm(db, owner)

    assert not await db.shed_workspace_context(str(owner), "vm")
    assert not await db.queue_job_for_resume(str(owner), {})

    assert await _vm(db, owner) == before
    controller.accepts = True
    assert (await click())[0] == "deleted"
    assert not controller.disk_present


@pytest.mark.asyncio
async def test_a_job_does_not_go_on_while_its_delete_is_open(db, monkeypatch):
    """Only the record of its VM can finish that, and a Resume would drop it."""
    owner, *_, controller, _manager, _reconciler, _control, click = await _clicked(
        db, monkeypatch
    )
    controller.accepts = False
    await click()
    before = await _vm(db, owner)
    assert before["stop_without_guest"]["deleted_by_person"]

    assert not await db.shed_workspace_context(str(owner), "vm")
    assert not await db.queue_job_for_resume(str(owner), {"note": "goes on"})

    assert await _vm(db, owner) == before
    assert (await db.get_job(str(owner)))["status"] == "completed"


@pytest.mark.asyncio
async def test_a_job_that_goes_on_loses_the_mark_of_a_delete(db, monkeypatch):
    """In the write of the Resume itself: nothing has to look at the VM first. That
    clean-up is not open any more, and something else kept the Job."""
    owner, *_ = await _unreachable(db, monkeypatch)
    await _set_status(db, owner, "completed")
    marker = {"sent_at": 1.0, "deleted_by_person": str(uuid4())}
    await _set_vm(db, owner, deleted_by_person="none", stop_without_guest=marker)

    assert await db.queue_job_for_resume(str(owner), {"note": "goes on"})

    vm = await _vm(db, owner)
    assert vm["stop_without_guest"] == {"sent_at": 1.0}
    assert "deleted_by_person" not in vm
    context = (await db.get_job(str(owner)))["context"]
    context = json.loads(context) if isinstance(context, str) else context
    assert context["note"] == "goes on"


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
async def test_a_resume_by_a_person_is_refused_after_a_refused_delete(
    db, monkeypatch, tmp_path, owns_disk
):
    """Its VM may still run, and only the VM's record can finish the Delete.

    So the Job stays as it is, and the person is told what to do.
    """
    from orchestrator.services import job_workspace_runtime
    from tests.test_job_control_operations import _operations

    (
        owner,
        _route,
        identity,
        controller,
        _manager,
        _reconciler,
        _control,
        click,
    ) = await _clicked(db, monkeypatch, owns_disk=owns_disk)
    await _set_status(db, owner, "failed")
    await db.execute(
        "UPDATE jobs SET config_override=COALESCE(config_override,'{}'::jsonb)"
        '||\'{"workspace":{"backend":"vm"}}\'::jsonb WHERE id=$1',
        owner,
    )
    assert (await click())[1] == "vm_stop_unproven"
    before = await _vm(db, owner)
    operations = _operations(tmp_path, store=db)
    runtime = SimpleNamespace(vm_mode=lambda: "same-cluster")
    operations.dependencies.resume_missing_workspace.side_effect = lambda job: (
        job_workspace_runtime.resume_missing_workspace(job, dependencies=runtime)
    )
    operations.dependencies.get_vm_context.side_effect = (
        vm_provisioner_module._extract_vm_context
    )
    job = {**await db.get_job(str(owner)), "execution_harness_adapter": None}

    with pytest.raises(HTTPException) as refused:
        await operations.resume_job_internal(str(owner), user=None, job=job)

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "job_disk_being_deleted"
    assert await _vm(db, owner) == before
    assert (await db.get_job(str(owner)))["status"] == "failed"
    await click()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert (await click())[0] == "deleted"
    assert await _receipt(db, owner, identity) and not controller.disk_present


@pytest.mark.asyncio
async def test_the_wait_of_a_delete_is_one_warning_and_no_traceback(
    db, monkeypatch, caplog
):
    owner, *_, controller, _manager, _reconciler, control, click = await _clicked(
        db, monkeypatch
    )
    await click()
    caplog.clear()

    def said():
        found = [r for r in caplog.records if "stop is not proven yet" in r.message]
        assert all(str(owner) in r.message and not r.exc_info for r in found)
        return [r.levelname for r in found]

    with caplog.at_level(logging.INFO):
        for _ in range(3):
            assert await control.reconcile_terminal_vm_cleanups(limit=50) == 0
    assert said() == ["WARNING", "INFO", "INFO"]
    assert not [r for r in caplog.records if r.levelno >= logging.ERROR]

    # Anything else is an error, as before.
    monkeypatch.setattr(
        controller, "release_vm_captured", AsyncMock(side_effect=OSError)
    )
    assert await control.reconcile_terminal_vm_cleanups(limit=50) == 0
    assert [r for r in caplog.records if r.levelno == logging.ERROR and r.exc_info]


# --- a machine that failed before it ran ------------------------------------


async def _booting(db, monkeypatch):
    """A Job whose VM is being started. No guest has answered yet."""
    found = await _unreachable(db, monkeypatch)
    owner, controller = found[0], found[3]
    await _set_status(db, owner, "created")
    await _set_vm(
        db,
        owner,
        status="provisioning",
        ssh_host=None,
        ssh_port=None,
        provisioning=None,
    )
    controller.running = False
    return found


@pytest.mark.asyncio
@pytest.mark.parametrize("machine", ["removed", "stuck"])
async def test_a_machine_that_failed_before_it_ran_is_recycled(
    db, monkeypatch, machine
):
    """``stuck``: its launcher has a node, but the image is not found there."""
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    await controller.query_status(str(owner))
    assert (await _note(db, owner))["node"] == controller.node
    controller.vmi_present = machine == "stuck"

    assert await _dispatch(db, controller, owner, 1000.0) == "retry_pending"
    assert controller.deletes == [{"purge_disk": False}]
    assert await _dispatch(db, controller, owner, 2000.0) == "retry_pending"
    assert not await _receipt(db, owner, identity)

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await _dispatch(db, controller, owner, 3000.0) == "completed"
    assert await _receipt(db, owner, identity)
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present


@pytest.mark.asyncio
async def test_a_machine_that_failed_before_it_ran_can_be_purged(db, monkeypatch):
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    await controller.query_status(str(owner))
    controller.vmi_present = False
    await _set_status(db, owner, "cancelled")

    for _ in range(2):
        outcome = await _release(controller, owner, purge_disk=True)
        assert outcome == VMTeardownResult("retry_pending", False)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    outcome = await _release(controller, owner, purge_disk=True)

    assert outcome == VMTeardownResult("completed", True)
    assert controller.deletes == [{"purge_disk": False}, {"purge_disk": True}]


@pytest.mark.asyncio
@pytest.mark.parametrize("purge_disk", [False, True])
@pytest.mark.parametrize("seen", [False, True])
@pytest.mark.parametrize("machine", ["none", "unscheduled"])
async def test_a_vm_that_never_got_a_node_is_freed_at_once(
    db, monkeypatch, machine, seen, purge_disk
):
    """No machine was ever made, or its launcher never got a node."""
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    if machine == "none":
        controller.vmi_present = controller.ran_before = False
    else:
        controller.unscheduled = True
    if seen:
        await controller.query_status(str(owner))
        if machine == "unscheduled":
            phases = {"identity": {"vmi_uid": controller.vmi_uid}}
            await _set_vm(db, owner, provisioning=phases)

    outcome = await _release(controller, owner, purge_disk=purge_disk)

    assert outcome == VMTeardownResult("completed", True)
    assert await _receipt(db, owner, identity)
    assert controller.deletes == [{"purge_disk": purge_disk}]
    assert await _marker(db, owner) is None


@pytest.mark.asyncio
async def test_a_second_machine_without_a_node_does_not_hide_the_first(db, monkeypatch):
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    await controller.query_status(str(owner))
    controller.vmi_uid, controller.unscheduled = str(uuid4()), True

    for _ in range(2):
        outcome = await _release(controller, owner, purge_disk=False)
        assert outcome.deleted is False
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
@pytest.mark.parametrize("change", ["machine", "ran_before", "node"])
async def test_a_machine_that_starts_during_the_check_is_seen(db, monkeypatch, change):
    """The second look asks "never started" again."""
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    if change == "node":
        controller.unscheduled = True
    else:
        controller.vmi_present = controller.ran_before = False
    claim = db.claim_managed_repository_workspace_retirement

    async def then_starts(*args, **kwargs):
        controller.unscheduled = False
        controller.ran_before = True
        controller.vmi_present = change != "ran_before"
        return await claim(*args, **kwargs)

    monkeypatch.setattr(
        db, "claim_managed_repository_workspace_retirement", then_starts
    )

    outcome = await _release(controller, owner, purge_disk=False)

    assert outcome == VMTeardownResult("process_zero_unproven", False)
    assert controller.deletes == []
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_a_controller_that_does_not_say_whether_it_ran_proves_nothing(
    db, monkeypatch
):
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    controller.vmi_present = controller.ran_before = False
    controller.hides = {"ran_before"}

    outcome = await _release(controller, owner, purge_disk=False)

    assert outcome.deleted is False
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_a_wait_that_could_not_be_reset_proves_nothing(db, monkeypatch):
    owner, _route, identity, controller, manager, reconciler = await _switched_off(
        db, monkeypatch
    )
    await reconciler.tick()
    assert await manager.settle_open_deletes() == 0
    controller.vm_present = True
    controller.deletes.clear()
    monkeypatch.setattr(
        controller, "_set_context_if_generation", AsyncMock(return_value=False)
    )

    outcome = await _release(controller, owner, purge_disk=False)

    assert outcome == VMTeardownResult("process_zero_unproven", False)
    assert controller.deletes == []
    assert not await _receipt(db, owner, identity)


@pytest.mark.asyncio
async def test_a_machine_that_could_not_be_noted_proves_nothing(db, monkeypatch):
    """Its launcher is without a node, so it would be freed at once."""
    owner, _route, identity, controller, _manager, _reconciler = await _booting(
        db, monkeypatch
    )
    controller.unscheduled = True
    monkeypatch.setattr(
        controller, "_set_context_if_generation", AsyncMock(return_value=False)
    )

    outcome = await _release(controller, owner, purge_disk=False)

    assert outcome == VMTeardownResult("process_zero_unproven", False)
    assert not await _receipt(db, owner, identity)


def test_the_wait_covers_a_longer_shutdown_of_the_vm():
    settle = vm_provisioner_module._outside_stop_settle_s
    assert STOP_WITHOUT_GUEST_SETTLE_S >= 180 + 30
    for shutdown_s in (None, 30, 180):
        assert settle({"shutdown_s": shutdown_s}) == STOP_WITHOUT_GUEST_SETTLE_S
    assert settle({"shutdown_s": 600}) == STOP_WITHOUT_GUEST_SETTLE_S + 420


def test_the_fake_controller_keeps_the_real_signature():
    """A renamed argument must break this file, not pass through ``**kwargs``."""
    import inspect

    real = inspect.signature(VMProvisioner._delete_http).parameters
    fake = inspect.signature(ControllerFake._delete_http).parameters
    assert {name for name in fake if name != "_kwargs"} <= set(real)
