"""The disk of an ended VM Job goes only after its files were saved.

On real PostgreSQL with the real recovery store, manager, reconciler and release
path. The VM controller, SSH and the snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import ast
import json
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from functools import partial
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.services import job_vm_final_save, thread_retirement
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.dispatch_guards import (
    VM_PROVISION,
    VM_RECYCLE,
    vm_provisioning_decision,
)
from orchestrator.services.lifecycle import (
    InstanceLifecycleReconciler,
    VMInstanceManager,
)
from orchestrator.services.vm_provisioner import (
    STOP_WITHOUT_GUEST_SETTLE_S,
    VMProvisioner,
    VMTeardownResult,
    job_vm_save_is_final,
)
from orchestrator.services.vm_provisioning_cleanup import handle_provisioning_wait
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
    vm_cleanup_kwargs,
)
from shared.vm_provisioning_phases import observe_provisioning
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from tests import test_vm_resource_job_runtime_real_postgres as charged_vm
from tests._vm_delete_audit import only_its_own_disk_went
from tests.test_vm_job_retained_late_purge_real_postgres import _controller_scope
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    COMMANDS,
    ControllerFake,
    _admit,
    _claim_runs_out,
    _marker,
    _release,
    _reply,
    _resume_ended,
    _run_again,
    _set_status,
    _set_vm,
    _time_passes,
    _vm,
    _waiting_job,
    _warnings,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from tests.test_vm_provisioning_phases import running

charged_db = charged_vm.db
runtime_schema = charged_vm.runtime_schema
whole_schema = charged_vm.whole_schema
_db_fixture = charged_vm._db_fixture
_base_db = charged_vm._base_db

SRC = Path(__file__).resolve().parents[1] / "src/orchestrator"


class Store:
    """The snapshot store: it writes the record of a save as the real one does.

    ``works`` is what a save answers. ``strict=False``: only the strict one
    fails, an error: it raises that. ``during`` runs while a save runs, ``after``
    when it has written its record. ``strict_of`` names the Jobs of the strict
    saves. ``stored`` is what it says when it is asked for the archive of a save,
    an error: it raises that. ``kept`` are the disks whose archive has a copy that
    stays, and how many saves there were then. ``keeps=False``: it makes none.
    """

    is_available = True
    needs_reprobe = False

    def __init__(self, db):
        self.db = db
        self.works = True
        self.strict = True
        self.during = None
        self.after = None
        self.saves: list[str] = []
        self.strict_of: list[str] = []
        self.stored = True
        self.keeps = True
        self.kept: list[tuple[str, int]] = []

    async def keep_archive_of_volume(self, _job_id, pvc_uid, *, checksum_sha256):
        assert checksum_sha256 == "of the archive"
        if self.keeps:
            self.kept.append((pvc_uid, len(self.saves)))
        return self.keeps

    async def snapshot_is_stored(self, _owner_id, *, size):
        assert size == 4096
        if isinstance(self.stored, Exception):
            raise self.stored
        return self.stored

    async def capture_vm_snapshot(self, **kwargs):
        kind = "strict" if kwargs.get("strict_terminal") else "ordinary"
        assert await kwargs["capture_authority"]()
        self.saves.append(kind)
        if kind == "strict":
            self.strict_of.append(kwargs["job_id"])
        if self.during is not None:
            await self.during()
        if kind == "strict" and isinstance(self.strict, Exception):
            raise self.strict
        if not self.works or (kind == "strict" and not self.strict):
            return False
        if not await kwargs["capture_authority"]():
            return False
        await self.db.merge_snapshot_context(
            kwargs["job_id"],
            {
                "status": "available",
                "source_type": "vm",
                "phase_number": None,
                "size_compressed_bytes": 4096,
                "checksum_sha256": "of the archive",
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        if self.after is not None:
            await self.after()
        return True


def _start(db, controller, *, commands=False, reachable=True):
    """A manager as a freshly started orchestrator has it."""
    store = Store(db)
    controller.connect(db, store)
    manager = VMInstanceManager(
        controller,
        None,
        store,
        db,
        completion_commands_enabled=commands,
        completion_router=AsyncMock() if commands else None,
    )
    manager._tcp_probe = AsyncMock(return_value=reachable)
    manager._reach_ttl_s = 0.0
    return manager, InstanceLifecycleReconciler([manager]), store


async def _ended_job(db, status="completed", **controller):
    """An ended Job whose VM ran without a charge."""
    owner, _route, identity = await _waiting_job(db)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        for table in ("vm_creation_retries", "vm_job_creation_owners"):
            await conn.execute(f"DELETE FROM {table} WHERE job_id=$1", owner)
        await conn.execute(
            "UPDATE jobs SET context=context #- '{vm,creation_request_id}' "
            "#- '{vm,creation_preflight}' WHERE id=$1",
            owner,
        )
    await _set_status(db, owner, status)
    return owner, identity, ControllerFake(identity, **controller)


async def _ticks(db, owner, reconciler, count):
    """Reaper passes, each after the pause of the last failed save."""
    for _ in range(count):
        if "save_retry_at" in await _vm(db, owner):
            await _set_vm(db, owner, save_retry_at=0)
        await _claim_runs_out(db, owner)
        await reconciler.tick()


async def _goes_without_its_guest(db, owner, reconciler):
    """The reaper purges it, its guest has had its minutes, and then the VM has."""
    await _ticks(db, owner, reconciler, 1)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_workspace_cleanup_admissions "
            "SET admitted_at=admitted_at-make_interval(secs => $2::float8) "
            "WHERE owner_id=$1 AND completed_at IS NULL",
            owner,
            STOP_WITHOUT_GUEST_SETTLE_S,
        )
    await _ticks(db, owner, reconciler, 2)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    await _ticks(db, owner, reconciler, 3)


async def _all_admissions(db, owner):
    """Every clean-up of the VM. Those of its creation are the fixture's."""
    return [
        (row["source"], row["outcome"])
        for row in await db.fetch(
            "SELECT source,outcome FROM vm_workspace_cleanup_admissions "
            "WHERE owner_id=$1 AND parent_admission_id IS NULL AND source NOT IN "
            "('profiled-idle-fixture','controller_vm_create') ORDER BY admitted_at",
            owner,
        )
    ]


async def _context(db, owner):
    context = await db.fetchval("SELECT context FROM jobs WHERE id=$1", owner)
    return json.loads(context) if isinstance(context, str) else context


async def _save(db, owner, controller, store):
    """A strict save of the VM's files, without anything after it."""
    from orchestrator.services.job_vm_final_save import save_job_vm

    return await save_job_vm(
        db,
        store,
        job_id=str(owner),
        identity=await controller.capture_vm_teardown_identity(str(owner)),
        still_current=AsyncMock(return_value=True),
    )


async def _ask(db, owner, identity, **kwargs):
    """Ask for a purge as the reaper does. Returns the reason of a refusal."""
    permit = await _admit(
        db,
        owner,
        identity,
        purge_disk=True,
        ended_owner_only=True,
        purges_job_disk=True,
        **kwargs,
    )
    return None if permit.allowed else permit.reason


async def _lease(db, owner, identity, *, closed="clock_timestamp()"):
    """A person had an IDE tab on the VM."""
    await db.execute(
        "INSERT INTO vm_idle_access_leases(owner_kind,owner_id,provision_generation,"
        "vm_uid,kind,claimed_by,expires_at,max_expires_at,closed_at) "
        "VALUES('job',$1,$2,$3,'ide','tab',clock_timestamp()+interval '1 minute',"
        f"clock_timestamp()+interval '2 minutes',{closed})",
        owner,
        UUID(identity["generation"]),
        UUID(identity["vm_uid"]),
    )


async def _next_vm_disk(db, owner):
    from orchestrator.services.vm_creation_preflight import VMCreationPreflightStore
    from tests.test_vm_creation_preflight_real_postgres import candidate

    request, fresh = candidate(owner)
    value = await VMCreationPreflightStore(db).begin(
        job_id=str(owner), request=request, fresh_context=fresh
    )
    return value["expected_pvc_uid"]


# --- the sweep of kept disks -------------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("status", ["completed", "failed", "cancelled"])
async def test_a_disk_that_could_not_be_saved_survives_the_sweep(
    db, caplog, commands, status
):
    owner, _identity, controller = await _ended_job(db, status)
    _manager, reconciler, store = _start(
        db, controller, commands=commands, reachable=False
    )

    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 9)

    vm = await _vm(db, owner)
    assert store.saves == []
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]


@pytest.mark.asyncio
@COMMANDS
async def test_a_saved_kept_disk_is_purged(db, commands):
    """Saved while the Job waited. Nothing ran since, so its end needs no new save."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present

    await _set_status(db, owner, "cancelled")
    await _ticks(db, owner, reconciler, 1)

    assert store.saves == ["strict"]
    assert not controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("strict", [False, TimeoutError()])
async def test_a_waiting_vm_that_only_the_ordinary_save_can_save_is_freed(
    db, caplog, strict
):
    """As before. At the end its disk is not proven saved, so it stays."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, store = _start(db, controller)
    store.strict = strict

    await reconciler.tick()

    assert store.saves == ["strict", "ordinary"]
    assert controller.deletes == [{"purge_disk": False}]
    assert await _all_admissions(db, owner) == [("lifecycle_vm_delete", "completed")]

    await _set_status(db, owner, "completed")
    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 3)

    assert controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    [warning] = _warnings(caplog, "Rootdisk of ended job")
    assert str(owner) in warning


@pytest.mark.asyncio
@COMMANDS
async def test_unsaved_disks_do_not_starve_the_sweep(db, commands):
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, _store = _start(db, controller, commands=commands)
    await reconciler.tick()
    await _set_status(db, owner, "completed")
    context = await _context(db, owner)
    # Worked on since their save. Every one of them comes before the saved one.
    context["vm"]["final_save"] = {
        **context["vm"].get("final_save", {}),
        "claim": "another",
    }
    await db.execute(
        "INSERT INTO jobs(id,description,status,execution_lane,context) "
        "SELECT lpad(to_hex(n),32,'0')::uuid,'unsaved','completed','pinned',$1::jsonb "
        "FROM generate_series(1,101) n",
        json.dumps(context),
    )
    await db.execute("UPDATE jobs SET description='saved' WHERE id=$1", owner)

    await _ticks(db, owner, reconciler, 1)

    assert not controller.disk_present
    assert (
        await db.fetchval(
            "SELECT count(*) FROM jobs WHERE context->'vm'->>'rootdisk'='kept'"
        )
        == 101
    )


@pytest.mark.asyncio
@COMMANDS
async def test_a_purge_of_a_kept_disk_that_was_admitted_is_finished(db, commands):
    """By the version before this rule, or while no store was configured. Left
    open it would hold the Resume and the Delete of the Job for good."""
    owner, _identity, controller = await _ended_job(db)
    manager, reconciler, store = _start(db, controller, commands=commands)
    store.works = False
    await _ticks(db, owner, reconciler, 6)
    manager._snapshot = None
    assert await manager._admit_destructive_cleanup(
        owner_kind="job",
        owner_id=str(owner),
        identity=await controller.capture_vm_teardown_identity(str(owner)),
        source="kept_disk",
        purge_disk=True,
    )

    _manager, reconciler, _store = _start(db, controller, commands=commands)
    await _ticks(db, owner, reconciler, 1)

    assert not controller.disk_present
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed"),
        ("lifecycle_vm_kept_disk", "completed"),
    ]


# --- which save counts -------------------------------------------------------


@pytest.mark.asyncio
async def test_the_save_of_a_short_run_counts(db):
    """The lease of the claim still runs, so its date lies after the save."""
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(
        return_value=VMTeardownResult("remote_operation_busy", False)
    )
    await reconciler.tick()
    controller.release_vm_captured = release

    await _ticks(db, owner, reconciler, 1)

    assert store.saves == ["strict"]
    assert controller.deletes == [{"purge_disk": True}]


async def _forget_admissions(db, owner):
    """Take back what ``_ask`` was allowed, as if it had not been asked."""
    await db.execute(
        "DELETE FROM vm_workspace_cleanup_admissions WHERE owner_id=$1 "
        "AND source='lifecycle_vm_delete'",
        owner,
    )


async def _claim_stateless(db, owner, token):
    from shared.worker_queue import _CAS_JOB_SQL

    until = datetime.now(timezone.utc) + timedelta(minutes=2)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute(
            "DELETE FROM run_queue WHERE unit_id=$1 AND unit_kind='worker_batch'",
            owner,
        )
        await conn.execute(
            "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,leased_by,"
            "leased_until) VALUES($1,'worker_batch','leased',$2,'pod-1',$3)",
            owner,
            token,
            until,
        )
        assert await conn.fetchrow(
            _CAS_JOB_SQL,
            owner,
            "paused",
            "pod-1",
            token,
            until,
        )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_save_from_before_the_last_claim_does_not(db, lane):
    from orchestrator.services.job_vm_final_save import claim_digest

    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, _reconciler, store = _start(db, controller)
    if lane == "stateless":
        await db.execute(
            "UPDATE jobs SET execution_lane='stateless',status='paused',"
            "assigned_agent_id=NULL,freeze_data=NULL WHERE id=$1",
            owner,
        )
        await _claim_stateless(db, owner, 1)
        await _set_status(db, owner, "paused")
    assert await _save(db, owner, controller, store)
    before = claim_digest(await _context(db, owner))

    # A reply or a Resume alone runs nothing.
    if lane == "pinned":
        await _reply(db, owner, route)
    await _set_status(db, owner, "completed")
    assert await _ask(db, owner, identity) is None
    await _forget_admissions(db, owner)

    await _set_status(db, owner, "paused")
    if lane == "pinned":
        await _run_again(db, owner)
    else:
        await _claim_stateless(db, owner, 2)
    assert claim_digest(await _context(db, owner)) not in {before, None}
    await _set_status(db, owner, "completed")

    assert await _ask(db, owner, identity) == "disk_not_saved"
    assert await _all_admissions(db, owner) == []


@pytest.mark.asyncio
async def test_an_upgrade_and_a_resume_leave_the_claim_as_it_is(db, tmp_path):
    """The claim stays the one that worked last until the next one is made."""
    from orchestrator.services.job_vm_final_save import claim_digest
    from tests.test_vm_upgrade_lane_real_postgres import _operations

    # It worked in a container so far.
    other, _route, _identity = await _waiting_job(db)
    first = claim_digest(await _context(db, other))
    assert first is not None
    owner = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,context,config_override,"
        "freeze_data) SELECT 'upgraded','pending_review','pinned',context-'vm',"
        """'{"workspace":{"backend":"sandbox"}}','{"freeze_type":"vm_upgrade_required"}' """
        "FROM jobs WHERE id=$1 RETURNING id",
        other,
    )
    await _operations(db, tmp_path).upgrade_job_to_vm_internal(str(owner))
    context = await _context(db, owner)
    assert context["vm"]["requested"] is True
    assert claim_digest(context) == first

    await _set_status(db, owner, "failed")
    await _resume_ended(db, owner, "failed")
    assert claim_digest(await _context(db, owner)) == first
    await _run_again(db, owner)
    assert claim_digest(await _context(db, owner)) != first


@pytest.mark.asyncio
@pytest.mark.parametrize("lands", ["after_the_save", "during_the_save"])
async def test_work_of_a_parked_agent_is_not_covered_by_the_save(db, lands):
    """An agent that waited goes on under the same claim, if nothing renewed it."""
    owner, _route, identity = await _waiting_job(db)
    await db.execute(
        "UPDATE jobs SET status='pending_review',freeze_data='{}'::jsonb WHERE id=$1",
        owner,
    )
    controller = ControllerFake(identity)
    _manager, _reconciler, store = _start(db, controller)
    claim = (await _context(db, owner))[WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY]

    async def work_on():
        assert await db.resume_pinned_job_in_process(
            str(owner), expected_status="pending_review"
        )
        await _set_status(db, owner, "completed")

    if lands == "during_the_save":
        store.during = work_on
        assert not await _save(db, owner, controller, store)
    else:
        assert await _save(db, owner, controller, store)
        await work_on()

    context = await _context(db, owner)
    assert context[WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY] == claim
    assert await _ask(db, owner, identity) == "disk_not_saved"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "who", ["ide", "open_ide", "critic", "running_critic", "child"]
)
async def test_files_changed_after_the_save_are_not_covered_by_it(db, who):
    owner, identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    await _lease(db, owner, identity)
    assert await _save(db, owner, controller, store)
    assert await _ask(db, owner, identity) is None
    await _forget_admissions(db, owner)

    if who == "ide":
        await _lease(db, owner, identity)
    elif who == "open_ide":
        await _lease(db, owner, identity, closed="NULL")
        await db.execute(
            "UPDATE vm_idle_access_leases SET acquired_at=clock_timestamp()"
            "-interval '1 hour',expires_at=clock_timestamp() WHERE closed_at IS NULL"
        )
    else:
        # A critic works in the VM of the Job it judges, under its own claim. It
        # carries only a flag, another child the record of the VM.
        await db.execute(
            "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context) "
            "SELECT 'child',$2,'pinned',id,jsonb_build_object($3::text,"
            "jsonb_build_object('agent_id','another'))||$4::jsonb||CASE WHEN $5 "
            "THEN jsonb_build_object('vm',context->'vm') ELSE '{}' END "
            "FROM jobs WHERE id=$1",
            owner,
            "pending_review" if who == "running_critic" else "completed",
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
            json.dumps({} if who == "child" else {"inherits_parent_workspace": True}),
            who == "child",
        )

    runs = who == "running_critic"
    assert await _ask(db, owner, identity) == (
        "child_uses_vm" if runs else "disk_not_saved"
    )
    assert await _save(db, owner, controller, store)
    assert await _ask(db, owner, identity) == ("child_uses_vm" if runs else None)


@pytest.mark.asyncio
@pytest.mark.parametrize("ends", ["completed", "failed"])
async def test_a_child_that_ends_during_the_save_was_a_writer(db, ends):
    """A critic writes its report as its last step, maybe after the save has
    read that folder. This one starts after the reaper has looked for one."""
    owner, identity, controller = await _ended_job(db)
    manager, reconciler, store = _start(db, controller)
    save = manager.snapshot

    async def a_critic_works(inst):
        critic = await db.fetchval(
            "INSERT INTO jobs(description,status,execution_lane,parent_job_id,"
            "context) VALUES('critic','processing','pinned',$1,$2::jsonb) "
            "RETURNING id",
            owner,
            json.dumps(
                {
                    "inherits_parent_workspace": True,
                    WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY: {"agent_id": "critic"},
                }
            ),
        )

        async def and_ends():
            await _set_status(db, critic, ends)

        store.during = and_ends
        return await save(inst)

    manager.snapshot = a_critic_works
    await reconciler.tick()
    assert store.saves == ["strict"] and controller.deletes == []
    assert await _ask(db, owner, identity) == "disk_not_saved"

    manager.snapshot, store.during = save, None
    await _forget_admissions(db, owner)
    await _ticks(db, owner, reconciler, 2)
    assert store.saves == ["strict", "strict"]
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
@pytest.mark.parametrize("seconds", [-60, 60], ids=["older", "newer"])
async def test_the_mark_does_not_go_to_the_record_of_another_save(db, seconds):
    """An ordinary save that ended just then has written over the strict one's."""
    owner, identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)

    async def another_save_ends():
        created = datetime.now(timezone.utc) + timedelta(seconds=seconds)
        await db.merge_snapshot_context(str(owner), {"created_at": created.isoformat()})

    store.after = another_save_ends

    assert not await _save(db, owner, controller, store)
    assert await _ask(db, owner, identity) == "disk_not_saved"


@pytest.mark.asyncio
async def test_files_changed_in_the_ide_after_the_save_are_saved_again(db):
    owner, identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(
        return_value=VMTeardownResult("remote_operation_busy", False)
    )
    await reconciler.tick()
    controller.release_vm_captured = release
    await _lease(db, owner, identity)

    await _ticks(db, owner, reconciler, 1)

    assert store.saves == ["strict", "strict"]
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["no_store", "store_down", "never_claimed", "ide_only"])
async def test_no_store_and_never_claimed_go_as_today(db, why):
    owner, identity, controller = await _ended_job(db, "cancelled")
    _manager, reconciler, store = _start(db, controller)
    if why in {"no_store", "store_down"}:
        store.is_available = False
        store.needs_reprobe = why == "store_down"
    else:
        await db.execute(
            "UPDATE jobs SET context=context-$2::text WHERE id=$1",
            owner,
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
        )
    if why == "ide_only":
        # Nobody but a person worked there.
        await _lease(db, owner, identity)

    await reconciler.tick()

    if why == "store_down":
        assert controller.deletes == []
        assert (await _vm(db, owner))["snapshot_attempts"] == 1
    else:
        assert controller.deletes == [{"purge_disk": True}]
    assert store.saves == (["strict"] if why == "ide_only" else [])


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["no_store", "never_claimed"])
async def test_a_vm_with_nothing_to_save_that_does_not_answer_is_freed(
    db, monkeypatch, why
):
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    owner, _identity, controller = await _ended_job(db, "cancelled")
    _manager, reconciler, store = _start(db, controller, reachable=False)
    if why == "no_store":
        store.is_available = False
    else:
        await db.execute(
            "UPDATE jobs SET context=context-$2::text WHERE id=$1",
            owner,
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
        )

    await _goes_without_its_guest(db, owner, reconciler)

    assert controller.deletes == [{"purge_disk": False}, {"purge_disk": True}]
    assert (await _vm(db, owner))["status"] == "deleted"
    assert not controller.disk_present


@pytest.mark.asyncio
async def test_a_vm_without_vmi_is_not_called_unused(db, monkeypatch):
    """Switched off from inside: the controller then says that nothing ever ran."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, store = _start(db, controller, reachable=False)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    await controller.query_status(str(owner))
    await _set_status(db, owner, "completed")
    controller.vmi_present = False

    for _ in range(3):
        await _ticks(db, owner, reconciler, 6)
        if await _marker(db, owner) is not None:
            await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    vm = await _vm(db, owner)
    assert store.saves == []
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present


# --- a VM that cannot be saved -----------------------------------------------


@pytest.mark.asyncio
@COMMANDS
async def test_a_vm_that_answers_but_cannot_be_saved_is_freed(db, caplog, commands):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    store.works = False
    began = time.time()

    with caplog.at_level(logging.WARNING):
        for tries, pause_s in enumerate((60, 120, 240, 480), start=1):
            await _ticks(db, owner, reconciler, 1)
            vm = await _vm(db, owner)
            assert vm["snapshot_attempts"] == tries
            assert vm["save_retry_at"] - began == pytest.approx(pause_s, abs=30)
            # Not before the pause has ended.
            await _claim_runs_out(db, owner)
            await reconciler.tick()
            assert len(store.saves) == tries
        assert controller.deletes == [] and await _all_admissions(db, owner) == []
        await _ticks(db, owner, reconciler, 4)

    assert store.saves == ["strict"] * 5
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]
    assert len(_warnings(caplog, str(owner))) == 1


@pytest.mark.asyncio
async def test_the_tries_of_the_waiting_time_do_not_count_at_the_end(db):
    owner, _identity, controller = await _ended_job(db)
    await _set_vm(db, owner, snapshot_attempts=12)
    _manager, reconciler, store = _start(db, controller)

    await reconciler.tick()

    assert store.saves == ["strict"]
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
async def test_the_pause_of_an_earlier_end_does_not_hold_the_next_one(db):
    """After many failed saves it is six hours long, and a VM that keeps its disk
    to itself would run on for that time although the store works again."""
    owner, _identity, controller = await _ended_job(db, "failed")
    controller.owns_disk = True
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 12)
    assert (await _vm(db, owner))["save_retry_at"] > time.time() + 3600

    await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)
    await _set_status(db, owner, "completed")
    store.works = True
    await _claim_runs_out(db, owner)
    await reconciler.tick()

    assert store.saves == ["strict"] * 13
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
async def test_the_tries_after_the_end_do_not_count_in_the_next_waiting_time(db):
    """Else the first silent pass deletes this VM, and its disk with it."""
    owner, _identity, controller = await _ended_job(db, "failed")
    controller.owns_disk = True
    manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 7)
    assert (await _vm(db, owner))["snapshot_attempts"] == 7

    await _resume_ended(db, owner, "failed")
    await _run_again(db, owner)
    await _set_status(db, owner, "pending_review")
    manager._tcp_probe = AsyncMock(return_value=False)
    for tries in range(1, 6):
        await reconciler.tick()
        assert controller.vm_present and controller.disk_present
        vm = await _vm(db, owner)
        assert vm["snapshot_attempts"] == tries
        assert vm["snapshot_attempts_claim"] is None and vm["save_retry_at"] is None

    # As before: a VM that waits and does not answer is given up.
    await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}]


@pytest.mark.asyncio
async def test_a_failed_whole_save_of_a_waiting_job_is_tried_again_in_an_hour(db):
    """It can take minutes, and the ordinary save is enough to free the VM."""
    owner, route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, store = _start(db, controller)
    store.works = False

    await reconciler.tick()
    began = time.time()
    assert store.saves == ["strict", "ordinary"]
    due = (await _vm(db, owner))["whole_save_retry_at"]
    assert due - began == pytest.approx(3600, abs=30)
    for _ in range(2):
        await reconciler.tick()
    assert store.saves == ["strict", "ordinary", "ordinary", "ordinary"]

    await _set_vm(db, owner, whole_save_retry_at=began - 1)
    await reconciler.tick()
    assert store.saves[4:] == ["strict", "ordinary"]

    # It is a pause of this waiting time only, and the end does not wait for it.
    await _reply(db, owner, route)
    await _run_again(db, owner)
    await _set_status(db, owner, "pending_review")
    await reconciler.tick()
    assert store.saves[6:] == ["strict", "ordinary"]
    await _set_status(db, owner, "completed")
    await reconciler.tick()
    assert store.saves[8:] == ["strict"]


async def _more_waiting_jobs(db, owner, count):
    """Copies of a waiting Job. They all name the same VM."""
    return [
        str(row["id"])
        for row in await db.fetch(
            "INSERT INTO jobs(description,status,execution_lane,context) "
            "SELECT 'waits too','pending_review','pinned',context "
            "FROM jobs,generate_series(1,$2::int) WHERE id=$1 RETURNING id",
            owner,
            count,
        )
    ]


@pytest.mark.asyncio
@COMMANDS
async def test_one_pass_makes_two_whole_saves_of_waiting_jobs(db, commands):
    """The others wait for a later pass: an ordinary save proves nothing."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    jobs = {str(owner), *await _more_waiting_jobs(db, owner, 4)}
    store.works = False

    await reconciler.tick()
    assert store.saves == ["strict", "ordinary"] * 2
    assert (
        await db.fetchval(
            "SELECT count(*) FROM jobs WHERE id=ANY($1::uuid[]) "
            "AND COALESCE(context->'vm'->>'snapshot_attempts','0')='0'",
            list(jobs),
        )
        == 3
    )

    await reconciler.tick()
    await reconciler.tick()
    assert set(store.strict_of) == jobs and len(store.strict_of) == 5


@pytest.mark.asyncio
async def test_jobs_that_stay_although_saved_do_not_keep_the_others_waiting(db):
    """Somebody still uses their VMs, so they are saved again in every pass."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    controller.release_vm_captured = AsyncMock(
        return_value=VMTeardownResult("remote_operation_busy", False)
    )
    _manager, reconciler, store = _start(db, controller)
    jobs = {str(owner), *await _more_waiting_jobs(db, owner, 4)}

    for _ in range(3):
        await reconciler.tick()

    assert set(store.strict_of) == jobs


@pytest.mark.asyncio
async def test_a_silent_vm_does_not_wait_for_the_whole_saves_of_others(db):
    """It cannot be saved at all, so its tries count as before."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    manager, reconciler, store = _start(db, controller)
    store.works = False
    *_others, silent = await _more_waiting_jobs(db, owner, 4)
    await _set_vm(db, UUID(silent), ssh_host="10.9.9.9")
    manager._tcp_probe = AsyncMock(side_effect=lambda host, _port: host != "10.9.9.9")

    await reconciler.tick()

    assert store.saves == ["strict", "ordinary"] * 2
    assert (await _vm(db, UUID(silent)))["snapshot_attempts"] == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("left", [None, "admitted", "waiting_keep"])
async def test_a_vm_without_a_route_is_freed_at_once(db, monkeypatch, left):
    """Also when a stopped process left an unsent clean-up of it behind. The disk
    is kept under the source that a Delete accepts."""
    owner, identity, controller = await _ended_job(db)
    if left is not None:
        await _open_unsent(db, owner, identity, left)
    _manager, reconciler, store = _start(db, controller)
    monkeypatch.setattr(
        "orchestrator.services.lifecycle.vm_manager.orchestrator_can_reach",
        lambda _host: False,
    )

    await reconciler.tick()

    assert store.saves == []
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]


@pytest.mark.asyncio
async def test_a_job_resumed_before_the_vm_is_freed_keeps_it(db):
    owner, _identity, controller = await _ended_job(db, "failed")
    manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 5)
    asked = controller.vm_takes_its_disk

    async def resumed_meanwhile(*args):
        await _resume_ended(db, owner, "failed")
        await _run_again(db, owner)
        controller.vm_takes_its_disk = asked
        return await asked(*args)

    controller.vm_takes_its_disk = resumed_meanwhile
    await _ticks(db, owner, reconciler, 1)

    assert controller.deletes == []
    assert await _all_admissions(db, owner) == []
    assert (await _vm(db, owner))["status"] == "ready"


@pytest.mark.asyncio
@pytest.mark.parametrize("finisher", ["reaper", "minute_pass"])
@pytest.mark.parametrize("crash", ["before_the_delete", "before_the_record", "after"])
async def test_a_keep_left_open_by_a_crash_stays_a_keep(db, finisher, crash):
    owner, identity, controller = await _ended_job(db)
    crashed, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 5)
    killed = AsyncMock(side_effect=RuntimeError("killed here"))
    if crash == "before_the_delete":
        release, controller.release_vm_captured = (
            controller.release_vm_captured,
            killed,
        )
    elif crash == "before_the_record":
        crashed._record_kept_disk = killed
    else:
        crashed._complete_destructive_cleanup = killed
    await _ticks(db, owner, reconciler, 1)
    assert await _all_admissions(db, owner) == [("job_terminal_vm_release", None)]
    if crash == "before_the_delete":
        controller.release_vm_captured = release

    if finisher == "reaper":
        _manager, reconciler, store = _start(db, controller)
        await _ticks(db, owner, reconciler, 2)
        assert store.saves == []
    else:
        assert [row["id"] for row in await db.list_terminal_vm_cleanup_jobs()] == [
            str(owner)
        ]
        await _archive(db, controller)(str(owner))

    if finisher == "minute_pass" or crash != "after":
        assert await _all_admissions(db, owner) == [
            ("job_terminal_vm_release", "completed")
        ]
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present


@pytest.mark.asyncio
async def test_a_kept_disk_that_could_not_be_recorded_leaves_the_clean_up_open(
    db, monkeypatch
):
    """Nothing else would name the disk any more."""
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 5)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("killed here"))
    await _ticks(db, owner, reconciler, 1)
    controller.release_vm_captured = release
    merge = db.merge_vm_context_if_provision_generation

    async def refused(job_id, generation, updates):
        return "rootdisk" not in updates and await merge(job_id, generation, updates)

    monkeypatch.setattr(db, "merge_vm_context_if_provision_generation", refused)
    with pytest.raises(RuntimeError, match="not recorded"):
        await _archive(db, controller)(str(owner))
    assert await _all_admissions(db, owner) == [("job_terminal_vm_release", None)]

    monkeypatch.setattr(db, "merge_vm_context_if_provision_generation", merge)
    await _archive(db, controller)(str(owner))
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]


@pytest.mark.asyncio
async def test_the_keep_settles_the_marker_of_the_end(db):
    """Approve and Cancel leave one. Unbound it would hold the clean-up for good."""
    owner, identity, controller = await _ended_job(db)
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{_job_terminal_vm_cleanup}',"
        "jsonb_build_object('version',1,'source','approve',"
        "'provision_generation',$2::text)) WHERE id=$1",
        owner,
        identity["generation"],
    )
    _manager, reconciler, store = _start(db, controller)
    store.works = False

    await _ticks(db, owner, reconciler, 6)

    assert await db.complete_terminal_vm_cleanup_marker(
        str(owner), expected_generation=identity["generation"]
    )
    assert "_job_terminal_vm_cleanup" not in await _context(db, owner)


# --- a disk that goes with its VM --------------------------------------------


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("reachable", [True, False])
async def test_a_disk_that_goes_with_its_vm_keeps_the_vm(
    db, caplog, commands, reachable
):
    owner, _identity, controller = await _ended_job(db)
    controller.owns_disk = True
    _manager, reconciler, store = _start(
        db, controller, commands=commands, reachable=reachable
    )
    store.works = False

    with caplog.at_level(logging.WARNING):
        pauses = []
        for _ in range(16):
            began = time.time()
            await _ticks(db, owner, reconciler, 1)
            pauses.append(round(((await _vm(db, owner))["save_retry_at"] - began) / 60))

    assert pauses[:7] == [1, 2, 4, 8, 16, 32, 64]
    assert pauses[-6:] == [360] * 6
    assert controller.deletes == [] and controller.vm_present
    assert await _all_admissions(db, owner) == []
    assert (await _vm(db, owner))["status"] == "ready"
    assert len(_warnings(caplog, "delete the Job to free the VM")) == 1

    # Saved after all: both go.
    store.works = True
    _manager._tcp_probe = AsyncMock(return_value=True)
    await _ticks(db, owner, reconciler, 1)
    assert controller.deletes == [{"purge_disk": True}]
    assert not controller.disk_present


@pytest.mark.asyncio
async def test_nobody_is_told_to_delete_a_job_on_a_disk_that_was_only_found(db, caplog):
    """That Delete is refused. The files are somebody else's, and go with the VM."""
    owner, identity, controller = await _ended_job(db)
    controller.owns_disk = True
    await _set_vm(db, owner, rootdisk_found=True)
    _manager, reconciler, store = _start(db, controller, reachable=False)
    store.works = False

    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 8)

    assert controller.deletes == [] and controller.vm_present
    assert _warnings(caplog, "delete the Job") == []
    named = _warnings(caplog, "Copy the files out and delete the VM")
    assert len(named) == 1 and identity["pvc_uid"] in named[0]


@pytest.mark.asyncio
async def test_a_controller_that_does_not_answer_frees_nothing(db, caplog):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 5)
    controller.vm_takes_its_disk = AsyncMock(return_value=None)

    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 1)

    assert controller.deletes == []
    assert _warnings(caplog, "delete the Job to free the VM") == []


@pytest.mark.asyncio
async def test_a_keep_that_takes_the_disk_needs_the_proof_too(db):
    owner, _identity, controller = await _ended_job(db)
    controller.owns_disk = True
    manager, _reconciler, store = _start(db, controller)
    [inst] = await manager.list_instances()

    assert await manager.give_up(inst, 0) is False
    assert controller.deletes == []
    assert await _all_admissions(db, owner) == []

    assert await _save(db, owner, controller, store)
    assert await manager.give_up(inst, 0) is True
    assert not controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("terminating", [0, 2])
async def test_a_disk_that_went_with_its_vm_is_not_called_kept(db, terminating):
    """A Job that waits: its next VM must get its files from the save."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity, terminating=terminating)
    controller.owns_disk = True
    # Kubernetes removes the disk a little later than the machine.
    controller.disk_lingers = 5
    _manager, reconciler, store = _start(db, controller)

    for _ in range(4):
        await reconciler.tick()
        await _claim_runs_out(db, owner)

    assert controller.deletes == [{"purge_disk": False}]
    vm = await _vm(db, owner)
    assert (vm["status"], vm["rootdisk"]) == ("deleted", None)


@pytest.mark.asyncio
async def test_a_disk_nobody_called_gone_stays_named(db, monkeypatch):
    """An older controller does not say whether the disk goes with the VM. The
    setting of now says nothing about a disk that was made before."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    controller.hides = {"rootdisk_outlives_vm"}
    _manager, reconciler, _store = _start(db, controller)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "false")

    await reconciler.tick()

    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert (await _vm(db, owner))["rootdisk"] == "kept"


@pytest.mark.asyncio
@pytest.mark.parametrize("disk_left", [True, False])
async def test_a_disk_that_was_gone_before_the_clean_up_is_not_called_kept(
    db, disk_left
):
    """Its VM was stopped by a clean-up that then crashed, and the VM owned it."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _start(db, controller)
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind,owner_id,scope,provisioner,runtime_incarnation) "
        "VALUES('job',$1,'vm','vm',$2)",
        owner,
        identity["generation"],
    )
    await _set_vm(db, owner, status="retiring_process_zero")
    controller.vm_present = controller.vmi_present = False
    controller.disk_present = disk_left

    outcome = await _release(controller, owner, purge_disk=False)

    assert outcome == VMTeardownResult("completed", True)
    assert controller.deletes == []
    went = await controller.rootdisk_went_with_vm("job", str(owner))
    assert went is not disk_left


# --- a clean-up that was admitted and never sent ------------------------------


async def _open_unsent(db, owner, identity, left):
    """What a stopped process left behind.

    ``admitted``: by the version before this rule. ``worked_on``: the Job was
    resumed, worked and ended again. ``waiting_keep``: from when it waited.
    """
    keep = left == "waiting_keep"
    if keep:
        await _set_status(db, owner, "pending_review")
    assert (await _admit(db, owner, identity, purge_disk=not keep)).allowed
    if left == "worked_on":
        await _resume_ended(db, owner, "failed")
        await _run_again(db, owner)
    await _set_status(db, owner, "failed")


LEFT = pytest.mark.parametrize("left", ["admitted", "worked_on", "waiting_keep"])


@pytest.mark.asyncio
@COMMANDS
@LEFT
@pytest.mark.parametrize("owns_disk", [False, True])
async def test_an_unsent_clean_up_does_not_hold_an_unsaved_vm(
    db, monkeypatch, commands, left, owns_disk
):
    """Its disk may not go, so the keep was refused in every pass, and so was the
    Delete by a person that the warning asks for."""
    owner, identity, controller = await _ended_job(db, "failed")
    controller.owns_disk = owns_disk
    await _open_unsent(db, owner, identity, left)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    store.works = False

    await _ticks(db, owner, reconciler, 7)

    assert controller.disk_present
    if owns_disk:
        assert controller.vm_present
        assert await _all_admissions(db, owner) == []
    else:
        assert (await _vm(db, owner))["rootdisk"] == "kept"
        assert await _all_admissions(db, owner) == [
            ("job_terminal_vm_release", "completed")
        ]
    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert await db.get_job(str(owner)) is None
    assert not controller.vm_present and not controller.disk_present
    assert all(outcome for _source, outcome in await _all_admissions(db, owner))


@pytest.mark.asyncio
@LEFT
@pytest.mark.parametrize("by", ["delete_job", "delete_vm"])
async def test_a_persons_delete_does_not_wait_for_an_unsent_clean_up(
    db, monkeypatch, left, by
):
    """Before the next pass has looked at it, saved or not."""
    from orchestrator.services.job_controls import JobControlOperations

    owner, identity, controller = await _ended_job(db, "failed")
    _start(db, controller)
    await _open_unsent(db, owner, identity, left)
    if by == "delete_job":
        await _delete_by_person(db, controller, owner)
        assert await db.get_job(str(owner)) is None
    else:
        await JobControlOperations(
            SimpleNamespace(
                store=db,
                vm_provisioner=controller,
                recovery_store=VMWorkspaceRecoveryStore(db),
            )
        ).delete_vm(str(owner))

    assert controller.deletes == [{"purge_disk": True}]
    admissions = await _all_admissions(db, owner)
    assert "lifecycle_vm_delete" not in {source for source, _outcome in admissions}
    assert all(outcome == "completed" for _source, outcome in admissions)


@pytest.mark.asyncio
@COMMANDS
@pytest.mark.parametrize("purge_disk", [True, False])
async def test_an_unsent_clean_up_of_a_charged_vm_is_taken_back(
    charged_db, monkeypatch, commands, purge_disk
):
    """Its admission gave the charge back, before anything was sent."""
    db = charged_db
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, commands=commands
    )
    [manager] = reconciler.managers
    manager._snapshot = None
    assert await manager._admit_destructive_cleanup(
        owner_kind="job",
        owner_id=str(owner),
        identity=await controller.capture_vm_teardown_identity(
            str(owner), entity_type="job"
        ),
        source="delete",
        purge_disk=purge_disk,
    )
    manager._snapshot = store
    charge = "SELECT state FROM vm_resource_reservations"
    assert await db.fetchval(charge) == "teardown"

    await _ticks(db, owner, reconciler, 7)

    assert controller.disk_present and (await _vm(db, owner))["rootdisk"] == "kept"
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]
    assert await db.fetchval(charge) == "released"
    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert not controller.disk_present
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("sent", ["stopping", "from_outside", "disk"])
async def test_a_clean_up_that_was_sent_is_not_taken_back(db, sent):
    owner, identity, controller = await _ended_job(db)
    _start(db, controller)
    admitted = await _admit(db, owner, identity, purge_disk=True)
    if sent == "stopping":
        await _set_vm(db, owner, status="retiring_process_zero")
    elif sent == "from_outside":
        await _set_vm(
            db, owner, stop_without_guest={"generation": identity["generation"]}
        )
    else:
        await db.execute(
            "INSERT INTO vm_workspace_cleanup_admissions "
            "(id,owner_kind,owner_id,pvc_uid,source,request_id,intent_digest,"
            "parent_admission_id) VALUES(gen_random_uuid(),'job',$1,$2::uuid,"
            "'controller_rootdisk_delete',gen_random_uuid(),'sha256:child',$3)",
            owner,
            identity["pvc_uid"],
            admitted.admission_id,
        )
    store = VMWorkspaceRecoveryStore(db)

    assert not await store.withdraw_unsent_lifecycle_vm_delete(
        admitted.admission_id, purge_disk=True
    )
    assert not await store.withdraw_unsent_job_vm_delete(
        str(owner),
        await controller.capture_vm_teardown_identity(str(owner), entity_type="job"),
    )
    assert ("lifecycle_vm_delete", None) in await _all_admissions(db, owner)


@pytest.mark.asyncio
@COMMANDS
async def test_an_unsent_purge_of_a_saved_disk_goes_on(db, commands):
    owner, identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    release = controller.release_vm_captured
    controller.release_vm_captured = AsyncMock(
        return_value=VMTeardownResult("remote_operation_busy", False)
    )
    await reconciler.tick()
    assert await _all_admissions(db, owner) == [("lifecycle_vm_delete", None)]
    controller.release_vm_captured = release

    await _ticks(db, owner, reconciler, 1)

    assert store.saves == ["strict"]
    assert await _all_admissions(db, owner) == [("lifecycle_vm_delete", "completed")]


@pytest.mark.asyncio
@COMMANDS
async def test_an_unsent_purge_does_not_hold_a_silent_vm_with_nothing_to_save(
    db, commands
):
    owner, identity, controller = await _ended_job(db, "cancelled")
    await db.execute(
        "UPDATE jobs SET context=context-$2::text WHERE id=$1",
        owner,
        WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    )
    assert (await _admit(db, owner, identity, purge_disk=True)).allowed
    _manager, reconciler, _store = _start(
        db, controller, commands=commands, reachable=False
    )

    await _ticks(db, owner, reconciler, 7)

    assert not controller.vm_present
    assert (await _vm(db, owner))["status"] == "deleted"
    assert all(outcome for _source, outcome in await _all_admissions(db, owner))


# --- the other ways to a purge -----------------------------------------------


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "what",
    [
        "unsaved",
        "saved",
        "gone",
        "unclear",
        "waiting",
        "no_store",
        "released",
        "vm_gate",
        "session",
    ],
)
async def test_the_controllers_own_clean_up_asks_for_the_proof(db, monkeypatch, what):
    """``VM_ROOTDISK_GC_ENABLED``: it takes every disk that had no VM for days."""
    from orchestrator.routers import vm_workspace_cleanup_authority as authority
    from orchestrator.services.vm_lifecycle_auth import configured_secret, sign_payload

    owner, identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    if what in {"saved", "gone", "unclear"}:
        assert await _save(db, owner, controller, store)
        # Whether the store still has the archive.
        store.stored = {"gone": False, "unclear": ConnectionError()}.get(what, True)
    elif what == "waiting":
        assert await _save(db, owner, controller, store)
        await _set_status(db, owner, "pending_review")
    elif what == "no_store":
        store.is_available = False
    elif what == "released":
        # Somebody deletes a workspace that outlives its Jobs.
        await db.execute(
            "WITH person AS (INSERT INTO users(display_name,is_approved) "
            "VALUES('person',TRUE) RETURNING id) "
            "INSERT INTO srw_workspace_instances(id,owner_id,recipe,revision,pvc_name,"
            "pvc_uid,status) SELECT gen_random_uuid(),id,'{}','r','p',$1,'Deleting' "
            "FROM person",
            identity["pvc_uid"],
        )
    elif what == "vm_gate":
        # The operator's gate deletes its own test Job.
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,"
            "'{vm_workspace_recovery_gate_purge}',$2::jsonb) WHERE id=$1",
            owner,
            json.dumps({"uids": {"pvc": identity["pvc_uid"]}}),
        )
    monkeypatch.setattr(
        authority, "_store_factory", lambda: VMWorkspaceRecoveryStore(db)
    )
    monkeypatch.setattr(authority, "_snapshot_store", lambda: store, raising=False)

    operation = "recovery-cleanup-acquire"
    request = sign_payload(
        {
            "source": "controller_rootdisk_delete",
            "owner_kind": "thread" if what == "session" else "job",
            "owner_id": str(owner),
            "pvc_uid": identity["pvc_uid"],
            "dv_uid": "the-disk",
            "provision_generation": identity["generation"],
            "request_id": "00000000-0000-4000-8000-000000000925",
        },
        direction="request",
        operation=operation,
        secret=configured_secret(),
    )

    answer = json.loads(
        (
            await authority.acquire(
                SimpleNamespace(json=AsyncMock(return_value=request))
            )
        ).body
    )

    refused = {
        "unsaved": "disk_not_saved",
        "gone": "disk_not_saved",
        "unclear": "cleanup authority unavailable",
        "waiting": "job_not_ended",
    }
    assert answer["reason"] == refused.get(what)
    assert answer["allowed"] is (what not in refused)


@pytest.mark.asyncio
async def test_the_ide_does_not_purge_an_unsaved_disk(db):
    from orchestrator.services.ide_session import IdeSessionService

    owner, _identity, controller = await _ended_job(db)
    _manager, _reconciler, store = _start(db, controller)
    ide = IdeSessionService()
    ide._vm_provisioner = controller
    ide._snapshot_service = store
    ide._workspace_recovery_store = VMWorkspaceRecoveryStore(db)

    assert not await ide._delete_ide_vm(str(owner), "ide-vm")
    assert controller.deletes == []
    assert await _all_admissions(db, owner) == []

    for gone in (ConnectionError(), False):
        assert await _save(db, owner, controller, store)
        store.stored = gone
        assert not await ide._delete_ide_vm(str(owner), "ide-vm")
        assert controller.deletes == []
    store.stored = True

    assert await _save(db, owner, controller, store)
    assert await ide._delete_ide_vm(str(owner), "ide-vm")
    assert controller.deletes == [{"purge_disk": True}]


@pytest.mark.asyncio
@pytest.mark.parametrize("fails_first", [False, True])
async def test_a_disk_goes_only_when_a_copy_of_its_archive_stays(db, fails_first):
    """The next VM of the Job starts with an empty disk, and its save replaces
    the archive that let this disk go. A copy that fails once is made later, of
    the same save."""
    owner, identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)

    if fails_first:
        store.keeps = False
        await _ticks(db, owner, reconciler, 3)
        assert controller.deletes == [] and controller.vm_present
        store.keeps = True
    await _ticks(db, owner, reconciler, 24)

    assert controller.deletes == [{"purge_disk": True}]
    assert set(store.kept) == {(identity["pvc_uid"], 1)}


@pytest.mark.asyncio
@COMMANDS
async def test_a_copy_that_fails_does_not_keep_a_disk_without_a_vm(
    db, caplog, commands
):
    """Nobody can save it again, so the save that there is must go on counting."""
    owner, _route, identity = await _waiting_job(db)
    controller = ControllerFake(identity)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    await reconciler.tick()
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    await _set_status(db, owner, "cancelled")

    store.keeps = False
    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 3)
        assert _warnings(caplog, str(owner)) == []
        mark = (await _vm(db, owner))["final_save"]
        await _set_vm(db, owner, final_save=mark | {"began_at": time.time() - 3700})
        await _ticks(db, owner, reconciler, 3)
    [named] = _warnings(caplog, str(owner))
    assert "has not made the copy" in named
    assert controller.disk_present and store.saves == ["strict"]

    store.keeps = True
    await _ticks(db, owner, reconciler, 1)

    assert not controller.disk_present and store.saves == ["strict"]
    assert (await _vm(db, owner))["rootdisk"] is None


def _archive(db, controller):
    from orchestrator.services import thread_retirement
    from orchestrator.services.vm_workspace_policy import vm_needs_release

    return partial(
        thread_retirement.archive_and_cleanup_workspace,
        dependencies=SimpleNamespace(
            store=db,
            vm_provisioner=controller,
            recovery_store=VMWorkspaceRecoveryStore(db),
            container_provisioner=None,
            docker_provisioner=None,
            get_container_context=lambda _job: {},
            get_vm_context=lambda job: vm_provisioner_module._extract_vm_context(job),
            vm_needs_release=vm_needs_release,
        ),
    )


def _controls(db, controller):
    from orchestrator.services.job_mutation_controls import JobControlOperations
    from orchestrator.services.job_vm_without_charge import JobVMWithoutCharge

    @asynccontextmanager
    async def vector_connection():
        yield SimpleNamespace(execute=AsyncMock())

    return JobControlOperations(
        SimpleNamespace(
            store=db,
            logger=logging.getLogger(__name__),
            archive_and_cleanup_workspace=_archive(db, controller),
            snapshot_service=SimpleNamespace(is_available=False),
            vector_db=SimpleNamespace(acquire=vector_connection),
            resolve_job_notifications=AsyncMock(),
            job_vm_without_charge=JobVMWithoutCharge(
                db, VMWorkspaceRecoveryStore(db), controller
            ),
        )
    )


async def _delete_by_person(db, controller, owner):
    person = await db.fetchval(
        "INSERT INTO users(display_name,is_approved) VALUES('person',TRUE) RETURNING id"
    )
    return await _controls(db, controller).delete(
        str(owner),
        caller={"id": person, "is_admin": True},
        job=await db.get_job(str(owner)),
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("left", ["kept", "open_keep", "running"])
async def test_delete_takes_the_kept_disk_and_the_row_uncharged(db, monkeypatch, left):
    owner, _identity, controller = await _ended_job(db)
    controller.owns_disk = left == "running"
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 5)
    if left == "open_keep":
        release = controller.release_vm_captured
        controller.release_vm_captured = AsyncMock(side_effect=RuntimeError("killed"))
    await _ticks(db, owner, reconciler, 1)
    if left == "open_keep":
        controller.release_vm_captured = release
    else:
        expected = "ready" if left == "running" else "deleted"
        assert (await _vm(db, owner))["status"] == expected
    assert controller.disk_present

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"

    assert await db.get_job(str(owner)) is None
    assert not controller.disk_present
    assert all(outcome for _source, outcome in await _all_admissions(db, owner))


async def _charged_job(db, monkeypatch, status="completed", *, commands=False):
    """The same with a VM that has a charge, so PostgreSQL audits its end."""
    _, retry, _, _, ids = await charged_vm.charged_idle_wait(
        db, monkeypatch, lane="pinned"
    )
    owner = retry["job_id"]
    # Its VM was made here without a claim.
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,$2::text[],'{\"version\":1}') "
        "WHERE id=$1",
        owner,
        [WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY],
    )
    if status is not None:
        await _set_status(db, owner, status)
    controller = ControllerFake(ids)
    _manager, reconciler, store = _start(db, controller, commands=commands)
    store.works = False

    async def attest(_candidate):
        purged = not controller.disk_present
        return {
            "version": 1,
            "kind": "vm_cleanup_physical_stop",
            "job_id": str(owner),
            "provision_generation": ids["generation"],
            "vm_uid": ids["vm_uid"],
            "vmi_uid": ids["vmi_uid"],
            "launcher_uid": ids["launcher_uid"],
            "pvc_uid": ids["pvc_uid"],
            "vm_absent": True,
            "vmi_absent": True,
            "launcher_absent": True,
            "same_generation_replacement": False,
            "pvc_disposition": "purged" if purged else "retained",
            "controller_authenticated": True,
            **(
                {"controller_scope": await _controller_scope(db, retry["request_id"])}
                if purged
                else {}
            ),
        }

    controller.attest_vm_cleanup_stop = attest
    return owner, controller, reconciler, store


@pytest.mark.asyncio
async def test_delete_takes_the_kept_disk_and_the_row_charged(charged_db, monkeypatch):
    db = charged_db
    owner, controller, reconciler, _store = await _charged_job(db, monkeypatch)

    await _ticks(db, owner, reconciler, 6)
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]
    assert controller.disk_present

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"

    assert not controller.disk_present
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["resume", "delete"])
async def test_a_charged_job_whose_next_vm_was_never_made(
    charged_db, monkeypatch, tmp_path, then
):
    """Its next VM was asked for without a charge, and could not be made. The
    rest is in tests/test_job_vm_never_made_real_postgres.py."""
    from orchestrator.services import vm_thread_legacy_absence as absence
    from tests.test_job_vm_never_made_real_postgres import Job

    db = charged_db
    owner, controller, reconciler, _store = await _charged_job(db, monkeypatch)
    await _ticks(db, owner, reconciler, 6)
    disk = (await _vm(db, owner))["rootdisk_pvc_uid"]
    assert await db.shed_workspace_context(str(owner), "vm")
    await _set_status(db, owner, "created")
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", "true")
    monkeypatch.setattr(absence, "LEGACY_VM_ABSENCE_SETTLE_DELAY_SECONDS", 0)
    monkeypatch.setattr(
        "orchestrator.services.manifest_execution_snapshot.srw_snapshot_config",
        lambda _snapshot: ({}, {}),
    )
    job = Job(db, monkeypatch, "job", owner, disk)

    async def attest(candidate):
        controller.disk_present = job.disk_uid is not None
        return await controller.attest_vm_cleanup_stop(candidate)

    job.provisioner.attest_vm_cleanup_stop = attest
    job.breaks("vm")
    await job.fails_to_start()

    if then == "resume":
        assert await job.resume(tmp_path) == (200, "queued")
        assert "vm" not in await job.context()
        assert job.disk_uid == disk
        return
    assert await job.delete() == (200, "deleted")
    assert job.disk_uid is None
    assert await job.row() is None


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
@pytest.mark.parametrize("machine", ["off", "unreachable"])
async def test_the_background_finishes_the_delete_of_an_unsaved_silent_vm(
    charged_db, monkeypatch, machine, owns_disk
):
    """A person gives the files up, so nobody asks whether they are saved.

    The passes after the click only finish the clean-up that the Delete opened.
    """
    db = charged_db
    owner, controller, reconciler, _store = await _charged_job(
        db, monkeypatch, status=None
    )
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    # The real one: it asks the controller, as the end of every clean-up does.
    del controller.attest_vm_cleanup_stop
    await controller.query_status(str(owner))
    controller.owns_disk = owns_disk
    controller.vmi_present = machine == "unreachable"
    await _set_status(db, owner, "completed")
    assert await _ask(db, owner, controller.identity) == "disk_not_saved"
    background = _controls(db, controller).reconcile_terminal_vm_cleanups

    async def deleted_by_person():
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        return refused.value.detail["code"]

    assert await deleted_by_person() == "vm_stop_unproven"
    for _ in range(2):
        await _ticks(db, owner, reconciler, 2)
        assert await background(limit=50) == 0
    assert await _all_admissions(db, owner) == [("job_terminal_vm_release", None)]
    # A disk that the VM owns went with it. The Job's row waits for the proof.
    assert controller.disk_present is not owns_disk
    assert await deleted_by_person() == "vm_stop_unproven"

    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert await background(limit=50) == 1
    assert not controller.disk_present
    assert controller.deletes == [{"purge_disk": False}] * (not owns_disk) + [
        {"purge_disk": True}
    ]
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed")
    ]

    # The Job itself goes with the person's next Delete.
    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)


async def _silent_vm_given_up(db, monkeypatch, began, *, owns_disk=False):
    """A charged VM that does not answer. The reaper has begun to keep its disk."""
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, status=None
    )
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    # The real one: it asks the controller, as the end of every clean-up does.
    del controller.attest_vm_cleanup_stop
    await controller.query_status(str(owner))
    controller.owns_disk = owns_disk
    [manager] = reconciler.managers
    manager._tcp_probe = AsyncMock(return_value=False)
    source = "lifecycle_vm_delete"
    if began == "after_its_end":
        source = "job_terminal_vm_release"
        await _set_status(db, owner, "failed")
        await _ticks(db, owner, reconciler, 7)
    else:
        await _set_vm(db, owner, snapshot_attempts=5)
        await reconciler.tick()
    # The reaper leaves an ended Job alone when the disk would go with its VM.
    none = began == "after_its_end" and owns_disk
    assert await _all_admissions(db, owner) == ([] if none else [(source, None)])
    await _set_status(db, owner, "failed")
    return owner, controller, reconciler


@pytest.mark.asyncio
@pytest.mark.parametrize("owns_disk", [False, True])
@pytest.mark.parametrize("began", ["while_it_waited", "after_its_end"])
async def test_a_delete_finishes_a_silent_vm_that_the_reaper_had_begun(
    charged_db, monkeypatch, began, owns_disk
):
    """With its charge, and with the row of the Job.

    PostgreSQL would not let the Delete purge a disk that the first one kept.
    """
    db = charged_db
    owner, controller, reconciler = await _silent_vm_given_up(
        db, monkeypatch, began, owns_disk=owns_disk
    )

    for _ in range(2):
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        assert refused.value.detail["code"] == "vm_stop_unproven"
        assert await _all_admissions(db, owner) == [("job_terminal_vm_release", None)]
        await _ticks(db, owner, reconciler, 2)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert not controller.disk_present
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)
    assert await db.fetchval("SELECT state FROM vm_resource_reservations") == "released"


@pytest.mark.asyncio
@pytest.mark.parametrize("was", ["saved", "to_be_kept"])
async def test_a_silent_vm_of_an_ended_job_gives_its_charge_back(
    charged_db, monkeypatch, was
):
    """Nobody deletes the Job. ``to_be_kept``: an older version left that open for a
    VM that owns its disk, and nobody worked in it."""
    db = charged_db
    if was == "saved":
        owner, controller, reconciler, store = await _charged_job(db, monkeypatch)
        store.works = True
        del controller.attest_vm_cleanup_stop
        await controller.query_status(str(owner))
        controller.owns_disk = True
        monkeypatch.setattr(
            vm_provisioner_module,
            "retire_managed_repository_processes",
            AsyncMock(return_value=False),
        )
    else:
        owner, controller, reconciler = await _silent_vm_given_up(
            db, monkeypatch, "while_it_waited", owns_disk=True
        )
        await db.execute(
            "UPDATE jobs SET context=context-$2::text WHERE id=$1",
            owner,
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
        )
        await _ticks(db, owner, reconciler, 1)
        assert await _all_admissions(db, owner) == []

    await _goes_without_its_guest(db, owner, reconciler)

    assert controller.deletes == [{"purge_disk": True}]
    assert (await _vm(db, owner))["status"] == "deleted"
    assert not controller.disk_present
    [(_source, outcome)] = await _all_admissions(db, owner)
    assert outcome == "completed"
    assert await db.fetchval("SELECT state FROM vm_resource_reservations") == "released"
    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize("began", ["while_it_waited", "after_its_end"])
async def test_a_delete_that_crosses_the_end_of_a_keep_takes_the_disk(
    charged_db, monkeypatch, began
):
    """The click comes between the proof of the keep and its record of the disk."""
    db = charged_db
    owner, controller, reconciler = await _silent_vm_given_up(db, monkeypatch, began)
    await _ticks(db, owner, reconciler, 2)
    controls = _controls(db, controller)
    await controls.reconcile_terminal_vm_cleanups(limit=50)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    release, crossed = controller.release_vm_captured, []

    async def clicked_meanwhile(*args, **kwargs):
        controller.release_vm_captured = AsyncMock(side_effect=OSError)
        try:
            outcome = await release(*args, **kwargs)
            assert outcome.disposition == "completed" and not kwargs["purge_disk"]
            with pytest.raises(HTTPException):
                await _delete_by_person(db, controller, owner)
            crossed.append(await _all_admissions(db, owner))
        finally:
            controller.release_vm_captured = release
        return outcome

    controller.release_vm_captured = clicked_meanwhile
    if began == "after_its_end":
        await controls.reconcile_terminal_vm_cleanups(limit=50)
    else:
        await reconciler.managers[0].settle_open_deletes()
    assert crossed == [[("job_terminal_vm_release", None)]]
    assert controller.disk_present

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert not controller.disk_present
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)
    assert await db.fetchval("SELECT state FROM vm_resource_reservations") == "released"


@pytest.mark.asyncio
async def test_a_delete_goes_on_where_the_minute_pass_gave_up(db, monkeypatch):
    """Its keep is bound to the marker of the Job's end, and the node is lost."""
    owner, identity, controller = await _ended_job(db, "processing")
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)
    _manager, _reconciler, store = _start(db, controller)
    store.works = False
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    await controller.query_status(str(owner))
    await _set_status(db, owner, "completed")
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{_job_terminal_vm_cleanup}',"
        "jsonb_build_object('version',1,'source','approve',"
        "'provision_generation',$2::text)) WHERE id=$1",
        owner,
        identity["generation"],
    )
    controller.lost = {"node-a"}
    background = _controls(db, controller).reconcile_terminal_vm_cleanups
    for _ in range(5):
        await _set_vm(db, owner, save_retry_at=0)
        assert await background(limit=50) == 0
    marker = (await _context(db, owner))["_job_terminal_vm_cleanup"]
    assert marker["admission_id"] and controller.deletes == [{"purge_disk": False}]

    async def said():
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        return refused.value.detail

    assert (await said())["code"] == "vm_stop_unproven"
    bound = (await _context(db, owner))["_job_terminal_vm_cleanup"]
    assert bound["admission_id"] != marker["admission_id"]
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    assert "kubectl delete node node-a" in (await said())["message"]
    controller.removed = {"node-a"}
    assert "about 6 minutes" in (await said())["message"]
    assert controller.disk_present
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert await db.get_job(str(owner)) is None
    assert not controller.disk_present
    assert await _all_admissions(db, owner) == [
        ("job_terminal_vm_release", "completed"),
        # Held back until then by the clean-up that was open before the Delete.
        ("terminal_checkpoint_prune", "completed"),
    ]


@pytest.mark.asyncio
async def test_every_delete_of_a_job_on_the_shared_pool_says_how_it_stands(
    charged_db, monkeypatch
):
    """The open clean-up of its VM holds back the prune of its checkpoints. The
    Delete goes on all the same, and prunes last."""
    db = charged_db
    owner, controller, _reconciler, _store = await _charged_job(
        db, monkeypatch, status=None
    )
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", owner)
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    del controller.attest_vm_cleanup_stop
    await controller.query_status(str(owner))
    await _set_status(db, owner, "failed")
    controller.lost = {"node-a"}

    async def said():
        with pytest.raises(HTTPException) as refused:
            await _delete_by_person(db, controller, owner)
        return refused.value.detail["message"]

    assert "minutes to finish" in await said()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    for _ in range(2):
        assert "kubectl delete node node-a" in await said()
    controller.lost = set()
    assert "about 6 minutes" in await said()
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
    assert not controller.disk_present
    assert not await db.fetchval("SELECT EXISTS(SELECT 1 FROM jobs WHERE id=$1)", owner)
    assert await db.fetchval("SELECT state FROM vm_resource_reservations") == "released"


async def _failed_boot(db, monkeypatch, *, charged, lane="pinned"):
    """A Job whose VM is started and does not get ready in time."""
    if charged:
        owner, controller, reconciler, store = await _charged_job(
            db, monkeypatch, status=None
        )
    else:
        owner, _identity, controller = await _ended_job(db, "processing")
        _manager, reconciler, store = _start(db, controller)
        store.works = False
    monkeypatch.setattr(
        vm_provisioner_module,
        "retire_managed_repository_processes",
        AsyncMock(return_value=False),
    )
    await controller.query_status(str(owner))
    if charged:
        scoped = controller.attest_vm_cleanup_stop
        plain = partial(VMProvisioner.attest_vm_cleanup_stop, controller)

        async def attest(candidate):
            # The controller names its scope for the purge of a disk kept before.
            late = "controller_scope" in candidate
            return await (scoped if late else plain)(candidate)

        controller.attest_vm_cleanup_stop = attest
    await _set_status(db, owner, "created")
    ids = controller.identity
    seen = {
        "provision_generation": ids["generation"],
        "vm_uid": ids["vm_uid"],
        "rootdisk_pvc_uid": ids["pvc_uid"],
        "namespace": "srw",
    }
    await _set_vm(
        db,
        owner,
        **seen,
        status="starting",
        ssh_host=None,
        ssh_port=None,
        provisioning_attention_reason=None,
        provisioning_revision=1,
        provisioning=observe_provisioning(
            None, running(owner_id=str(owner), **seen), now=100
        ),
    )
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", owner, lane)
    controller.running = False
    return owner, controller, reconciler


async def _dispatcher(db, controller, owner, *, after_s=0):
    """A pass of the dispatcher over this Job, as far as its VM is concerned.

    Returns what it found and what is written about the VM afterwards.
    """
    vm, now = await _vm(db, owner), time.time() + after_s
    decision = vm_provisioning_decision(
        vm, provision_attempts=1, max_provision_attempts=3, now=now, timeout_s=600
    )
    assert await handle_provisioning_wait(
        decision,
        str(owner),
        vm,
        db=db,
        provisioner=controller,
        recovery_store=VMWorkspaceRecoveryStore(db),
        now=now,
    ) is (decision != VM_PROVISION)
    return decision, (await _vm(db, owner)).get("retirement_last_result")


async def _recycles(db, controller, owner):
    """Up to the stop from outside. Nobody has proven it yet."""
    for after_s in (0, 1000):
        assert await _dispatcher(db, controller, owner, after_s=after_s) == (
            VM_RECYCLE,
            "retry_pending",
        )
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", None)]
    assert controller.deletes == [{"purge_disk": False}]


async def _was_admitted_before(db, owner, minutes):
    """The open clean-ups of the Job are that old."""
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_workspace_cleanup_admissions SET admitted_at="
            "admitted_at-make_interval(mins=>$2) "
            "WHERE owner_id=$1 AND completed_at IS NULL",
            owner,
            minutes,
        )


async def _vm_admissions(db, owner):
    return [
        found
        for found in await _all_admissions(db, owner)
        if found[0] != "terminal_checkpoint_prune"
    ]


def _clicks(db, monkeypatch, controller, owner, *, charged):
    """What a person gets who deletes the Job: the end, or the refusal."""

    async def click():
        try:
            return (await _delete_by_person(db, controller, owner))["status"], ""
        except HTTPException as exc:
            told = exc.detail
            return exc.status_code, told["message"] if isinstance(told, dict) else told

    return click


async def _background(db, controller, owner, reconciler):
    """The passes that look at a Job which nobody starts any more."""
    await reconciler.tick()
    await reconciler.managers[0].settle_open_deletes()
    await _controls(db, controller).reconcile_terminal_vm_cleanups(limit=50)
    if await _marker(db, owner):
        await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)


async def _nothing_is_left(db, controller, owner, *, charged):
    assert not controller.disk_present and not controller.vm_present
    assert all(outcome for _source, outcome in await _all_admissions(db, owner))
    assert await db.get_job(str(owner)) is None
    if charged:
        state = await db.fetchval("SELECT state FROM vm_resource_reservations")
        assert state == "released"


async def _end(db, owner, status, lane):
    if status == "cancelled" and lane == "stateless":
        assert (await db.cancel_stateless_job(str(owner)))[0]
    else:
        await _set_status(db, owner, status)


async def _delete_during_a_recycle(db, monkeypatch, status, lane, node, *, charged):
    owner, controller, reconciler = await _failed_boot(
        db, monkeypatch, charged=charged, lane=lane
    )
    if node == "lost":
        controller.lost = {"node-a"}
    await _recycles(db, controller, owner)
    await _end(db, owner, status, lane)
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)
    # PostgreSQL gives a cancelled Job of the shared pool no other clean-up, so
    # its recycle is finished as what it is. The Delete of one that waits cancels
    # it first. Without a charge PostgreSQL has no such rule.
    taken_back = lane == "pinned" or status == "failed" or not charged

    if node == "healthy":
        said = await click()
        assert said[0] == 503 and ("6 minutes" in said[1]) is taken_back
        for _ in range(2):
            await _background(db, controller, owner, reconciler)
        assert await click() == ("deleted", "")
        await _nothing_is_left(db, controller, owner, charged=charged)
        return

    assert (await click())[0] == 503
    for _ in range(2):
        await _background(db, controller, owner, reconciler)
        code, said = await click()
        if taken_back:
            assert code == 409 and "kubectl delete node node-a" in said
        else:
            assert (code, said) == (503, "Workspace authority retirement is incomplete")
        assert controller.disk_present
    controller.removed = {"node-a"}
    if not taken_back:
        # The removed node counts for a Delete that has its own clean-up.
        await _background(db, controller, owner, reconciler)
        assert (await click())[0] == 503 and controller.disk_present
        controller.removed = controller.lost = set()
    await click()
    for _ in range(2):
        await _background(db, controller, owner, reconciler)
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=charged)


WAITING = ("created", "paused", "waiting_for_reply", "pending_review")
RECYCLED = [
    (status, lane, node)
    for status in (*WAITING, "failed", "cancelled")
    for lane in ("pinned", "stateless")
    for node in ("healthy", "lost")
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "lane", "node"), RECYCLED)
async def test_a_delete_ends_what_the_dispatcher_began(
    charged_db, monkeypatch, status, lane, node
):
    """The VM did not boot and is recycled; then the Job is deleted, or cancelled
    and deleted. Nobody starts it any more."""
    await _delete_during_a_recycle(
        charged_db, monkeypatch, status, lane, node, charged=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "lane", "node"), RECYCLED)
async def test_a_delete_ends_what_the_dispatcher_began_uncharged(
    db, monkeypatch, status, lane, node
):
    await _delete_during_a_recycle(db, monkeypatch, status, lane, node, charged=False)


async def _recycled_without_its_disk(db, monkeypatch, status, *, charged):
    """The VM did not boot, and it is lost together with its disk.

    With a charge that recycle does not end by itself: it was to keep the disk, and
    PostgreSQL knows no proof for one that is gone.
    """
    owner, controller, reconciler = await _failed_boot(db, monkeypatch, charged=charged)
    await _set_status(db, owner, "paused")
    await _recycles(db, controller, owner)
    controller.disk_present = False
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    await _dispatcher(db, controller, owner, after_s=2000)
    if status != "paused":
        await _set_status(db, owner, status)
        await _background(db, controller, owner, reconciler)
    assert (await _vm(db, owner))["status"] == "deleted"
    outcome = None if charged else "completed"
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", outcome)]
    return owner, controller


GONE_IN = pytest.mark.parametrize("status", ["paused", "failed", "cancelled"])


@pytest.mark.asyncio
@GONE_IN
async def test_a_delete_ends_a_recycle_whose_disk_is_gone(
    charged_db, monkeypatch, status
):
    db = charged_db
    owner, controller = await _recycled_without_its_disk(
        db, monkeypatch, status, charged=True
    )
    click = _clicks(db, monkeypatch, controller, owner, charged=True)
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=True)


@pytest.mark.asyncio
@GONE_IN
async def test_a_delete_after_a_recycle_whose_disk_is_gone_uncharged(
    db, monkeypatch, status
):
    owner, controller = await _recycled_without_its_disk(
        db, monkeypatch, status, charged=False
    )
    click = _clicks(db, monkeypatch, controller, owner, charged=False)
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_no_resume_while_the_delete_of_a_gone_disk_is_open(
    charged_db, monkeypatch, status
):
    """The process dies right after the Delete took the place of the recycle."""
    db = charged_db
    owner, controller = await _recycled_without_its_disk(
        db, monkeypatch, status, charged=True
    )
    click = _clicks(db, monkeypatch, controller, owner, charged=True)
    go_on = {"queued_feedback": "go on"}
    if status == "failed":
        # A waiting Job may be queued: its next VM waits for the recycle.
        assert not await db.queue_job_for_resume(str(owner), go_on)

    with monkeypatch.context() as dies:
        killed = AsyncMock(side_effect=RuntimeError("killed"))
        dies.setattr(thread_retirement, "free_ended_job_vm", killed)
        assert (await click())[0] == 503
    killed.assert_awaited_once()

    assert await _vm_admissions(db, owner) == [("job_terminal_vm_release", None)]
    assert not await db.queue_job_for_resume(str(owner), go_on)
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["there_after_all", "nobody_says"])
async def test_a_delete_asks_again_for_a_disk_that_was_gone(
    charged_db, monkeypatch, disk
):
    """The record alone does not end it: the controller has to say it again."""
    db = charged_db
    owner, controller = await _recycled_without_its_disk(
        db, monkeypatch, "paused", charged=True
    )
    await _set_vm(db, owner, rootdisk=None)
    click = _clicks(db, monkeypatch, controller, owner, charged=True)
    controller.disk_present = True
    if disk == "nobody_says":
        controller.hides = {"rootdisk_identity_known"}
        controller.accepts = False
        for _ in range(2):
            assert (await click())[0] == 503
            assert controller.disk_present
            # Never both, and never none: a Resume waits for either.
            assert await _vm_admissions(db, owner) == [
                ("job_terminal_vm_release", None)
            ]
            assert not await db.queue_job_for_resume(
                str(owner), {"queued_feedback": "x"}
            )
        controller.hides, controller.accepts = set(), True
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["failed", "cancelled"])
async def test_only_a_person_ends_a_recycle_whose_disk_is_gone(
    charged_db, monkeypatch, status
):
    """The Job's own end puts no purge in its place. A completed one lets a Resume
    start on a new disk without a word."""
    db = charged_db
    owner, controller = await _recycled_without_its_disk(
        db, monkeypatch, status, charged=True
    )
    await _archive(db, controller)(str(owner))
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", None)]


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["paused", "failed"])
async def test_a_delete_of_a_gone_disk_leaves_a_job_that_goes_on(
    charged_db, monkeypatch, status
):
    """The Job was resumed, and has another VM, since the Delete looked at it."""
    db = charged_db
    owner, controller = await _recycled_without_its_disk(
        db, monkeypatch, status, charged=True
    )
    capture, deletes = controller.capture_vm_teardown_identity, len(controller.deletes)
    new = {"vm_uid": str(uuid4()), "rootdisk_pvc_uid": str(uuid4())}

    async def resumed_meanwhile(*args, **kwargs):
        identity = await capture(*args, **kwargs)
        await _set_vm(
            db,
            owner,
            provision_generation=str(uuid4()),
            status="ready",
            rootdisk="kept",
            **new,
        )
        await _set_status(db, owner, "processing")
        return identity

    controller.capture_vm_teardown_identity = resumed_meanwhile
    click = _clicks(db, monkeypatch, controller, owner, charged=True)
    assert (await click())[0] == 409

    assert len(controller.deletes) == deletes
    now = await _vm(db, owner)
    assert (now["status"], now["rootdisk"]) == ("ready", "kept")
    assert {key: now[key] for key in new} == new
    # What was open for the VM before is as it was.
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", None)]


class Killed(BaseException):
    """The process dies: nothing catches it."""


async def _delete_after_a_recycle(
    db, monkeypatch, lane, then, crash, *, charged, old_record=False
):
    owner, controller, reconciler = await _failed_boot(
        db, monkeypatch, charged=charged, lane=lane
    )
    await _recycles(db, controller, owner)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    if crash:
        merge = db.merge_vm_context_if_provision_generation

        async def killed(job_id, generation, updates):
            if updates.get("retirement_cleanup_pending") is False:
                raise Killed
            return await merge(job_id, generation, updates)

        monkeypatch.setattr(db, "merge_vm_context_if_provision_generation", killed)
        with pytest.raises(Killed):
            await _dispatcher(db, controller, owner, after_s=2000)
        monkeypatch.setattr(db, "merge_vm_context_if_provision_generation", merge)
    else:
        assert await _dispatcher(db, controller, owner, after_s=2000) == (
            VM_RECYCLE,
            None,
        )
        vm = await _vm(db, owner)
        assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
        assert await _dispatcher(db, controller, owner) == (VM_PROVISION, None)
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", "completed")]
    if old_record:
        await db.execute(
            "UPDATE jobs SET context=context #- '{vm,rootdisk}' WHERE id=$1", owner
        )
    if then == "cancel":
        await _end(db, owner, "cancelled", lane)
        for _ in range(2):
            await _background(db, controller, owner, reconciler)
    # A Resume needs the disk: only the Delete takes it.
    assert controller.disk_present
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)

    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=charged)


RECYCLE_DONE = [
    (lane, then, crash)
    for lane in ("pinned", "stateless")
    for then in ("delete", "cancel")
    for crash in (False, True)
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("lane", "then", "crash"), RECYCLE_DONE)
async def test_a_delete_takes_the_disk_that_a_recycle_kept(
    charged_db, monkeypatch, lane, then, crash
):
    """The dispatcher was done with the old VM and had not started the next one.
    ``crash``: it died before it wrote that down."""
    await _delete_after_a_recycle(
        charged_db, monkeypatch, lane, then, crash, charged=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(("lane", "then", "crash"), RECYCLE_DONE)
async def test_a_delete_takes_the_disk_that_a_recycle_kept_uncharged(
    db, monkeypatch, lane, then, crash
):
    await _delete_after_a_recycle(db, monkeypatch, lane, then, crash, charged=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["delete", "cancel"])
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_delete_takes_the_disk_that_an_old_recycle_kept(
    charged_db, monkeypatch, lane, then
):
    """An older version did not write that the disk is kept."""
    await _delete_after_a_recycle(
        charged_db, monkeypatch, lane, then, False, charged=True, old_record=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["delete", "cancel"])
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_delete_takes_the_disk_that_an_old_recycle_kept_uncharged(
    db, monkeypatch, lane, then
):
    await _delete_after_a_recycle(
        db, monkeypatch, lane, then, False, charged=False, old_record=True
    )


async def _delete_after_an_old_recovery(db, monkeypatch, lane, then, *, charged):
    owner, controller, reconciler = await _failed_boot(
        db, monkeypatch, charged=charged, lane=lane
    )
    # What the recovery of an older version did with a VM that ran and went silent.
    # The key holds the dispatcher back while the Job waits, and nobody else.
    await _set_vm(
        db,
        owner,
        status="ready",
        provisioning=None,
        guest_silence={"vm_uid": controller.identity["vm_uid"]},
    )
    controller.running = True
    await _set_status(db, owner, "paused")
    store = VMWorkspaceRecoveryStore(db)
    identity = await controller.capture_vm_teardown_identity(str(owner))
    cleanup = await acquire_vm_cleanup_permit(
        store,
        owner_kind="job",
        owner_id=str(owner),
        identity=identity,
        source="legacy_vm_recovery_release",
        purge_disk=False,
    )
    assert cleanup.allowed
    outcome = await controller.release_vm_captured(
        str(owner),
        identity,
        purge_disk=False,
        entity_type="job",
        capture_snapshot=False,
        **vm_cleanup_kwargs(cleanup),
    )
    assert outcome.disposition == "process_zero_unproven" and not controller.deletes
    await _was_admitted_before(db, owner, 60)
    # Nobody but the dispatcher acts while it may start the Job.
    await _background(db, controller, owner, reconciler)
    assert await _vm_admissions(db, owner) == [("legacy_vm_recovery_release", None)]
    if then == "cancel":
        await _end(db, owner, "cancelled", lane)
        await _background(db, controller, owner, reconciler)
        # The first pass has stopped the VM, and the second finds it gone.
        await _background(db, controller, owner, reconciler)
    click = _clicks(db, monkeypatch, controller, owner, charged=charged)

    if then == "delete":
        # No pass looks at the VM of a Job that waits: each click does. One of the
        # shared pool is cancelled by the first, and without a charge the pass over
        # ended Jobs sees that its machine is gone.
        for _ in range(2 if charged or lane == "pinned" else 1):
            assert (await click())[0] == 503
            await _background(db, controller, owner, reconciler)
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=charged)


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["delete", "cancel"])
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_delete_ends_what_an_old_recovery_began(
    charged_db, monkeypatch, lane, then
):
    """PostgreSQL would not let the Delete purge a disk kept under the old name."""
    await _delete_after_an_old_recovery(
        charged_db, monkeypatch, lane, then, charged=True
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["delete", "cancel"])
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_delete_ends_what_an_old_recovery_began_uncharged(
    db, monkeypatch, lane, then
):
    await _delete_after_an_old_recovery(db, monkeypatch, lane, then, charged=False)


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_the_recycle_of_an_ended_job_is_finished_and_a_resume_goes_on(
    charged_db, monkeypatch, lane
):
    """Without any Delete. The disk stays for the next VM of the Job."""
    db = charged_db
    owner, controller, reconciler = await _failed_boot(
        db, monkeypatch, charged=True, lane=lane
    )
    await _recycles(db, controller, owner)
    # While the dispatcher may start the Job, the recycle is the dispatcher's.
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    for status in ("created", "paused", "waiting_for_reply"):
        await _set_status(db, owner, status)
        assert await reconciler.managers[0].settle_open_deletes() == 0
    await _set_status(db, owner, "failed")
    # The dispatcher's note about a silent VM must not reach the next one.
    await _set_vm(
        db, owner, guest_silence={"vm_uid": controller.identity["vm_uid"], "tries": 2}
    )
    assert await reconciler.managers[0].settle_open_deletes() == 1
    assert await reconciler.managers[0].settle_open_deletes() == 0

    vm = await _vm(db, owner)
    assert vm["guest_silence"] is None
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", "completed")]
    assert await db.fetchval("SELECT state FROM vm_resource_reservations") == "released"
    assert controller.disk_present

    # The dispatcher has nothing left to clean up, and makes the next VM.
    assert await db.queue_job_for_resume(str(owner), {"queued_feedback": "go on"})
    assert await _dispatcher(db, controller, owner) == (VM_PROVISION, None)
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present


@pytest.mark.asyncio
async def test_a_recycle_is_closed_when_the_job_goes_on_after_a_crash(
    charged_db, monkeypatch
):
    """The process dies when the VM's record says already that the VM is gone."""
    db = charged_db
    owner, controller, reconciler = await _failed_boot(db, monkeypatch, charged=True)
    await _recycles(db, controller, owner)
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    await _set_status(db, owner, "failed")
    [manager] = reconciler.managers
    complete = manager._complete_destructive_cleanup
    manager._complete_destructive_cleanup = AsyncMock(side_effect=Killed)
    with pytest.raises(Killed):
        await manager.settle_open_deletes()
    manager._complete_destructive_cleanup = complete
    # A Resume waits for the reaper now. Of an older version, it went on.
    assert not await db.queue_job_for_resume(str(owner), {"queued_feedback": "go on"})
    await _set_status(db, owner, "paused")
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", None)]

    # The dispatcher makes the next VM now, which an open clean-up would refuse.
    assert await _dispatcher(db, controller, owner) == (VM_PROVISION, None)
    assert await manager.settle_open_deletes() == 1
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", "completed")]
    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("status", [*WAITING, "reviewing"])
async def test_a_delete_of_a_waiting_job_takes_its_row_too(
    charged_db, monkeypatch, status
):
    """Its VM answers. PostgreSQL lets the row go only when the Job has ended."""
    db = charged_db
    owner, controller, _reconciler, _store = await _charged_job(
        db, monkeypatch, status=status
    )
    del controller.attest_vm_cleanup_stop
    controller.vmi_uid = controller.identity["vmi_uid"]
    click = _clicks(db, monkeypatch, controller, owner, charged=True)

    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=True)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("machine", "source"),
    [
        ("another", "dispatcher_vm_recycle"),
        ("another", "legacy_vm_recovery_release"),
        ("owns_its_disk", "dispatcher_vm_recycle"),
    ],
)
async def test_a_recycle_that_cannot_be_finished_stays_open(
    db, monkeypatch, machine, source
):
    """``another``: the VM's record names a newer one by now."""
    owner, controller, reconciler = await _failed_boot(db, monkeypatch, charged=False)
    controller.owns_disk = machine == "owns_its_disk"
    if source == "dispatcher_vm_recycle":
        assert (await _dispatcher(db, controller, owner))[0] == VM_RECYCLE
    else:
        cleanup = await acquire_vm_cleanup_permit(
            VMWorkspaceRecoveryStore(db),
            owner_kind="job",
            owner_id=str(owner),
            identity=await controller.capture_vm_teardown_identity(str(owner)),
            source=source,
            purge_disk=False,
        )
        assert cleanup.allowed
        await _was_admitted_before(db, owner, 60)
    await _set_status(db, owner, "failed")
    deletes = list(controller.deletes)
    if machine == "another":
        controller.identity = {**controller.identity, "vm_uid": str(uuid4())}
        await _set_vm(db, owner, vm_uid=controller.identity["vm_uid"])

    assert await reconciler.managers[0].settle_open_deletes() == 0
    assert await _vm_admissions(db, owner) == [(source, None)]
    assert controller.deletes == deletes and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("status", ["created", "paused", "waiting_for_reply"])
@pytest.mark.parametrize("began", ["dispatcher", "reaper"])
async def test_a_waiting_job_does_not_go_on_during_its_delete(
    charged_db, monkeypatch, status, began
):
    """Between any two steps of the Delete the Job may be resumed or started."""
    db = charged_db
    if began == "dispatcher":
        owner, controller, _reconciler = await _failed_boot(
            db, monkeypatch, charged=True
        )
        await _recycles(db, controller, owner)
    else:
        owner, controller, _reconciler = await _silent_vm_given_up(
            db, monkeypatch, "while_it_waited"
        )
        await _set_vm(db, owner, retirement_attempts=0)
    controller.lost = {"node-a"}
    await _set_status(db, owner, status)
    click = _clicks(db, monkeypatch, controller, owner, charged=True)
    release, admit = controller.release_vm_captured, job_vm_final_save.free_ended_job_vm

    # The process dies after the take-back, before the Delete has its own clean-up.
    killed = AsyncMock(side_effect=RuntimeError("killed"))
    monkeypatch.setattr(thread_retirement, "free_ended_job_vm", killed)
    assert (await click())[0] == 503
    monkeypatch.setattr(thread_retirement, "free_ended_job_vm", admit)
    assert await _vm_admissions(db, owner) == []
    if status == "waiting_for_reply":
        # While the dispatcher's own clean-up is not settled, a Resume is refused.
        resumed = await db.queue_job_for_resume(
            str(owner), {"queued_feedback": "go on"}, expected_status=status
        )
        assert bool(resumed) is (began == "reaper")
        await _set_status(db, owner, "paused")
    # The VM is retiring for good. The Job gets a recycle and no VM.
    assert (await _dispatcher(db, controller, owner, after_s=2000))[0] == VM_RECYCLE
    assert await _vm_admissions(db, owner) == [("dispatcher_vm_recycle", None)]

    # The next Delete takes that back too, and holds the dispatcher from then on.
    assert (await click())[0] == 503
    assert await _vm_admissions(db, owner) == [("job_terminal_vm_release", None)]
    assert (await _dispatcher(db, controller, owner, after_s=3000)) == (
        VM_RECYCLE,
        "recovery_held",
    )
    controller.removed = {"node-a"}
    assert (await click())[0] == 503
    await _time_passes(db, owner, STOP_WITHOUT_GUEST_SETTLE_S)
    # The removed node counts as the stop now, and the purge does not get through.
    controller.accepts = False
    assert (await click())[0] == 503 and controller.disk_present
    assert await db.managed_repository_workspace_process_zero_is_current(
        str(owner),
        owner_kind="job",
        scope="vm",
        provisioner="vm",
        runtime_incarnation=controller.identity["generation"],
    )
    # That machine may still write to the disk, so no other one gets it.
    assert not await db.queue_job_for_resume(str(owner), {"queued_feedback": "x"})
    assert (await _dispatcher(db, controller, owner, after_s=4000)) == (
        VM_RECYCLE,
        "recovery_held",
    )
    controller.accepts = True
    assert controller.release_vm_captured == release
    assert await click() == ("deleted", "")
    await _nothing_is_left(db, controller, owner, charged=True)


@pytest.mark.asyncio
async def test_a_disk_that_a_person_deleted_is_not_called_kept(
    charged_db, monkeypatch, caplog
):
    """By "delete VM" on an ended Job. The Job itself stays."""
    from orchestrator.services import vm_job_retained_disk_purge
    from orchestrator.services.job_controls import JobControlOperations

    db = charged_db
    owner, controller, reconciler, _store = await _charged_job(db, monkeypatch)
    await _ticks(db, owner, reconciler, 6)
    assert (await _vm(db, owner))["rootdisk"] == "kept"
    # Kubernetes removes it a little later.
    controller.disk_lingers = 1
    monkeypatch.setattr(
        vm_job_retained_disk_purge, "RETAINED_PURGE_OBSERVE_INTERVAL_S", 0.01
    )
    attest = controller.attest_vm_cleanup_stop

    async def attest_gone(candidate):
        controller.disk_present = False
        return await attest(candidate)

    controller.attest_vm_cleanup_stop = attest_gone
    control = JobControlOperations(
        SimpleNamespace(
            store=db,
            vm_provisioner=controller,
            recovery_store=VMWorkspaceRecoveryStore(db),
            require_editable=AsyncMock(),
        )
    )

    assert (await control.delete_vm(str(owner)))["status"] == "deleting"

    assert (await _vm(db, owner))["rootdisk"] is None
    # A restarted orchestrator does not ask anybody to free it.
    _manager, reconciler, _store = _start(db, controller)
    caplog.clear()
    await _ticks(db, owner, reconciler, 1)
    assert _warnings(caplog, str(owner)) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "kept_by,refused",
    [
        ("lifecycle_vm_delete", False),
        ("legacy_vm_recovery_release", False),
        ("job_workspace_suspension", True),
    ],
)
async def test_only_a_job_that_delete_accepts_is_told_to_be_deleted(
    charged_db, monkeypatch, caplog, kept_by, refused
):
    """PostgreSQL does not let a Delete purge a disk that a suspension kept."""
    db = charged_db
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, status=None
    )
    store.works, store.strict = True, False
    await _ticks(db, owner, reconciler, 1)
    assert await _all_admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    await _set_status(db, owner, "completed")
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE vm_workspace_cleanup_admissions SET source=$2 WHERE owner_id=$1 "
            "AND source='lifecycle_vm_delete'",
            owner,
            kept_by,
        )

    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 3)

    assert controller.disk_present
    [warning] = _warnings(caplog, str(owner))
    assert ("cannot be freed yet" in warning) is refused
    assert ("elete the Job" in warning) is not refused
    if not refused:
        disk = controller.identity["pvc_uid"]
        assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"
        assert not controller.disk_present
        await only_its_own_disk_went(db, owner, disk)
        return
    with pytest.raises(HTTPException) as answer:
        await _delete_by_person(db, controller, owner)
    assert answer.value.status_code == 409
    assert answer.value.detail["code"] == "job_disk_delete_needs_update"
    assert controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("what", ["the_vm_stays", "given_up", "swept"])
async def test_an_unsaved_disk_is_named_once_also_after_a_restart(db, caplog, what):
    owner, _identity, controller = await _ended_job(db)
    controller.owns_disk = what == "the_vm_stays"
    _manager, reconciler, store = _start(db, controller)
    if what == "swept":
        await _set_status(db, owner, "pending_review")
        store.strict = False
        await _ticks(db, owner, reconciler, 1)
        await _set_status(db, owner, "completed")
    store.works = False

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await _ticks(db, owner, reconciler, 7)
            _manager, reconciler, store = _start(db, controller)
            store.works = False

    assert controller.disk_present
    [warning] = _warnings(caplog, str(owner))


@pytest.mark.asyncio
@pytest.mark.parametrize("restarted", [False, True])
async def test_each_end_of_a_job_names_its_unsaved_vm_once(db, caplog, restarted):
    owner, _identity, controller = await _ended_job(db, "failed")
    controller.owns_disk = True
    _manager, reconciler, store = _start(db, controller)

    for ends in (1, 2):
        store.works = False
        with caplog.at_level(logging.WARNING):
            await _ticks(db, owner, reconciler, 8)
        assert len(_warnings(caplog, "delete the Job to free the VM")) == ends
        await _resume_ended(db, owner, "failed")
        await _run_again(db, owner)
        await _set_status(db, owner, "failed")
        if restarted:
            _manager, reconciler, store = _start(db, controller)


def test_a_new_vm_has_no_warning_of_the_old_one():
    from orchestrator.services.vm_provisioner import VMProvisioner

    assert VMProvisioner._fresh_provision_ctx()["unsaved_reported"] is None


@pytest.mark.asyncio
async def test_resume_takes_the_kept_disk_back(db):
    owner, identity, controller = await _ended_job(db, "failed")
    _manager, reconciler, store = _start(db, controller)
    store.works = False
    await _ticks(db, owner, reconciler, 6)
    assert (await _vm(db, owner))["rootdisk"] == "kept"

    await _resume_ended(db, owner, "failed")

    assert await _next_vm_disk(db, owner) == identity["pvc_uid"]


def test_the_older_check_knows_the_claim_of_both_lanes():
    """It still decides for Jobs that wait, and for the release at the end."""
    now = datetime.now(timezone.utc)

    def final(claim):
        return job_vm_save_is_final(
            {
                "vm": {"provisioned_at": now.timestamp() - 900},
                "snapshot": {
                    "status": "available",
                    "source_type": "vm",
                    "created_at": now.isoformat(),
                },
                **(
                    {}
                    if claim is None
                    else {WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY: claim}
                ),
            }
        )

    before = (now - timedelta(minutes=1)).isoformat()
    after = (now + timedelta(minutes=1)).isoformat()
    for key in ("lease_expires_at", "queue_leased_until"):
        assert final({key: before}) is True
        assert final({key: after}) is False
    assert final({"version": 1}) is False
    assert final(None) is True


# --- every place that can purge ----------------------------------------------

ASKED = "asks for the proof"
PERSON = "a person deletes for good"
REPEATS = "computes or repeats a purge that was admitted elsewhere"
OLD = "goes on with a purge that the version before Task 5.11 admitted"
CARRIES_OUT = "does what an admission of its caller says"
#: The disk of a Session goes only when a person deletes the Session.
DELETE = "a Session's disk, and only when a person deletes the Session"
FAILED_UPGRADE = "the VM of an upgrade that failed: the Session keeps its old one"
UNUSED = "only tests call it"
#: Its own admission reads the VM's record again: it names no VM and no kept disk.
NEVER_MADE = "the disk of a VM that never ran: its creation failed"
OTHER = "no disk with files of an ended Job or of a Session"

PURGES = {
    "completion_effects.run_completion_workspace_teardown"
    "._archive_and_teardown_workspace._release_captured_vm": OLD,
    "ide_session.IdeSessionService._delete_ide_vm": ASKED,
    # The route. Its operation goes through ``admit_job_disk_purge``.
    "job_controls.delete_vm": PERSON,
    "job_vm_final_save._End.admit": ASKED,
    "job_vm_final_save._release_admitted_vm": CARRIES_OUT,
    "job_vm_final_save.admit_job_disk_purge": PERSON,
    "job_vm_final_save.free_ended_job_vm": ASKED,
    "job_vm_final_save.purge_job_vm_disk": PERSON,
    # For a disk that is gone already
    # (test_only_a_person_ends_a_recycle_whose_disk_is_gone).
    "job_vm_final_save.replace_stuck_job_vm_cleanup": PERSON,
    "job_vm_without_charge.EndsWithItsVM.admit": PERSON,
    # End keeps a lasting disk. A VM that owns its disk still takes it along then:
    # that is part 2 of Task 5.11c.
    "pinned_retirement.PinnedRetirementOperations._admit_vm_cleanup": DELETE,
    "pinned_retirement.PinnedRetirementOperations"
    "._cleanup_pinned_thread_retirement": DELETE,
    "pinned_retirement.PinnedRetirementOperations._purge_cancelled_resume_disk": DELETE,
    "pinned_retirement.PinnedRetirementOperations"
    "._recover_captured_sandbox_process_zero": DELETE,
    "pinned_retirement.PinnedRetirementOperations._settle_vm_creation_source": DELETE,
    # It only looks for a purge of the reaper, to take it back.
    "pinned_retirement.PinnedRetirementOperations._take_over_reaper_cleanup": DELETE,
    "postgres.PostgresDB.quiesce_cancelled_stateless_vm_parent": REPEATS,
    "vm_job_cancel_retention._ready_purge_replay_on_conn": REPEATS,
    "vm_job_cancel_retention.acquire_cancel_retention": REPEATS,
    "vm_job_cancel_retention.initial_ready_retention_candidate": REPEATS,
    "vm_job_cancel_retention.read_current_initial_ready_preflight": REPEATS,
    "vm_job_retained_disk_purge.acquire_job_retained_disk_purge": PERSON,
    "vm_job_retained_disk_purge.execute_job_retained_disk_purge": PERSON,
    "vm_job_retained_disk_purge.read_current_retained_purge": REPEATS,
    "vm_job_retained_resume.read_current_ready_preflight": REPEATS,
    "vm_legacy_completion_cleanup.supersede_unissued_legacy_completion": CARRIES_OUT,
    "vm_legacy_completion_cleanup.supersede_unissued_legacy_completion"
    ".admit_successor": CARRIES_OUT,
    "vm_manager.VMInstanceManager._admit_destructive_cleanup": ASKED,
    "vm_manager.VMInstanceManager._delete_in_scope": ASKED,
    "vm_manager.VMInstanceManager._delete_owned": ASKED,
    "vm_manager.VMInstanceManager._finish_open_delete": REPEATS,
    "vm_manager.VMInstanceManager._settle_open_delete": REPEATS,
    "vm_manager.VMInstanceManager.delete": ASKED,
    "vm_manager.VMInstanceManager.drain": ASKED,
    "vm_manager.VMInstanceManager.purge_kept_disks": ASKED,
    # No row is left that could say whose files they were.
    "vm_manager.VMInstanceManager.reap_orphans": OTHER,
    "vm_manager.VMInstanceManager.resume_pending_cleanup": REPEATS,
    "vm_provisioner.VMProvisioner._delete_vm_with_identity": CARRIES_OUT,
    "vm_provisioner.VMProvisioner._stop_without_guest": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.captured_vm_and_disk_are_gone": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.delete_orphan_vm_captured": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.delete_thread_vm": UNUSED,
    "vm_provisioner.VMProvisioner.delete_thread_vm_exact": UNUSED,
    "vm_provisioner.VMProvisioner.delete_vm": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.delete_vm_captured": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.prove_legacy_vm_absent": NEVER_MADE,
    "vm_provisioner.VMProvisioner.release_vm": UNUSED,
    "vm_provisioner.VMProvisioner.release_vm_captured": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.release_vm_captured.guest_not_stopped": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.revalidate_vm_teardown_identity": CARRIES_OUT,
    "vm_thread_cleanup_refusal_recovery.recover_completed_thread_vm_refusal": DELETE,
    "vm_thread_legacy_absence.admit_disk_of_absent_vm": NEVER_MADE,
    "vm_thread_retained_disk_purge._intent": DELETE,
    "vm_thread_retained_disk_purge._validated_candidate": DELETE,
    "vm_thread_retained_resume.handoff_on_conn": DELETE,
    "vm_upgrade_abort_cleanup.is_open_upgrade_abort_admission": FAILED_UPGRADE,
    "vm_upgrade_abort_cleanup.release_aborted_upgrade_vm": FAILED_UPGRADE,
    "vm_upgrade_abort_cleanup.upgrade_abort_purged_disk": FAILED_UPGRADE,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    "._open_job_terminal_release": REPEATS,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".open_job_terminal_purge": REPEATS,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".open_lifecycle_vm_delete": REPEATS,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".resume_open_lifecycle_vm_delete": REPEATS,
    # The controller never got an order for this VM.
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".settle_never_issued_job_terminal": OTHER,
    # They take a clean-up back, and delete nothing.
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".withdraw_unsent_job_terminal_purge": OTHER,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".take_back_job_vm_cleanup": OTHER,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".withdraw_unsent_job_vm_delete": OTHER,
    "vm_workspace_recovery_store"
    ".acquire_pinned_thread_retirement_cleanup_permit": DELETE,
    "vm_workspace_recovery_store.acquire_vm_cleanup_permit": CARRIES_OUT,
    # The Job is paused, and the disk goes only after its own save.
    "workspace_suspension.WorkspaceSuspensionService.suspend_workspace": OTHER,
}


#: What the VM controller asks for itself, and what holds for the disk then.
CONTROLLER = {
    # The child of a purge from the list above, or the controller's own clean-up,
    # which gets a no while the Session exists or without the proof of a save.
    "controller_rootdisk_delete": CARRIES_OUT,
    # The disk made for a creation that was cancelled before its VM was made. It
    # needs that cancellation as its parent.
    "controller_creation_rootdisk_delete": NEVER_MADE,
    # The import of the disk's image failed, so nothing ran on it. CDI also calls a
    # finished disk Failed, when its volume is lost: that one is refused
    # (test_used_vm_disk_not_replaced_real_postgres).
    "controller_failed_dv_recreate": OTHER,
    # It deletes nothing.
    "controller_rootdisk_adopt": OTHER,
}


def _purges_unless_told(tree):
    """The functions whose ``purge_disk`` is not False when a call leaves it out."""
    for node in ast.walk(tree):
        if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            words = [*node.args.posonlyargs, *node.args.args]
            given = node.args.defaults
            defaults = [
                *zip(words[len(words) - len(given) :], given),
                *zip(node.args.kwonlyargs, node.args.kw_defaults),
            ]
            for word, value in defaults:
                if word.arg == "purge_disk" and value is not None:
                    if not (isinstance(value, ast.Constant) and value.value is False):
                        yield node.name


def _purging_functions():
    """Every function that passes ``purge_disk`` as anything but False, or that
    leaves it out of a call that then purges."""
    trees = [
        (file.stem, ast.parse(file.read_text()))
        for file in sorted(SRC.rglob("*.py"))
        if "operator_cli" not in file.parts
    ]
    # ``delete`` is the name of too many other things. The lifecycle manager's
    # own is in the list, whoever calls it.
    silent = {name for _file, tree in trees for name in _purges_unless_told(tree)}
    silent.discard("delete")
    found = set()

    def says_purge(node):
        if isinstance(node, ast.Call):
            called = getattr(node.func, "attr", getattr(node.func, "id", None))
            words = {word.arg: word.value for word in node.keywords}
            if "purge_disk" not in words:
                return called in silent
            value = words["purge_disk"]
            return not (isinstance(value, ast.Constant) and value.value is False)
        return isinstance(node, ast.Dict) and any(
            isinstance(key, ast.Constant)
            and key.value == "purge_disk"
            and isinstance(value, ast.Constant)
            and value.value is True
            for key, value in zip(node.keys, node.values)
        )

    def walk(node, path):
        for child in ast.iter_child_nodes(node):
            inner = path
            if isinstance(child, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                inner = [*path, child.name]
            if says_purge(child):
                found.add(".".join(path))
            walk(child, inner)

    for name, tree in trees:
        walk(tree, [name])
    return found


def test_every_purge_of_a_job_disk_is_known():
    """A new function of the orchestrator that names ``purge_disk`` fails here
    until somebody decides which rule holds for it. A Job's disk needs the proof
    of its save or a person; a Session's only a person who deletes the Session.

    It does not see a ``purge_disk`` that is passed by position or in
    ``**kwargs``, nor a dict whose value for it is a variable. Nor the operator
    commands, nor the VM controller, whose own clean-up asks the orchestrator
    (see the test of that above).
    """
    assert _purging_functions() == set(PURGES)


def test_every_request_of_the_controller_for_a_disk_is_known():
    """The same for the VM controller: a new kind of request fails here."""
    from orchestrator.routers import vm_workspace_cleanup_authority as authority
    from vm_controller import controller

    assert set(CONTROLLER) == set(authority._SOURCES)
    assert set(CONTROLLER) == set(controller._CLEANUP_OUTCOMES)
