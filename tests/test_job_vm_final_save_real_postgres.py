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
from uuid import UUID

import pytest
from fastapi import HTTPException

from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.lifecycle import (
    InstanceLifecycleReconciler,
    VMInstanceManager,
)
from orchestrator.services.vm_provisioner import (
    STOP_WITHOUT_GUEST_SETTLE_S,
    VMTeardownResult,
    job_vm_save_is_final,
)
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
)
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from tests import test_vm_resource_job_runtime_real_postgres as charged_vm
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

charged_db = charged_vm.db
runtime_schema = charged_vm.runtime_schema
whole_schema = charged_vm.whole_schema
_db_fixture = charged_vm._db_fixture
_base_db = charged_vm._base_db

SRC = Path(__file__).resolve().parents[1] / "src/orchestrator"


class Store:
    """The snapshot store: it writes the record of a save as the real one does.

    ``works`` is what a save answers. ``strict=False``: only the strict one
    fails, an error: it raises that. ``during`` runs while a save runs.
    """

    is_available = True
    needs_reprobe = False

    def __init__(self, db):
        self.db = db
        self.works = True
        self.strict = True
        self.during = None
        self.saves: list[str] = []

    async def capture_vm_snapshot(self, **kwargs):
        kind = "strict" if kwargs.get("strict_terminal") else "ordinary"
        assert await kwargs["capture_authority"]()
        self.saves.append(kind)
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
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
        )
        return True


def _start(db, controller, *, commands=False, reachable=True):
    """A manager as a freshly started orchestrator has it."""
    controller.connect(db)
    store = Store(db)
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
    owner, _route, identity = await _waiting_job(db)
    await _set_status(db, owner, status)
    return owner, identity, ControllerFake(identity, **controller)


async def _ticks(db, owner, reconciler, count):
    """Reaper passes, each after the pause of the last failed save."""
    for _ in range(count):
        if "save_retry_at" in await _vm(db, owner):
            await _set_vm(db, owner, save_retry_at=0)
        await _claim_runs_out(db, owner)
        await reconciler.tick()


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
        assert await db.resume_pinned_job_in_process(str(owner))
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

    assert await _ask(db, owner, identity) == "disk_not_saved"
    assert await _save(db, owner, controller, store)
    assert await _ask(db, owner, identity) == (
        "disk_not_saved" if who == "running_critic" else None
    )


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
async def test_a_vm_with_nothing_to_save_that_does_not_answer_is_freed(db, why):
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

    await _ticks(db, owner, reconciler, 7)

    assert controller.deletes[0] == {"purge_disk": False}
    assert (await _vm(db, owner))["status"] == "deleted"
    assert controller.disk_present is (why == "never_claimed")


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
async def test_a_vm_without_a_route_is_freed_at_once(db, monkeypatch):
    owner, _identity, controller = await _ended_job(db)
    _manager, reconciler, store = _start(db, controller)
    monkeypatch.setattr(
        "orchestrator.services.lifecycle.vm_manager.orchestrator_can_reach",
        lambda _host: False,
    )

    await reconciler.tick()

    assert store.saves == []
    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present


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


# --- the other ways to a purge -----------------------------------------------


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

    assert await _save(db, owner, controller, store)
    assert await ide._delete_ide_vm(str(owner), "ide-vm")
    assert controller.deletes == [{"purge_disk": True}]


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
    # The audit of the row itself needs a charged VM.
    row = AsyncMock(return_value=True)
    monkeypatch.setattr(db, "delete_job", row)

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"

    row.assert_awaited_once()
    assert not controller.disk_present
    assert (await _vm(db, owner)).get("rootdisk") is None
    assert all(outcome for _source, outcome in await _all_admissions(db, owner))


async def _charged_job(db, monkeypatch, status="completed"):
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
    _manager, reconciler, store = _start(db, controller)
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

    if owns_disk and machine == "unreachable":
        assert await deleted_by_person() == "vm_stop_needs_help"
        controller.vmi_present = False
    assert await deleted_by_person() == "vm_stop_unproven"
    for _ in range(2):
        await _ticks(db, owner, reconciler, 2)
        assert await background(limit=50) == 0
    assert await _all_admissions(db, owner) == [("job_terminal_vm_release", None)]
    assert controller.disk_present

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
async def test_a_disk_kept_while_the_job_waited_is_named_once(
    charged_db, monkeypatch, caplog
):
    """PostgreSQL does not let a Delete purge it, so nobody is told to delete."""
    db = charged_db
    owner, controller, reconciler, store = await _charged_job(
        db, monkeypatch, status=None
    )
    store.works, store.strict = True, False
    await _ticks(db, owner, reconciler, 1)
    assert await _all_admissions(db, owner) == [("lifecycle_vm_delete", "completed")]
    await _set_status(db, owner, "completed")

    with caplog.at_level(logging.WARNING):
        await _ticks(db, owner, reconciler, 3)

    assert controller.disk_present
    [warning] = _warnings(caplog, str(owner))
    assert "kept while the Job waited" in warning
    assert "Delete the Job" not in warning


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
LATER = "asks for the proof from Task 5.11b on"
PERSON = "a person deletes for good"
REPEATS = "computes or repeats a purge that was admitted elsewhere"
CARRIES_OUT = "does what an admission of its caller says"
SESSION = "the disk of a Session"
OTHER = "no disk with files of an ended Job"

PURGES = {
    "completion_effects.run_completion_workspace_teardown"
    "._archive_and_teardown_workspace._release_captured_vm": LATER,
    "ide_session.IdeSessionService._delete_ide_vm": ASKED,
    "job_vm_final_save.admit_job_disk_purge": PERSON,
    "job_vm_final_save.purge_job_vm_disk": PERSON,
    "pinned_retirement.PinnedRetirementOperations._admit_vm_cleanup": SESSION,
    "pinned_retirement.PinnedRetirementOperations"
    "._cleanup_pinned_thread_retirement": SESSION,
    "pinned_retirement.PinnedRetirementOperations"
    "._purge_cancelled_resume_disk": SESSION,
    "pinned_retirement.PinnedRetirementOperations"
    "._recover_captured_sandbox_process_zero": SESSION,
    "pinned_retirement.PinnedRetirementOperations._settle_vm_creation_source": SESSION,
    "postgres.PostgresDB.quiesce_cancelled_stateless_vm_parent": REPEATS,
    "thread_retirement.archive_and_cleanup_workspace": LATER,
    "vm_job_cancel_retention._ready_purge_replay_on_conn": REPEATS,
    "vm_job_cancel_retention.acquire_cancel_retention": REPEATS,
    "vm_job_cancel_retention.initial_ready_retention_candidate": REPEATS,
    "vm_job_cancel_retention.read_current_initial_ready_preflight": REPEATS,
    "vm_job_retained_disk_purge.acquire_job_retained_disk_purge": PERSON,
    "vm_job_retained_disk_purge.execute_job_retained_disk_purge": PERSON,
    "vm_job_retained_disk_purge.read_current_retained_purge": REPEATS,
    "vm_job_retained_resume.read_current_ready_preflight": REPEATS,
    "vm_legacy_completion_cleanup.supersede_unissued_legacy_completion": LATER,
    "vm_legacy_completion_cleanup.superseded_legacy_completion_matches": REPEATS,
    "vm_manager.VMInstanceManager._admit_destructive_cleanup": ASKED,
    "vm_manager.VMInstanceManager._delete_in_scope": ASKED,
    "vm_manager.VMInstanceManager._delete_owned": ASKED,
    "vm_manager.VMInstanceManager._settle_open_delete": REPEATS,
    "vm_manager.VMInstanceManager.delete": ASKED,
    "vm_manager.VMInstanceManager.drain": ASKED,
    "vm_manager.VMInstanceManager.purge_kept_disks": ASKED,
    # No row is left that could say whose files they were.
    "vm_manager.VMInstanceManager.reap_orphans": OTHER,
    "vm_manager.VMInstanceManager.resume_pending_cleanup": REPEATS,
    "vm_provisioner.VMProvisioner._stop_without_guest": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.captured_vm_and_disk_are_gone": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.delete_orphan_vm_captured": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.delete_thread_vm": SESSION,
    "vm_provisioner.VMProvisioner.delete_thread_vm_exact": SESSION,
    "vm_provisioner.VMProvisioner.delete_vm": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.delete_vm_captured": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.prove_legacy_thread_vm_absent": SESSION,
    "vm_provisioner.VMProvisioner.release_vm_captured": CARRIES_OUT,
    "vm_provisioner.VMProvisioner.revalidate_vm_teardown_identity": CARRIES_OUT,
    "vm_thread_cleanup_refusal_recovery.recover_completed_thread_vm_refusal": SESSION,
    "vm_thread_retained_disk_purge._intent": SESSION,
    "vm_thread_retained_disk_purge._validated_candidate": SESSION,
    "vm_thread_retained_resume.handoff_on_conn": SESSION,
    "vm_upgrade_abort_cleanup.is_open_upgrade_abort_admission": SESSION,
    "vm_upgrade_abort_cleanup.release_aborted_upgrade_vm": SESSION,
    "vm_upgrade_abort_cleanup.upgrade_abort_purged_disk": SESSION,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".open_lifecycle_vm_delete": REPEATS,
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".resume_open_lifecycle_vm_delete": REPEATS,
    # The controller never got an order for this VM.
    "vm_workspace_recovery_store.VMWorkspaceRecoveryStore"
    ".settle_never_issued_job_terminal": OTHER,
    "vm_workspace_recovery_store"
    ".acquire_pinned_thread_retirement_cleanup_permit": SESSION,
    "vm_workspace_recovery_store.acquire_vm_cleanup_permit": CARRIES_OUT,
    # The Job is paused, and the disk goes only after its own save.
    "workspace_suspension.WorkspaceSuspensionService.suspend_workspace": OTHER,
}


def _purging_functions():
    """Every function that passes ``purge_disk`` as anything but False."""
    found = set()

    def says_purge(node):
        if isinstance(node, ast.Call):
            return any(
                word.arg == "purge_disk"
                and not (
                    isinstance(word.value, ast.Constant) and word.value.value is False
                )
                for word in node.keywords
            )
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

    for file in sorted(SRC.rglob("*.py")):
        if "operator_cli" not in file.parts:
            walk(ast.parse(file.read_text()), [file.stem])
    return found


def test_every_purge_of_a_job_disk_is_known():
    """A new place fails here until somebody decides which rule holds for it."""
    assert _purging_functions() == set(PURGES)
