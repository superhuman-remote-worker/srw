"""The guest of an ended Job's VM does not stop, and nothing is lost without it.

The clean-up of a Job's end asked only the guest to stop, and a VM that owns its disk
was given up as one whose disk stays, which no controller does. So the VM ran on, the
clean-up stayed open for good, and every Resume was refused. When the disk may go anyway
the VM is stopped from outside now, once its guest had some minutes to do it.

Real: PostgreSQL, the controls of a Job, both passes of the background, the
orchestrator and the controller. Faked: the Kubernetes API, SSH and the store.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
from dataclasses import replace
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest

from orchestrator.services import job_vm_final_save, vm_provisioner
from orchestrator.services.job_workspace_restore_record import (
    RESTORE_KEY,
    RESTORE_VOLUME_HOLDS,
)
from orchestrator.services.lifecycle.reconciler import InstanceLifecycleReconciler
from orchestrator.services.lifecycle.vm_manager import VMInstanceManager
from orchestrator.services.vm_workspace_recovery_store import (
    VMWorkspaceRecoveryStore,
    acquire_vm_cleanup_permit,
)
from shared.workspace_contract import WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY
from tests.test_job_end_saves_first_real_postgres import _minutes_pass, _unchecked
from tests.test_whose_vm_disk_it_is_real_postgres import (
    INSTALLATION,
    VM,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    made,  # noqa: F401
    no_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

OWN_END, REAPER = "job_terminal_vm_release", "lifecycle_vm_delete"
#: How a Job ends, and whose clean-up frees its VM then. A cancelled Job of the shared
#: pool is not here: the end of the Cancel frees its VM.
ENDS = pytest.mark.parametrize(
    ("lane", "status", "source"),
    [
        ("pinned", "failed", REAPER),
        ("pinned", "cancelled", OWN_END),
        ("stateless", "failed", OWN_END),
    ],
    ids=["pinned", "pinned_cancelled", "shared_pool"],
)


def _a_store(db, works=True):
    async def capture(**asked):
        assert await asked["capture_authority"]()
        if works:
            saved = {
                "status": "available",
                "source_type": "vm",
                "phase_number": None,
                "created_at": datetime.now(timezone.utc).isoformat(),
            }
            await db.merge_snapshot_context(asked["job_id"], saved)
        return works

    return SimpleNamespace(
        is_available=True,
        capture_vm_snapshot=capture,
        snapshot_is_stored=AsyncMock(return_value=True),
        keep_archive_of_volume=AsyncMock(return_value=True),
    )


class Ended:
    """A Job that worked in its VM and has ended, and the background beside it."""

    def __init__(self, job, status, store=True):
        self.job, self.db, self.status = job, job.db, status
        self.id = UUID(job.owner)
        snapshots = _a_store(job.db) if store else None
        job.provisioner._snapshot_service = snapshots
        self.manager = VMInstanceManager(
            job.provisioner,
            None,
            snapshots,
            job.db,
            workspace_recovery_store=VMWorkspaceRecoveryStore(job.db),
        )
        self.manager._tcp_probe = AsyncMock(return_value=True)
        self.reaper = InstanceLifecycleReconciler([self.manager])

    async def ends(self, *, worked=True):
        """``worked``: an agent had it. Else nobody asks whether its files are saved."""
        await self.job.gets_a_vm()
        await self.job.its_vm_was_reached()
        await self.db.execute(
            "UPDATE jobs SET status='paused',context=jsonb_set(jsonb_set(context,"
            "'{vm}',context->'vm'||$2::jsonb),ARRAY[$1::text],"
            '\'{"agent_id":"it"}\'::jsonb)',
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY if worked else "_nobody",
            '{"status":"ready","ssh_ready_source":"provisioner_probe"}',
        )
        self.uids = await self.now()
        if self.status == "cancelled":
            await self.job.cancel()
        else:
            await self.db.execute(
                "UPDATE jobs SET status=$1::text,completed_at=now()-interval '1 hour'",
                self.status,
            )

    async def now(self):
        """The UIDs of its VM and its disk, as Kubernetes has them."""
        vm = self.job.cluster.objects.get((VM, f"agent-vm-{self.job.owner}"))
        return vm and vm["metadata"]["uid"], self.job.disk_uid

    async def record(self):
        return (await self.job.context()).get("vm") or {}

    async def a_minute(self):
        await self.job.background()
        await self.reaper.tick()
        await self.manager.settle_open_deletes()
        if await self.record():
            await _minutes_pass(self.db, self.id)

    async def minutes(self, count):
        for _ in range(count):
            await self.job.time_passes()
            await self.a_minute()

    async def goes_on_in_a_new_vm(self, tmp_path):
        """What a person gets who waited for the clean-up."""
        assert await self.job.resume(tmp_path) == (200, "queued")
        assert await self.now() == (None, None)
        assert await self.job.start()
        self.job.the_guest(answers=True)
        new = await self.now()
        assert all(new) and not set(new) & set(self.uids)
        await self.minutes(3)
        assert await self.now() == new


def _silent(ended):
    """It answers nobody: not the stop, and not whether it is there."""
    ended.job.the_guest(answers=False)
    ended.manager._tcp_probe = AsyncMock(return_value=False)


async def _time(ended, minutes=1):
    """The clean-up that is open gets older, and the wait after a stop too."""
    await _unchecked(
        ended.db,
        "UPDATE vm_workspace_cleanup_admissions "
        "SET admitted_at=admitted_at-make_interval(mins => $2::int) "
        "WHERE owner_id=$1 AND completed_at IS NULL",
        ended.id,
        minutes,
    )
    if (await ended.now())[0] is None:
        await ended.job.time_passes()


async def _minutes(ended, count):
    for _ in range(count):
        await ended.a_minute()
        await _time(ended)


async def _stays(ended, minutes=20):
    for _ in range(minutes):
        await _minutes(ended, 1)
        assert await ended.now() == ended.uids
        assert "stop_without_guest" not in await ended.record()


async def _is_worked_in(ended):
    """The next agent has the Job. No save from before holds what it does."""
    await _unchecked(
        ended.db,
        "UPDATE jobs SET context=jsonb_set(context,ARRAY[$2::text],"
        "jsonb_build_object('agent_id',gen_random_uuid())) WHERE id=$1",
        ended.id,
        WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
    )


def _its_files(ended, files):
    """Why its disk may go."""
    if files == "saved":
        # The guest still answered then, and not when it was to stop.
        ended.job.the_guest(answers=False)
    else:
        _silent(ended)


FILES = pytest.mark.parametrize("files", ["saved", "no_store", "never_used"])


@pytest.mark.asyncio
@ENDS
@INSTALLATION
@FILES
async def test_its_vm_goes_after_a_few_minutes(
    db, made, tmp_path, lane, status, source, lasting, files
):
    ended = Ended(await made(lane, lasting), status, files != "no_store")
    await ended.ends(worked=files != "never_used")
    _its_files(ended, files)

    # A node may be out of touch for as long, and its guest too.
    await _minutes(ended, 5)
    assert await ended.now() == ended.uids
    await _minutes(ended, 10)

    assert await ended.now() == (None, None)
    assert not await ended.job.open_clean_ups()
    assert await ended.job.status() == status
    # Nobody deleted the Job.
    record = await ended.record()
    assert record["status"] == "deleted" and "deleted_by_person" not in record
    assert "deleted_by_person" not in (record.get("stop_without_guest") or {})
    await ended.goes_on_in_a_new_vm(tmp_path)


@pytest.mark.asyncio
@ENDS
async def test_a_guest_that_is_slow_is_not_stopped_from_outside(
    db, made, lane, status, source
):
    ended = Ended(await made(lane, False), status)
    await ended.ends()
    ended.job.the_guest(answers=False)
    await _minutes(ended, 4)
    assert await ended.job.open_clean_ups() == [source]
    assert await ended.now() == ended.uids

    ended.job.the_guest(answers=True)
    await _minutes(ended, 3)

    assert await ended.now() == (None, None)
    assert not await ended.job.open_clean_ups()
    assert "stop_without_guest" not in await ended.record()


@pytest.mark.asyncio
@ENDS
@pytest.mark.parametrize("store", ["down", "takes_no_save"])
async def test_a_store_that_does_not_work_is_not_none(
    db, made, lane, status, source, store
):
    """Its files are not saved, and its disk would go with it."""
    ended = Ended(await made(lane, False), status)
    snapshots = ended.job.provisioner.snapshot_service
    if store == "down":
        snapshots.is_available, snapshots.needs_reprobe = False, True
    snapshots.capture_vm_snapshot = AsyncMock(return_value=False)
    await ended.ends()
    _silent(ended)

    await _stays(ended)


@pytest.mark.asyncio
@ENDS
async def test_the_store_says_that_it_has_the_save(db, made, lane, status, source):
    """The clean-up is open, and now the store does not answer."""
    ended = Ended(await made(lane, False), status)
    await ended.ends()
    ended.job.the_guest(answers=False)
    await _minutes(ended, 2)
    assert await ended.job.open_clean_ups() == [source]
    snapshots = ended.job.provisioner.snapshot_service
    snapshots.snapshot_is_stored = AsyncMock(side_effect=ConnectionError("no store"))

    await _stays(ended)

    snapshots.snapshot_is_stored = AsyncMock(return_value=True)
    await _minutes(ended, 6)
    assert await ended.now() == (None, None)
    assert not await ended.job.open_clean_ups()


@pytest.mark.asyncio
@ENDS
@INSTALLATION
async def test_an_older_copy_does_not_let_the_disk_go(
    db, made, lane, status, source, lasting
):
    """The Job worked on after its files were saved."""
    ended = Ended(await made(lane, lasting), status)
    await ended.ends()
    ended.job.the_guest(answers=False)
    await _minutes(ended, 2)
    assert (await ended.record())["final_save"]["saved_at"]
    assert await ended.job.open_clean_ups() == [source]
    await _is_worked_in(ended)
    _silent(ended)
    snapshots = ended.job.provisioner.snapshot_service
    snapshots.capture_vm_snapshot = AsyncMock(return_value=False)

    for _ in range(20):
        await _minutes(ended, 1)
        assert (await ended.now())[1] == ended.uids[1]


@pytest.mark.asyncio
@ENDS
async def test_it_is_asked_again_right_before_the_stop(
    db, made, monkeypatch, lane, status, source
):
    """The last work is done while the clean-up waits for the guest."""
    ended = Ended(await made(lane, False), status)
    await ended.ends()
    ended.job.the_guest(answers=False)
    await _minutes(ended, 2)
    assert await ended.job.open_clean_ups() == [source]
    await _time(ended, 10)
    asked = []

    async def works(**_endpoint):
        asked.append(await _is_worked_in(ended))
        return False

    monkeypatch.setattr(vm_provisioner, "retire_managed_repository_processes", works)

    await _stays(ended, 5)
    assert asked


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("lane", "source"), [("pinned", REAPER), ("stateless", OWN_END)]
)
async def test_it_stays_while_a_child_works_in_it(db, made, lane, source):
    """Its clean-up was admitted before the child began, and no store is configured. The
    reaper looks for a child in each pass. A Cancel ends the children too."""
    ended = Ended(await made(lane, False), "failed", store=False)
    await ended.ends()
    _silent(ended)
    await _minutes(ended, 2)
    assert await ended.job.open_clean_ups() == [source]
    child = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context) "
        "VALUES('critic','processing','pinned',$1,$2::jsonb) RETURNING id",
        ended.id,
        json.dumps(
            {
                "inherits_parent_workspace": True,
                WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY: {"agent_id": "critic"},
            }
        ),
    )
    await _time(ended, 10)

    await _stays(ended, 5)

    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", child)
    await _minutes(ended, 6)
    assert await ended.now() == (None, None)
    assert not await ended.job.open_clean_ups()


@pytest.mark.asyncio
@ENDS
@INSTALLATION
@FILES
async def test_one_that_waited_for_hours_goes_too(
    db, made, monkeypatch, tmp_path, lane, status, source, lasting, files
):
    """An older version asked only the guest."""
    ended = Ended(await made(lane, lasting), status, files != "no_store")
    await ended.ends(worked=files != "never_used")
    _its_files(ended, files)
    with monkeypatch.context() as older:
        older.setattr(
            job_vm_final_save,
            "nothing_is_lost_without_the_guest",
            AsyncMock(return_value=False),
        )
        await _minutes(ended, 8)
        assert await ended.job.open_clean_ups() == [source]
        await _time(ended, 600)
        await _minutes(ended, 2)
    assert await ended.now() == ended.uids

    await _minutes(ended, 5)

    assert await ended.now() == (None, None)
    assert not await ended.job.open_clean_ups()
    await ended.goes_on_in_a_new_vm(tmp_path)


async def _planned_keep(ended, source, *, store=True, worked=True):
    """An older version gave a silent VM up like this after five tries, although its
    disk goes with it. Version 0.6 did it as the reaper's clean-up."""
    await ended.ends(worked=worked)
    _silent(ended)
    if store:
        snapshots = ended.job.provisioner.snapshot_service
        snapshots.capture_vm_snapshot = AsyncMock(return_value=False)
    identity = await ended.job.provisioner.capture_vm_teardown_identity(ended.job.owner)
    keep = dict(owner_id=ended.job.owner, identity=identity, purge_disk=False)
    if source == REAPER:
        planned = await ended.manager._admit_destructive_cleanup(
            owner_kind="job", source="delete", permit=None, **keep
        )
    else:
        planned = await acquire_vm_cleanup_permit(
            VMWorkspaceRecoveryStore(ended.db), owner_kind="job", source=source, **keep
        )
    assert planned.allowed
    assert await ended.db.claim_managed_repository_workspace_retirement(
        ended.job.owner,
        owner_kind="job",
        scope="vm",
        provisioner="vm",
        runtime_incarnation=identity.provision_generation,
    )
    assert await ended.job.open_clean_ups() == [source]
    return identity


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "files"),
    [(REAPER, "never_used"), (OWN_END, "never_used"), (OWN_END, "no_store")],
)
async def test_a_keep_that_nobody_can_carry_out_becomes_a_purge(
    db, made, tmp_path, source, files
):
    store = files != "no_store"
    ended = Ended(await made("pinned", False), "failed", store)
    await _planned_keep(ended, source, store=store, worked=files != "never_used")

    await _minutes(ended, 15)

    assert await ended.now() == (None, None)
    assert not await ended.job.open_clean_ups()
    await ended.goes_on_in_a_new_vm(tmp_path)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("source", "files"),
    [
        (REAPER, "not_saved"),
        (OWN_END, "not_saved"),
        # It can be from when the Job still waited for its next agent.
        (REAPER, "no_store"),
    ],
)
async def test_a_keep_stays_when_files_may_be_lost(db, made, source, files):
    ended = Ended(await made("pinned", False), "failed", files != "no_store")
    await _planned_keep(ended, source, store=files != "no_store")

    await _minutes(ended, 15)

    assert await ended.now() == ended.uids
    assert await ended.job.open_clean_ups() == [source]


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [REAPER, OWN_END, "vm_idle_release"])
@pytest.mark.parametrize(
    "why",
    ["nothing", "person", "held", "another_disk", "another_vm", "asked_for_another"],
)
async def test_only_the_keep_of_the_clean_up_itself_is_taken_back(
    db, made, source, why
):
    """Nobody worked in the VM, so its disk may go in each of these cases."""
    ended = Ended(await made("pinned", False), "failed")
    identity = await _planned_keep(ended, source, worked=False)
    changes = {
        "person": ("{vm,deleted_by_person}", "none"),
        "held": (
            "{%s}" % RESTORE_KEY,
            {
                "held": True,
                "vm_disk": identity.rootdisk_pvc_uid,
                "last_error": sorted(RESTORE_VOLUME_HOLDS)[0],
            },
        ),
        "another_disk": ("{vm,rootdisk_pvc_uid}", str(uuid4())),
        "another_vm": ("{vm,vm_uid}", str(uuid4())),
    }
    if why in changes:
        path, value = changes[why]
        await _unchecked(
            db,
            "UPDATE jobs SET context=jsonb_set(context,$2::text[],$3::jsonb) "
            "WHERE id=$1",
            ended.id,
            path.strip("{}").split(","),
            json.dumps(value),
        )
    if why == "asked_for_another":
        identity = replace(identity, rootdisk_pvc_uid=str(uuid4()))

    taken = await VMWorkspaceRecoveryStore(db).take_back_job_vm_keep(
        ended.job.owner, identity, store_configured=True
    )

    assert taken is (why == "nothing" and source != "vm_idle_release")
    assert await ended.job.open_clean_ups() == ([] if taken else [source])


@pytest.mark.asyncio
@pytest.mark.parametrize("source", [REAPER, OWN_END])
async def test_whether_nobody_worked_in_it_is_read_when_it_is_taken_back(
    db, made, source
):
    ended = Ended(await made("pinned", False), "failed")
    identity = await _planned_keep(ended, source, worked=False)
    async with db.acquire() as conn, conn.transaction():
        await conn.execute("SET LOCAL session_replication_role=replica")
        await conn.execute(
            "UPDATE jobs SET context=jsonb_set(context,ARRAY[$2::text],"
            '\'{"agent_id":"it"}\'::jsonb) WHERE id=$1',
            ended.id,
            WORKSPACE_DISPATCH_AUTHORITY_CONTEXT_KEY,
        )
        taken = asyncio.create_task(
            VMWorkspaceRecoveryStore(db).take_back_job_vm_keep(
                ended.job.owner, identity, store_configured=True
            )
        )
        await asyncio.sleep(0.5)
        assert not taken.done()

    assert await taken is False
    assert await ended.job.open_clean_ups() == [source]
