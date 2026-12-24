"""A Job that has no VM left to try, or never had one, can be ended.

On real PostgreSQL, with the real dispatcher, provisioner, controller handlers
and controls. Only Kubernetes and the clock are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from orchestrator.services import thread_retirement
from orchestrator.services.lifecycle.vm_manager import VMInstanceManager
from shared.pinned_vm_creation_retirement import (
    ONLY_WANTED_VM_SQL,
    vm_was_only_wanted,
)
from tests import test_vm_upgrade_lane_real_postgres as upgrade
from tests.test_job_gets_its_next_vm_real_postgres import (
    Dispatcher,
    _has_an_execution,
    _write,
    db as _db_fixture,
    lanes,
)
from tests.test_job_vm_never_made_real_postgres import (
    THEN,
    Job,
    _goes_on,
    _job,
    no_wait,  # noqa: F401
)
from tests.test_silent_vm_replaced_real_postgres import _the_next_vm_is_made
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)
from vm_controller import controller as controller_module

db = _db_fixture

#: What an upgrade of a Job in a container writes (``job_controls``).
WANTED = {
    "requested": True,
    "upgrade_from": "container",
    "upgrade_command": "apt install nmap",
}


# --- no boot attempts left ---------------------------------------------------


async def _used_up(db, monkeypatch, lane):
    """Three VMs did not boot. The last one is gone, and its disk is kept."""
    job = await _job(db, monkeypatch, "a_disk", lane)
    await db.execute(
        "UPDATE jobs SET context=(context-'last_vm')||"
        "jsonb_build_object('vm',context->'last_vm') WHERE id=$1",
        UUID(job.owner),
    )
    await _write(job, provision_attempts=3)
    vm = await job.record()
    assert (vm["status"], vm["rootdisk"]) == ("deleted", "kept")
    return job, vm


@pytest.mark.asyncio
@lanes
@THEN
async def test_a_job_whose_boot_attempts_are_used_up(
    db, monkeypatch, tmp_path, lane, then
):
    job, before = await _used_up(db, monkeypatch, lane)
    disk = job.disk_uid

    vm = await Dispatcher(monkeypatch, job).passes()

    row = await job.row()
    assert row["status"] == "failed"
    assert "provisioning exhausted after 3 attempts" in row["error_message"]
    # The record stays that of a VM whose end is proven.
    assert vm == before | {
        "error": "provisioning exhausted after 3 attempts (never reached 'ready')"
    }
    assert not job.requests

    await _goes_on(job, then, tmp_path, "a_disk", disk)


# --- only wanted -------------------------------------------------------------


async def _only_wanted(db, monkeypatch, lane, **record):
    """It was moved from a container to a VM, and nobody has asked for one yet."""
    job = await _job(db, monkeypatch, "nothing", lane)
    await db.execute(
        "UPDATE jobs SET context=context||$2::jsonb WHERE id=$1",
        UUID(job.owner),
        json.dumps({"vm": WANTED | record}),
    )
    containers = AsyncMock(return_value=["container deleted"])
    monkeypatch.setattr(thread_retirement, "_release_job_container", containers)
    return job, containers


async def _cancelled(job, containers):
    """Its old container goes as it always did."""
    assert await job.cancel() == "cancelled"
    containers.assert_awaited()
    assert not any(call.kwargs["by_person"] for call in containers.await_args_list)


@pytest.mark.asyncio
@lanes
async def test_a_cancel_leaves_nothing_to_do(db, monkeypatch, lane):
    job, containers = await _only_wanted(db, monkeypatch, lane)

    await _cancelled(job, containers)
    await job.background()

    assert await job.context() == {"vm": WANTED}
    assert not await db.list_terminal_vm_cleanup_jobs(limit=9)
    assert not job.requests and not job.cluster.deleted


@pytest.mark.asyncio
async def test_the_reaper_has_no_vm_to_judge(db, monkeypatch):
    job, _containers = await _only_wanted(db, monkeypatch, "pinned")
    manager = VMInstanceManager(job.provisioner, None, None, db)

    assert await manager.list_instances() == []


@pytest.mark.asyncio
@lanes
@pytest.mark.parametrize("commands", [False, True])
@pytest.mark.parametrize("record", [{}, {"status": "failed", "error": "no image"}])
@pytest.mark.parametrize("status", ["created", "failed", "cancelled"])
async def test_a_resume_gets_its_first_vm(
    db, monkeypatch, tmp_path, status, record, commands, lane
):
    job, containers = await _only_wanted(db, monkeypatch, lane, **record)
    job.commands = commands
    if status == "cancelled":
        await _cancelled(job, containers)
        await job.background()
    elif status == "failed":
        await db.update_job_status(job.owner, status="failed", error_message="lost")

    assert await job.resume(tmp_path) == (200, "queued")

    # What the upgrade wrote is not lost with the attempt.
    context = await job.context()
    assert context["vm"] == WANTED | record | {"status": None}
    assert "last_vm" not in context
    vm = await Dispatcher(monkeypatch, job).passes()
    assert (vm["status"], vm["rootdisk_pvc_uid"]) == ("created", job.disk_uid)
    assert vm["upgrade_command"] == WANTED["upgrade_command"]


async def _moved_to_a_vm(db, monkeypatch, tmp_path, lane, kept):
    """By the real upgrade, from the container that it ran in."""
    owner = await upgrade._waiting_job(db, lane=lane)
    answer = await upgrade._operations(db, tmp_path).upgrade_job_to_vm_internal(
        str(owner)
    )
    assert answer["status"] == "approved_vm_upgrade"
    await _has_an_execution(db, owner)
    # The agent in the container has let it go. A Resume waits for that.
    await db.execute(
        "UPDATE jobs SET context=context-'_workspace_dispatch_authority' WHERE id=$1",
        owner,
    )
    job = Job(db, monkeypatch, "job", owner)
    monkeypatch.setattr(controller_module, "VM_PERSISTENT_ROOTDISK", kept)
    monkeypatch.setenv("VM_PERSISTENT_ROOTDISK", str(kept).lower())
    containers = AsyncMock(return_value=["container deleted"])
    monkeypatch.setattr(thread_retirement, "_release_job_container", containers)
    return job, containers


@pytest.mark.asyncio
@lanes
@pytest.mark.parametrize("kept", [True, False], ids=["disk_kept", "disk_goes"])
@pytest.mark.parametrize("status", ["paused", "failed", "cancelled"])
async def test_a_job_moved_to_a_vm_gets_a_durable_one(
    db, monkeypatch, tmp_path, status, kept, lane
):
    job, containers = await _moved_to_a_vm(db, monkeypatch, tmp_path, lane, kept)
    monkeypatch.setenv("VM_CREATION_RETRY_ENABLED", "true")
    wanted = await job.record()
    assert vm_was_only_wanted(wanted)
    if status == "cancelled":
        await _cancelled(job, containers)
        await job.background()
    elif status == "failed":
        await db.update_job_status(job.owner, status="failed", error_message="lost")
    if status != "paused":
        assert await job.resume(tmp_path) == (200, "queued")

    await Dispatcher(monkeypatch, job).passes()

    asked = await job.record()
    assert asked["creation_preflight"]["state"] == "queued"
    assert not job.requests
    vm = await _the_next_vm_is_made(db, monkeypatch, UUID(job.owner))
    assert (vm["status"], bool(vm["vm_uid"])) == ("created", True)
    # What the upgrade wrote stays: the agent goes on with it in the VM.
    assert wanted.items() <= asked.items() and wanted.items() <= vm.items()
    assert "last_vm" not in await job.context()


@pytest.mark.asyncio
@lanes
@pytest.mark.parametrize("status", ["created", "failed", "cancelled"])
async def test_a_delete_takes_it(db, monkeypatch, tmp_path, status, lane):
    job, containers = await _only_wanted(db, monkeypatch, lane)
    if status == "cancelled":
        await _cancelled(job, containers)
        await job.background()
    elif status == "failed":
        await db.update_job_status(job.owner, status="failed", error_message="lost")

    await _goes_on(job, "delete", tmp_path, "nothing", None)

    # A person's Delete gives the files of the old container up.
    assert containers.await_args.kwargs["by_person"]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "vm",
    [
        None,
        {},
        "text",
        WANTED,
        WANTED | {"status": None},
        WANTED | {"status": "failed", "error": "no image"},
        {"requested": "true"},
        {"requested": False},
        {"status": "failed"},
        {"status": "ready"},
        {"status": "failed", "vm_name": "agent-vm-a"},
        WANTED | {"provision_generation": None},
        WANTED | {"vm_uid": "a"},
        WANTED | {"status": "deleted"},
    ],
)
async def test_postgresql_and_python_agree_on_it(db, vm):
    assert await db.fetchval(
        f"SELECT COALESCE({ONLY_WANTED_VM_SQL},FALSE) "
        "FROM (SELECT $1::jsonb AS context) j",
        json.dumps({"vm": vm}),
    ) is vm_was_only_wanted(vm)
