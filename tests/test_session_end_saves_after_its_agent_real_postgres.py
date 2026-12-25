"""The usual way of an End: the agent stops first, and then the VM is saved.

The agent drains its work and asks the server to stop its VM. The detector stops the
agent's Pod, saves the files of a VM that takes its disk along, and only then lets the
VM go. That can take as long as the files are large, so the sweeps of the detector do
not wait for it.

Real: PostgreSQL, the detector and the End flow. Faked: the Kubernetes API of the
agent's Pod, the VM provisioner and the snapshot store.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
from unittest.mock import AsyncMock
from uuid import UUID

import pytest

from orchestrator import main
from orchestrator.application import controls
from orchestrator.services import stale_agent_detector as detector
from orchestrator.services.session_vm_final_save import SessionVMSaveDue
from tests.test_session_end_saves_its_vm_real_postgres import Store
from tests.test_vm_end_actuator_handoff_real_postgres import (
    _base_db,  # noqa: F401
    _base_schema,  # noqa: F401
    _schema_applied,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    scenario,
)


async def _asked(db, monkeypatch):
    """The agent has drained and asks for the stop of its VM."""
    ids, _retirement, request, events, _k8s, vms = await scenario(
        db,
        monkeypatch,
        vm_updates={
            "ssh_host_key_fingerprint": "SHA256:" + "A" * 43,
            "ssh_verified_at": "2026-12-24T09:00:00+00:00",
        },
    )
    vms.snapshot_service = store = Store(db)
    store.happened = events
    vms.vm_takes_its_disk = AsyncMock(return_value=True)
    vms.vm_never_ran = AsyncMock(return_value=False)
    vms.revalidate_vm_teardown_identity = AsyncMock(return_value="matched")
    vms.rootdisk_went_with_vm = AsyncMock(return_value=True)
    vms.captured_vm_and_disk_are_gone = AsyncMock(return_value=True)
    return ids["thread"], request, events, store


async def _sweeps(db, monkeypatch, at_the_last_step):
    """The detector of a server. ``at_the_last_step`` of its first sweep says when the
    server stops."""
    stopped = asyncio.Event()

    async def last_step(**_kwargs):
        await at_the_last_step(stopped)
        return 0

    monkeypatch.setattr(db, "gc_offline_agents", last_step)
    monkeypatch.setattr(detector, "PINNED_RETIREMENT_POLL_SECONDS", 0.05)
    dependencies = controls.stale_agent_detector_dependencies(main.app.state.resources)
    await asyncio.wait_for(
        detector.stale_agent_detector(stopped, dependencies=dependencies), 30
    )


async def _stops(stopped):
    stopped.set()


async def _status(db, thread_id):
    return (await db.get_thread(thread_id))["status"]


async def _open_clean_ups(db, thread_id):
    return await db.fetchval(
        "SELECT count(*) FROM vm_workspace_cleanup_admissions "
        "WHERE owner_id=$1 AND completed_at IS NULL",
        UUID(thread_id),
    )


@pytest.mark.asyncio
async def test_the_agent_stops_then_the_files_are_saved_then_the_vm_goes(
    db, monkeypatch
):
    thread_id, request, events, _store = await _asked(db, monkeypatch)
    # The agent still works: nobody saves behind its back.
    await _sweeps(db, monkeypatch, _stops)
    assert events == []

    await db.request_pinned_thread_retirement_actuator(thread_id, **request)
    await _sweeps(db, monkeypatch, _stops)

    assert events == ["pod-stop", "save", "vm-stop"]
    assert await _status(db, thread_id) == "ended"


@pytest.mark.asyncio
async def test_a_save_that_fails_keeps_the_vm_after_the_agent_has_stopped(
    db, monkeypatch, caplog
):
    thread_id, request, events, store = await _asked(db, monkeypatch)
    await db.request_pinned_thread_retirement_actuator(thread_id, **request)
    store.works = False
    for _ in range(2):
        await _sweeps(db, monkeypatch, _stops)
    # A Pod that is gone is asked to go again, which does nothing.
    assert events == ["pod-stop", "save", "pod-stop"]
    del events[2:]
    assert await _status(db, thread_id) != "ended"
    assert await _open_clean_ups(db, thread_id) == 0
    # What is held is no failure of the sweep.
    assert "remain unresolved" not in caplog.text

    store.works = True
    await db.execute(
        "UPDATE threads SET metadata=jsonb_set(metadata,'{vm_end,held_end,retry_at}','0') "
        "WHERE id=$1",
        UUID(thread_id),
    )
    await _sweeps(db, monkeypatch, _stops)

    assert [what for what in events if what != "pod-stop"] == [
        "save",
        "save",
        "vm-stop",
    ]
    assert await _status(db, thread_id) == "ended"


@pytest.mark.asyncio
async def test_a_held_end_is_looked_at_once_a_minute(db, monkeypatch):
    """It can be held for days, and each look asks the cluster."""
    thread_id, request, events, store = await _asked(db, monkeypatch)
    await db.request_pinned_thread_retirement_actuator(thread_id, **request)
    store.works, waiting = False, []

    async def last_step(stopped):
        async def after_some_polls():
            await asyncio.sleep(1)
            stopped.set()

        waiting.append(asyncio.create_task(after_some_polls()))

    await _sweeps(db, monkeypatch, last_step)

    assert waiting and events == ["pod-stop", "save"]


@pytest.mark.asyncio
async def test_the_clean_up_waits_for_the_receipt_of_the_agent(db, monkeypatch):
    """Whoever comes to the VM without it saves nothing."""
    thread_id, _request, events, _store = await _asked(db, monkeypatch)
    pinned = controls.stale_agent_detector_dependencies(
        main.app.state.resources
    ).pinned_retirement_operations()
    thread = await db.get_thread(thread_id)
    context = json.loads(thread["runtime_retirement_context"])
    retirement = {
        "generation": str(thread["runtime_generation"]),
        "token": str(thread["runtime_retirement_token"]),
        "permanent": False,
        "context": context,
    }

    with pytest.raises(SessionVMSaveDue):
        await pinned._admit_vm_cleanup(
            thread_id,
            pinned._captured_vm_recovery_identity(context, permanent=False),
            purge_disk=False,
            retirement=retirement,
        )

    assert events == [] and await _open_clean_ups(db, thread_id) == 0


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["it_is_done", "the_server_stops"])
async def test_the_sweeps_do_not_wait_for_a_long_save(db, monkeypatch, then):
    thread_id, request, events, store = await _asked(db, monkeypatch)
    await db.request_pinned_thread_retirement_actuator(thread_id, **request)
    monkeypatch.setattr(detector, "VM_END_WAIT_SECONDS", 0.2)
    read, waiting = asyncio.Event(), []
    store.during = read.wait

    async def last_step(stopped):
        # The first sweep has come to its end, and the save goes on beside it.
        while "save" not in events:
            await asyncio.sleep(0.01)
        assert events == ["pod-stop", "save"]
        if then == "the_server_stops":
            return stopped.set()

        async def until_it_has_ended():
            read.set()
            while await _status(db, thread_id) != "ended":
                await asyncio.sleep(0.05)
            stopped.set()

        waiting.append(asyncio.create_task(until_it_has_ended()))

    await _sweeps(db, monkeypatch, last_step)

    if then == "it_is_done":
        await asyncio.gather(*waiting)
        assert events == ["pod-stop", "save", "vm-stop"]
        return
    assert events == ["pod-stop", "save"]
    assert await _status(db, thread_id) != "ended"
    assert await _open_clean_ups(db, thread_id) == 0


@pytest.mark.parametrize("ends_as", ["ended", "suspended"])
def test_a_sleep_that_saves_runs_beside_the_sweeps_too(ends_as):
    context = {"settle_status": ends_as, "vm": {"vm_uid": "u"}}
    assert detector._VMEnds.takes({"runtime_retirement_context": context})


@pytest.mark.asyncio
async def test_an_end_that_is_done_later_makes_room_for_the_next(monkeypatch):
    """Its Session is on no list of the sweep any more then."""
    read, ended = asyncio.Event(), []

    async def ends(candidate, *, dependencies):
        if candidate["id"] == "long":
            await read.wait()
        if candidate["id"] == "breaks":
            raise RuntimeError("something else")
        ended.append(candidate["id"])
        return True

    monkeypatch.setattr(detector, "retry_pending_pinned_retirement", ends)
    monkeypatch.setattr(detector, "VM_END_WAIT_SECONDS", 0.05)
    monkeypatch.setattr(detector, "VM_ENDS_AT_ONCE", 1)
    vm_ends = detector._VMEnds(None)
    assert await vm_ends.retry({"id": "long"}) is None
    assert await vm_ends.retry({"id": "next"}) is None

    read.set()
    await asyncio.sleep(0.05)

    assert ended == ["long"]
    assert await vm_ends.retry({"id": "breaks"}) is False
    assert await vm_ends.retry({"id": "next"}) is True
