"""A VM that does not answer is replaced only when its disk stays.

On real PostgreSQL, with the real completion route, recovery store and
provisioner. Only the VM controller and SSH are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
from unittest.mock import AsyncMock

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.schemas.job_runtime import JobCompleteRequest
from orchestrator.services import job_dispatcher, legacy_job_completion
from orchestrator.services import vm_provisioner as vm_provisioner_module
from orchestrator.services.completion_finalizer import CompletionFinalizer
from shared.operator_pause_hold import (
    OPERATOR_PAUSE_HOLD_CONTEXT_KEY,
    operator_pause_lift_token,
)
from shared.worker_queue import claim_worker_batch
from shared.workspace_disk import WorkspaceDiskFullReport
from tests import b08_completion_helpers as b08_helpers
from tests.test_job_completion_endpoint_wrapper import (
    _patch_normal_route_dependencies,
)
from tests.test_job_end_saves_first_real_postgres import (
    _admissions,
    _command,
    _open_admissions,
    _unchecked,
)
from tests.test_job_vm_final_save_real_postgres import (
    _delete_by_person,
    _start,
    _ticks,
)
from tests.test_vm_lifecycle_cleanup_real_postgres import (
    ControllerFake,
    _pinned_claim,
    _run_again,
    _schema,
    _vm,
    _warnings,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)

LOST = {"type": "workspace_unavailable", "message": "sshd gone"}
FULL = LOST | WorkspaceDiskFullReport(usage=None).error_fields()
LEASE = 7

LANES = pytest.mark.parametrize("lane", ["pinned", "pinned_command", "stateless"])
UNSAFE = pytest.mark.parametrize("disk", ["goes", "unread", "silent", "raises"])


@pytest.fixture(autouse=True)
def _no_pause(monkeypatch):
    waits = getattr(legacy_job_completion, "VM_DISK_ANSWER_PAUSES_S", ())
    assert sum(waits) < 15
    monkeypatch.setattr(
        legacy_job_completion,
        "VM_DISK_ANSWER_PAUSES_S",
        (0,) * len(waits),
        raising=False,
    )


async def _running_job(db, monkeypatch, lane):
    """A Job that works in its VM, and the route that takes its report."""
    await _schema(db)
    owner, _agent, _generation, _pod, identity = await _pinned_claim(db)
    if lane == "stateless":
        await _unchecked(
            db,
            "UPDATE jobs SET execution_lane='stateless',assigned_agent_id=NULL "
            "WHERE id=$1",
            owner,
        )
        await _unchecked(db, "DELETE FROM run_queue WHERE unit_id=$1", owner)
        await _unchecked(
            db,
            "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,leased_by,"
            "leased_until) VALUES($1,'worker_batch','leased',$2,'worker',"
            "now()+interval '1 hour')",
            owner,
            LEASE,
        )
    controller = ControllerFake(identity)
    controller.connect(db)
    _patch_normal_route_dependencies(
        monkeypatch,
        database=db,
        terminal_effects=AsyncMock(return_value={"actions": []}),
        workspace_cleanup=AsyncMock(return_value=[]),
    )
    monkeypatch.setattr(vm_provisioner_module, "vm_provisioner", controller)
    monkeypatch.setattr(
        main.app.state.resources.settings,
        "completion_commands_enabled",
        lane == "pinned_command",
    )
    return owner, controller


def _disk(monkeypatch, controller, disk):
    if disk == "goes":
        controller.owns_disk = True
    elif disk == "unread":
        controller.hides = {"rootdisk_outlives_vm"}
    elif disk == "silent":
        controller._query_http = AsyncMock(return_value=None)
    elif disk == "raises":
        monkeypatch.setattr(
            controller, "vm_takes_its_disk", AsyncMock(side_effect=OSError("no route"))
        )


async def _report(db, owner, lane, error=LOST):
    """The agent says that it cannot reach the VM."""
    body = JobCompleteRequest(
        should_stop=True,
        goal_achieved=False,
        error=error,
        lease_token=LEASE if lane == "stateless" else None,
    )
    if lane != "pinned_command":
        return await b08_helpers.complete_job_legacy(
            None, str(owner), body, _authorized=True
        )
    command = await _command(db, owner)

    async def workflow(runner):
        return await b08_helpers.complete_job_legacy(
            None, str(owner), body, _authorized=True, _effect_runner=runner
        )

    result = await CompletionFinalizer(db).finalize_command(
        str(command), callback=workflow
    )
    return result.outcome if result.state == "done" else {"new_status": result.state}


def _held_by(job):
    context = job["context"]
    context = json.loads(context) if isinstance(context, str) else context
    return context[OPERATOR_PAUSE_HOLD_CONTEXT_KEY]["source"]


async def _offered(db):
    """What the dispatcher would start now, on either lane."""
    return [
        str(job["id"])
        for job in [
            *await db.get_dispatchable_jobs(),
            *await db.get_admittable_stateless_jobs(),
        ]
    ]


async def _resume(db, owner):
    """A person's Resume."""
    return await db.queue_job_for_resume(
        str(owner),
        {"queued_feedback": "try again"},
        expected_status="paused",
        lift_operator_pause_hold=operator_pause_lift_token(
            await db.get_job(str(owner))
        ),
    )


@pytest.mark.asyncio
@LANES
@UNSAFE
async def test_a_vm_whose_disk_may_go_with_it_is_not_replaced(
    db, monkeypatch, caplog, lane, disk
):
    owner, controller = await _running_job(db, monkeypatch, lane)
    before = await _vm(db, owner)
    _disk(monkeypatch, controller, disk)
    ask = AsyncMock(side_effect=controller.vm_takes_its_disk)
    controller.vm_takes_its_disk = ask

    with caplog.at_level(logging.WARNING):
        result = await _report(db, owner, lane)

    # A controller that restarts does not answer for a moment.
    assert ask.await_count == (1 if disk == "goes" else 3)
    assert controller.deletes == []
    assert controller.vm_present and controller.disk_present
    assert await _admissions(db, owner) == []
    assert await _vm(db, owner) == before
    assert result["new_status"] == "paused"
    job = await db.get_job(str(owner))
    assert (job["status"], job["assigned_agent_id"]) == ("paused", None)
    # Only a person starts it again. The dispatcher would only find the same VM.
    assert str(owner) not in await _offered(db)
    job_dispatcher.trigger_dispatch.assert_not_called()
    assert _held_by(job) == "workspace_recovery_unavailable"
    # The page of the Job says why it waits, and what a person can do.
    reason = job["error_message"]
    assert "stopped answering" in reason and "Resume" in reason and "elet" in reason
    assert ("can't tell" in reason) == (disk != "goes")
    [warning] = _warnings(caplog, str(owner))
    assert reason in warning


@pytest.mark.asyncio
@LANES
async def test_an_answer_that_comes_late_counts(db, monkeypatch, lane):
    owner, controller = await _running_job(db, monkeypatch, lane)
    controller.vm_takes_its_disk = AsyncMock(side_effect=[None, OSError(), False])

    await _report(db, owner, lane)

    assert controller.deletes == [{"purge_disk": False}] and controller.disk_present
    assert (await db.get_job(str(owner)))["error_message"] is None


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("disk", ["stays", "goes"])
async def test_a_full_disk_says_so_and_gets_no_new_vm(
    db, monkeypatch, caplog, lane, disk
):
    """The VM answers. Another one would get the same disk."""
    owner, controller = await _running_job(db, monkeypatch, lane)
    before = await _vm(db, owner)
    _disk(monkeypatch, controller, disk)

    with caplog.at_level(logging.WARNING):
        result = await _report(db, owner, lane, FULL)

    assert controller.deletes == [] and controller.vm_present
    assert await _admissions(db, owner) == []
    assert await _vm(db, owner) == before
    assert result["new_status"] == "paused"
    assert str(owner) not in await _offered(db)
    job = await db.get_job(str(owner))
    assert job["status"] == "paused"
    assert _held_by(job) == "workspace_disk_full"
    reason = job["error_message"]
    assert "is full" in reason and "stopped answering" not in reason
    assert "Resume alone does not help" in reason
    [warning] = _warnings(caplog, str(owner))
    assert reason in warning


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize("error", [LOST, FULL], ids=["silent", "full"])
async def test_the_reason_goes_when_the_job_runs_again(db, monkeypatch, error, lane):
    owner, controller = await _running_job(db, monkeypatch, lane)
    controller.owns_disk = True
    agent = (await db.get_job(str(owner)))["assigned_agent_id"]
    await _report(db, owner, lane, error)
    assert (await db.get_job(str(owner)))["error_message"]

    assert await _resume(db, owner)
    if lane == "stateless":
        await _unchecked(
            db,
            "UPDATE run_queue SET state='queued',leased_by=NULL,leased_until=NULL "
            "WHERE unit_id=$1",
            owner,
        )
        assert await claim_worker_batch(db, pod_name="worker")
    else:
        assert await db.claim_job_for_agent(str(owner), str(agent))

    job = await db.get_job(str(owner))
    assert (job["status"], job["error_message"]) == ("processing", None)


@pytest.mark.asyncio
@LANES
async def test_resume_tries_the_same_vm_again(db, monkeypatch, caplog, lane):
    owner, controller = await _running_job(db, monkeypatch, lane)
    before = await _vm(db, owner)
    controller.owns_disk = True
    await _report(db, owner, lane)

    assert await _resume(db, owner)

    assert await _vm(db, owner) == before
    if lane == "stateless":
        return
    assert str(owner) in await _offered(db)
    await _run_again(db, owner)
    # It still does not answer: the same again, and no second VM.
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        await _report(db, owner, lane)
    assert len(_warnings(caplog, str(owner))) == 1
    assert str(owner) not in await _offered(db)
    assert controller.deletes == [] and controller.disk_present


@pytest.mark.asyncio
@pytest.mark.parametrize("disk", ["goes", "unread"])
async def test_the_minute_pass_leaves_the_held_vm_alone(db, monkeypatch, disk):
    """The Job may wait for its person for days, past every try of the reaper."""
    owner, controller = await _running_job(db, monkeypatch, "pinned")
    _disk(monkeypatch, controller, disk)
    await _report(db, owner, "pinned")
    await db.execute(
        "UPDATE jobs SET updated_at=now()-interval '3 days' WHERE id=$1", owner
    )
    _manager, reconciler, _store = _start(db, controller, reachable=False)

    await _ticks(db, owner, reconciler, 9)

    assert controller.deletes == []
    assert controller.vm_present and controller.disk_present


@pytest.mark.asyncio
# On the stateless lane the Cancel retention holds the Delete of every such Job
# while it is switched off, as before.
@pytest.mark.parametrize("lane", ["pinned", "pinned_command"])
async def test_delete_gives_the_files_up(db, monkeypatch, lane):
    owner, controller = await _running_job(db, monkeypatch, lane)
    controller.owns_disk = True
    await _report(db, owner, lane)
    # The audit of the row itself needs a charged VM.
    row = AsyncMock(return_value=True)
    monkeypatch.setattr(db, "delete_job", row)

    assert (await _delete_by_person(db, controller, owner))["status"] == "deleted"

    row.assert_awaited_once()
    assert not controller.vm_present and not controller.disk_present
    assert await _open_admissions(db, owner) == []


@pytest.mark.asyncio
@LANES
async def test_a_vm_whose_disk_stays_is_replaced_as_before(db, monkeypatch, lane):
    owner, controller = await _running_job(db, monkeypatch, lane)

    result = await _report(db, owner, lane)

    assert controller.deletes == [{"purge_disk": False}]
    assert controller.disk_present
    assert await _vm(db, owner) == {
        "requested": True,
        "recovering": True,
        "previous_error": "workspace_unavailable",
        "rootdisk": "kept",
    }
    assert await _admissions(db, owner) == [("legacy_vm_recovery_release", "completed")]
    assert result["new_status"] == "paused"
    assert str(owner) in await _offered(db)
    job_dispatcher.trigger_dispatch.assert_called_once()


@pytest.mark.asyncio
@LANES
async def test_a_job_that_was_cancelled_meanwhile_is_not_held(db, monkeypatch, lane):
    owner, controller = await _running_job(db, monkeypatch, lane)
    controller.owns_disk = True
    ask = controller.vm_takes_its_disk

    async def cancelled_while_asked(*args):
        await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", owner)
        return await ask(*args)

    controller.vm_takes_its_disk = cancelled_while_asked

    if lane == "pinned_command":
        assert (await _report(db, owner, lane))["new_status"] == "superseded"
    else:
        with pytest.raises(HTTPException) as lost:
            await _report(db, owner, lane)
        assert lost.value.status_code == 409

    job = await db.get_job(str(owner))
    assert job["status"] == "cancelled"
    assert operator_pause_lift_token(job) == ""
    assert controller.deletes == []
