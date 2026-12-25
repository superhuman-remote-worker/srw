"""A job that ends through a completion command keeps a workspace whose files
could not be saved, and the command is done with it.

Real PostgreSQL, the real admission, finalizer and effect journal; Kubernetes
and the snapshot store are the fakes of the other job-end suites.
"""

from __future__ import annotations

import dataclasses
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from fastapi import HTTPException

from orchestrator.database import postgres
from orchestrator.database.unsaved_workspace import (
    UNSAVED_WORKSPACE_KEY,
    UnsavedWorkspaces,
)
from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import job_workspace_runtime
from orchestrator.services.completion_control import CompletionControl
from orchestrator.services.completion_effects import (
    CompletionEffectDependencies,
    run_completion_workspace_teardown,
)
from orchestrator.services.completion_finalizer import CompletionFinalizer
from orchestrator.services.completion_runtime import CompletionControlBoundary
from orchestrator.services.container_provisioner import WorkspaceRuntimeAuthorityError
from orchestrator.services.job_completion_commands import accept_completion_command
from orchestrator.services.job_controls import JobControlOperations
from orchestrator.services.unsaved_workspace import (
    KEPT_ACTION,
    retry_unsaved_workspaces,
)
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from tests.test_container_idle_wait_real_postgres import write_past_the_guards
from tests.test_job_end_snapshot_hold_real_postgres import (
    S36Snapshots,
    end_job,
    job_intent,
    sweep,
    sweep_sees_only,
)
from tests.test_job_resume_during_workspace_creation_real_postgres import _ops
from tests.test_job_workspace_wake_real_postgres import running_volume_job
from tests.test_unsaved_workspace_real_postgres import (
    _schema_applied,  # noqa: F401
    context_of,
    is_there,
    job_ended_an_hour_ago,
    make_due,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    resume,
    switch_on,  # noqa: F401
    teardown,
    view_of,
    waiting_pod_job,
)
from tests.test_unsaved_workspace_real_postgres import db as _db_fixture

db = _db_fixture


class Store(S36Snapshots):
    """The snapshot store: down, back, or back with captures that fail."""

    captures_fail = False

    def __init__(self, db):
        super().__init__(db)
        self.is_available = False

    @property
    def needs_reprobe(self):
        return not self.is_available

    def comes_back(self):
        self.is_available = True

    async def capture_vm_snapshot(self, job_id, ssh_host, ssh_port, **kwargs):
        if self.captures_fail:
            self.captures.append({"job_id": job_id, **kwargs})
            return False
        return await super().capture_vm_snapshot(job_id, ssh_host, ssh_port, **kwargs)


async def reporting_job(
    db, monkeypatch, *, lane="pinned", end="completed", volume=False
):
    """A running job whose agent has just reported its end, and the finalizer
    that works its command: the status write, then the workspace."""
    w = await (running_volume_job if volume else waiting_pod_job)(
        db, *((monkeypatch,) if volume else ())
    )
    sweep_sees_only(monkeypatch, db, w)
    w.snapshots = Store(db)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    agent_id = lease_token = None
    if lane == "pinned":
        agent_id = await db.fetchval(
            "INSERT INTO agents (config_name, hostname, status) "
            "VALUES ('developer', $1, 'working') RETURNING id",
            f"unsaved-{uuid4().hex[:10]}",
        )
    else:
        lease_token = 71
        await db.execute(
            "INSERT INTO run_queue (unit_id, unit_kind, state, "
            "attempts_since_completion, lease_token, leased_by, last_leased_by, "
            "leased_until, input_seq, consumed_seq) VALUES ($1, 'worker_batch', "
            "'leased', 1, $2, 'pod', 'pod', now() + interval '5 minutes', 4, 3)",
            w.job_id,
            lease_token,
        )
    await write_past_the_guards(
        db,
        "UPDATE jobs SET status='processing', execution_lane=$2, "
        "assigned_agent_id=$3 WHERE id=$1",
        w.job_id,
        lane,
        agent_id,
    )
    accepted = await accept_completion_command(
        db,
        job_id=str(w.job_id),
        payload={
            "should_stop": True,
            "goal_achieved": end == "completed",
            "error": None if end == "completed" else "the agent failed",
            "freeze_data": None,
        },
        lease_token=str(lease_token) if lease_token else None,
        agent_id=str(agent_id) if agent_id else None,
        client_report_id=str(uuid4()),
        requested_by="unsaved-workspace-test",
    )
    w.command_id = accepted.command_id
    w.alerts = []
    w.outputs = []

    async def workflow(runner):
        async def entry():
            return {"entry_status": "processing"}

        async def write_status():
            w.intent = await end_job(db, w, end)
            await db.execute(
                "UPDATE jobs SET assigned_agent_id=NULL WHERE id=$1", w.job_id
            )
            return {"new_status": end}

        await runner.run(name="late_callback_guard", group="entry", callback=entry)
        await runner.run(
            name="main_status_write", group="job_disposition", callback=write_status
        )
        output = await run_completion_workspace_teardown(
            str(w.job_id), runner, dependencies=effects(db, w)
        )
        w.outputs.append(output)
        return {"status": "handled", "actions": output["actions"]}

    w.finalizer = CompletionFinalizer(
        db, workflow=workflow, alert=w.alerts.append, random_source=lambda: 0.0
    )
    return w


def effects(db, w):
    return CompletionEffectDependencies(
        store=db,
        container_provisioner=w.provisioner,
        vm_provisioner=SimpleNamespace(lifecycle_available=False),
        get_container_context=job_workspace_runtime.get_container_context,
        get_vm_context=job_workspace_runtime.get_vm_context,
        archive_and_cleanup_workspace=lambda job_id: teardown(db, w),
        s36_exact_absence_timeout_seconds=lambda: 5.0,
        logger=logging.getLogger("unsaved-workspace-test"),
        recovery_store=VMWorkspaceRecoveryStore(db),
    )


async def command(db, w):
    return dict(
        await db.fetchrow(
            "SELECT state, error_code FROM job_completion_commands WHERE id=$1",
            UUID(w.command_id),
        )
    )


async def now_due(db, w):
    """No wait before the command's next run."""
    await db.execute(
        "UPDATE job_completion_commands SET run_after=now() - interval '1 second' "
        "WHERE id=$1",
        UUID(w.command_id),
    )
    await db.execute(
        "UPDATE completion_effects SET run_after=now() - interval '1 second', "
        "complete_by=now() - interval '1 second' "
        "WHERE producer_id=$1 AND state='pending'",
        UUID(w.command_id),
    )


async def let_it_run(db, w):
    """The finalizer works the command until it is done or parked."""
    for _ in range(12):
        await now_due(db, w)
        await w.finalizer.finalize_command(w.command_id, inline=False)
        if (await command(db, w))["state"] in ("done", "parked"):
            return


async def admissions(db, w):
    rows = await db.fetch(
        "SELECT outcome FROM vm_workspace_cleanup_admissions "
        "WHERE owner_kind='job' AND owner_id=$1 ORDER BY admitted_at",
        w.job_id,
    )
    return [row["outcome"] for row in rows]


async def is_done_and_kept(db, w, reason):
    assert await command(db, w) == {"state": "done", "error_code": None}
    assert w.alerts == []
    assert w.outputs[-1]["teardown_disposition"] == "kept"
    assert KEPT_ACTION in w.outputs[-1]["actions"]
    assert is_there(w)
    view = await view_of(db, w)
    assert (view["state"], view["reason_code"]) == ("unsaved", reason)
    assert view["next_retry_at"] is not None
    record = (await context_of(db, w))[UNSAVED_WORKSPACE_KEY]
    assert record["attempts"] == 1
    # The clean-up leaves it alone, also long after the job's end.
    await job_ended_an_hour_ago(db, w)
    await sweep(w)
    assert is_there(w)


async def is_saved_and_gone(db, w):
    assert "pod" not in w.cluster.resources
    context = await context_of(db, w)
    assert context["snapshot"]["status"] == "available"
    assert UNSAVED_WORKSPACE_KEY not in context
    assert (await job_intent(db, w))["result_kind"] == "settled"


def with_commands_on(ops, db):
    """The job controls of an installation with completion commands: their
    guard refuses a job whose command is not done."""
    runtime = SimpleNamespace(
        dependencies=SimpleNamespace(
            commands_enabled=lambda: True, logger=logging.getLogger(__name__)
        ),
        control=lambda: CompletionControl(db, AsyncMock()),
    )
    return JobControlOperations(
        dataclasses.replace(
            ops.dependencies,
            completion_control=CompletionControlBoundary(runtime),
            completion_control_active_sql=postgres._completion_control_active_sql,
            completion_control_owned_active_sql=(
                postgres._completion_control_owned_active_sql
            ),
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_the_command_is_done_and_the_retry_pass_saves_the_files(
    db, monkeypatch, tmp_path, lane
):
    w = await reporting_job(db, monkeypatch, lane=lane, end="failed")

    await let_it_run(db, w)

    await is_done_and_kept(db, w, "snapshot_store_unavailable")
    # Closed, and not as the deletion it is not.
    assert await admissions(db, w) == ["kept"]

    # Resume says what is wrong, and makes the next try due at once.
    with pytest.raises(HTTPException) as refused:
        await resume(with_commands_on(_ops(tmp_path, db, w.provisioner), db), db, w)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "workspace_files_not_saved"

    w.snapshots.comes_back()
    assert await retry_unsaved_workspaces(w.provisioner, db) == 1
    await is_saved_and_gone(db, w)


@pytest.mark.asyncio
async def test_a_failed_capture_is_the_retry_pass_s_too(db, monkeypatch):
    w = await reporting_job(db, monkeypatch)
    w.snapshots.comes_back()
    w.snapshots.captures_fail = True

    await let_it_run(db, w)

    await is_done_and_kept(db, w, "snapshot_failed")
    assert len(w.snapshots.captures) == 1


@pytest.mark.asyncio
async def test_a_workspace_that_does_not_answer_is_kept_too(db, monkeypatch):
    w = await reporting_job(db, monkeypatch)
    w.snapshots.comes_back()

    async def not_ready(owner):
        raise WorkspaceRuntimeAuthorityError("workspace Pod is not ready")

    monkeypatch.setattr(w.provisioner, "attest_workspace_runtime", not_ready)

    await let_it_run(db, w)

    await is_done_and_kept(db, w, "workspace_unreachable")
    # Nothing was admitted to be deleted.
    assert await admissions(db, w) == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "fails", ["store_down", "capture", "no_answer", "silent_during_the_save"]
)
async def test_on_a_volume_the_command_is_done_and_the_volume_waits(
    db, monkeypatch, tmp_path, fails
):
    """The volume keeps the files without the Pod: nobody has to unpark the
    command, and the job goes on with them."""
    w = await reporting_job(db, monkeypatch, end="failed", volume=True)
    if fails != "store_down":
        w.snapshots.comes_back()
    w.snapshots.captures_fail = fails in ("capture", "silent_during_the_save")
    ops = with_commands_on(_ops(tmp_path, db, w.provisioner), db)

    async def not_ready(owner):
        raise WorkspaceRuntimeAuthorityError("workspace Pod is not ready")

    with monkeypatch.context() as patch:
        if fails == "no_answer":
            patch.setattr(w.provisioner, "attest_workspace_runtime", not_ready)
        elif fails == "silent_during_the_save":
            # Nothing proves that its repository credentials are out of use.
            patch.setattr(
                w.provisioner,
                "_retire_managed_repository_agents",
                AsyncMock(return_value=False),
            )
        await let_it_run(db, w)

    assert await command(db, w) == {"state": "done", "error_code": None}
    assert w.alerts == [] and len(w.outputs) == 1
    if fails in ("no_answer", "silent_during_the_save"):
        assert w.outputs[0]["teardown_disposition"] == "kept" and is_there(w)
        with pytest.raises(HTTPException) as refused:
            await resume(ops, db, w)
        assert refused.value.detail["code"] == "workspace_cleanup_in_progress"
        # The clean-up goes on with the Pod once it answers.
        await job_ended_an_hour_ago(db, w)
        await sweep(w)
    else:
        assert w.outputs[0]["teardown_disposition"] == "completed"
    context = await context_of(db, w)
    assert UNSAVED_WORKSPACE_KEY not in context
    assert set(w.cluster.resources) == {"pvc"}
    assert (context["final_save"]["state"], context["final_save"]["pvc_uid"]) == (
        "due",
        w.claim,
    )

    assert (await resume(ops, db, w))["status"] == "queued"


@pytest.mark.asyncio
async def test_resume_can_give_the_files_up(db, monkeypatch, tmp_path):
    w = await reporting_job(db, monkeypatch, end="failed")
    await let_it_run(db, w)
    ops = with_commands_on(_ops(tmp_path, db, w.provisioner), db)

    answer = await resume(ops, db, w, JobResumeRequest(discard_unsaved_files=True))
    assert answer["status"] == "queued"
    assert "pod" not in w.cluster.resources
    assert UNSAVED_WORKSPACE_KEY not in await context_of(db, w)


async def cut_off_after_the_keep(db, w, monkeypatch):
    """The first run dies after it kept the workspace, before it wrote so."""
    real = VMWorkspaceRecoveryStore.complete_cleanup_permit

    async def dies(self, *args, **kwargs):
        raise RuntimeError("the orchestrator stopped")

    monkeypatch.setattr(VMWorkspaceRecoveryStore, "complete_cleanup_permit", dies)
    await now_due(db, w)
    await w.finalizer.finalize_command(w.command_id, inline=False)
    monkeypatch.setattr(VMWorkspaceRecoveryStore, "complete_cleanup_permit", real)
    assert (await command(db, w))["state"] == "pending"
    assert await admissions(db, w) == [None]


@pytest.mark.asyncio
async def test_a_repeated_command_leaves_a_kept_workspace_to_the_retry_pass(
    db, monkeypatch
):
    w = await reporting_job(db, monkeypatch)
    await cut_off_after_the_keep(db, w, monkeypatch)
    # The store is back, but the retry pass may be reading the files right now.
    w.snapshots.comes_back()

    await let_it_run(db, w)

    await is_done_and_kept(db, w, "snapshot_store_unavailable")
    assert await admissions(db, w) == ["kept"]
    assert w.snapshots.captures == []


@pytest.mark.asyncio
async def test_a_command_repeated_after_the_retry_pass_deleted_the_pod_is_done(
    db, monkeypatch
):
    w = await reporting_job(db, monkeypatch)
    await cut_off_after_the_keep(db, w, monkeypatch)
    w.snapshots.comes_back()
    await make_due(db, w)
    assert await retry_unsaved_workspaces(w.provisioner, db) == 1
    captures = len(w.snapshots.captures)

    await let_it_run(db, w)

    assert await command(db, w) == {"state": "done", "error_code": None}
    assert w.alerts == []
    assert w.outputs[-1]["teardown_disposition"] == "completed"
    assert await admissions(db, w) == ["completed"]
    assert len(w.snapshots.captures) == captures
    await is_saved_and_gone(db, w)


@pytest.mark.asyncio
async def test_without_commands_a_kept_workspace_is_not_recorded_as_released(
    db, monkeypatch
):
    # The same step where completion commands are off.
    w = await reporting_job(db, monkeypatch, end="failed")
    w.intent = await end_job(db, w, "failed")

    async def the_step():
        return await run_completion_workspace_teardown(
            str(w.job_id), None, dependencies=effects(db, w)
        )

    kept = await the_step()

    assert (kept["teardown_disposition"], kept["actions"]) == ("kept", [KEPT_ACTION])
    assert is_there(w)
    assert await admissions(db, w) == ["kept"]
    assert await UnsavedWorkspaces(db).try_now(str(w.job_id))

    # Asked again (the job was resumed and ended once more), the step runs
    # again: "kept" says nothing about the workspace the job has now.
    w.snapshots.comes_back()
    again = await the_step()
    assert again["teardown_disposition"] == "completed"
    assert "k8s workspace released" in again["actions"]
    assert "pod" not in w.cluster.resources
