"""Resume while the workspace of the job's last run is still being cleaned up.

The status change that ends a job retires its workspace at once; saving the
files and deleting the Pod takes longer. A job resumed in between stayed
``paused`` for good, because the clean-up finishes only the workspace of a
finished job. Real PostgreSQL with the real triggers, the real teardown and
the real completion command; Kubernetes and the snapshot store are the fakes
of the other job-end suites.
"""

from __future__ import annotations

import dataclasses
import functools
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator.database.job_end_snapshot_hold import JOB_END_SNAPSHOT_LEASE_SECONDS
from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import job_workspace_runtime
from orchestrator.services.job_assignment import (
    JobAssignmentDependencies,
    JobAssignmentOperations,
)
from orchestrator.services.job_controls import JobControlOperations
from orchestrator.services.job_end_cleanup import refuse_during_workspace_cleanup
from orchestrator.services.job_workspace_wake import job_workspace_needs_wake
from orchestrator.services.unsaved_workspace import (
    KEPT_ACTION,
    retry_unsaved_workspaces,
)
from tests.test_container_idle_wait_real_postgres import (
    job_row,
    write_past_the_guards,
)
from tests.test_job_end_snapshot_hold_real_postgres import (
    end_job,
    eventually,
    job_intent,
    sweep,
    sweep_sees_only,
)
from tests.test_job_resume_during_workspace_creation_real_postgres import (
    _created_with_creation_in_flight,
    _ops,
)
from tests.test_unsaved_workspace_completion_command_real_postgres import (
    Store,
    command,
    let_it_run,
    reporting_job,
    with_commands_on,
)
from tests.test_unsaved_workspace_real_postgres import (
    _schema_applied,  # noqa: F401
    context_of,
    ended_job,
    is_there,
    job_ended_an_hour_ago,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    resume,
    switch_on,  # noqa: F401
    teardown,
    waiting_pod_job,
)
from tests.test_unsaved_workspace_real_postgres import db as _db_fixture

db = _db_fixture

LATER = "workspace_cleanup_in_progress"
AGENT = "00000000-0000-0000-0000-0000000000aa"
ends = pytest.mark.parametrize("end", ["failed", "cancelled"])
lanes = pytest.mark.parametrize("lane", ["pinned", "stateless"])

missing_workspace = functools.partial(
    job_workspace_runtime.resume_missing_workspace,
    dependencies=SimpleNamespace(vm_mode=lambda: "external"),
)


def controls(tmp_path, db, w, *, commands=False, **changes):
    """Resume as the application wires it, for this job's cluster."""
    ops = JobControlOperations(
        dataclasses.replace(
            _ops(tmp_path, db, w.provisioner).dependencies,
            resume_missing_workspace=missing_workspace,
            workspace_context_keys=job_workspace_runtime.WORKSPACE_CONTEXT_KEYS,
            archive_and_cleanup_workspace=lambda job_id: teardown(db, w),
            **changes,
        )
    )
    return with_commands_on(ops, db) if commands else ops


async def job_that_just_ended(db, monkeypatch, *, end, lane="pinned"):
    """Only the status change has happened: nobody has touched the workspace."""
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    w.snapshots = Store(db)
    w.snapshots.comes_back()
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await write_past_the_guards(
        db, "UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane
    )
    w.intent = await end_job(db, w, end)
    return w


async def answers_later(ops, db, w, request=None):
    """Resume answers "later" and changes nothing."""
    before = await job_row(db, w.job_id)
    with pytest.raises(HTTPException) as refused:
        await resume(ops, db, w, request)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == LATER
    assert "still being cleaned up" in refused.value.detail["message"]
    after = await job_row(db, w.job_id)
    assert (after["status"], after["context"]) == (before["status"], before["context"])


async def is_queued_with_a_free_way(db, w):
    """The job waits for the dispatcher, and nothing keeps it from a new
    workspace."""
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert not job_workspace_needs_wake({**row, "id": str(w.job_id)})
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
@ends
@lanes
@pytest.mark.parametrize("commands", [False, True])
async def test_resume_answers_later_until_the_teardown_is_done(
    db, monkeypatch, tmp_path, end, lane, commands
):
    w = await job_that_just_ended(db, monkeypatch, end=end, lane=lane)
    ops = controls(tmp_path, db, w, commands=commands)
    asked = []

    async def in_the_middle_of_the_read(*args, **kwargs):
        await answers_later(ops, db, w, JobResumeRequest(feedback="go on"))
        asked.append("during the read")

    w.snapshots.hook = in_the_middle_of_the_read

    # The window begins with the status change, before any teardown step.
    await answers_later(ops, db, w)
    assert await teardown(db, w) == ["k8s workspace released"]
    assert asked == ["during the read"]

    answer = await resume(ops, db, w, JobResumeRequest(feedback="go on"))
    assert answer["status"] == "queued"
    await is_queued_with_a_free_way(db, w)
    context = await context_of(db, w)
    assert context["queued_feedback"] == "go on"
    assert context["snapshot"]["status"] == "available"


@pytest.mark.asyncio
@lanes
async def test_resume_answers_later_while_the_report_of_the_last_run_is_worked(
    db, monkeypatch, tmp_path, lane
):
    w = await reporting_job(db, monkeypatch, lane=lane, end="failed")
    w.snapshots.comes_back()
    ops = controls(tmp_path, db, w, commands=True)
    asked = []

    async def in_the_middle_of_the_read(*args, **kwargs):
        assert (await job_row(db, w.job_id))["status"] == "failed"
        await answers_later(ops, db, w)
        asked.append("during the read")

    w.snapshots.hook = in_the_middle_of_the_read

    await let_it_run(db, w)

    assert asked == ["during the read"]
    assert await command(db, w) == {"state": "done", "error_code": None}
    assert (await resume(ops, db, w))["status"] == "queued"
    await is_queued_with_a_free_way(db, w)


@pytest.mark.asyncio
async def test_a_parked_report_keeps_its_own_answer(db, monkeypatch, tmp_path):
    # Only an administrator moves a parked report, so "later" would be wrong.
    w = await job_that_just_ended(db, monkeypatch, end="failed")
    parked = HTTPException(409, {"code": "completion_parked", "message": "parked"})
    ops = controls(
        tmp_path,
        db,
        w,
        completion_control=SimpleNamespace(guard=AsyncMock(side_effect=parked)),
    )

    with pytest.raises(HTTPException) as refused:
        await resume(ops, db, w)

    assert refused.value.detail["code"] == "completion_parked"


@pytest.mark.asyncio
@ends
@lanes
async def test_an_end_nobody_works_on_is_finished_by_the_clean_up(
    db, monkeypatch, tmp_path, end, lane
):
    w = await job_that_just_ended(db, monkeypatch, end=end, lane=lane)
    ops = controls(tmp_path, db, w)
    await sweep(w)
    await answers_later(ops, db, w)

    await job_ended_an_hour_ago(db, w)
    await sweep(w)

    if end == "cancelled":
        # Nobody saved the files, so they are saved first. Resume says so, and
        # makes that due now.
        assert is_there(w)
        with pytest.raises(HTTPException) as refused:
            await resume(ops, db, w)
        assert refused.value.detail["code"] == "workspace_files_not_saved"
        assert await retry_unsaved_workspaces(w.provisioner, db) == 1
        assert (await context_of(db, w))["snapshot"]["status"] == "available"
    assert "pod" not in w.cluster.resources
    assert (await resume(ops, db, w))["status"] == "queued"
    await is_queued_with_a_free_way(db, w)


@pytest.mark.asyncio
@ends
@lanes
async def test_a_job_that_ended_asleep_waits_for_its_storage_only(
    db, monkeypatch, tmp_path, end, lane
):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    await write_past_the_guards(
        db, "UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane
    )
    assert (await w.service.release_job(str(w.job_id))).state == "released"
    if end == "cancelled":
        assert await db.cancel_job(str(w.job_id))
    else:
        assert await db.update_job_status(str(w.job_id), status=end)
    ops = controls(tmp_path, db, w)
    await answers_later(ops, db, w)

    await sweep(w)

    assert (await resume(ops, db, w))["status"] == "queued"
    await is_queued_with_a_free_way(db, w)


@pytest.mark.asyncio
async def test_a_job_that_sleeps_resumes_as_before(db, monkeypatch, tmp_path):
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    assert (await w.service.release_job(str(w.job_id))).state == "released"
    ops = controls(tmp_path, db, w)

    answer = await resume(ops, db, w, JobResumeRequest(feedback="go on"))

    assert answer["status"] == "queued"
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["workspace_container"]["status"] == "suspended"
    assert job_workspace_needs_wake({**row, "id": str(w.job_id)})
    # And a second click on it.
    assert (await resume(ops, db, w))["status"] == "queued"


@pytest.mark.asyncio
async def test_a_job_a_person_paused_resumes_as_before(db, monkeypatch, tmp_path):
    w = await waiting_pod_job(db)
    await write_past_the_guards(
        db, "UPDATE jobs SET status='paused', freeze_data=NULL WHERE id=$1", w.job_id
    )

    assert (await resume(controls(tmp_path, db, w), db, w))["status"] == "queued"

    assert (await job_row(db, w.job_id))["status"] == "paused"
    assert is_there(w)


@pytest.mark.asyncio
@ends
async def test_a_job_that_ended_while_its_workspace_started_answers_later(
    db, monkeypatch, tmp_path, end
):
    job_id, _, _, provider, _ = await _created_with_creation_in_flight(db, monkeypatch)
    w = SimpleNamespace(job_id=job_id, provisioner=provider)
    if end == "cancelled":
        assert await db.cancel_job(str(job_id))
    else:
        assert await db.update_job_status(str(job_id), status=end)

    await answers_later(controls(tmp_path, db, w), db, w)


VM_CONTRACT = {
    "version": 1,
    "requested_backend": "vm",
    "assigned_backend": "vm",
    "assignment_source": "test",
}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "goes_on_elsewhere",
    [
        {"context": {"_workspace_contract": VM_CONTRACT}},
        {
            "context": {"inherits_parent_workspace": True},
            "parent_job_id": "00000000-0000-0000-0000-0000000000bb",
        },
    ],
    ids=["in_its_vm", "in_its_parents_workspace"],
)
async def test_a_job_that_goes_on_elsewhere_does_not_wait_for_a_container(
    db, monkeypatch, goes_on_elsewhere
):
    w = await job_that_just_ended(db, monkeypatch, end="failed")
    job = await job_row(db, w.job_id)
    with pytest.raises(HTTPException):
        await refuse_during_workspace_cleanup(
            db, str(w.job_id), job, teardown=None, provisioner=None
        )
    context = {**job["context"], **goes_on_elsewhere["context"]}
    job = {**job, **goes_on_elsewhere, "context": context}

    await refuse_during_workspace_cleanup(
        db, str(w.job_id), job, teardown=None, provisioner=None
    )


@pytest.mark.asyncio
async def test_a_cancel_that_is_not_finished_answers_later(db, monkeypatch, tmp_path):
    w = await job_that_just_ended(db, monkeypatch, end="cancelled", lane="stateless")
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context = context || "
        """'{"_stateless_cancel_cleanup_pending": true}'::jsonb WHERE id=$1""",
        w.job_id,
    )

    await answers_later(controls(tmp_path, db, w), db, w)


# -- jobs that were resumed too early before this check existed ---------------


async def queued_too_early(db, w, *, end, lane):
    """What Resume wrote until then."""
    queued = {"queued_feedback": "first", "queued_feedback_reason": "resumed"}
    if lane == "stateless":
        assert await db.prepare_stateless_job_for_workspace_resume(
            str(w.job_id),
            "workspace_container",
            queued,
            expected_status=end,
            keep_workspace_container=True,
        )
    else:
        assert await db.queue_job_for_resume(str(w.job_id), queued, expected_status=end)


async def is_stuck(db, w):
    """Nothing finishes the workspace of the queued job any more."""
    await job_ended_an_hour_ago(db, w)
    await sweep(w)
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["workspace_container"]["status"] == "retiring_process_zero"
    assert (await job_intent(db, w))["settled_at"] is None


async def resumed_too_early(db, w, *, end, lane):
    await queued_too_early(db, w, end=end, lane=lane)
    await is_stuck(db, w)


async def goes_back_to_its_end(ops, db, w, end):
    with pytest.raises(HTTPException) as refused:
        await resume(ops, db, w, JobResumeRequest(feedback="second"))
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == LATER
    assert (await job_row(db, w.job_id))["status"] == end


async def goes_on(ops, db, w):
    answer = await resume(ops, db, w, JobResumeRequest(feedback="second"))
    assert answer["status"] == "queued"
    await is_queued_with_a_free_way(db, w)


@pytest.mark.asyncio
@ends
@lanes
async def test_resume_frees_a_job_that_was_resumed_too_early(
    db, monkeypatch, tmp_path, end, lane
):
    w = await job_that_just_ended(db, monkeypatch, end=end, lane=lane)
    await resumed_too_early(db, w, end=end, lane=lane)
    ops = controls(tmp_path, db, w)

    await goes_back_to_its_end(ops, db, w, end)

    # Its end is worked at once, with the files saved, and the clean-up does
    # not delete the workspace before that.
    await sweep(w)

    async def is_cleaned_up():
        return (await job_intent(db, w))["settled_at"] is not None

    await eventually(is_cleaned_up)
    assert len(w.snapshots.captures) == 1
    assert (await context_of(db, w))["snapshot"]["status"] == "available"
    await goes_on(ops, db, w)


@pytest.mark.asyncio
@ends
@lanes
async def test_resume_frees_a_job_that_was_resumed_while_its_files_were_read(
    db, monkeypatch, tmp_path, end, lane
):
    w = await job_that_just_ended(db, monkeypatch, end=end, lane=lane)

    async def the_early_resume(*args, **kwargs):
        w.snapshots.hook = None
        await queued_too_early(db, w, end=end, lane=lane)

    w.snapshots.hook = the_early_resume
    with pytest.raises(RuntimeError, match="teardown is incomplete"):
        await teardown(db, w)
    await is_stuck(db, w)
    ops = controls(tmp_path, db, w)

    await goes_back_to_its_end(ops, db, w, end)

    async def is_cleaned_up():
        return (await job_intent(db, w))["settled_at"] is not None

    await eventually(is_cleaned_up)
    assert (await context_of(db, w))["snapshot"]["status"] == "available"
    await goes_on(ops, db, w)


@pytest.mark.asyncio
@lanes
async def test_the_clean_up_frees_it_when_its_end_is_cut_off_again(
    db, monkeypatch, tmp_path, lane
):
    w = await job_that_just_ended(db, monkeypatch, end="failed", lane=lane)
    await resumed_too_early(db, w, end="failed", lane=lane)
    ops = controls(tmp_path, db, w)
    ops = JobControlOperations(
        dataclasses.replace(ops.dependencies, archive_and_cleanup_workspace=None)
    )
    await goes_back_to_its_end(ops, db, w, "failed")
    # Under the hold no pass deletes the workspace, and none makes the hold longer.
    # The times are compared: moved back below, a longer hold would run out as well.
    times = (
        "SELECT eligible_after, next_attempt_at "
        "FROM managed_repository_workspace_cleanup_intents WHERE id=$1"
    )
    held_until = tuple(await db.fetchrow(times, w.intent["id"]))
    for _ in range(3):
        await sweep(w)
    assert is_there(w)
    assert tuple(await db.fetchrow(times, w.intent["id"])) == held_until

    # The hold runs out: both times of the record lie that far back.
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET eligible_after = eligible_after - make_interval(secs => $2), "
        "next_attempt_at = next_attempt_at - make_interval(secs => $2) "
        "WHERE id=$1",
        w.intent["id"],
        float(JOB_END_SNAPSHOT_LEASE_SECONDS + 1),
    )
    await sweep(w)

    await goes_on(ops, db, w)


@pytest.mark.asyncio
async def test_the_end_of_an_idle_release_is_not_taken_for_a_job_s_end(
    db, monkeypatch, tmp_path
):
    # A paused job whose release is not finished sleeps, it did not end.
    w = await job_that_just_ended(db, monkeypatch, end="failed")
    await resumed_too_early(db, w, end="failed", lane="pinned")
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET lifecycle_fingerprint = lifecycle_fingerprint - 'admitted_by' "
        "WHERE id=$1",
        w.intent["id"],
    )

    assert (await resume(controls(tmp_path, db, w), db, w))["status"] == "queued"

    assert (await job_row(db, w.job_id))["status"] == "paused"


# -- the administrator's manual assignment ------------------------------------


def assignment(db, w, **ports):
    async def proceed(job):
        return "proceed", job, None

    return JobAssignmentOperations(
        JobAssignmentDependencies(
            store=db,
            logger=logging.getLogger(__name__),
            require_admin=AsyncMock(),
            vm_mode=lambda: "external",
            completion_commands_enabled=lambda: False,
            prepare_job_workspace_runtime=proceed,
            prepare_job_repository_before_claim=AsyncMock(return_value=True),
            resume_missing_workspace=missing_workspace,
            guard_completion_control=AsyncMock(),
            claim_completion_control=AsyncMock(),
            abort_completion_control_claim=AsyncMock(),
            completion_resume_guard_kwargs=dict,
            dispatch_job_to_agent=AsyncMock(return_value=True),
            resume_job_on_agent=AsyncMock(return_value=True),
            trigger_dispatch=MagicMock(),
            archive_and_cleanup_workspace=lambda job_id: teardown(db, w),
            **ports,
        )
    )


@pytest.mark.asyncio
async def test_a_manual_assignment_waits_for_a_volume_that_is_going(db, monkeypatch):
    w = await job_that_just_ended(db, monkeypatch, end="failed")
    assert await teardown(db, w) == ["k8s workspace released"]
    volume = {"state": "saved", "pvc_uid": str(uuid4()), "runtime_incarnation": None}
    assert await db.merge_job_context(str(w.job_id), {"final_save": volume})
    claims = AsyncMock(return_value=("deleting", volume["pvc_uid"]))
    ops = assignment(
        db, w, container_provisioner=SimpleNamespace(read_volume_claim=claims)
    )

    with pytest.raises(HTTPException) as refused:
        await ops.assign(str(w.job_id), AGENT)

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == LATER
    assert (await job_row(db, w.job_id))["status"] == "failed"
    claims.return_value = ("gone", None)
    assert (await ops.assign(str(w.job_id), AGENT))["status"] == "queued"


@pytest.mark.asyncio
async def test_a_manual_assignment_waits_too(db, monkeypatch):
    w = await job_that_just_ended(db, monkeypatch, end="failed")
    ops = assignment(db, w)

    with pytest.raises(HTTPException) as refused:
        await ops.assign(str(w.job_id), AGENT)

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == LATER
    assert (await job_row(db, w.job_id))["status"] == "failed"

    assert await teardown(db, w) == ["k8s workspace released"]
    assert (await ops.assign(str(w.job_id), AGENT))["status"] == "queued"
    await is_queued_with_a_free_way(db, w)


@pytest.mark.asyncio
async def test_a_manual_assignment_does_not_leave_unsaved_files_behind(db, monkeypatch):
    w = await ended_job(db, monkeypatch, end="failed")
    assert await teardown(db, w) == [KEPT_ACTION]

    with pytest.raises(HTTPException) as refused:
        await assignment(db, w).assign(str(w.job_id), AGENT)

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "workspace_files_not_saved"
    assert (await job_row(db, w.job_id))["status"] == "failed"
    assert is_there(w)
