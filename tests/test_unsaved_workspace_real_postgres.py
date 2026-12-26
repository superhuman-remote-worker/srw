"""A finished job's workspace whose files could not be saved, on real PostgreSQL.

The harness is ``tests/test_job_end_snapshot_hold_real_postgres.py``'s: the
terminal-status trigger, the cleanup intents, the clean-up's replay and the
job's teardown are real; Kubernetes and the snapshot service are fakes.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from kubernetes import client

from orchestrator.database.unsaved_workspace import (
    UNSAVED_WORKSPACE_KEY,
    UnsavedWorkspaces,
    unsaved_workspace_keep_days,
)
from orchestrator.services import (
    job_diff_review,
    job_end_teardown,
    thread_retirement,
    unsaved_workspace,
)
from orchestrator.services.container_lifecycle_view import container_job_lifecycle_view
from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services.job_workspace_wake import job_workspace_needs_wake
from orchestrator.services.container_provisioner import (
    WorkspaceCleanupOutcome,
    WorkspaceRuntimeAuthorityError,
)
from orchestrator.services.job_end_snapshot_hold import JobEndSnapshotHold
from orchestrator.services.unsaved_workspace import KEPT_ACTION
from tests.test_b04_lane_c_job_diff import (
    BASELINE,
    _baseline_patches,
    _ops as diff_ops,
    _project,
    _reject_patches,
)
from tests.test_container_idle_release_real_postgres import (
    FakeSnapshots,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
    waiting_pod_job,
)
from tests.test_container_idle_wait_real_postgres import approve, job_row
from tests.test_job_end_snapshot_hold_real_postgres import (
    end_job,
    held_until,
    job_intent,
    sweep,
    sweep_sees_only,
    teardown_dependencies,
)
from tests.test_job_resume_during_workspace_creation_real_postgres import _ops

db = _db_fixture


class BrokenSnapshots(FakeSnapshots):
    """A snapshot service whose captures fail while ``broken``."""

    broken = True

    async def capture_vm_snapshot(self, job_id, ssh_host, ssh_port, **kwargs):
        if not self.broken:
            return await super().capture_vm_snapshot(
                job_id, ssh_host, ssh_port, **kwargs
            )
        self.captures.append({"job_id": job_id, **kwargs})
        await self.db.merge_snapshot_context(
            job_id, {"status": "capture_failed", "error": "upload failed"}
        )
        return False


async def ended_job(db, monkeypatch, *, end="completed", snapshots=None):
    """A job that has just ended on a live Pod, with its snapshot service."""
    w = await waiting_pod_job(db)
    sweep_sees_only(monkeypatch, db, w)
    w.snapshots = snapshots or BrokenSnapshots(db)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    w.intent = await end_job(db, w, end)
    return w


async def teardown(db, w, **kwargs):
    return await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w), **kwargs
    )


async def context_of(db, w):
    return (await job_row(db, w.job_id))["context"]


async def view_of(db, w):
    return container_job_lifecycle_view(await job_row(db, w.job_id))


async def make_due(db, w):
    assert await UnsavedWorkspaces(db).try_now(str(w.job_id))


async def move_kept_until(db, w, delta):
    """Move the end of the keeping, in the record and in the hold."""
    await db.execute(
        "UPDATE jobs SET context = jsonb_set(context, "
        "ARRAY[$2::text, 'kept_until'], to_jsonb(now() + $3::interval)) WHERE id=$1",
        w.job_id,
        UNSAVED_WORKSPACE_KEY,
        delta,
    )
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET eligible_after = now() + $2::interval WHERE id = $1",
        w.intent["id"],
        delta,
    )


async def job_ended_an_hour_ago(db, w):
    """The admission's own ten minutes no longer hold the clean-up off."""
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET next_attempt_at = now() - interval '1 hour' WHERE id=$1",
        w.intent["id"],
    )


def is_there(w):
    return w.cluster.delete_attempts == 0 and "pod" in w.cluster.resources


def moment(text):
    return datetime.fromisoformat(text)


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["completed", "failed", "cancelled"])
async def test_a_workspace_whose_captures_both_failed_is_kept(db, monkeypatch, end):
    w = await ended_job(db, monkeypatch, end=end)

    # The job's end goes on as if the teardown were done.
    assert await teardown(db, w) == [KEPT_ACTION]

    assert [c.get("strict_terminal") for c in w.snapshots.captures] == [True, None]
    row = await job_row(db, w.job_id)
    assert row["status"] == end
    now = datetime.now(timezone.utc)
    view = await view_of(db, w)
    assert view["state"] == "unsaved"
    assert view["reason_code"] == "snapshot_failed"
    assert abs(moment(view["since"]) - now) < timedelta(minutes=1)
    assert abs(moment(view["next_retry_at"]) - now - timedelta(minutes=5)) < timedelta(
        minutes=1
    )
    assert abs(moment(view["kept_until"]) - now - timedelta(days=7)) < timedelta(
        minutes=1
    )
    # The clean-up leaves it alone, also long after the job's end.
    await job_ended_an_hour_ago(db, w)
    await sweep(w)
    assert is_there(w)


@pytest.mark.asyncio
async def test_a_kept_workspace_is_saved_and_deleted_once_the_store_works(
    db, monkeypatch
):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)

    # Not due yet: nothing is read.
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 0
    assert len(w.snapshots.captures) == 2

    w.snapshots.broken = False
    await make_due(db, w)
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 1

    context = await context_of(db, w)
    assert context["snapshot"]["status"] == "available"
    assert context["workspace_container"]["status"] == "deleted"
    assert UNSAVED_WORKSPACE_KEY not in context
    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"
    assert await view_of(db, w) is None


@pytest.mark.asyncio
async def test_every_failed_try_waits_longer_and_does_not_keep_it_longer(
    db, monkeypatch
):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    first = await view_of(db, w)

    waits = []
    for _ in range(6):
        await make_due(db, w)
        assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 0
        view = await view_of(db, w)
        waits.append(
            round(
                (
                    moment(view["next_retry_at"]) - datetime.now(timezone.utc)
                ).total_seconds()
                / 60
            )
        )
        assert view["since"] == first["since"]
        assert view["kept_until"] == first["kept_until"]

    assert waits == [30, 120, 480, 1440, 1440, 1440]
    assert is_there(w)


@pytest.mark.asyncio
async def test_the_clean_up_deletes_it_when_its_time_has_passed(db, monkeypatch):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    await job_ended_an_hour_ago(db, w)
    await move_kept_until(db, w, timedelta(seconds=-1))

    await sweep(w)

    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"
    # What is left of the record does not claim a workspace that is gone.
    assert await view_of(db, w) is None


@pytest.mark.asyncio
async def test_a_try_that_would_come_after_the_end_is_not_promised(db, monkeypatch):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    await move_kept_until(db, w, timedelta(minutes=10))
    await make_due(db, w)

    await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db)

    assert (await view_of(db, w))["next_retry_at"] is None


@pytest.mark.asyncio
async def test_zero_days_keep_it_until_the_job_is_deleted(db, monkeypatch):
    monkeypatch.setenv("WORKSPACE_UNSAVED_KEEP_DAYS", "0")
    w = await ended_job(db, monkeypatch)

    await teardown(db, w)

    view = await view_of(db, w)
    assert view["kept_until"] is None
    assert view["next_retry_at"] is not None
    assert await held_until(db, w.intent["id"]) > datetime.now(
        timezone.utc
    ) + timedelta(days=3650)


@pytest.mark.parametrize(
    ("value", "days"), [(None, 7), ("", 7), ("x", 7), ("-1", 7), ("0", 0), ("30", 30)]
)
def test_the_keep_days_setting(monkeypatch, value, days):
    monkeypatch.delenv("WORKSPACE_UNSAVED_KEEP_DAYS", raising=False)
    if value is not None:
        monkeypatch.setenv("WORKSPACE_UNSAVED_KEEP_DAYS", value)
    assert unsaved_workspace_keep_days() == days


@pytest.mark.asyncio
async def test_a_store_that_refuses_writes_costs_the_job_end_no_capture(
    db, monkeypatch
):
    w = await ended_job(db, monkeypatch)
    w.snapshots.write_answer = False

    assert await teardown(db, w) == [KEPT_ACTION]

    assert w.snapshots.captures == []
    assert (await view_of(db, w))["reason_code"] == "snapshot_store_unavailable"
    assert is_there(w)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("service", "kept"),
    [
        pytest.param(None, False, id="no-service"),
        pytest.param(
            SimpleNamespace(is_available=False, needs_reprobe=False),
            False,
            id="no-store-configured",
        ),
        pytest.param(
            SimpleNamespace(is_available=False, needs_reprobe=True),
            True,
            id="configured-store-has-not-answered-yet",
        ),
    ],
)
async def test_only_an_installation_with_a_snapshot_store_keeps_workspaces(
    db, monkeypatch, service, kept
):
    w = await ended_job(db, monkeypatch)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", service)

    actions = await teardown(db, w)

    assert actions == [KEPT_ACTION if kept else "k8s workspace released"]
    assert ("pod" in w.cluster.resources) is kept


@pytest.mark.asyncio
async def test_a_live_workspace_that_does_not_answer_is_kept(db, monkeypatch):
    w = await ended_job(db, monkeypatch)

    async def not_ready(owner):
        raise WorkspaceRuntimeAuthorityError("workspace Pod is not ready")

    monkeypatch.setattr(w.provisioner, "attest_workspace_runtime", not_ready)

    assert await teardown(db, w) == [KEPT_ACTION]

    assert (await view_of(db, w))["reason_code"] == "workspace_unreachable"
    assert is_there(w)


@pytest.mark.asyncio
async def test_a_workspace_nothing_ever_worked_in_is_not_kept(db, monkeypatch):
    w = await ended_job(db, monkeypatch)
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET lifecycle_fingerprint = jsonb_set(lifecycle_fingerprint, "
        "'{runtime_status}', '\"creating\"') WHERE id=$1",
        w.intent["id"],
    )

    async def not_ready(owner):
        raise WorkspaceRuntimeAuthorityError("workspace Pod is not ready")

    monkeypatch.setattr(w.provisioner, "attest_workspace_runtime", not_ready)

    with pytest.raises(WorkspaceRuntimeAuthorityError):
        await teardown(db, w)
    assert await view_of(db, w) is None


@pytest.mark.asyncio
async def test_a_kept_workspace_without_its_pod_stays_until_its_time_has_passed(
    db, monkeypatch
):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    await make_due(db, w)
    monkeypatch.setattr(
        w.provisioner, "workspace_pod_authority", _answers("exact_absent")
    )

    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 0

    assert (await view_of(db, w))["reason_code"] == "workspace_unreachable"
    assert len(w.snapshots.captures) == 2
    assert is_there(w)


def _answers(value):
    async def answer(*args, **kwargs):
        return value

    return answer


@pytest.mark.asyncio
async def test_deleting_the_job_deletes_a_kept_workspace_without_another_try(
    db, monkeypatch
):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    tries = len(w.snapshots.captures)

    assert await teardown(db, w, by_person=True) == ["k8s workspace released"]

    assert len(w.snapshots.captures) == tries
    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
async def test_deleting_a_job_never_keeps_its_workspace(db, monkeypatch):
    w = await ended_job(db, monkeypatch)

    assert await teardown(db, w, by_person=True) == ["k8s workspace released"]


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["failed", "cancelled"])
async def test_a_resume_saves_the_kept_files_first(db, monkeypatch, tmp_path, end):
    w = await ended_job(db, monkeypatch, end=end)
    await teardown(db, w)
    ops = _ops(tmp_path, db, w.provisioner)

    with pytest.raises(HTTPException) as refused:
        await ops._resume_job_internal(
            str(w.job_id), user=None, job=await db.get_job(str(w.job_id))
        )

    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "workspace_files_not_saved"
    assert is_there(w)
    # The refusal made the next try due.
    w.snapshots.broken = False
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 1
    assert (await context_of(db, w))["snapshot"]["status"] == "available"


async def resume(ops, db, w, request=None):
    return await ops._resume_job_internal(
        str(w.job_id),
        user=None,
        job=await db.get_job(str(w.job_id)),
        request=request,
    )


GIVE_UP = JobResumeRequest(feedback="go on", discard_unsaved_files=True)


async def is_queued_for_a_new_workspace(db, w):
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert UNSAVED_WORKSPACE_KEY not in row["context"]
    assert not job_workspace_needs_wake({**row, "id": str(w.job_id)})
    assert container_job_lifecycle_view(row) is None
    assert (await job_intent(db, w))["result_kind"] == "settled"
    assert "pod" not in w.cluster.resources


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["failed", "cancelled"])
async def test_a_person_can_resume_without_the_unsaved_files(
    db, monkeypatch, tmp_path, end
):
    # A store that never takes the files: only a person can say that the job
    # goes on without them.
    w = await ended_job(db, monkeypatch, end=end)
    assert await teardown(db, w) == [KEPT_ACTION]
    tries = len(w.snapshots.captures)
    ops = _ops(tmp_path, db, w.provisioner)
    # Without the field the files stay the job's, also in a body without it.
    with pytest.raises(HTTPException) as refused:
        await resume(ops, db, w, JobResumeRequest(feedback="go on"))
    assert refused.value.detail["code"] == "workspace_files_not_saved"
    assert "discard_unsaved_files" in refused.value.detail["message"]
    assert is_there(w)

    assert (await resume(ops, db, w, GIVE_UP))["status"] == "queued"

    assert len(w.snapshots.captures) == tries
    await is_queued_for_a_new_workspace(db, w)
    assert (await context_of(db, w))["queued_feedback"] == "go on"


@pytest.mark.asyncio
async def test_a_kept_workspace_that_does_not_answer_gets_no_second_one_beside_it(
    db, monkeypatch, tmp_path
):
    # A Pod that runs may still use the job's repository credentials. Nothing
    # deletes it before it could be asked to stop (Delete neither).
    w = await ended_job(db, monkeypatch, end="failed")
    attest = w.provisioner.attest_workspace_runtime

    async def not_ready(owner):
        raise WorkspaceRuntimeAuthorityError("workspace Pod is not ready")

    monkeypatch.setattr(w.provisioner, "attest_workspace_runtime", not_ready)
    assert await teardown(db, w) == [KEPT_ACTION]
    ops = _ops(tmp_path, db, w.provisioner)

    for request in (GIVE_UP, None):
        with pytest.raises(HTTPException) as refused:
            await resume(ops, db, w, request)
        assert refused.value.status_code == 409
        assert refused.value.detail == "Workspace cleanup is still pending"
    assert is_there(w)
    row = await job_row(db, w.job_id)
    assert row["status"] == "failed"
    assert container_job_lifecycle_view(row) is None

    monkeypatch.setattr(w.provisioner, "attest_workspace_runtime", attest)
    assert (await resume(ops, db, w))["status"] == "queued"
    await is_queued_for_a_new_workspace(db, w)


@pytest.mark.asyncio
async def test_a_silent_pod_that_an_administrator_deleted_is_given_up_by_a_person(
    db, monkeypatch, tmp_path
):
    # The way out that docs/troubleshooting.md gives.
    w = await ended_job(db, monkeypatch, end="failed")

    async def not_ready(owner):
        raise WorkspaceRuntimeAuthorityError("workspace Pod is not ready")

    monkeypatch.setattr(w.provisioner, "attest_workspace_runtime", not_ready)
    assert await teardown(db, w) == [KEPT_ACTION]
    ops = _ops(tmp_path, db, w.provisioner)

    pod = w.cluster.resources["pod"]
    pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
    pod.status.phase = "Failed"
    for container in pod.status.container_statuses:
        container.ready = False
        container.state = client.V1ContainerState(
            terminated=client.V1ContainerStateTerminated(exit_code=137)
        )
    await sweep(w)
    assert is_there(w)
    with pytest.raises(HTTPException) as refused:
        await resume(ops, db, w)
    assert refused.value.detail["code"] == "workspace_files_not_saved"

    assert (await resume(ops, db, w, GIVE_UP))["status"] == "queued"
    await is_queued_for_a_new_workspace(db, w)


@pytest.mark.asyncio
async def test_no_second_workspace_while_the_kept_one_is_being_deleted(
    db, monkeypatch, tmp_path
):
    w = await ended_job(db, monkeypatch, end="failed")
    await teardown(db, w)
    ops = _ops(tmp_path, db, w.provisioner)
    reconcile = w.provisioner.reconcile_workspace_cleanup_intent
    monkeypatch.setattr(
        w.provisioner,
        "reconcile_workspace_cleanup_intent",
        _answers(WorkspaceCleanupOutcome("retryable")),
    )

    for request in (GIVE_UP, None):
        with pytest.raises(HTTPException) as refused:
            await resume(ops, db, w, request)
        assert refused.value.status_code == 409
        assert refused.value.detail == "Workspace cleanup is still pending"
    assert (await job_row(db, w.job_id))["status"] == "failed"

    # The choice stands: a try that was running cannot keep it again, and the
    # clean-up deletes it without another request.
    assert not await UnsavedWorkspaces(db).keep(
        str(w.job_id), str(w.runtime), "snapshot_failed"
    )
    assert await UnsavedWorkspaces(db).claim_due() is None
    monkeypatch.setattr(w.provisioner, "reconcile_workspace_cleanup_intent", reconcile)
    await sweep(w)
    assert "pod" not in w.cluster.resources
    assert (await resume(ops, db, w))["status"] == "queued"


@pytest.mark.asyncio
async def test_a_resume_right_after_the_files_were_saved_waits_for_the_deletion(
    db, monkeypatch, tmp_path
):
    # A job queued before its old Pod is gone would wait for it for ever.
    w = await ended_job(db, monkeypatch, end="failed")
    await teardown(db, w)
    ops = _ops(tmp_path, db, w.provisioner)
    await UnsavedWorkspaces(db).let_go(str(w.job_id), str(w.runtime))

    assert (await resume(ops, db, w))["status"] == "queued"

    assert "pod" not in w.cluster.resources
    assert not job_workspace_needs_wake(
        {**await job_row(db, w.job_id), "id": str(w.job_id)}
    )


@pytest.mark.asyncio
async def test_a_job_without_a_kept_workspace_ignores_the_field(
    db, monkeypatch, tmp_path
):
    w = await ended_job(db, monkeypatch, end="failed")
    w.snapshots.broken = False
    assert await teardown(db, w) == ["k8s workspace released"]

    answer = await resume(
        _ops(tmp_path, db, w.provisioner),
        db,
        w,
        JobResumeRequest(discard_unsaved_files=True),
    )

    assert answer["status"] == "queued"
    assert (await context_of(db, w))["snapshot"]["status"] == "available"


@pytest.mark.asyncio
async def test_a_request_never_puts_the_hold_of_a_kept_workspace_back(db, monkeypatch):
    """A renewal can land between the keeping and the request's return: its
    lease then reads as the kept time, and must stay."""
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    kept = await held_until(db, w.intent["id"])
    hold = JobEndSnapshotHold(db, job_id=str(w.job_id), runtime_incarnation=w.runtime)

    await hold.start()
    await hold.close()

    assert await held_until(db, w.intent["id"]) == kept


@pytest.mark.asyncio
async def test_two_replicas_do_not_try_the_same_workspace(db, monkeypatch):
    w = await ended_job(db, monkeypatch)
    await teardown(db, w)
    await make_due(db, w)

    claims = await asyncio.gather(
        *(UnsavedWorkspaces(db).claim_due() for _ in range(4))
    )

    assert [claim for claim in claims if claim is not None] == [
        (str(w.job_id), w.runtime)
    ]
    # A try cut off by a restart is due again after the longest healthy read.
    view = await view_of(db, w)
    assert moment(view["next_retry_at"]) > datetime.now(timezone.utc) + timedelta(
        minutes=60
    )


# A person ends the review of a job: the request answers, and the job's last
# snapshot and the deletion of its Pod follow in the background.


@pytest.fixture(params=["pinned", "stateless"])
def lane(request):
    return request.param


async def job_in_review(db, monkeypatch, lane, snapshots):
    """A job that waits for its review on a live Pod."""
    w = await waiting_pod_job(db, lane=lane)
    sweep_sees_only(monkeypatch, db, w)
    w.snapshots = snapshots
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        w.job_id,
        json.dumps({"freeze_type": "job_complete", "summary": "done"}),
    )
    if lane == "stateless":
        # The worker that brought the job here is done with it.
        await db.execute(
            "INSERT INTO run_queue (unit_id, unit_kind, state, lease_token, "
            "input_seq, consumed_seq) VALUES ($1, 'worker_batch', 'done', 3, 1, 1) "
            "ON CONFLICT (unit_id) DO NOTHING",
            w.job_id,
        )
    return w


async def decide_the_diff(db, w, how, archive):
    """Accept or reject the diff of the job's cloud folder, whose copy, project
    and cloud are fakes."""
    await db.update_job_cloud_diff(
        str(w.job_id), baseline_commit=BASELINE, diff_status="pending"
    )
    store = SimpleNamespace(
        get_project=AsyncMock(return_value=_project()),
        update_job_cloud_diff=db.update_job_cloud_diff,
        update_job_merge_status=db.update_job_merge_status,
        update_job_status=db.update_job_status,
        merge_job_context=db.merge_job_context,
    )
    dependencies, _ = diff_ops(
        store=store,
        control=SimpleNamespace(
            get=None,
            guard=AsyncMock(),
            claim=AsyncMock(return_value=None),
            abort=AsyncMock(),
        ),
        archive_and_cleanup_workspace=archive,
    )
    decide, cloud = {
        "diff_accept": (job_diff_review.accept_job_diff, _baseline_patches),
        "diff_reject": (job_diff_review.reject_job_diff, _reject_patches),
    }[how]
    async with cloud():
        await decide(
            job_id=str(w.job_id),
            user={"id": str(uuid4()), "is_admin": True},
            authorized_job={
                **await db.get_job(str(w.job_id)),
                "project_id": str(uuid4()),
            },
            dependencies=dependencies,
        )


async def review_ends(db, monkeypatch, tmp_path, w, how="approve"):
    """The person's request, all that it started, and the clean-up after the
    ten minutes that it leaves to that."""

    async def archive(job_id):
        assert job_id == str(w.job_id)
        return await teardown(db, w)

    if how.startswith("approve"):
        await approve(
            db,
            monkeypatch,
            tmp_path,
            w.job_id,
            commands=how == "approve_cmds",
            teardown=archive,
        )
    else:
        await decide_the_diff(db, w, how, archive)
    assert (await job_row(db, w.job_id))["status"] == "completed"
    w.intent = await job_intent(db, w)
    await asyncio.gather(*job_end_teardown._TEARDOWNS)
    await job_ended_an_hour_ago(db, w)
    await sweep(w)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "how", ["approve", "approve_cmds", "diff_accept", "diff_reject"]
)
async def test_the_end_of_a_review_saves_the_files_before_the_pod_goes(
    db, monkeypatch, tmp_path, lane, how
):
    w = await job_in_review(db, monkeypatch, lane, FakeSnapshots(db))
    there = []

    async def while_it_reads(_job_id):
        there.append(is_there(w))

    w.snapshots.hook = while_it_reads

    await review_ends(db, monkeypatch, tmp_path, w, how)

    assert there == [True]
    assert [c.get("strict_terminal") for c in w.snapshots.captures] == [True]
    context = await context_of(db, w)
    assert context["snapshot"]["status"] == "available"
    assert context["workspace_container"]["status"] == "deleted"
    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
async def test_an_approved_job_whose_files_could_not_be_saved_keeps_its_workspace(
    db, monkeypatch, tmp_path, lane
):
    w = await job_in_review(db, monkeypatch, lane, BrokenSnapshots(db))

    await review_ends(db, monkeypatch, tmp_path, w)

    assert is_there(w)
    view = await view_of(db, w)
    assert (view["state"], view["reason_code"]) == ("unsaved", "snapshot_failed")

    w.snapshots.broken = False
    await make_due(db, w)
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 1
    assert (await context_of(db, w))["snapshot"]["status"] == "available"
    assert "pod" not in w.cluster.resources


@pytest.mark.asyncio
async def test_an_approved_job_without_a_snapshot_store_gives_its_workspace_back(
    db, monkeypatch, tmp_path, lane
):
    w = await job_in_review(db, monkeypatch, lane, None)

    await review_ends(db, monkeypatch, tmp_path, w)

    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"
    assert await view_of(db, w) is None
