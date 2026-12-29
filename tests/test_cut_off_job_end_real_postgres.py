"""A restart cuts off the end of a job, on real PostgreSQL.

The Cancel, the Approve, their teardown, the hold, the clean-up and the later
try are real. Kubernetes, SSH and the snapshot service are the fakes of
``tests/test_unsaved_workspace_real_postgres.py``: no quiesce runs here.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock

import pytest
from kubernetes import client

from orchestrator.database.unsaved_workspace import (
    UNSAVED_WORKSPACE_KEY,
    UnsavedWorkspaces,
)
from orchestrator.services import (
    container_provisioner,
    job_end_teardown,
    unsaved_workspace,
)
from orchestrator.services.job_end_snapshot_hold import JobEndSnapshotHold
from orchestrator.services.job_final_save import final_save_from_context
from orchestrator.services.lifecycle import (
    InstanceLifecycleReconciler,
    WorkspaceInstanceManager,
)
from tests.test_container_idle_release_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
    waiting_pod_job,
    write_past_the_guards,
)
from tests.test_container_idle_wait_real_postgres import approve, job_row
from tests.test_job_end_during_wake_real_postgres import end_controls
from tests.test_job_end_snapshot_hold_real_postgres import (
    age_admission,
    job_intent,
    sweep,
    sweep_sees_only,
)
from tests.test_unsaved_workspace_completion_command_real_postgres import (
    command,
    let_it_run,
    now_due,
    reporting_job,
)
from tests.test_unsaved_workspace_real_postgres import (
    context_of,
    is_there,
    make_due,
    move_kept_until,
    teardown,
    view_of,
)

db = _db_fixture

LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])


async def job_with_files(db, monkeypatch, lane, *, volume=False):
    """A job on a live Pod, and the person's controls."""
    w = await waiting_pod_job(db, lane=lane, volume=volume)
    sweep_sees_only(monkeypatch, db, w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    if lane == "stateless":
        await db.execute(
            "INSERT INTO run_queue (unit_id, unit_kind, state, lease_token, "
            "input_seq, consumed_seq) VALUES ($1, 'worker_batch', 'done', 3, 1, 1) "
            "ON CONFLICT (unit_id) DO NOTHING",
            w.job_id,
        )
    w.controls = await end_controls(db, w, commands_on=False)
    w.reads_with_the_pod = []

    async def read(_job_id):
        w.reads_with_the_pod.append(is_there(w))

    w.read = w.snapshots.hook = read
    return w


class Stop:
    """A place at which the request waits until it is cut off or goes on."""

    def __init__(self):
        self.reached, self.go_on = asyncio.Event(), asyncio.Event()

    async def __call__(self, *_args, **_kwargs):
        self.reached.set()
        await self.go_on.wait()


async def cut_off(monkeypatch, tasks, how):
    """``killed``: nothing of the process runs any more, so its hold stays and
    runs out. ``stopped``: the server cancels its requests and puts it back."""
    with monkeypatch.context() as patched:
        if how == "killed":

            async def nothing(_self):
                return None

            patched.setattr(JobEndSnapshotHold, "_put_back", nothing)
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


async def cancel_cut_off(db, monkeypatch, w, at, how="killed"):
    """The person's Cancel, cut off at ``at``: before its save begins, while it
    stops the job's processes, or while it reads the files."""
    stop = Stop()
    with monkeypatch.context() as patched:
        if at == "before":
            patched.setattr(w.controls, "cascade_cancel_to_children", stop)
        elif at == "quiesce":
            patched.setattr(container_provisioner, "quiesce_job_workspace", stop)
        else:
            w.snapshots.hook = stop
        request = asyncio.create_task(
            w.controls.cancel(str(w.job_id), job=await db.get_job(str(w.job_id)))
        )
        await asyncio.wait_for(stop.reached.wait(), 30)
        await cut_off(monkeypatch, [request], how)
    w.snapshots.hook = w.read
    w.intent = await job_intent(db, w)
    row = await job_row(db, w.job_id)
    assert row["status"] == "cancelled"
    assert w.intent["settled_at"] is None
    snapshot = row["context"].get("snapshot") or {}
    assert (snapshot.get("status") == "capturing") is (at == "reading")
    assert w.snapshots.checksums == [] and is_there(w)


async def the_hold_is_over(db, w):
    """More than ten minutes later, and so past the lease of five."""
    await age_admission(db, w.intent["id"], 660)


async def the_command_s_lease_is_over(db, w):
    await db.execute(
        "UPDATE job_completion_commands "
        "SET lease_expires_at = now() - interval '1 second' "
        "WHERE id=$1::text::uuid AND lease_expires_at IS NOT NULL",
        w.command_id,
    )


async def assert_kept(db, w):
    assert is_there(w)
    view = await view_of(db, w)
    assert (view["state"], view["reason_code"]) == ("unsaved", "snapshot_failed")
    assert view["next_retry_at"] is not None and view["kept_until"] is not None


async def assert_saved_then_deleted(db, w):
    assert w.reads_with_the_pod == [True]
    context = await context_of(db, w)
    assert context["snapshot"]["status"] == "available"
    assert context["snapshot"]["checksum_sha256"] == w.snapshots.checksums[-1]
    assert context["workspace_container"]["status"] == "deleted"
    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"
    assert await view_of(db, w) is None


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["killed", "stopped"])
@pytest.mark.parametrize("at", ["before", "quiesce", "reading"])
@pytest.mark.parametrize(
    ("lane", "who"),
    [("pinned", "later_try"), ("stateless", "later_try"), ("stateless", "its_loop")],
)
async def test_the_files_of_a_cut_off_cancel_are_saved_before_the_pod_goes(
    db, monkeypatch, lane, who, at, how
):
    w = await job_with_files(db, monkeypatch, lane)
    await cancel_cut_off(db, monkeypatch, w, at, how)
    await the_hold_is_over(db, w)

    await sweep(w)
    await assert_kept(db, w)
    await sweep(w)
    assert (await context_of(db, w))[UNSAVED_WORKSPACE_KEY]["attempts"] == 1

    if who == "later_try":
        await make_due(db, w)
        assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 1
    else:
        # The pass over cancelled jobs of the shared pool.
        assert await w.controls.wait_for_stateless_cancel_settle(
            str(w.job_id), timeout_seconds=0
        )
        assert "_stateless_cancel_cleanup_pending" not in await context_of(db, w)
        assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 0
    await assert_saved_then_deleted(db, w)


@pytest.mark.asyncio
@LANES
async def test_an_archive_from_before_the_cancel_does_not_count(db, monkeypatch, lane):
    """The job slept once: its record names the archive of that sleep."""
    w = await job_with_files(db, monkeypatch, lane)
    slept = datetime.now(timezone.utc) - timedelta(hours=1)
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "created_at": slept.isoformat()}
    )
    await cancel_cut_off(db, monkeypatch, w, "before")
    await the_hold_is_over(db, w)

    await sweep(w)

    await assert_kept(db, w)


async def tick(db, w, monkeypatch):
    """One whole tick of the lifecycle reconciler, with the automatic clean-up
    switched on, and the pass over the kept workspaces that it starts."""
    monkeypatch.setattr(
        w.provisioner, "_workspace_cleanup_reconciliation_enabled", True
    )
    pods = [w.cluster.resources["pod"]] if "pod" in w.cluster.resources else []
    for pod in pods:
        pod.metadata.labels = {**pod.metadata.labels, "srw/job-id": str(w.job_id)}
    api = w.provisioner._core_api
    api.list_namespaced_pod.side_effect = lambda **_: SimpleNamespace(items=pods)
    api.list_namespaced_persistent_volume_claim.side_effect = lambda **_: (
        SimpleNamespace(items=[])
    )
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=None,
        snapshot_service=w.snapshots,
        db=db,
    )
    monkeypatch.setattr(manager, "is_reachable", AsyncMock(return_value=True))
    await InstanceLifecycleReconciler([manager]).tick()
    await asyncio.gather(*unsaved_workspace._PASS)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("at", ["before", "quiesce", "reading"])
async def test_the_whole_tick_saves_a_job_that_slept_before_it_deletes(
    db, monkeypatch, lane, at
):
    """The tick takes a job with an archive for saved, whatever that is of. It
    claims the clean-up of its Pod at once, also while the hold lasts, and only
    then asks whether it may delete."""
    w = await job_with_files(db, monkeypatch, lane)
    slept = datetime.now(timezone.utc) - timedelta(hours=1)
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "created_at": slept.isoformat()}
    )
    await cancel_cut_off(db, monkeypatch, w, at)

    await tick(db, w, monkeypatch)
    claimed = (await job_intent(db, w))["attempts"] > 0
    assert claimed is (at != "reading")
    assert is_there(w)
    await the_hold_is_over(db, w)
    await tick(db, w, monkeypatch)
    await assert_kept(db, w)
    await make_due(db, w)
    await tick(db, w, monkeypatch)

    await assert_saved_then_deleted(db, w)
    created = (await context_of(db, w))["snapshot"]["created_at"]
    assert datetime.fromisoformat(created) > slept + timedelta(minutes=30)


@pytest.mark.asyncio
@LANES
async def test_while_the_hold_lasts_nothing_is_marked_or_deleted(db, monkeypatch, lane):
    w = await job_with_files(db, monkeypatch, lane)
    await cancel_cut_off(db, monkeypatch, w, "reading")

    await sweep(w)

    assert is_there(w)
    assert UNSAVED_WORKSPACE_KEY not in await context_of(db, w)


@pytest.mark.asyncio
@LANES
async def test_a_save_that_is_only_slow_keeps_its_pod_and_stays_the_only_one(
    db, monkeypatch, lane
):
    """Its orchestrator lost the database for longer than its lease; the
    clean-up of another one looks."""
    w = await job_with_files(db, monkeypatch, lane)
    slow = w.snapshots.hook = Stop()
    request = asyncio.create_task(
        w.controls.cancel(str(w.job_id), job=await db.get_job(str(w.job_id)))
    )
    await asyncio.wait_for(slow.reached.wait(), 30)
    w.intent = await job_intent(db, w)
    await the_hold_is_over(db, w)

    await asyncio.gather(sweep(w), sweep(w))
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 0

    await assert_kept(db, w)
    assert (await context_of(db, w))[UNSAVED_WORKSPACE_KEY]["attempts"] == 1
    assert len(w.snapshots.captures) == 1
    w.reads_with_the_pod.append(is_there(w))
    slow.go_on.set()
    assert (await request)["status"] == "cancelled"
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 0
    assert len(w.snapshots.captures) == 1
    await assert_saved_then_deleted(db, w)


@pytest.mark.asyncio
async def test_a_second_cancel_saves_at_once(db, monkeypatch):
    w = await job_with_files(db, monkeypatch, "pinned")
    await cancel_cut_off(db, monkeypatch, w, "reading")
    await the_hold_is_over(db, w)
    await sweep(w)

    await w.controls.cancel(str(w.job_id), job=await db.get_job(str(w.job_id)))

    await assert_saved_then_deleted(db, w)


@pytest.mark.asyncio
@LANES
async def test_the_pod_goes_unsaved_when_its_time_has_passed(db, monkeypatch, lane):
    """The later try was cut off too, and nobody came back."""
    w = await job_with_files(db, monkeypatch, lane)
    await cancel_cut_off(db, monkeypatch, w, "reading")
    await the_hold_is_over(db, w)
    await sweep(w)
    await assert_kept(db, w)
    assert (await context_of(db, w))["snapshot"]["status"] == "capturing"

    await move_kept_until(db, w, timedelta(seconds=-1))
    await sweep(w)

    assert "pod" not in w.cluster.resources
    assert (await job_intent(db, w))["result_kind"] == "settled"


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("why", "at"),
    [
        ("no_store", "before"),
        ("no_store", "reading"),
        ("pod_has_stopped", "before"),
        ("pod_has_stopped", "reading"),
        ("pod_is_stopping", "reading"),
        ("saved", "before"),
        ("being_restored", "before"),
        ("being_restored", "reading"),
        ("nobody_worked_in_it", "before"),
    ],
)
async def test_nothing_is_kept_that_no_save_could_help(db, monkeypatch, why, at):
    w = await job_with_files(db, monkeypatch, "pinned")
    await cancel_cut_off(db, monkeypatch, w, at)
    await the_hold_is_over(db, w)
    if why == "no_store":
        monkeypatch.setattr(w.provisioner, "_snapshot_service", None)
    elif why == "saved":
        # The request ended between its save and its deletion.
        await db.merge_snapshot_context(
            str(w.job_id),
            {
                "status": "available",
                "created_at": datetime.now(timezone.utc).isoformat(),
            },
        )
    elif why == "pod_is_stopping":
        w.cluster.resources["pod"].metadata.deletion_timestamp = datetime.now(
            timezone.utc
        )
    elif why == "pod_has_stopped":
        pod = w.cluster.resources["pod"]
        pod.status.phase = "Failed"
        for container in pod.status.container_statuses:
            container.ready = False
            container.state = client.V1ContainerState(
                terminated=client.V1ContainerStateTerminated(exit_code=137)
            )
    elif why == "being_restored":
        # The archive of its sleep is the whole copy; the Pod has a part of it.
        await write_past_the_guards(
            db,
            "UPDATE jobs SET context=jsonb_set(context,"
            "'{workspace_container,_snapshot_restore_required}','true') WHERE id=$1",
            w.job_id,
        )
    else:
        await db.execute(
            "UPDATE managed_repository_workspace_cleanup_intents "
            "SET lifecycle_fingerprint = jsonb_set(lifecycle_fingerprint, "
            "'{runtime_status}', '\"creating\"') WHERE id=$1",
            w.intent["id"],
        )

    await sweep(w)

    assert UNSAVED_WORKSPACE_KEY not in await context_of(db, w)
    # The clean-up went on with it. A Pod that stops already is only waited for.
    assert (await job_intent(db, w))["attempts"] == 1
    assert w.cluster.delete_attempts == (why != "pod_is_stopping")


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("at", ["before", "reading"])
async def test_on_a_volume_the_pod_goes_and_the_volume_waits_for_its_save(
    db, monkeypatch, lane, at
):
    w = await job_with_files(db, monkeypatch, lane, volume=True)
    await cancel_cut_off(db, monkeypatch, w, at)
    await the_hold_is_over(db, w)

    await sweep(w)

    context = await context_of(db, w)
    assert UNSAVED_WORKSPACE_KEY not in context
    assert "pod" not in w.cluster.resources and "pvc" in w.cluster.resources
    assert final_save_from_context(context).state == "due"


@pytest.mark.asyncio
async def test_what_cannot_be_read_leaves_the_pod_for_a_later_pass(db, monkeypatch):
    w = await job_with_files(db, monkeypatch, "pinned")
    await cancel_cut_off(db, monkeypatch, w, "reading")
    await the_hold_is_over(db, w)

    async def database_gone(*_args, **_kwargs):
        raise RuntimeError("database gone")

    with monkeypatch.context() as patched:
        patched.setattr(UnsavedWorkspaces, "save_was_cut_off", database_gone)
        await sweep(w)
        assert is_there(w)

    await sweep(w)
    await assert_kept(db, w)


@pytest.mark.asyncio
@LANES
async def test_the_files_of_a_cut_off_approve_are_saved_before_the_pod_goes(
    db, monkeypatch, tmp_path, lane
):
    w = await job_with_files(db, monkeypatch, lane)
    await db.execute(
        "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
        w.job_id,
        json.dumps({"freeze_type": "job_complete", "summary": "done"}),
    )
    stop = w.snapshots.hook = Stop()

    async def archive(_job_id):
        return await teardown(db, w)

    await approve(db, monkeypatch, tmp_path, w.job_id, commands=False, teardown=archive)
    await asyncio.wait_for(stop.reached.wait(), 30)
    await cut_off(monkeypatch, list(job_end_teardown._TEARDOWNS), "killed")
    w.snapshots.hook = w.read
    w.intent = await job_intent(db, w)
    await the_hold_is_over(db, w)

    await sweep(w)
    await assert_kept(db, w)
    await make_due(db, w)
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 1

    assert (await job_row(db, w.job_id))["status"] == "completed"
    await assert_saved_then_deleted(db, w)


@pytest.mark.asyncio
@LANES
@pytest.mark.parametrize("first", ["later_try", "command"])
async def test_a_completion_that_is_cut_off_at_its_save_is_saved_and_done(
    db, monkeypatch, lane, first
):
    """The command of a job that ended by itself comes back after its lease of
    15 minutes, and the clean-up looks before that."""
    w = await reporting_job(db, monkeypatch, lane=lane)
    w.snapshots.comes_back()
    stop = w.snapshots.hook = Stop()
    w.reads_with_the_pod = []

    async def read(_job_id):
        w.reads_with_the_pod.append(is_there(w))

    await now_due(db, w)
    run = asyncio.create_task(w.finalizer.finalize_command(w.command_id, inline=False))
    await asyncio.wait_for(stop.reached.wait(), 30)
    await cut_off(monkeypatch, [run], "killed")
    w.snapshots.hook = read
    await the_hold_is_over(db, w)

    await sweep(w)
    await assert_kept(db, w)

    if first == "command":
        await the_command_s_lease_is_over(db, w)
        await let_it_run(db, w)
        assert await command(db, w) == {"state": "done", "error_code": None}
        assert w.outputs[-1]["teardown_disposition"] == "kept"
    await make_due(db, w)
    assert await unsaved_workspace.retry_unsaved_workspaces(w.provisioner, db) == 1
    await assert_saved_then_deleted(db, w)
    if first == "later_try":
        await the_command_s_lease_is_over(db, w)
        await let_it_run(db, w)
        assert await command(db, w) == {"state": "done", "error_code": None}
        assert w.outputs[-1]["teardown_disposition"] == "completed"
    assert w.alerts == [] and w.reads_with_the_pod == [True]
