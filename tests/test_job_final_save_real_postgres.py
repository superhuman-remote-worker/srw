"""The volume of an ended Job goes only after its files were saved.

On real PostgreSQL with the real job end (Cancel, Approve, the workspace
release of a completion command), the real clean-up sweeps, Delete and Resume.
Only the Kubernetes API, SSH and the snapshot store are faked. The quiesce is
the recorder of the release suite's autouse fixture: nothing here runs the
real one.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import dataclasses
import functools
import json
import logging
import tempfile
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from botocore.exceptions import ClientError
from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

from orchestrator.database.unsaved_workspace import (
    UNSAVED_WORKSPACE_KEY,
    UnsavedWorkspaces,
)
from orchestrator.schemas.job_create import JobCreate
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services import job_end_teardown, job_final_save, thread_retirement
from orchestrator.services.container_idle_release import ReleaseOutcome
from orchestrator.services.container_lifecycle_view import container_job_lifecycle_view
from orchestrator.services.container_provisioner import WorkspaceRuntimeAuthorityError
from orchestrator.services.job_final_save import JobFinalSaveService
from orchestrator.services.job_workspace_quiesce import QuiesceResult
from orchestrator.services.job_workspace_restore_record import git_rebuild_expected
from orchestrator.services.lifecycle import WorkspaceInstanceManager
from orchestrator.services.snapshot_service import (
    STORE_WRITE_PROBE_KEY,
    SnapshotService,
    SnapshotStoreUnreachable,
)
from orchestrator.services.unsaved_workspace import retry_unsaved_workspaces
from orchestrator.services.workspace_access_leases import (
    acquire_access_lease,
    close_access_lease,
)
from orchestrator.services.workspace_lifecycle import WorkspaceVolumeInUse
from tests import test_b11_job_dispatcher as dispatch_tests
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
)
from tests.test_container_idle_wait_real_postgres import write_past_the_guards
from tests.test_container_provisioner import _pod_from_manifest
from tests.test_job_end_during_wake_real_postgres import (
    cancel,
    delete,
    end_controls,
    finishes,
    past_the_open_call,
    past_the_snapshot_hold,
)
from tests.test_job_end_snapshot_hold_real_postgres import S36Snapshots, the_request
from tests.test_job_restore_creation_real_postgres import (
    refuse_pod_creations,
    short_ready_wait,
)
from tests.test_job_workspace_wake_real_postgres import (
    FakeExtract,
    a_claim,
    context_of,
    dispatch_once,
    dispatcher_for,
    lose_the_claim,
    restorable,
    resume_for_a_new_workspace,
    running_volume_job,
    stop_every_container,
    suspension_for,
    teardown_dependencies,
    terminates_when_deleted,
    volumes_on,
)
from tests.test_job_workspace_wake_real_postgres import no_dispatcher_error  # noqa: F401
from tests.test_snapshot_service import FakeS3

db = _db_fixture


LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
COMMANDS = pytest.mark.parametrize("commands_on", [False, True], ids=["plain", "cmds"])


@pytest.fixture(autouse=True)
def every_quiesce_is_recorded(monkeypatch, quiesce):
    """The worker's own import of it, too."""
    monkeypatch.setattr(
        job_final_save,
        "quiesce_job_workspace",
        provisioner_module.quiesce_job_workspace,
    )


def record_events(w, monkeypatch):
    """What the end and the save do, in order, in ``w.events``."""
    events = w.events

    def before(target, name, event):
        real = getattr(target, name)

        async def call(*args, **kwargs):
            events.append(event(*args, **kwargs))
            return await real(*args, **kwargs)

        monkeypatch.setattr(target, name, call)

    before(
        w.snapshots,
        "capture_vm_snapshot",
        lambda *_, **kw: "strict" if kw.get("strict_terminal") else "not strict",
    )
    before(
        w.snapshots,
        "verify_snapshot",
        lambda *_, **kw: "verify deep" if kw.get("deep") else "verify",
    )


def record_steps(w, monkeypatch):
    api, w.events = w.provisioner._core_api, []

    def event(name, call):
        real = call.side_effect

        def recorded(**kwargs):
            pod = kwargs.get("name") or kwargs["body"]["metadata"]["name"]
            kind = "save pod" if pod.startswith("workspace-save-") else name
            w.events.append(f"{kind} delete" if "name" in kwargs else kind)
            return real(**kwargs)

        call.side_effect = recorded

    event("pod", api.create_namespaced_pod)
    event("pod", api.delete_namespaced_pod)
    event("volume", api.delete_namespaced_persistent_volume_claim)

    def step(module, name, said):
        real = getattr(module, name)

        async def call(*args, **kwargs):
            w.events.append(said)
            return await real(*args, **kwargs)

        monkeypatch.setattr(module, name, call)

    step(job_final_save, "record_final_save", "saved")
    for module in (provisioner_module, job_final_save):
        step(module, "quiesce_job_workspace", "quiesce")


def save_pods_on(w):
    """The cluster also takes the Pods that save a volume: ``w.save_pods``."""
    api, w.save_pods = w.provisioner._core_api, {}

    def by_name(call, save_pod):
        real = call.side_effect

        def answer(**kwargs):
            name = kwargs.get("name") or kwargs["body"]["metadata"]["name"]
            if name.startswith("workspace-save-"):
                return save_pod(**{**kwargs, "name": name})
            return real(**kwargs)

        call.side_effect = answer

    def read(*, name, **_):
        if name not in w.save_pods:
            raise ApiException(status=404)
        return w.save_pods[name]

    def create(*, name, body, **_):
        if name in w.save_pods:
            raise ApiException(status=409, reason="AlreadyExists")
        pod = _pod_from_manifest(body, uid=str(uuid4()))
        pod.metadata.creation_timestamp = datetime.now(timezone.utc)
        w.save_pods[name] = pod
        return pod

    def remove(*, name, body, **_):
        assert body["preconditions"]["uid"] == read(name=name).metadata.uid
        del w.save_pods[name]

    by_name(api.read_namespaced_pod, read)
    by_name(api.create_namespaced_pod, create)
    by_name(api.delete_namespaced_pod, remove)
    api.list_namespaced_pod.side_effect = lambda *, label_selector, **_: (
        SimpleNamespace(
            items=list(w.save_pods.values())
            if label_selector == provisioner_module.JOB_SAVE_POD_LABEL
            else []
        )
    )


async def job_on_a_volume(
    db,
    monkeypatch,
    *,
    lane="pinned",
    snapshots=None,
):
    """A job in review whose Pod runs on the claim ``w.claim``."""
    w = await running_volume_job(db, monkeypatch, lane=lane)
    if snapshots is not None:
        w.snapshots = snapshots(db)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    w.restore = restorable(w, monkeypatch)
    # The fixture's first Pod has no finalizer and goes at once; a Pod that
    # the provisioner makes later stays, terminating, until it is released.
    goes_at_once = w.provisioner._core_api.delete_namespaced_pod.side_effect
    terminates_when_deleted(w)
    terminates = w.provisioner._core_api.delete_namespaced_pod.side_effect

    def delete_pod(**kwargs):
        first = w.cluster.resources.get("pod")
        if first is not None and first.metadata.uid == w.runtime:
            return goes_at_once(**kwargs)
        return terminates(**kwargs)

    w.provisioner._core_api.delete_namespaced_pod.side_effect = delete_pod
    volumes_on(w, monkeypatch)
    save_pods_on(w)
    record_steps(w, monkeypatch)
    record_events(w, monkeypatch)
    return w


async def falls_asleep(db, monkeypatch, w):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.events.clear()


async def loses_its_pod_to_the_timer(w):
    """The lifecycle manager's own release of an idle job's Pod."""
    intent = await w.provisioner.prepare_workspace_cleanup_intent(
        w.owner,
        expected_runtime_incarnation=w.runtime,
        target_disposition="deleted",
        reclaim_shared_resources=False,
        admission_source="explicit",
    )
    outcome = await w.provisioner.reconcile_workspace_cleanup_intent(
        w.owner,
        expected_runtime_incarnation=w.runtime,
        intent_generation=int(intent["intent_generation"]),
    )
    assert outcome.settled
    w.events.clear()


async def sweep(w):
    """One pass of both clean-ups, as the lifecycle tick runs them."""
    await w.provisioner.reconcile_pending_workspace_creation_reservations()
    await w.provisioner.reconcile_pending_workspace_cleanup_intents()


async def controls_of(db, w, *, commands_on=False):
    return await end_controls(db, w, commands_on=commands_on)


async def open_cleanups(db, w):
    return await db.fetchval(
        "SELECT (SELECT count(*) FROM managed_repository_workspace_cleanup_intents "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL) + "
        "(SELECT count(*) FROM managed_repository_workspace_creation_reservations "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL)",
        w.job_id,
    )


async def assert_kept(db, w, *, claim=None, runtime=None):
    """The end is done, and its volume waits for its save."""
    assert await open_cleanups(db, w) == 0
    assert set(w.cluster.resources) == {"pvc"}
    assert w.cluster.resources["pvc"].metadata.uid == (claim or w.claim)
    save = job_final_save.final_save_from_context(await context_of(db, w))
    assert save.state == "due"
    assert (save.pvc_uid, save.runtime_incarnation) == (
        claim or w.claim,
        runtime or w.runtime,
    )
    assert (save.checksum_sha256, save.attempts, save.last_error) == (None, 0, None)
    return save


# =============================================================================
# The end of a job with a live Pod
# =============================================================================


async def ends(db, w, how, monkeypatch, tmp_path):
    """The job ends by the request that a person or its agent makes."""
    if how == "cancel":
        assert await cancel(db, w, await controls_of(db, w)) == {"status": "cancelled"}
        return
    await finishes(db, w, "approved", monkeypatch, tmp_path)
    if how == "completion_command":
        assert await the_request(db, w, "completion_command")
        return
    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["cancel", "approve_pinned", "completion_command"])
async def test_a_live_job_end_saves_then_deletes(
    db,
    monkeypatch,
    tmp_path,
    how,
):
    w = await job_on_a_volume(
        db,
        monkeypatch,
        snapshots=S36Snapshots if how == "completion_command" else None,
    )

    await ends(db, w, how, monkeypatch, tmp_path)

    assert w.events == [
        "quiesce",
        "strict",
        "verify deep",
        "saved",
        "pod delete",
        "volume delete",
    ]
    [checksum] = w.snapshots.checksums
    assert w.snapshots.verifies == [(str(w.job_id), "jobs", True, checksum)]
    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0
    # Nothing is left for the worker to do.
    assert "final_save" not in await context_of(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("stopped", [True, False], ids=["stopped", "not_stopped"])
async def test_a_file_written_after_the_capture_of_a_command_is_not_lost(
    db, monkeypatch, tmp_path, caplog, stopped
):
    """A process that the agent left behind goes on writing at the end of a job
    with completion commands on, unless it was stopped before the capture."""
    w = await job_on_a_volume(db, monkeypatch, snapshots=S36Snapshots)
    volume, archives, running = ["report.md"], [], [True]

    async def quiesce(**_kwargs):
        running[0] = not stopped
        return QuiesceResult(stopped, "ok" if stopped else "timeout", 0)

    async def capture(_job_id):
        archives.append(list(volume))
        if running[0]:
            volume.append("late.txt")

    monkeypatch.setattr(provisioner_module, "quiesce_job_workspace", quiesce)
    w.snapshots.hook = capture

    # The end does not wait for another try, whatever the stop said.
    await ends(db, w, "completion_command", monkeypatch, tmp_path)

    assert (await context_of(db, w))["snapshot"]["status"] == "available"
    if stopped:
        assert archives == [volume] and w.cluster.resources == {}
        return
    assert archives != [volume] and "saved" not in w.events
    await assert_kept(db, w)
    assert "the snapshot is taken all the same, and its volume is kept" in caplog.text


async def an_open_ide(db, w):
    """The connection of a person's IDE to the job's Pod."""
    return await acquire_access_lease(
        db,
        owner_kind="job",
        owner_id=str(w.job_id),
        access_kind="ide",
        holder="a tab",
        runtime_incarnation=w.runtime,
    )


async def a_running_child(db, w):
    """A critic that works in the workspace of the job."""
    await db.execute(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id,context) "
        "VALUES('critic','processing','pinned',$1,"
        "'{\"inherits_parent_workspace\":true}')",
        w.job_id,
    )


WRITERS = {"ide": an_open_ide, "child": a_running_child}


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["cancel", "approve_pinned", "completion_command"])
@pytest.mark.parametrize("writer", list(WRITERS))
async def test_a_file_that_somebody_else_writes_at_the_end_is_not_lost(
    db, monkeypatch, tmp_path, caplog, writer, how
):
    """The stop leaves the IDE's own processes alive, and its open connection
    ends up to 15 seconds after the job. A child works on."""
    snapshots = S36Snapshots if how == "completion_command" else None
    w = await job_on_a_volume(db, monkeypatch, snapshots=snapshots)
    await WRITERS[writer](db, w)
    volume, archives = ["report.md"], []

    async def capture(_job_id):
        archives.append(list(volume))
        if len(archives) == 1:
            volume.append("late.txt")

    w.snapshots.hook = capture

    if (writer, how) == ("child", "cancel"):
        # The first click only ends the child: its worker did not answer.
        assert await cancel(db, w, await controls_of(db, w)) is None
        assert w.events == []

    # The end itself waits for nobody.
    with caplog.at_level(logging.INFO, logger=provisioner_module.__name__):
        await ends(db, w, how, monkeypatch, tmp_path)

    assert archives == [["report.md"]] and "verify deep" not in w.events
    await assert_kept(db, w)
    assert (
        f"The snapshot at the end of job {w.job_id} does not free its volume: an IDE "
        "connection or a child job could still write to it"
    ) in caplog.text
    # Nobody else is on the volume any more, whatever the records still say.
    assert await a_round(service_of(db, w)) == 1
    assert archives[-1] == volume == ["report.md", "late.txt"]
    assert w.cluster.resources == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["approve_pinned", "completion_command"])
@pytest.mark.parametrize("child", ["completed", "failed"])
async def test_a_child_that_ends_during_the_save_was_a_writer(
    db, monkeypatch, tmp_path, child, how
):
    """A critic writes its report as its last step, maybe after the save has
    read that folder."""
    snapshots = S36Snapshots if how == "completion_command" else None
    w = await job_on_a_volume(db, monkeypatch, snapshots=snapshots)
    await a_running_child(db, w)
    volume, archives = ["report.md"], []

    async def capture(_job_id):
        archives.append(list(volume))
        if len(archives) == 1:
            volume.append("critic.md")
            # A `failed` that is new counts as a writer anyway.
            await write_past_the_guards(
                db,
                "UPDATE jobs SET status=$2,updated_at=now()-interval '11 minutes' "
                "WHERE parent_job_id=$1",
                w.job_id,
                child,
            )

    w.snapshots.hook = capture

    await ends(db, w, how, monkeypatch, tmp_path)

    await assert_kept(db, w)
    assert await a_round(service_of(db, w)) == 1
    assert archives[-1] == volume == ["report.md", "critic.md"]
    assert w.cluster.resources == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("who", ["closed_ide", "finished_child", "child_ended_before"])
async def test_who_is_through_before_the_end_holds_up_nothing(db, monkeypatch, who):
    """A critic that finished is what stands before most ends."""
    w = await job_on_a_volume(db, monkeypatch)
    if who == "closed_ide":
        await close_access_lease(db, await an_open_ide(db, w))
    else:
        await a_running_child(db, w)
        finished = who == "finished_child"
        await write_past_the_guards(
            db,
            "UPDATE jobs SET status=$2,updated_at=now()-$3::interval "
            "WHERE parent_job_id=$1",
            w.job_id,
            "completed" if finished else "cancelled",
            timedelta(minutes=0 if finished else 11),
        )

    assert await cancel(db, w, await controls_of(db, w)) == {"status": "cancelled"}

    assert "saved" in w.events and w.cluster.resources == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("during", ["capture_vm_snapshot", "verify_snapshot"])
async def test_an_ide_that_opens_during_the_save_is_seen(db, monkeypatch, during):
    w = await job_on_a_volume(db, monkeypatch)
    real = getattr(w.snapshots, during)

    async def and_an_ide(*args, **kwargs):
        await close_access_lease(db, await an_open_ide(db, w))
        return await real(*args, **kwargs)

    monkeypatch.setattr(w.snapshots, during, and_an_ide)

    assert await cancel(db, w, await controls_of(db, w)) == {"status": "cancelled"}

    await assert_kept(db, w)


@pytest.mark.asyncio
async def test_the_archive_of_a_cut_off_command_frees_no_volume(
    db, monkeypatch, tmp_path
):
    """The first try stored it and stopped. Nobody knows whether it had stopped
    the job's processes before."""
    w = await job_on_a_volume(db, monkeypatch, snapshots=S36Snapshots)
    monkeypatch.setattr(
        w.snapshots,
        "reconcile_terminal_snapshot_generation",
        AsyncMock(return_value=(True, "complete")),
    )

    await ends(db, w, "completion_command", monkeypatch, tmp_path)

    assert w.events == ["pod delete"]
    await assert_kept(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("how", ["cancel", "completion_command"])
@pytest.mark.parametrize(
    "fails", ["capture_false", "not_strict", "verify_false", "store_down"]
)
async def test_the_volume_stays_when_the_save_fails(
    db,
    monkeypatch,
    tmp_path,
    fails,
    how,
):
    snapshots = S36Snapshots if how == "completion_command" else None
    w = await job_on_a_volume(db, monkeypatch, snapshots=snapshots)
    if fails == "capture_false":
        w.snapshots.capture_vm_snapshot = AsyncMock(return_value=False)
    elif fails == "not_strict":
        monkeypatch.setattr(
            provisioner_module,
            "quiesce_job_workspace",
            AsyncMock(return_value=QuiesceResult(False, "timeout", 1)),
        )
    elif fails == "verify_false":
        w.snapshots.verify_answer = (False, "sha256 mismatch")
    else:
        w.snapshots.is_available, w.snapshots.needs_reprobe = False, True

    # The answer does not wait for the save.
    await ends(db, w, how, monkeypatch, tmp_path)

    await assert_kept(db, w)
    # The Pod is gone, so nobody has to give its files up before a Resume.
    assert UNSAVED_WORKSPACE_KEY not in await context_of(db, w)
    assert "saved" not in w.events and "volume delete" not in w.events
    for _ in range(2):
        await sweep(w)
    await assert_kept(db, w)


@pytest.mark.asyncio
async def test_a_job_that_went_on_after_its_save_needs_another_one(
    db,
    monkeypatch,
):
    """The save was good, and then the job ran again in the same Pod."""
    w = await job_on_a_volume(db, monkeypatch)
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", w.job_id)
    refused = await job_final_save.record_final_save(
        db,
        job_id=str(w.job_id),
        pvc_uid=w.claim,
        runtime_incarnation=w.runtime,
        checksum_sha256="a" * 64,
    )
    assert refused is None
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_dispatch_authority}','{\"claim\":\"later\"}') WHERE id=$1",
        w.job_id,
    )
    w.snapshots.is_available, w.snapshots.needs_reprobe = False, True

    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )

    await assert_kept(db, w)


# =============================================================================
# The end of a job without a Pod
# =============================================================================


@pytest.mark.asyncio
@LANES
@COMMANDS
@pytest.mark.parametrize("pod", ["asleep", "released_by_the_timer"])
async def test_a_job_end_without_a_pod_keeps_the_volume(
    db,
    monkeypatch,
    lane,
    commands_on,
    pod,
):
    w = await job_on_a_volume(db, monkeypatch, lane=lane)
    if pod == "asleep":
        await falls_asleep(db, monkeypatch, w)
    else:
        await loses_its_pod_to_the_timer(w)
    controls = await controls_of(db, w, commands_on=commands_on)

    assert await cancel(db, w, controls) == {"status": "cancelled"}
    await sweep(w)

    await assert_kept(db, w)
    assert w.events == []


@pytest.mark.asyncio
@pytest.mark.parametrize("commands_on", [False, True], ids=["plain", "cmds"])
async def test_the_approval_of_a_stateless_job_keeps_the_volume(
    db,
    monkeypatch,
    tmp_path,
    commands_on,
):
    """The orchestrator restarted before the approval's own save: the sweep
    removes the Pod, and the save is due."""
    w = await job_on_a_volume(db, monkeypatch, lane="stateless")
    # The approval closes the job's row in the worker queue first.
    await db.execute(
        "INSERT INTO run_queue (unit_id, unit_kind, state, lease_token, input_seq, "
        "consumed_seq) VALUES ($1, 'worker_batch', 'done', 3, 1, 1) "
        "ON CONFLICT (unit_id) DO NOTHING",
        w.job_id,
    )
    how = "approved-cmds" if commands_on else "approved"
    await finishes(db, w, how, monkeypatch, tmp_path)

    await past_the_snapshot_hold(db, w)
    await sweep(w)

    await assert_kept(db, w)
    assert w.events == ["pod delete"]


@pytest.mark.asyncio
async def test_the_approval_of_a_stateless_job_saves_then_deletes(
    db, monkeypatch, tmp_path
):
    w = await job_on_a_volume(db, monkeypatch, lane="stateless")

    async def teardown(job_id):
        return await thread_retirement.archive_and_cleanup_workspace(
            job_id, dependencies=await teardown_dependencies(db, w)
        )

    await finishes(db, w, "approved", monkeypatch, tmp_path, teardown=teardown)
    await asyncio.gather(*job_end_teardown._TEARDOWNS)

    assert w.events == [
        "quiesce",
        "strict",
        "verify deep",
        "saved",
        "pod delete",
        "volume delete",
    ]
    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0


@pytest.mark.asyncio
async def test_a_save_of_an_earlier_run_does_not_free_the_volume(
    db,
    monkeypatch,
    tmp_path,
    no_dispatcher_error,
):
    """Saved after its first Pod, resumed on a second one before the volume
    was deleted, and cancelled while the store is down."""
    w = await ended_asleep(db, monkeypatch)
    refused = await job_final_save.record_final_save(
        db,
        job_id=str(w.job_id),
        pvc_uid=w.claim,
        runtime_incarnation=w.runtime,
        checksum_sha256="a" * 64,
    )
    assert refused is None
    second = await runs_on_a_new_pod(db, monkeypatch, tmp_path, w)
    assert second != w.runtime
    await write_past_the_guards(
        db,
        "UPDATE jobs SET status='pending_review',assigned_agent_id=NULL WHERE id=$1",
        w.job_id,
    )
    w.snapshots.is_available, w.snapshots.needs_reprobe = False, True

    await cancel(db, w, await controls_of(db, w))
    await sweep(w)

    await assert_kept(db, w, runtime=second)


async def runs_on_a_new_pod(db, monkeypatch, tmp_path, w):
    """A person resumes the ended job, and the dispatcher makes its Pod."""
    result = await resume_for_a_new_workspace(db, tmp_path, w)
    assert result["status"] == "queued"
    service = suspension_for(db, w, FakeExtract(db))
    await dispatch_once(db, w, service, monkeypatch)
    workspace = (await context_of(db, w))["workspace_container"]
    assert workspace["status"] == "ready"
    pod = w.cluster.resources["pod"]
    assert workspace["_runtime_incarnation"] == pod.metadata.uid
    return pod.metadata.uid


# =============================================================================
# What a person can do while the save is due
# =============================================================================


async def ended_asleep(db, monkeypatch, *, lane="pinned", **options):
    """A cancelled job that slept on its volume; its save is due."""
    w = await job_on_a_volume(db, monkeypatch, lane=lane, **options)
    await falls_asleep(db, monkeypatch, w)
    await cancel(db, w, await controls_of(db, w))
    await sweep(w)
    await assert_kept(db, w)
    return w


@pytest.mark.asyncio
@LANES
@COMMANDS
async def test_cancel_and_delete_answer_while_the_save_is_due(
    db,
    monkeypatch,
    lane,
    commands_on,
):
    w = await job_on_a_volume(db, monkeypatch, lane=lane)
    await falls_asleep(db, monkeypatch, w)
    controls = await controls_of(db, w, commands_on=commands_on)
    assert await cancel(db, w, controls) == {"status": "cancelled"}
    await sweep(w)
    w.snapshots.capture_vm_snapshot = AsyncMock()

    assert (await delete(db, w, controls))["status"] == "deleted"

    w.snapshots.capture_vm_snapshot.assert_not_awaited()
    assert w.cluster.resources == {}
    assert await db.get_job(str(w.job_id)) is None


@pytest.mark.asyncio
async def test_a_delete_right_after_the_cancel_needs_no_sweep(
    db,
    monkeypatch,
):
    w = await job_on_a_volume(db, monkeypatch)
    controls = await controls_of(db, w)
    w.snapshots.verify_answer = (False, "sha256 mismatch")
    await cancel(db, w, controls)

    assert (await delete(db, w, controls))["status"] == "deleted"

    assert w.cluster.resources == {}


@pytest.mark.asyncio
async def test_a_delete_that_cannot_remove_the_volume_can_be_repeated(
    db,
    monkeypatch,
):
    """Nothing is stored about it: the save stays due until the job is gone."""
    w = await ended_asleep(db, monkeypatch)
    api = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
    works, api.side_effect = api.side_effect, RuntimeError("the API is away")
    controls = await controls_of(db, w)

    with pytest.raises(HTTPException) as refused:
        await delete(db, w, controls)

    assert (refused.value.status_code, refused.value.detail["code"]) == (
        503,
        "job_workspace_releasing",
    )
    await assert_kept(db, w)
    api.side_effect = works
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert w.cluster.resources == {}


@pytest.mark.asyncio
@LANES
async def test_resume_of_an_ended_job_takes_the_kept_volume_back(
    db,
    monkeypatch,
    tmp_path,
    no_dispatcher_error,
    lane,
):
    w = await ended_asleep(db, monkeypatch, lane=lane)
    row = dict(await db.get_job(str(w.job_id)))
    assert git_rebuild_expected(row) is False

    if lane == "stateless":
        await resume_for_a_new_workspace(db, tmp_path, w)
        assert await w.provisioner.create_workspace(w.owner)
    else:
        await runs_on_a_new_pod(db, monkeypatch, tmp_path, w)

    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert w.new_claims == []
    context = await context_of(db, w)
    assert context.get("workspace_restore", {}).get("source") != "git"


@pytest.mark.asyncio
async def test_volumes_switched_off_the_kept_volume_is_still_taken_back(
    db,
    monkeypatch,
    tmp_path,
    no_dispatcher_error,
):
    w = await ended_asleep(db, monkeypatch)
    w.provisioner._pvc_enabled = False

    await runs_on_a_new_pod(db, monkeypatch, tmp_path, w)

    [home] = [
        volume
        for volume in w.cluster.resources["pod"].spec.volumes
        if volume["name"] == "workspace-data"
    ]
    assert "persistentVolumeClaim" in home
    assert w.cluster.resources["pvc"].metadata.uid == w.claim


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["cancelled", "deleted"])
async def test_a_kept_volume_survives_a_resume_that_made_no_pod(
    db,
    monkeypatch,
    tmp_path,
    then,
):
    """The resumed job never got a Pod. Its volume still holds the files of the
    run before: nothing but a save or a Delete frees it."""
    w = await ended_asleep(db, monkeypatch)
    await resume_for_a_new_workspace(db, tmp_path, w)
    refuse_pod_creations(w)
    assert not await w.provisioner.create_workspace(w.owner)
    controls = await controls_of(db, w)

    if then == "cancelled":
        await cancel(db, w, controls)
        for _ in range(2):
            await past_the_open_call(db, w)
            await sweep(w)
        await assert_kept(db, w)
        assert "volume delete" not in w.events
        return
    await cancel(db, w, controls)
    await past_the_open_call(db, w)
    await sweep(w)
    assert (await delete(db, w, controls))["status"] == "deleted"
    assert w.cluster.resources == {}


@pytest.mark.asyncio
async def test_a_resumed_job_without_a_workspace_can_be_deleted(
    db,
    monkeypatch,
    tmp_path,
):
    """Queued again, and deleted before anything was made for it."""
    w = await ended_asleep(db, monkeypatch)
    await resume_for_a_new_workspace(db, tmp_path, w)

    assert (await delete(db, w, await controls_of(db, w)))["status"] == "deleted"

    assert w.cluster.resources == {}


def its_next_pod_exits_before_ready(w):
    """The Pod's own process stops with an error before SRW ever reached it."""
    create = w.provisioner._core_api.create_namespaced_pod
    running = create.side_effect

    def exiting(**kwargs):
        create.side_effect = running
        pod = running(**kwargs)
        stop_every_container(pod, exit_code=17)
        pod.spec.restart_policy, pod.spec.node_name = "Never", "test-worker"
        for status in pod.status.container_statuses:
            status.container_id = "containerd://exited-workspace"
        return pod

    create.side_effect = exiting


@pytest.mark.asyncio
@pytest.mark.parametrize("end", ["fails", "cancel", "cancel_after_a_restart"])
@pytest.mark.parametrize("kept", ["for_its_save", "by_the_timer"])
@pytest.mark.parametrize(
    ("lane", "stages"), [("pinned", "true"), ("stateless", "false")]
)
async def test_a_start_that_exits_on_the_volume_of_an_earlier_run_loses_no_file(
    db, monkeypatch, tmp_path, lane, stages, kept, end
):
    """Nobody worked in this Pod, but in the one before it. The volume goes only
    after its files were saved, and stays while they cannot be."""
    if kept == "for_its_save":
        w = await ended_asleep(db, monkeypatch, lane=lane)
    else:
        w = await job_on_a_volume(db, monkeypatch, lane=lane)
        await loses_its_pod_to_the_timer(w)
    w.snapshots = w.provisioner._snapshot_service = VolumeSnapshots(db)
    record_events(w, monkeypatch)
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", stages)
    await _resume(db, tmp_path, w)
    controls = await controls_of(db, w)
    its_next_pod_exits_before_ready(w)
    short_ready_wait(w, monkeypatch)
    with monkeypatch.context() as patch:
        if end == "cancel_after_a_restart":
            killed = AsyncMock(side_effect=Killed)
            patch.setattr(w.provisioner, "_wait_for_ready", killed)
        try:
            await w.provisioner.create_workspace(w.owner, fail_on_exited_container=True)
        except Killed:
            pass
    assert w.cluster.resources["pod"].metadata.uid != w.runtime
    if end == "fails":
        await db.update_job_status(str(w.job_id), status="failed", error_message="17")
    else:
        await cancel(db, w, controls)

    with monkeypatch.context() as patch:
        no_copy = AsyncMock(return_value=False)
        patch.setattr(w.snapshots, "capture_vm_snapshot", no_copy)
        for _ in range(3):
            await past_the_open_call(db, w)
            await past_the_snapshot_hold(db, w)
            await sweep(w)
            await a_round(service_of(db, w))
    save = await record_of(db, w)
    assert (save.state, save.pvc_uid) == ("due", w.claim)
    assert save.last_error == SAVE_FAILURES["capture_false"]
    assert await open_cleanups(db, w) == 0
    assert set(w.cluster.resources) == {"pvc"} and "volume delete" not in w.events

    w.events.clear()
    await the_pause_is_over(db, w)
    assert await a_round(service_of(db, w)) == 1
    assert w.events[-3:] == ["saved", "save pod delete", "volume delete"]
    copy = f"jobs/{w.job_id}/history/volume-{w.claim}/env.tar.zst"
    assert w.snapshots.stored[copy] == b"never pushed: notes.txt"
    assert w.cluster.resources == {}
    assert (await delete(db, w, controls))["status"] == "deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize("cut", ["by_the_cancel", "by_a_restart"])
@pytest.mark.parametrize("kept", ["for_its_save", "by_the_timer"])
@pytest.mark.parametrize(
    ("lane", "commands_on"),
    [("pinned", False), ("pinned", True), ("stateless", False)],
    ids=["pinned", "pinned-cmds", "stateless"],
)
async def test_a_job_cancelled_while_it_starts_on_its_volume_ends(
    db, monkeypatch, tmp_path, lane, commands_on, kept, cut
):
    """An earlier start made the volume. The files on it are saved, and the
    job can be deleted."""
    if kept == "for_its_save":
        w = await ended_asleep(db, monkeypatch, lane=lane)
    else:
        w = await job_on_a_volume(db, monkeypatch, lane=lane)
        await loses_its_pod_to_the_timer(w)
    w.snapshots = w.provisioner._snapshot_service = VolumeSnapshots(db)
    await _resume(db, tmp_path, w)
    controls = await controls_of(db, w, commands_on=commands_on)
    cancels = []

    async def cut_off(*_args, **_kwargs):
        assert w.cluster.resources["pvc"].metadata.uid == w.claim
        if cut == "by_a_restart":
            raise Killed
        cancels.append(asyncio.create_task(cancel(db, w, controls)))
        await asyncio.sleep(1)
        return True, 1, None

    with monkeypatch.context() as patch:
        patch.setattr(provisioner_module, "wait_for_agent_ssh", cut_off)
        try:
            await w.provisioner.create_workspace(w.owner, fail_on_exited_container=True)
        except Killed:
            cancels.append(cancel(db, w, controls))
    assert len(cancels) == 1
    await asyncio.gather(*cancels)
    for _ in range(3):
        await past_the_open_call(db, w)
        await past_the_snapshot_hold(db, w)
        await sweep(w)
        await a_round(service_of(db, w))

    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0
    copy = f"jobs/{w.job_id}/history/volume-{w.claim}/env.tar.zst"
    assert w.snapshots.stored[copy] == b"never pushed: notes.txt"
    assert (await delete(db, w, controls))["status"] == "deleted"


async def its_start_fails(db, monkeypatch, tmp_path, w, *, stages):
    """The ended job is resumed, its new Pod runs, and SRW gets no connection to
    it. The dispatcher fails the job for that. With the stages of a start (the
    chart's default) the start goes on, and the job fails at the next pass, for
    example because its model is gone by then."""
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", stages)
    await _resume(db, tmp_path, w)
    no_answer = AsyncMock(return_value=(False, 3, "connection refused"))
    with monkeypatch.context() as patch:
        patch.setattr(provisioner_module, "wait_for_agent_ssh", no_answer)
        await a_dispatcher_pass(db, w, monkeypatch)
    if stages == "true":
        assert (await db.get_job(str(w.job_id)))["status"] == "paused"
        await its_model_is_gone(db, w, monkeypatch)
    assert (await db.get_job(str(w.job_id)))["status"] == "failed"
    return w.cluster.resources["pod"]


async def its_model_is_gone(db, w, monkeypatch):
    gone = AsyncMock(return_value=dispatch_tests._unavailable())
    await a_dispatcher_pass(db, w, monkeypatch, unavailable_job_models=gone)
    assert (await db.get_job(str(w.job_id)))["status"] == "failed"


async def a_dispatcher_pass(db, w, monkeypatch, **ports):
    service = suspension_for(db, w, FakeExtract(db))
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    deps = dataclasses.replace(dispatcher.deps, stateless_worker_enabled=True, **ports)
    monkeypatch.setattr(w.provisioner, "_in_cluster", True)
    # Either lane is asked for this case's job only.
    deps.store.get_admittable_stateless_jobs = deps.store.get_dispatchable_jobs
    try:
        await dispatch_tests.schedule_pending_jobs(dependencies=deps)
        while deps.state.tasks:
            await asyncio.wait_for(asyncio.gather(*deps.state.tasks), 30)
            await asyncio.sleep(0)
    finally:
        await deps.state.drain()


async def the_clean_up_passes(db, w, times=3):
    for _ in range(times):
        await past_the_open_call(db, w)
        await past_the_snapshot_hold(db, w)
        await sweep(w)
        await a_round(service_of(db, w))


async def was_claimed(db, w, lane, *, lease_ends_in):
    """The last claim of the job, as the dispatcher or a worker writes it."""
    ends = "lease_expires_at" if lane == "pinned" else "queue_leased_until"
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context = jsonb_set(context, "
        "'{_workspace_dispatch_authority}', jsonb_build_object("
        "'version', 1, 'dispatch_kind', $2::text, $3::text, now() + $4::interval)) "
        "WHERE id = $1",
        w.job_id,
        lane,
        ends,
        lease_ends_in,
    )


async def ended_before_a_start(db, monkeypatch, *, lane, volume):
    """It ran for an hour and was cancelled."""
    w = await ended_asleep(db, monkeypatch, lane=lane)
    w.snapshots = w.provisioner._snapshot_service = VolumeSnapshots(db)
    await was_claimed(db, w, lane, lease_ends_in=timedelta(hours=-1))
    if not volume:
        await service_of(db, w).save(str(w.job_id))
        assert w.cluster.resources == {}
        w.provisioner._pvc_enabled = False
    return w


async def starts_again_and_can_be_deleted(db, tmp_path, w):
    controls = await controls_of(db, w)
    await _resume(db, tmp_path, w)
    assert await w.provisioner.create_workspace(w.owner)
    await cancel(db, w, controls)
    await the_clean_up_passes(db, w)
    assert (await delete(db, w, controls))["status"] == "deleted"


VOLUME = pytest.mark.parametrize("volume", [True, False], ids=["volume", "no_volume"])
STAGES = pytest.mark.parametrize(
    "stages", ["true", "false"], ids=["stages_on", "stages_off"]
)


@pytest.mark.asyncio
@LANES
@VOLUME
@STAGES
async def test_a_start_that_failed_beside_a_running_pod_is_cleaned_up(
    db, monkeypatch, tmp_path, lane, volume, stages
):
    """As after a Cancel: nobody has worked in that Pod."""
    w = await ended_before_a_start(db, monkeypatch, lane=lane, volume=volume)
    await its_start_fails(db, monkeypatch, tmp_path, w, stages=stages)

    with pytest.raises(HTTPException) as refused:
        await _resume(db, tmp_path, w)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "workspace_cleanup_in_progress"
    await the_clean_up_passes(db, w)

    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0
    copy = f"jobs/{w.job_id}/history/volume-{w.claim}/env.tar.zst"
    assert w.snapshots.stored[copy] == b"never pushed: notes.txt"
    await starts_again_and_can_be_deleted(db, tmp_path, w)


@pytest.mark.asyncio
@LANES
@VOLUME
@STAGES
async def test_a_job_whose_start_failed_beside_a_running_pod_can_be_deleted(
    db, monkeypatch, tmp_path, lane, volume, stages
):
    w = await ended_before_a_start(db, monkeypatch, lane=lane, volume=volume)
    await its_start_fails(db, monkeypatch, tmp_path, w, stages=stages)

    answer = await delete(db, w, await controls_of(db, w))

    assert answer["status"] == "deleted" and w.cluster.resources == {}


async def somebody_worked_in_it(db, w, lane, how):
    if how == "claimed":
        await was_claimed(db, w, lane, lease_ends_in=timedelta(minutes=1))
        return
    await write_past_the_guards(
        db,
        "UPDATE managed_repository_workspace_cleanup_intents SET "
        "lifecycle_fingerprint = lifecycle_fingerprint || "
        '\'{"runtime_status": "ready"}\' WHERE owner_id=$1 AND settled_at IS NULL',
        w.job_id,
    )


@pytest.mark.asyncio
@LANES
@VOLUME
@pytest.mark.parametrize("how", ["claimed", "ready"])
async def test_a_failed_job_whose_pod_may_hold_files_is_no_dead_end(
    db, monkeypatch, tmp_path, lane, volume, how
):
    """No clean-up takes that Pod while it runs. Resume is accepted, and Cancel
    then frees everything."""
    w = await ended_before_a_start(db, monkeypatch, lane=lane, volume=volume)
    pod = await its_start_fails(db, monkeypatch, tmp_path, w, stages="false")
    await somebody_worked_in_it(db, w, lane, how)
    await the_clean_up_passes(db, w)
    assert w.cluster.resources["pod"] is pod

    for _ in range(2):
        await _resume(db, tmp_path, w)
        assert (await db.get_job(str(w.job_id)))["status"] == "paused"
        await the_clean_up_passes(db, w, times=1)
    await cancel(db, w, await controls_of(db, w))
    await the_clean_up_passes(db, w)

    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0
    await starts_again_and_can_be_deleted(db, tmp_path, w)


@pytest.mark.asyncio
@LANES
async def test_a_second_failure_does_not_free_a_pod_that_was_ready(
    db, monkeypatch, tmp_path, lane
):
    """Somebody may have worked in it through the IDE, without a claim, and it
    has no volume."""
    w = await ended_before_a_start(db, monkeypatch, lane=lane, volume=False)
    pod = await its_start_fails(db, monkeypatch, tmp_path, w, stages="false")
    await somebody_worked_in_it(db, w, lane, "ready")

    for _ in range(2):
        await _resume(db, tmp_path, w)
        await its_model_is_gone(db, w, monkeypatch)
        await the_clean_up_passes(db, w)
        assert w.cluster.resources["pod"] is pod

    await cancel(db, w, await controls_of(db, w))
    await the_clean_up_passes(db, w)
    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0


@pytest.mark.asyncio
@LANES
async def test_a_pod_that_was_ready_and_is_silent_at_the_cancel_is_read_later(
    db, monkeypatch, tmp_path, lane
):
    """The Cancel is the second end of this Pod: the clean-up that left it at
    the first one wrote `retiring_process_zero` over `ready`."""
    w = await ended_before_a_start(db, monkeypatch, lane=lane, volume=False)
    pod = await its_start_fails(db, monkeypatch, tmp_path, w, stages="false")
    await somebody_worked_in_it(db, w, lane, "ready")
    await _resume(db, tmp_path, w)
    saved = f"jobs/{w.job_id}/env.tar.zst"
    w.snapshots.files = b"written in the last run"

    silent = AsyncMock(side_effect=WorkspaceRuntimeAuthorityError("is not ready"))
    with monkeypatch.context() as patch:
        patch.setattr(w.provisioner, "attest_workspace_runtime", silent)
        await cancel(db, w, await controls_of(db, w))
    assert await what_the_page_shows(db, w) == ("unsaved", "workspace_unreachable")
    # The ten minutes of the status change are over; the hold is not.
    await db.execute(
        "UPDATE managed_repository_workspace_cleanup_intents "
        "SET next_attempt_at = now() - interval '1 hour' "
        "WHERE owner_id=$1 AND settled_at IS NULL",
        w.job_id,
    )
    await sweep(w)
    assert w.cluster.resources["pod"] is pod
    assert w.snapshots.stored.get(saved) != w.snapshots.files

    assert await UnsavedWorkspaces(db).try_now(str(w.job_id))
    assert await retry_unsaved_workspaces(w.provisioner, db) == 1

    assert w.snapshots.stored[saved] == w.snapshots.files
    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0


@pytest.mark.asyncio
@LANES
async def test_no_clean_up_takes_a_pod_that_was_ready_before_the_cancel_reads_it(
    db, monkeypatch, tmp_path, lane
):
    """A sweep can run between the Cancel's status and its first look at the Pod."""
    w = await ended_before_a_start(db, monkeypatch, lane=lane, volume=False)
    await its_start_fails(db, monkeypatch, tmp_path, w, stages="false")
    await somebody_worked_in_it(db, w, lane, "ready")
    await _resume(db, tmp_path, w)
    w.snapshots.files = b"written in the last run"
    controls = await controls_of(db, w)
    look = w.provisioner.capture_terminal_workspace_identity

    async def after_a_sweep(*args, **kwargs):
        monkeypatch.setattr(w.provisioner, "capture_terminal_workspace_identity", look)
        await sweep(w)
        return await look(*args, **kwargs)

    monkeypatch.setattr(
        w.provisioner, "capture_terminal_workspace_identity", after_a_sweep
    )
    await cancel(db, w, controls)

    assert w.snapshots.stored.get(f"jobs/{w.job_id}/env.tar.zst") == w.snapshots.files


@pytest.mark.asyncio
@VOLUME
async def test_a_stateless_job_whose_pod_may_hold_files_can_be_deleted(
    db, monkeypatch, tmp_path, volume
):
    """Its Delete closes Resume and Cancel, so it has to end by itself."""
    w = await ended_before_a_start(db, monkeypatch, lane="stateless", volume=volume)
    await its_start_fails(db, monkeypatch, tmp_path, w, stages="false")
    await somebody_worked_in_it(db, w, "stateless", "claimed")

    answer = await delete(db, w, await controls_of(db, w))

    assert answer["status"] == "deleted" and w.cluster.resources == {}


@pytest.mark.asyncio
@VOLUME
async def test_a_failed_job_whose_pod_stops_is_cleaned_up_before_the_next_start(
    db, monkeypatch, tmp_path, volume
):
    """That clean-up ends by itself, so Resume says "later" until it has."""
    w = await ended_before_a_start(db, monkeypatch, lane="pinned", volume=volume)
    pod = await its_start_fails(db, monkeypatch, tmp_path, w, stages="false")
    await somebody_worked_in_it(db, w, "pinned", "claimed")
    stop_every_container(pod, exit_code=1)
    pod.status.phase = "Failed"

    with pytest.raises(HTTPException) as refused:
        await _resume(db, tmp_path, w)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "workspace_cleanup_in_progress"
    await the_clean_up_passes(db, w)

    assert await open_cleanups(db, w) == 0
    await _resume(db, tmp_path, w)


# =============================================================================
# What goes as before
# =============================================================================


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["live", "asleep"])
async def test_without_a_configured_store_the_volume_goes_as_today(
    db,
    monkeypatch,
    pod,
):
    w = await job_on_a_volume(db, monkeypatch)
    if pod == "asleep":
        await falls_asleep(db, monkeypatch, w)
    w.snapshots.is_available, w.snapshots.needs_reprobe = False, False

    await cancel(db, w, await controls_of(db, w))
    await sweep(w)

    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0
    assert "final_save" not in await context_of(db, w)


@pytest.mark.asyncio
async def test_a_volume_that_waits_for_its_save_stays_without_a_store_too(
    db, monkeypatch, tmp_path
):
    """Its save was due when the setting of the store was taken away. The job
    was resumed, got no Pod and was cancelled again."""
    w = await ended_asleep(db, monkeypatch)
    w.snapshots.is_available, w.snapshots.needs_reprobe = False, False
    await resume_for_a_new_workspace(db, tmp_path, w)
    refuse_pod_creations(w)
    assert not await w.provisioner.create_workspace(w.owner)

    await cancel(db, w, await controls_of(db, w))
    for _ in range(2):
        await past_the_open_call(db, w)
        await sweep(w)

    await assert_kept(db, w)
    assert "volume delete" not in w.events


@pytest.mark.asyncio
async def test_an_emptydir_job_is_unchanged(db, monkeypatch):
    w = await waiting_pod_job(db)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    record_steps(w, monkeypatch)
    record_events(w, monkeypatch)

    await cancel(db, w, await controls_of(db, w))

    assert w.events == ["quiesce", "strict", "pod delete"]
    assert w.cluster.resources == {} and w.snapshots.verifies == []
    assert "final_save" not in await context_of(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("cluster", ["away_for_a_moment", "none"])
async def test_a_job_without_a_volume_is_deleted(db, monkeypatch, cluster):
    """Only the cluster can say that there is no volume. While it does not
    answer, nothing is deleted and the next click gets through; without a
    cluster (Docker) there is nothing to ask."""
    w = await waiting_pod_job(db)
    save_pods_on(w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    controls = await controls_of(db, w)
    await cancel(db, w, controls)
    assert w.cluster.resources == {}

    if cluster == "none":
        monkeypatch.setattr(w.provisioner, "_k8s_available", False)
        monkeypatch.setattr(w.provisioner, "_core_api", None)
    else:
        read = w.provisioner._core_api.read_namespaced_persistent_volume_claim
        works, read.side_effect = read.side_effect, ApiException(status=500)
        with pytest.raises(HTTPException) as refused:
            await delete(db, w, controls)
        assert (refused.value.status_code, refused.value.detail["code"]) == (
            503,
            "job_workspace_releasing",
        )
        assert await db.get_job(str(w.job_id)) is not None
        read.side_effect = works

    assert (await delete(db, w, controls))["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None


@pytest.mark.asyncio
async def test_a_claim_no_pod_ever_used_goes_as_today(
    db,
    monkeypatch,
    tmp_path,
):
    """A job whose first creation stopped after its claim: nothing is on it."""
    w = await job_on_a_volume(db, monkeypatch)
    await falls_asleep(db, monkeypatch, w)
    # Its own volume is lost, and it goes on with a new workspace.
    lose_the_claim(w, "gone")
    await cancel(db, w, await controls_of(db, w))
    await sweep(w)
    await resume_for_a_new_workspace(db, tmp_path, w)
    refuse_pod_creations(w)
    assert not await w.provisioner.create_workspace(w.owner)
    [made] = w.new_claims
    assert w.cluster.resources["pvc"].metadata.uid == made

    await cancel(db, w, await controls_of(db, w))
    await past_the_open_call(db, w)
    await sweep(w)

    assert "pvc" not in w.cluster.resources
    assert "final_save" not in await context_of(db, w)


# =============================================================================
# The sweeps, a restart, other claims
# =============================================================================


@pytest.mark.asyncio
async def test_the_orphan_sweep_leaves_a_volume_that_waits_for_its_save(
    db,
    monkeypatch,
):
    w = await ended_asleep(db, monkeypatch)
    api = w.provisioner._core_api
    api.list_namespaced_persistent_volume_claim.side_effect = lambda **_: (
        SimpleNamespace(items=[w.cluster.resources["pvc"]])
    )
    api.list_namespaced_pod.side_effect = lambda **_: SimpleNamespace(items=[])
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=suspension_for(db, w, FakeExtract(db)),
        snapshot_service=w.snapshots,
        db=db,
    )
    manager._reconcile_terminal_job_workspace_resources = AsyncMock()

    assert await manager.reap_orphans() == 0

    manager._reconcile_terminal_job_workspace_resources.assert_not_awaited()
    await assert_kept(db, w)


class Killed(BaseException):
    """The orchestrator stops here."""


@pytest.mark.asyncio
async def test_a_crash_between_the_record_and_the_delete(
    db,
    monkeypatch,
):
    """What is saved is not saved again: the next clean-up only deletes."""
    w = await job_on_a_volume(db, monkeypatch)
    clean_up = w.provisioner.reconcile_workspace_cleanup_intent
    monkeypatch.setattr(
        w.provisioner,
        "reconcile_workspace_cleanup_intent",
        AsyncMock(side_effect=Killed),
    )
    with pytest.raises(Killed):
        await cancel(db, w, await controls_of(db, w))
    assert (await context_of(db, w))["final_save"]["state"] == "saved"
    monkeypatch.setattr(w.provisioner, "reconcile_workspace_cleanup_intent", clean_up)

    await past_the_snapshot_hold(db, w)
    await sweep(w)

    assert w.events.count("strict") == 1
    assert w.events[-2:] == ["pod delete", "volume delete"]
    assert w.cluster.resources == {} and await open_cleanups(db, w) == 0


async def saved_and_cut_off(db, monkeypatch, tmp_path, w):
    """The end recorded the save, and the orchestrator stopped before it
    removed the Pod."""
    clean_up = w.provisioner.reconcile_workspace_cleanup_intent
    monkeypatch.setattr(
        w.provisioner,
        "reconcile_workspace_cleanup_intent",
        AsyncMock(side_effect=Killed),
    )
    with pytest.raises(Killed):
        await ends(db, w, "approve_pinned", monkeypatch, tmp_path)
    assert (await context_of(db, w))["final_save"]["state"] == "saved"
    monkeypatch.setattr(w.provisioner, "reconcile_workspace_cleanup_intent", clean_up)


@pytest.mark.asyncio
async def test_a_failed_second_try_does_not_go_by_the_first_ones_save(
    db, monkeypatch, tmp_path
):
    w = await job_on_a_volume(db, monkeypatch)
    await saved_and_cut_off(db, monkeypatch, tmp_path, w)
    w.snapshots.capture_vm_snapshot = AsyncMock(return_value=False)

    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )
    await past_the_snapshot_hold(db, w)
    await sweep(w)

    await assert_kept(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("writer", list(WRITERS))
async def test_who_writes_after_the_record_of_a_save_makes_it_worthless(
    db, monkeypatch, tmp_path, writer
):
    """The Pod is still there after an end that was cut off."""
    w = await job_on_a_volume(db, monkeypatch)
    await saved_and_cut_off(db, monkeypatch, tmp_path, w)
    await WRITERS[writer](db, w)

    await past_the_snapshot_hold(db, w)
    await sweep(w)

    await assert_kept(db, w)
    assert await a_round(service_of(db, w)) == 1
    assert w.cluster.resources == {}


@pytest.mark.asyncio
async def test_a_worthless_save_keeps_the_volume_without_a_store_too(
    db, monkeypatch, tmp_path
):
    """Whoever takes the store's setting away does not give up the files."""
    w = await job_on_a_volume(db, monkeypatch)
    await saved_and_cut_off(db, monkeypatch, tmp_path, w)
    await an_open_ide(db, w)
    w.snapshots.is_available = w.snapshots.needs_reprobe = False

    await past_the_snapshot_hold(db, w)
    await sweep(w)

    await assert_kept(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("pod", ["live", "asleep"])
async def test_a_claim_that_is_not_the_jobs_own_is_left_alone(
    db,
    monkeypatch,
    caplog,
    pod,
):
    """It has the job's name, as after a restore from a backup."""
    w = await job_on_a_volume(db, monkeypatch)
    if pod == "asleep":
        await falls_asleep(db, monkeypatch, w)
    other = str(uuid4())
    w.cluster.resources["pvc"] = a_claim(w, other)
    controls = await controls_of(db, w)

    with caplog.at_level(logging.WARNING):
        await cancel(db, w, controls)
        await sweep(w)

    assert await open_cleanups(db, w) == 0
    assert w.cluster.resources["pvc"].metadata.uid == other
    assert "volume delete" not in w.events
    assert job_final_save.final_save_from_context(await context_of(db, w)) is None
    assert "it is not the one this job used" in caplog.text


@pytest.mark.asyncio
async def test_a_job_that_ran_on_without_its_volume_keeps_it_too(
    db,
    monkeypatch,
):
    """An older version resumed some jobs on a Pod without their claim. What
    the claim holds is from the Pod before."""
    w = await job_on_a_volume(db, monkeypatch)
    await loses_its_pod_to_the_timer(w)
    later = str(uuid4())
    await write_past_the_guards(
        db,
        "INSERT INTO managed_repository_workspace_cleanup_intents SELECT * FROM "
        "jsonb_populate_record(NULL::managed_repository_workspace_cleanup_intents,"
        "(SELECT to_jsonb(i) || jsonb_build_object('id',gen_random_uuid(),"
        "'intent_generation',i.intent_generation+1000,'pvc_uid',NULL,"
        "'pod_uid',$2::text,'runtime_incarnation',$2::text) "
        "FROM managed_repository_workspace_cleanup_intents i WHERE i.owner_id=$1))",
        w.job_id,
        later,
    )

    assert await w.provisioner._earlier_runtime_claim_is_absent(w.owner) is False
    await db.execute("UPDATE jobs SET status='cancelled' WHERE id=$1", w.job_id)
    assert await w.provisioner._earlier_runtime_claim_is_absent(w.owner) is True

    save = job_final_save.final_save_from_context(await context_of(db, w))
    assert (save.state, save.pvc_uid, save.runtime_incarnation) == (
        "due",
        w.claim,
        w.runtime,
    )
    assert w.cluster.resources["pvc"].metadata.uid == w.claim


def test_a_request_cannot_write_the_records_of_a_save():
    """One that cannot be read would stop the saves of every job."""
    records = {
        job_final_save.FINAL_SAVE_KEY: {"state": "due", "next_attempt_at": "soon"},
        job_final_save.CONTAINER_SNAPSHOT_KEY: {"generation": "of-another-job"},
    }

    job = JobCreate(description="a job", context={**records, "mine": "stays"})

    assert job.context == {"mine": "stays"}


# =============================================================================
# The job that went on in a VM
# =============================================================================


async def goes_on_in_a_vm(db, w):
    """Its archive is the VM's from now on; its old container is still there."""
    vm = {"status": "deleted", "rootdisk": "purged", "vm_name": "vm-1"}
    archive = {
        "status": "available",
        "source_type": "vm",
        "phase_number": None,
        "created_at": "2026-12-20T10:00:00+00:00",
        "checksum_sha256": "f" * 64,
    }
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=context || jsonb_build_object("
        "'vm',$2::jsonb,'snapshot',$3::jsonb) WHERE id=$1",
        w.job_id,
        json.dumps(vm),
        json.dumps(archive),
    )
    return archive


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["kept", "deleted"])
async def test_the_old_container_of_a_job_in_a_vm_keeps_its_volume(
    db,
    monkeypatch,
    then,
):
    w = await job_on_a_volume(db, monkeypatch)
    archive = await goes_on_in_a_vm(db, w)
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", w.job_id)
    w.snapshots.capture_vm_snapshot = AsyncMock(return_value=False)

    await past_the_snapshot_hold(db, w)
    await sweep(w)

    await assert_kept(db, w)
    assert (await context_of(db, w))["snapshot"] == archive
    if then == "deleted":
        assert await w.provisioner.reclaim_kept_job_volume(w.owner, without_save=True)
        assert w.cluster.resources == {}
        assert "final_save" not in await context_of(db, w)


@pytest.mark.asyncio
async def test_the_live_container_of_a_job_in_a_vm_is_saved_beside_its_archive(
    db,
    monkeypatch,
):
    w = await job_on_a_volume(db, monkeypatch)
    archive = await goes_on_in_a_vm(db, w)
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", w.job_id)
    stored = {}

    async def capture(job_id, *_args, history_only=False, report, **kwargs):
        assert history_only and kwargs["strict_terminal"]
        stored["container-1"] = "c" * 64
        report.generation = "container-1"
        return True

    async def read_back(job_id, generation, **_kwargs):
        return stored.get(generation)

    w.snapshots.capture_vm_snapshot = capture
    w.snapshots.verified_history_checksum = read_back

    assert await w.provisioner.release_workspace(
        w.owner,
        teardown_identity=await w.provisioner.capture_terminal_workspace_identity(
            w.owner
        ),
        strict=True,
        strict_terminal_snapshot=True,
        non_strict_retry=True,
        history_only=True,
    )

    assert w.cluster.resources == {}
    context = await context_of(db, w)
    assert context["snapshot"] == archive and "final_save" not in context
    named = context["container_snapshot"]
    assert (named["generation"], named["checksum_sha256"]) == ("container-1", "c" * 64)


# =============================================================================
# The missing saves (JobFinalSaveService)
# =============================================================================


async def a_round(service):
    """What the worker does in a minute. How many volumes it saved."""
    await service.tidy()
    outcomes = await asyncio.gather(service.save_next(True), service.save_next(False))
    return outcomes.count("saved")


def service_of(db, w):
    w.provisioner._snapshot_service = w.snapshots
    return JobFinalSaveService(
        db=db, provisioner=w.provisioner, snapshot_service=w.snapshots
    )


async def record_of(db, w):
    return job_final_save.final_save_from_context(await context_of(db, w))


class VolumeSnapshots(SnapshotService):
    """The real store service over a bucket in memory. Only the read of the
    files over SSH is not real: they are ``files``."""

    PASSED_ON = ("history_only", "keep_generation", "report")

    def __init__(self, db):
        super().__init__()
        self._available, self._bucket, self._s3 = True, "bucket", FakeS3()
        self._db = db
        self.files, self.checksums = b"never pushed: notes.txt", []

    @property
    def stored(self):
        return self._s3.store

    async def capture_vm_snapshot(
        self,
        job_id,
        *,
        source_type,
        capture_authority=None,
        **how,
    ):
        how = {k: v for k, v in how.items() if k in self.PASSED_ON}
        with tempfile.NamedTemporaryFile() as archive:
            archive.write(self.files)
            archive.flush()
            return await self.upload_snapshot(
                job_id,
                archive.name,
                {
                    "source_type": source_type,
                    "size_compressed_bytes": len(self.files),
                    "created_at": "2026-12-24T10:00:00+00:00",
                },
                publication_authority=capture_authority,
                **how,
            )


@pytest.mark.asyncio
@LANES
async def test_a_due_volume_is_saved_from_a_pod_and_then_deleted(db, monkeypatch, lane):
    w = await ended_asleep(db, monkeypatch, lane=lane)
    w.snapshots = VolumeSnapshots(db)
    record_events(w, monkeypatch)
    before = await db.get_job(str(w.job_id))

    assert await a_round(service_of(db, w)) == 1

    assert w.events == [
        "save pod",
        "quiesce",
        "strict",
        "verify deep",
        "saved",
        "save pod delete",
        "volume delete",
    ]
    prefix = f"jobs/{w.job_id}"
    # The archive, and the copy that no later end of the job replaces.
    manifest = w.snapshots.stored[f"{prefix}/manifest.json"]
    assert w.snapshots.stored == {
        f"{prefix}/env.tar.zst": w.snapshots.files,
        f"{prefix}/manifest.json": manifest,
        f"{prefix}/history/volume-{w.claim}/env.tar.zst": w.snapshots.files,
        f"{prefix}/history/volume-{w.claim}/manifest.json": manifest,
    }
    assert w.cluster.resources == {} and w.save_pods == {}
    after = await db.get_job(str(w.job_id))
    context = json.loads(after["context"])
    assert "final_save" not in context and after["status"] == before["status"]
    assert context["snapshot"]["status"] == "available"
    assert await a_round(service_of(db, w)) == 0


SAVE_FAILURES = {
    "pod_never_ready": "its Pod did not become ready or was removed",
    "quiesce_refused": "its Pod could not be prepared: timeout",
    "capture_false": "its files could not be copied to the snapshot store",
    "verify_false": "the archive could not be read back: sha256 mismatch",
    "upload_fails": "its files could not be copied to the snapshot store: "
    "Snapshot exploded",
}


async def lifecycle_shown(db, w):
    """What the API says about the job's workspace."""
    return container_job_lifecycle_view(await db.get_job(str(w.job_id)))


def the_save_fails(w, monkeypatch, how):
    if how == "pod_never_ready":
        w.provisioner._wait_for_ready = AsyncMock(return_value=None)
    elif how == "quiesce_refused":
        monkeypatch.setattr(
            job_final_save,
            "quiesce_job_workspace",
            AsyncMock(return_value=QuiesceResult(False, "timeout", 1)),
        )
    elif how == "capture_false":
        w.snapshots.capture_vm_snapshot = AsyncMock(return_value=False)
    elif how == "verify_false":
        w.snapshots.verify_answer = (False, "sha256 mismatch")
    elif how == "upload_fails":

        async def capture(*_args, report, **_kwargs):
            report.error, report.store_refused = "Snapshot exploded", True
            return False

        w.snapshots.capture_vm_snapshot = capture


@pytest.mark.asyncio
@pytest.mark.parametrize("how", list(SAVE_FAILURES))
async def test_a_failed_save_keeps_the_volume_and_backs_off(
    db, monkeypatch, caplog, how
):
    w = await ended_asleep(db, monkeypatch)
    the_save_fails(w, monkeypatch, how)
    monkeypatch.setattr(job_final_save, "_PAUSE_OF_ALL_SECONDS", 0)
    service, pauses = service_of(db, w), []
    assert await lifecycle_shown(db, w) is None

    with caplog.at_level(logging.INFO, logger=job_final_save.__name__):
        for attempt in range(1, 4):
            assert await a_round(service) == 0
            save = await record_of(db, w)
            assert (save.state, save.attempts) == ("due", attempt)
            assert save.last_error == SAVE_FAILURES[how]
            next_at = datetime.fromisoformat(save.next_attempt_at)
            pauses.append((next_at - datetime.now(timezone.utc)).total_seconds())
            # It is not tried again before that.
            assert await a_round(service) == 0
            assert (await record_of(db, w)).attempts == attempt
            shown = await lifecycle_shown(db, w)
            assert (shown["state"], shown["kept_until"]) == ("unsaved", None)
            assert datetime.fromisoformat(shown["next_retry_at"]) == next_at
            await the_pause_is_over(db, w)

    assert pauses == [pytest.approx(s, abs=5) for s in (60, 120, 240)]
    told = [r for r in caplog.records if "could not be saved" in r.getMessage()]
    assert [r.levelno for r in told] == [logging.WARNING, logging.INFO, logging.INFO]
    assert told[0].getMessage() == (
        f"Job {w.job_id} ended, but its files could not be saved "
        f"({SAVE_FAILURES[how]}). Its volume {w.claim} is kept and the save is "
        "tried again."
    )
    assert w.save_pods == {} and "volume delete" not in w.events
    assert set(w.cluster.resources) == {"pvc"}
    assert (await db.get_job(str(w.job_id)))["status"] == "cancelled"
    assert w.events.count("save pod") == 3


def warnings_in(caplog):
    return [
        record.getMessage()
        for record in caplog.records
        if (record.name, record.levelno) == (job_final_save.__name__, logging.WARNING)
    ]


async def jobs_and_a_store(db, monkeypatch, number):
    """Like ``jobs_with_a_kept_volume``, with the real saves into a store in
    memory. Third: the jobs that were saved, one entry for each save. The
    deletes are not counted: ``tidy`` may ask for one that the save has just
    asked for, and nothing is left then."""
    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, number, None)
    saved = []

    async def save(job_id):
        outcome = await type(service).save(service, job_id)
        if outcome in ("saved", "claim_left"):
            saved.append(job_id)
        return outcome

    monkeypatch.setattr(service, "save", save)
    monkeypatch.setattr(job_final_save, "_SECONDS_BETWEEN_ROUNDS", 0.05)
    service._snapshots = VolumeSnapshots(db)
    provisioner = service._provisioner

    async def claim(_owner, *, pvc_uid):
        return "present", pvc_uid

    async def reclaim(owner):
        return await job_final_save.drop_final_save(db, job_id=owner.id)

    provisioner.read_volume_claim = claim
    provisioner.reclaim_kept_job_volume = reclaim
    provisioner.remove_job_save_pod = AsyncMock(return_value=True)
    provisioner.start_job_save_pod = AsyncMock(
        return_value=SimpleNamespace(
            pod_ip="10.0.0.9", ssh_port=22, ssh_host_key_fingerprint="SHA256:key"
        )
    )
    return jobs, service, saved


class RefusesOneJob(FakeS3):
    """A store that does not do ``call`` with the objects of one job."""

    def __init__(self, job_id, call, code):
        super().__init__()
        self.job_id, self.call, self.code = job_id, call, code

    def _refuse(self, call, key):
        if self.job_id in key and call == self.call:
            raise ClientError({"Error": {"Code": self.code}}, "GetObject")

    def get_object(self, Bucket, Key):
        self._refuse(Key.rsplit("/")[-1], Key)
        return super().get_object(Bucket, Key)

    def upload_file(self, Filename, Bucket, Key):
        self._refuse("upload", Key)
        return super().upload_file(Filename, Bucket, Key)


REFUSALS = {
    **{
        ("manifest.json", code): f"its last snapshot cannot be read: the store "
        f"answered {code}"
        for code in ("InternalError", "InvalidObjectState", "AccessDenied")
    },
    ("env.tar.zst", "InvalidObjectState"): "the archive could not be read back",
    ("upload", "AccessDenied"): "its files could not be copied to the snapshot store",
}


@pytest.mark.asyncio
@pytest.mark.parametrize("call, code", list(REFUSALS))
async def test_one_job_that_the_store_refuses_holds_up_no_other(
    db, monkeypatch, caplog, call, code
):
    """The store does everything else. Of six jobs the one that waits longest."""
    jobs, service, saved = await jobs_and_a_store(db, monkeypatch, 6)
    service._snapshots._s3 = RefusesOneJob(jobs[0], call, code)

    with caplog.at_level(logging.INFO, logger=job_final_save.__name__):
        async with running(service):
            await until(lambda: len(saved) == 5)

    assert sorted(saved) == sorted(jobs[1:])
    assert "pause for" not in caplog.text
    context = json.loads((await db.get_job(jobs[0]))["context"])
    save = job_final_save.final_save_from_context(context)
    assert save.state == "due" and save.attempts == 1
    assert save.next_attempt_at is not None
    assert save.last_error.startswith(REFUSALS[call, code])
    [told] = [m for m in warnings_in(caplog) if "could not be saved" in m]
    assert jobs[0] in told


class HasADamagedProbe(FakeS3):
    """A crash left the object behind that the store is asked with."""

    def __init__(self):
        super().__init__()
        self.store[STORE_WRITE_PROBE_KEY] = b"s"

    def get_object(self, Bucket, Key):
        if self.store.get(Key) == b"s":
            raise ClientError({"Error": {"Code": "InternalError"}}, "GetObject")
        return super().get_object(Bucket, Key)


@pytest.mark.asyncio
async def test_the_question_to_the_store_repairs_its_own_object(db, monkeypatch):
    jobs, service, saved = await jobs_and_a_store(db, monkeypatch, 3)
    service._snapshots._s3 = HasADamagedProbe()

    async with running(service):
        await until(lambda: len(saved) == 3)

    assert sorted(saved) == sorted(jobs)


STORES = {
    "silent": "the snapshot store does not answer",
    "refused": "the snapshot store cannot be read: the store answered AccessDenied",
    "down": "the snapshot store does not answer",
    "full": "the snapshot store takes no files",
    "gone": "no snapshot store is configured",
}


@pytest.mark.asyncio
async def test_every_job_that_waits_says_that_the_store_takes_no_files(db, monkeypatch):
    """It is found out with one of them, and no other is tried."""
    jobs, service, saved = await jobs_and_a_store(db, monkeypatch, 3)
    refuses = AsyncMock(return_value=STORES["down"])
    monkeypatch.setattr(service, "_store_refuses", refuses)

    assert await a_round(service) == 0

    assert refuses.await_count == 1 and saved == []
    for job_id in jobs:
        job = await db.get_job(job_id)
        shown = container_job_lifecycle_view(job)
        assert (shown["state"], shown["reason_code"], shown["next_retry_at"]) == (
            "unsaved",
            "snapshot_store_unavailable",
            None,
        )
        save = job_final_save.final_save_from_context(job["context"])
        assert (save.attempts, save.next_attempt_at) == (0, None)


@pytest.mark.asyncio
@pytest.mark.parametrize("store", list(STORES))
async def test_a_store_that_takes_nothing_is_asked_again_in_ten_minutes(
    db, monkeypatch, caplog, store
):
    """No Pod is started for it, and it is not a try of the job: after a day
    without a store every volume is saved at once."""
    w = await ended_asleep(db, monkeypatch)
    if store == "full":
        w.snapshots.write_answer = False
    elif store == "silent":
        silent = SnapshotStoreUnreachable("no answer")
        w.snapshots.manifest_error = w.snapshots.blob_error = silent
        w.snapshots.write_answer = False
    elif store == "refused":
        w.snapshots.blob_error = ClientError(
            {"Error": {"Code": "AccessDenied"}}, "GetObject"
        )
    else:
        w.snapshots.is_available = False
        w.snapshots.needs_reprobe = store == "down"
    service, asked, clock = service_of(db, w), [], [1000.0]
    monkeypatch.setattr(
        job_final_save, "time", SimpleNamespace(monotonic=lambda: clock[0])
    )
    refuses = service._store_refuses

    async def ask():
        asked.append(clock[0])
        return await refuses()

    monkeypatch.setattr(service, "_store_refuses", ask)

    with caplog.at_level(logging.WARNING, logger=job_final_save.__name__):
        for _ in range(30):
            assert await a_round(service) == 0
            clock[0] += 60

    assert asked == [1000.0, 1600.0, 2200.0] and "save pod" not in w.events
    save = await record_of(db, w)
    assert (save.state, save.attempts, save.next_attempt_at) == ("due", 0, None)
    assert save.last_error == STORES[store]
    shown = await lifecycle_shown(db, w)
    assert (shown["state"], shown["reason_code"], shown["next_retry_at"]) == (
        "unsaved",
        "snapshot_store_unavailable",
        None,
    )
    [told] = warnings_in(caplog)
    assert str(w.job_id) in told and STORES[store] in told
    w.snapshots.is_available = w.snapshots.write_answer = True
    w.snapshots.manifest_error = w.snapshots.blob_error = None
    assert await a_round(service) == 1
    assert w.cluster.resources == {}


async def the_pause_is_over(db, w):
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{final_save,next_attempt_at}',"
        "to_jsonb((now()-interval '1 second')::text)) WHERE id=$1",
        w.job_id,
    )


@pytest.mark.asyncio
async def test_the_longest_pause_is_six_hours(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    for _ in range(12):
        save = await job_final_save.record_final_save_failure(
            db,
            job_id=str(w.job_id),
            pvc_uid=w.claim,
            runtime_incarnation=w.runtime,
            error="its Pod did not become ready",
        )

    pause = datetime.fromisoformat(save.next_attempt_at) - datetime.now(timezone.utc)
    assert pause.total_seconds() == pytest.approx(6 * 3600, abs=10)


@pytest.mark.asyncio
async def test_the_save_works_once_the_store_is_back(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    w.snapshots.blob_error = ConnectionError("no route")
    assert await a_round(service_of(db, w)) == 0
    w.snapshots.blob_error = None

    assert await a_round(service_of(db, w)) == 1

    assert w.cluster.resources == {} and await record_of(db, w) is None


@pytest.mark.asyncio
async def test_resume_during_the_save_keeps_the_volume(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    w = await ended_asleep(db, monkeypatch)
    runtimes = []

    async def resumes(_job_id):
        w.snapshots.hook = None
        runtimes.append(await runs_on_a_new_pod(db, monkeypatch, tmp_path, w))

    w.snapshots.hook = resumes

    assert await service_of(db, w).save(str(w.job_id)) == "not_needed"

    assert (await record_of(db, w)).state == "due"
    assert w.save_pods == {} and "volume delete" not in w.events
    # The Pod that saves went before the job's new one came.
    assert w.events.index("save pod delete") < w.events.index("pod")
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert w.cluster.resources["pod"].metadata.uid == runtimes[0]


@pytest.mark.asyncio
@pytest.mark.parametrize("when", ["before_the_delete", "inside_the_delete"])
async def test_resume_between_the_check_and_the_delete_keeps_the_volume(
    db, monkeypatch, tmp_path, no_dispatcher_error, when
):
    w = await ended_asleep(db, monkeypatch)
    # The removal of the Pod is the step before both checks, and between them.
    remove, saved = w.provisioner._remove_job_save_pod_guarded, []

    async def resumed_first(owner):
        if (await record_of(db, w)).state == "saved":
            saved.append(when)
            if len(saved) == (1 if when == "before_the_delete" else 2):
                await _resume(db, tmp_path, w)
        return await remove(owner)

    monkeypatch.setattr(w.provisioner, "_remove_job_save_pod_guarded", resumed_first)

    assert await service_of(db, w).save(str(w.job_id)) == "claim_left"

    assert "volume delete" not in w.events and w.save_pods == {}
    service = suspension_for(db, w, FakeExtract(db))
    await dispatch_once(db, w, service, monkeypatch)
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert "pod" in w.cluster.resources and w.new_claims == []


async def _resume(db, tmp_path, w):
    assert (await resume_for_a_new_workspace(db, tmp_path, w))["status"] == "queued"


async def ended_with_a_repository(db, monkeypatch, lane="pinned"):
    w = await ended_asleep(db, monkeypatch, lane=lane)
    w.snapshots = VolumeSnapshots(db)
    await db.execute("UPDATE jobs SET repo_name='repo' WHERE id=$1", w.job_id)
    return w


async def assert_starts_empty_and_is_told(db, w):
    assert await w.provisioner.create_workspace(w.owner)
    [made] = w.new_claims
    assert w.cluster.resources["pvc"].metadata.uid == made != w.claim
    assert await record_of(db, w) is None
    restore = (await context_of(db, w))["workspace_restore"]
    assert (restore["source"], restore["notice_pending"]) == ("git", True)
    assert restore["last_error"] is None and "wait_told_at" not in restore


async def what_the_page_shows(db, w):
    """The workspace of the Job, on its own page and in the list."""
    view = container_job_lifecycle_view(await db.get_job(str(w.job_id)))
    rows = {str(row["id"]): row for row in (await db.query_jobs()).jobs}
    assert rows[str(w.job_id)]["workspace_lifecycle"] == view
    return view and (view["state"], view["reason_code"])


def waits_told(caplog, w):
    return [
        record.getMessage()
        for record in caplog.records
        if record.levelno == logging.WARNING
        and f"Job {w.job_id} waits for its workspace" in record.getMessage()
    ]


@pytest.mark.asyncio
@LANES
async def test_a_resumed_job_waits_for_its_volume_that_is_going(
    db, monkeypatch, tmp_path, no_dispatcher_error, lane, caplog
):
    """The cluster took the delete, but the claim is there until its volume is
    let go. A Pod on it would never start. The page says why the Job waits, and
    the log once an hour."""
    w = await ended_with_a_repository(db, monkeypatch, lane)
    monkeypatch.setattr(provisioner_module, "_TERMINAL_PVC_ABSENCE_WAIT_SECONDS", 0)
    api = w.provisioner._core_api

    def terminates(**_):
        claim = w.cluster.resources["pvc"]
        claim.metadata.deletion_timestamp = datetime.now(timezone.utc)

    api.delete_namespaced_persistent_volume_claim.side_effect = terminates
    assert await service_of(db, w).save(str(w.job_id)) == "claim_left"
    before = await db.get_job(str(w.job_id))
    with pytest.raises(HTTPException) as refused:
        await _resume(db, tmp_path, w)
    assert refused.value.status_code == 409
    assert refused.value.detail["code"] == "workspace_cleanup_in_progress"
    assert await db.get_job(str(w.job_id)) == before
    # Accepted just before the delete was sent, it waits by itself.
    with monkeypatch.context() as patch:
        patch.setattr(
            w.provisioner,
            "read_volume_claim",
            AsyncMock(return_value=("present", w.claim)),
        )
        await _resume(db, tmp_path, w)
    w.events.clear()

    assert await what_the_page_shows(db, w) is None

    async def two_passes():
        for _ in range(2):
            if lane == "pinned":
                await dispatch_once(
                    db, w, suspension_for(db, w, FakeExtract(db)), monkeypatch
                )
            else:
                with pytest.raises(WorkspaceVolumeInUse):
                    await w.provisioner.create_workspace(w.owner)

    await two_passes()
    assert w.events == [] and w.new_claims == []
    assert (await db.get_job(str(w.job_id)))["status"] == "paused"
    assert (await record_of(db, w)).state == "saved"
    assert await what_the_page_shows(db, w) == ("waking", "last_volume_busy")
    [told] = waits_told(caplog, w)
    assert "is being deleted" in told
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{workspace_restore,wait_told_at}',"
        "to_jsonb(now() - interval '61 minutes')) WHERE id=$1",
        w.job_id,
    )
    await two_passes()
    assert len(waits_told(caplog, w)) == 2

    del w.cluster.resources["pvc"]
    await assert_starts_empty_and_is_told(db, w)
    assert await what_the_page_shows(db, w) is None


@pytest.mark.asyncio
async def test_a_volume_that_is_going_unsaved_is_not_gone_yet(
    db, monkeypatch, tmp_path
):
    """Somebody deleted the claim before its files were saved. A Job that is
    resumed just before, cancelled and resumed again waits until it is gone."""
    w = await ended_with_a_repository(db, monkeypatch)
    w.cluster.resources["pvc"].metadata.deletion_timestamp = datetime.now(timezone.utc)

    async def resumed_just_before():
        with monkeypatch.context() as patch:
            patch.setattr(
                w.provisioner,
                "read_volume_claim",
                AsyncMock(return_value=("present", w.claim)),
            )
            await _resume(db, tmp_path, w)

    for shown_before in (None, ("unsaved", "volume_being_deleted")):
        with pytest.raises(HTTPException) as refused:
            await _resume(db, tmp_path, w)
        assert refused.value.status_code == 409
        assert refused.value.detail["code"] == "workspace_cleanup_in_progress"
        await resumed_just_before()
        with pytest.raises(WorkspaceVolumeInUse):
            await w.provisioner.create_workspace(w.owner)
        assert await cancel(db, w, await controls_of(db, w)) == {"status": "cancelled"}
        assert await what_the_page_shows(db, w) == shown_before
        await the_pause_is_over(db, w)
        assert await service_of(db, w).save(str(w.job_id)) == "failed"
        assert (await record_of(db, w)).last_error == "its volume is being deleted"
        # The page does not say that they are kept.
        assert await what_the_page_shows(db, w) == ("unsaved", "volume_being_deleted")
    await resumed_just_before()
    assert w.save_pods == {} and w.new_claims == []

    del w.cluster.resources["pvc"]
    await assert_starts_empty_and_is_told(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("resumed", ["after_a_restart", "while_it_goes"])
async def test_a_job_whose_saved_volume_is_gone_is_told(
    db, monkeypatch, tmp_path, resumed
):
    """Its home is empty. The Resume read a record that said that the volume is
    still there."""
    w = await ended_with_a_repository(db, monkeypatch)
    drop = AsyncMock(side_effect=ConnectionError("the process stopped"))
    if resumed == "after_a_restart":
        with monkeypatch.context() as patch:
            patch.setattr(provisioner_module, "drop_final_save", drop)
            assert await service_of(db, w).save(str(w.job_id)) == "claim_left"
        await _resume(db, tmp_path, w)
    else:
        is_gone = w.provisioner._job_claim_is_gone

        async def resumed_meanwhile(*args):
            await _resume(db, tmp_path, w)
            return await is_gone(*args)

        monkeypatch.setattr(w.provisioner, "_job_claim_is_gone", resumed_meanwhile)
        await service_of(db, w).save(str(w.job_id))
    assert w.cluster.resources == {}

    # Cut off again: the job is told before the record goes.
    with monkeypatch.context() as patch:
        patch.setattr(provisioner_module, "drop_final_save", drop)
        with pytest.raises(ConnectionError):
            await w.provisioner.create_workspace(w.owner)
    assert w.new_claims == []

    await assert_starts_empty_and_is_told(db, w)


@pytest.mark.asyncio
async def test_a_resumed_job_waits_while_the_cluster_does_not_name_its_volume(
    db, monkeypatch, tmp_path
):
    w = await ended_with_a_repository(db, monkeypatch)
    api = w.provisioner._core_api
    api.delete_namespaced_persistent_volume_claim.side_effect = ApiException(status=500)
    assert await service_of(db, w).save(str(w.job_id)) == "claim_left"
    await _resume(db, tmp_path, w)
    read = api.read_namespaced_persistent_volume_claim
    works, read.side_effect = read.side_effect, ApiException(status=500)

    with pytest.raises(WorkspaceVolumeInUse):
        await w.provisioner.create_workspace(w.owner)

    assert (await record_of(db, w)).state == "saved"
    assert await what_the_page_shows(db, w) == ("waking", "last_volume_busy")
    read.side_effect = works
    assert await w.provisioner.create_workspace(w.owner)
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert (await context_of(db, w))["workspace_restore"]["last_error"] is None


@pytest.mark.asyncio
async def test_a_wait_that_a_cancel_ended_is_not_shown_after_the_next_resume(
    db, monkeypatch, tmp_path
):
    """The volume was saved and deleted after the Cancel: nothing is left to wait
    for, also while the Job is only queued. It has no repository, so no notice
    about one takes the place of the old record."""
    w = await ended_with_a_repository(db, monkeypatch)
    await db.execute("UPDATE jobs SET repo_name=NULL WHERE id=$1", w.job_id)
    await _resume(db, tmp_path, w)
    read = w.provisioner._core_api.read_namespaced_persistent_volume_claim
    works, read.side_effect = read.side_effect, ApiException(status=500)
    with pytest.raises(WorkspaceVolumeInUse):
        await w.provisioner.create_workspace(w.owner)
    assert await what_the_page_shows(db, w) == ("waking", "last_volume_busy")
    read.side_effect = works

    assert await cancel(db, w, await controls_of(db, w)) == {"status": "cancelled"}
    assert await service_of(db, w).save(str(w.job_id)) == "saved"
    assert await record_of(db, w) is None and w.cluster.resources == {}
    await _resume(db, tmp_path, w)

    assert await what_the_page_shows(db, w) is None
    assert "wait_told_at" not in (await context_of(db, w))["workspace_restore"]


@pytest.mark.asyncio
async def test_a_delete_during_the_save_wins(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    controls = await controls_of(db, w)

    async def deletes(_job_id):
        w.snapshots.hook = None
        assert (await delete(db, w, controls))["status"] == "deleted"

    w.snapshots.hook = deletes

    assert await service_of(db, w).save(str(w.job_id)) == "not_needed"

    assert await db.get_job(str(w.job_id)) is None
    assert w.cluster.resources == {} and w.save_pods == {}


@pytest.mark.asyncio
async def test_a_restart_during_the_save_starts_it_again(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)

    async def stops(_job_id):
        raise Killed

    w.snapshots.hook = stops
    with pytest.raises(Killed):
        await service_of(db, w).save(str(w.job_id))
    [first] = w.save_pods.values()
    w.snapshots.hook = None
    service = service_of(db, w)
    await service.tidy()
    # Its job has a due save: the save itself removes it.
    assert list(w.save_pods.values()) == [first]

    assert await a_round(service) == 1

    assert w.events.count("save pod") == w.events.count("save pod delete") == 2
    assert w.cluster.resources == {} and w.save_pods == {}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "killed", ["before_the_claim_delete", "after_the_claim_delete"]
)
async def test_a_crash_after_the_check_is_finished(db, monkeypatch, killed):
    w = await ended_asleep(db, monkeypatch)
    before = killed == "before_the_claim_delete"
    with monkeypatch.context() as patch:
        patch.setattr(
            w.provisioner if before else provisioner_module,
            "reclaim_kept_job_volume" if before else "drop_final_save",
            AsyncMock(side_effect=Killed),
        )
        with pytest.raises(Killed):
            await service_of(db, w).save(str(w.job_id))
    assert (await record_of(db, w)).state == "saved"
    assert set(w.cluster.resources) == ({"pvc"} if before else set())

    assert await a_round(service_of(db, w)) == 0

    assert w.events.count("strict") == 1 and w.events.count("volume delete") == 1
    assert w.cluster.resources == {} and await record_of(db, w) is None


@pytest.mark.asyncio
async def test_a_saved_record_of_a_running_job_end_is_left_to_it(db, monkeypatch):
    """The end has saved, and has not deleted the Pod yet."""
    w = await job_on_a_volume(db, monkeypatch)
    clean_up = w.provisioner.reconcile_workspace_cleanup_intent
    seen = []

    async def the_round_comes_first(*args, **kwargs):
        await a_round(service_of(db, w))
        seen.append((dict(w.cluster.resources), (await record_of(db, w)).state))
        return await clean_up(*args, **kwargs)

    monkeypatch.setattr(
        w.provisioner, "reconcile_workspace_cleanup_intent", the_round_comes_first
    )

    # The end holds the workspace's lock, and the round waits for it.
    monkeypatch.setattr(w.provisioner, "_workspace_mutation_guard", lock_is_ours)
    await cancel(db, w, await controls_of(db, w))

    [(resources, state)] = seen
    assert {"pod", "pvc"} <= set(resources) and state == "saved"
    assert w.cluster.resources == {} and w.events.count("strict") == 1


@asynccontextmanager
async def lock_is_ours(*_args, **_kwargs):
    yield True


async def jobs_with_a_kept_volume(db, monkeypatch, number, save):
    """``number`` ended jobs, one after the other, and a worker whose saves
    are ``save``: it frees the volume, or says how it failed."""
    jobs = []
    for _ in range(number):
        w = await waiting_pod_job(db, volume=True)
        await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", w.job_id)
        assert (
            await job_final_save.volume_delete_allowed(
                db,
                job_id=str(w.job_id),
                pvc_uid=w.claim,
                runtime_incarnation=w.runtime,
                store_configured=True,
            )
            == "keep"
        )
        jobs.append(str(w.job_id))
    w.provisioner.list_job_save_pods = AsyncMock(return_value=[])
    service = service_of(db, w)

    async def saves(job_id):
        outcome = await save(job_id)
        if outcome == "saved":
            await job_final_save.drop_final_save(db, job_id=job_id)
        return outcome

    monkeypatch.setattr(service, "save", saves)
    return jobs, service


@asynccontextmanager
async def running(service):
    stop = asyncio.Event()
    task = asyncio.create_task(service.run(stop))
    try:
        yield
    finally:
        stop.set()
        await asyncio.wait_for(task, 5)


@pytest.mark.asyncio
async def test_two_saves_run_at_once_and_the_next_one_starts_at_once(db, monkeypatch):
    now, most, order = set(), [], []

    async def save(job_id):
        now.add(job_id)
        order.append(job_id)
        most.append(len(now))
        await asyncio.sleep(0.05)
        now.discard(job_id)
        return "saved"

    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, 7, save)

    async with running(service):
        # Within one of its minutes.
        async with asyncio.timeout(5):
            while len(order) < 7 or now:
                await asyncio.sleep(0.01)

    assert max(most) == 2 and sorted(order) == sorted(jobs)
    # The one that ended last and the one that waits longest.
    assert set(order[:2]) == {jobs[0], jobs[-1]}


@pytest.mark.asyncio
async def test_a_slow_save_holds_up_no_other(db, monkeypatch):
    slow, saved = asyncio.Event(), []

    async def save(job_id):
        if job_id == jobs[0]:
            await slow.wait()
        saved.append(job_id)
        return "saved"

    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, 5, save)

    async with running(service):
        async with asyncio.timeout(5):
            while len(saved) < 4:
                await asyncio.sleep(0.01)
        assert jobs[0] not in saved
        slow.set()

    assert saved[-1] == jobs[0]


@pytest.mark.asyncio
async def test_a_job_that_just_ended_comes_before_those_that_wait(db, monkeypatch):
    """Of two places one is for it, and it is not for one that was tried."""
    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, 4, AsyncMock())

    async def next_of(newest, *running):
        return await job_final_save.next_due_final_save(
            db, newest=newest, running=running, limit_bytes=10
        )

    assert await next_of(True) == jobs[3] and await next_of(False) == jobs[0]
    assert await next_of(True, jobs[3]) == jobs[2]
    for job_id in jobs[2:]:
        [save] = [
            job_final_save.final_save_from_context(
                (await db.get_job(job_id))["context"]
            )
        ]
        await job_final_save.record_final_save_failure(
            db,
            job_id=job_id,
            pvc_uid=save.pvc_uid,
            runtime_incarnation=save.runtime_incarnation,
            error="its Pod did not become ready",
        )
    assert await next_of(True) == jobs[1]
    # Nothing new is there: this place helps with the others.
    await db.execute(
        "UPDATE jobs SET context=jsonb_set(context,'{final_save,attempts}','1') "
        "WHERE id=ANY($1::uuid[])",
        jobs[:2],
    )
    assert await next_of(True) == await next_of(False) == jobs[0]


@pytest.mark.asyncio
async def test_the_saves_can_be_switched_off(db, monkeypatch, caplog):
    monkeypatch.setenv("JOB_FINAL_SAVE_ENABLED", "false")
    save = AsyncMock()
    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, 2, save)

    with caplog.at_level(logging.INFO, logger=job_final_save.__name__):
        async with running(service):
            await asyncio.sleep(0.2)

    save.assert_not_awaited()
    assert [m for m in caplog.messages if "JOB_FINAL_SAVE_ENABLED is off" in m]
    for job_id in jobs:
        assert (await db.get_job(job_id))["context"].count('"state": "due"') == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("job", ["resumed", "gone", "due"])
async def test_a_left_over_save_pod_is_removed(db, monkeypatch, tmp_path, job):
    w = await ended_asleep(db, monkeypatch)
    assert await w.provisioner.start_job_save_pod(w.owner, pvc_uid=w.claim)
    if job == "resumed":
        await _resume(db, tmp_path, w)
    elif job == "gone":
        await db.execute("DELETE FROM jobs WHERE id=$1", w.job_id)

    await service_of(db, w).tidy()

    assert len(w.save_pods) == (1 if job == "due" else 0)
    assert "pvc" in w.cluster.resources


@pytest.mark.asyncio
async def test_a_volume_that_is_gone_is_said_once(db, monkeypatch, caplog):
    w = await ended_asleep(db, monkeypatch)
    lose_the_claim(w, "gone")

    with caplog.at_level(logging.WARNING, logger=job_final_save.__name__):
        for _ in range(2):
            assert await service_of(db, w).save(str(w.job_id)) == "not_needed"

    told = [r.getMessage() for r in caplog.records if r.name == job_final_save.__name__]
    assert told == [
        f"Job {w.job_id} ended, and its volume {w.claim} is gone before its files "
        "were saved"
    ]
    assert await record_of(db, w) is None and "save pod" not in w.events


@pytest.mark.asyncio
async def test_the_save_of_an_old_container_is_beside_the_archive_of_the_vm(
    db, monkeypatch
):
    w = await job_on_a_volume(db, monkeypatch)
    record = await goes_on_in_a_vm(db, w)
    await db.execute("UPDATE jobs SET status='completed' WHERE id=$1", w.job_id)
    await past_the_snapshot_hold(db, w)
    await sweep(w)
    await assert_kept(db, w)
    w.snapshots = VolumeSnapshots(db)
    of_the_vm = {
        f"jobs/{w.job_id}/env.tar.zst": b"of the vm",
        f"jobs/{w.job_id}/manifest.json": b'{"of": "the vm"}',
    }
    w.snapshots.stored.update(of_the_vm)

    assert await a_round(service_of(db, w)) == 1

    stored = dict(w.snapshots.stored)
    assert {key: stored.pop(key) for key in of_the_vm} == of_the_vm
    context = await context_of(db, w)
    assert context["snapshot"] == record and "final_save" not in context
    generation = context["container_snapshot"]["generation"]
    assert generation.startswith("container-")
    history = f"jobs/{w.job_id}/history/{generation}"
    assert stored[f"{history}/env.tar.zst"] == w.snapshots.files
    assert set(stored) == {f"{history}/env.tar.zst", f"{history}/manifest.json"}
    assert w.cluster.resources == {}


@pytest.mark.asyncio
async def test_a_broken_archive_of_an_old_container_frees_nothing(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    await goes_on_in_a_vm(db, w)
    w.snapshots = VolumeSnapshots(db)
    w.snapshots._streaming_sha256_from_s3 = lambda _key: "0" * 64

    assert await service_of(db, w).save(str(w.job_id)) == "failed"

    save = await record_of(db, w)
    assert (save.state, save.attempts, save.last_error) == (
        "due",
        1,
        "the archive could not be read back",
    )
    assert set(w.cluster.resources) == {"pvc"}
    assert "container_snapshot" not in await context_of(db, w)


# =============================================================================
# One save has an end, and concerns one job
# =============================================================================


def the_save_pod_is_never_ready(w):
    api = w.provisioner._core_api
    make = api.create_namespaced_pod.side_effect

    def create(**kwargs):
        pod = make(**kwargs)
        if pod.metadata.name in w.save_pods:
            pod.status.phase, pod.status.container_statuses = "Pending", []
        return pod

    api.create_namespaced_pod.side_effect = create


async def until(condition):
    async with asyncio.timeout(20):
        while not condition():
            await asyncio.sleep(0.01)


@pytest.mark.asyncio
@LANES
@COMMANDS
async def test_a_delete_while_the_save_pod_starts_ends_the_save(
    db, monkeypatch, lane, commands_on
):
    w = await ended_asleep(db, monkeypatch, lane=lane)
    the_save_pod_is_never_ready(w)
    controls = await controls_of(db, w, commands_on=commands_on)
    save = asyncio.create_task(service_of(db, w).save(str(w.job_id)))
    await until(lambda: w.save_pods)

    assert (await delete(db, w, controls))["status"] == "deleted"

    # Its next look at the Pod is the last one, not one after two minutes.
    async with asyncio.timeout(10):
        assert await save == "not_needed"
    assert w.cluster.resources == {} and w.save_pods == {}


@pytest.mark.asyncio
async def test_a_save_that_hangs_ends_after_its_limit(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    monkeypatch.setattr(job_final_save, "_SAVE_LIMIT_SECONDS", 1)
    monkeypatch.setenv("STATELESS_TERMINAL_SNAPSHOT_TIMEOUT_S", "0.01")

    async def hangs(_job_id):
        await asyncio.Event().wait()

    w.snapshots.hook = hangs

    async with asyncio.timeout(30):
        assert await service_of(db, w).save(str(w.job_id)) == "failed"

    save = await record_of(db, w)
    assert (save.attempts, save.last_error) == (
        1,
        "it was not finished after 0 minutes",
    )
    assert w.save_pods == {} and set(w.cluster.resources) == {"pvc"}


@pytest.mark.asyncio
async def test_a_left_over_pod_that_stays_concerns_only_itself(db, monkeypatch):
    w = await job_on_a_volume(db, monkeypatch)
    stuck, other = str(uuid4()), str(uuid4())
    w.provisioner.list_job_save_pods = AsyncMock(return_value=[stuck, other])
    asked = []

    async def remove(owner):
        asked.append(owner.id)
        if owner.id == stuck:
            raise ApiException(status=500)

    monkeypatch.setattr(w.provisioner, "remove_job_save_pod", remove)

    await service_of(db, w).tidy()

    assert asked == [stuck, other]


@pytest.mark.asyncio
async def test_the_save_pod_has_the_image_of_the_installation(db, monkeypatch):
    """The job's own is there for the next try, if that one cannot read."""
    w = await ended_asleep(db, monkeypatch)
    own = AsyncMock(
        return_value=provisioner_module.sandbox_pod_profile(
            provisioner_module.SandboxSettings(image="registry.example/own:1"),
            w.provisioner._image_policy(),
        )
    )
    monkeypatch.setattr(w.provisioner, "_sandbox_profile", own)
    the_save_fails(w, monkeypatch, "capture_false")
    images = []
    start = w.provisioner._build_job_save_pod_manifest

    def build(*args, **kwargs):
        manifest = start(*args, **kwargs)
        images.append(manifest["spec"]["containers"][0]["image"])
        return manifest

    monkeypatch.setattr(w.provisioner, "_build_job_save_pod_manifest", build)

    for _ in range(3):
        assert await service_of(db, w).save(str(w.job_id)) == "failed"

    default = w.provisioner._workspace_image
    assert images == [default, "registry.example/own:1", default]


@pytest.mark.asyncio
@pytest.mark.parametrize("missing", ["own", "installation"])
async def test_only_the_image_of_the_installation_makes_the_pause_a_day(
    db, monkeypatch, missing
):
    """The next try has the other image again."""
    w = await ended_asleep(db, monkeypatch)
    own = "registry.example/own:1"
    profile = provisioner_module.sandbox_pod_profile(
        provisioner_module.SandboxSettings(image=own), w.provisioner._image_policy()
    )
    monkeypatch.setattr(
        w.provisioner, "_sandbox_profile", AsyncMock(return_value=profile)
    )

    async def ready(*_args, pull_image, **_kwargs):
        if (pull_image == own) == (missing == "own"):
            raise provisioner_module.WorkspaceImagePullError("no such image")

    monkeypatch.setattr(w.provisioner, "_wait_for_ready", ready)
    pauses = {}
    for attempt in range(14):
        assert await service_of(db, w).save(str(w.job_id)) == "failed"
        save = await record_of(db, w)
        pause = datetime.fromisoformat(save.next_attempt_at) - datetime.now(
            timezone.utc
        )
        pauses[attempt % 2 == 1] = round(pause.total_seconds() / 3600)

    assert pauses == {
        False: 24 if missing == "installation" else 6,
        True: 6,
    }


@pytest.mark.asyncio
async def test_a_resumed_job_waits_for_a_save_pod_that_does_not_go(
    db, monkeypatch, tmp_path, no_dispatcher_error, caplog
):
    w = await ended_asleep(db, monkeypatch)
    assert await w.provisioner.start_job_save_pod(w.owner, pvc_uid=w.claim)
    monkeypatch.setattr(provisioner_module, "_SAVE_POD_ABSENCE_WAIT_SECONDS", 0.5)
    api = w.provisioner._core_api.delete_namespaced_pod
    works, api.side_effect = api.side_effect, lambda **_: None
    await _resume(db, tmp_path, w)
    queued = (await db.get_job(str(w.job_id)))["status"]
    service = suspension_for(db, w, FakeExtract(db))

    await dispatch_once(db, w, service, monkeypatch)

    job = await db.get_job(str(w.job_id))
    assert (job["status"], job["error_message"]) == (queued, None)
    assert "pod" not in w.cluster.resources and await open_cleanups(db, w) == 0
    [name] = w.save_pods
    [told] = [m for m in caplog.messages if "waits for its workspace" in m]
    assert name in told and str(w.job_id) in told
    api.side_effect = works
    await dispatch_once(db, w, service, monkeypatch)
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert "pod" in w.cluster.resources and w.save_pods == {}


# =============================================================================
# What is told about a save that fails
# =============================================================================


@pytest.mark.asyncio
async def test_a_volume_over_the_limit_waits_for_a_larger_one(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    monkeypatch.setenv("SNAPSHOT_MAX_SIZE_GB", "10")
    fits = w.snapshots.capture_vm_snapshot

    async def capture(*_args, report, **_kwargs):
        report.error = "Snapshot exceeds size limit"
        report.over_limit_bytes = 10 * 1024**3
        return False

    w.snapshots.capture_vm_snapshot = capture
    w.snapshots.measure_strict_home = AsyncMock(
        return_value=SimpleNamespace(size_bytes=int(34.2 * 1024**3))
    )
    service = service_of(db, w)
    for attempt in (1, 2):
        assert await service.save(str(w.job_id)) == "failed"
        save = await record_of(db, w)
        assert (save.attempts, save.last_error) == (
            attempt,
            "its files of 34.2 GiB do not fit into a snapshot of at most 10 GiB "
            "(s3.snapshotMaxSizeGb)",
        )
        next_at = datetime.fromisoformat(save.next_attempt_at)
        pause = (next_at - datetime.now(timezone.utc)).total_seconds()
        assert pause == pytest.approx(24 * 3600, abs=10)
    # Nothing is read a second time for the same answer.
    assert w.events.count("save pod") == 1
    assert await a_round(service) == 0

    monkeypatch.setenv("SNAPSHOT_MAX_SIZE_GB", "50")
    w.snapshots.capture_vm_snapshot = fits
    assert await a_round(service) == 1

    assert w.cluster.resources == {}


@pytest.mark.asyncio
async def test_an_image_that_is_not_there_is_tried_once_a_day(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    monkeypatch.setattr(
        w.provisioner,
        "_wait_for_ready",
        AsyncMock(
            side_effect=provisioner_module.WorkspaceImagePullError("no such image")
        ),
    )
    for _ in range(13):
        assert await service_of(db, w).save(str(w.job_id)) == "failed"

    save = await record_of(db, w)
    pause = datetime.fromisoformat(save.next_attempt_at) - datetime.now(timezone.utc)
    assert save.last_error == "no such image"
    assert pause.total_seconds() == pytest.approx(24 * 3600, abs=10)


async def a_day_passes(db, w, *keys):
    for key in keys:
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,$2::text[],to_jsonb("
            "((context#>>$2::text[])::timestamptz - interval '1 day')::text)) "
            "WHERE id=$1",
            w.job_id,
            ["final_save", key],
        )


@pytest.mark.asyncio
async def test_a_save_that_goes_on_failing_is_told_once_a_day(db, monkeypatch, caplog):
    w = await ended_asleep(db, monkeypatch)
    the_save_fails(w, monkeypatch, "quiesce_refused")
    service, clock = service_of(db, w), [1000.0]
    monkeypatch.setattr(
        job_final_save, "time", SimpleNamespace(monotonic=lambda: clock[0])
    )

    def told():
        messages = warnings_in(caplog)
        caplog.clear()
        return messages

    with caplog.at_level(logging.WARNING, logger=job_final_save.__name__):
        await service.tidy()
        assert told() == []
        for _ in range(3):
            await service.save(str(w.job_id))
        [first] = told()
        await a_day_passes(db, w, "warned_at")
        clock[0] += 24 * 3600
        for _ in range(3):
            await service.save(str(w.job_id))
            await service.tidy()

    [again, waiting] = told()
    assert first == again and str(w.job_id) in first
    since = (await context_of(db, w))["final_save"]["since"]
    assert waiting == (
        "1 ended jobs wait for the save of their files, and their volumes are kept. "
        "1 of them could not be saved so far. The oldest of these waits since "
        f"{since}: job {w.job_id} (its Pod could not be prepared: timeout)"
    )


@pytest.mark.asyncio
async def test_with_a_limit_a_volume_goes_without_its_save(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    the_save_fails(w, monkeypatch, "quiesce_refused")
    service = service_of(db, w)
    await service.save(str(w.job_id))
    # Without one it stays however long it waits.
    await a_day_passes(db, w, "since")
    await service.tidy()
    assert set(w.cluster.resources) == {"pvc"}

    monkeypatch.setattr(job_final_save, "UNSAVED_VOLUME_KEEP_DAYS", 2)
    await service.tidy()
    assert set(w.cluster.resources) == {"pvc"}
    await a_day_passes(db, w, "since")
    await service.tidy()

    assert w.cluster.resources == {}
    assert "final_save" not in await context_of(db, w)


@pytest.mark.asyncio
async def test_with_a_limit_a_job_that_goes_on_keeps_its_volume(
    db, monkeypatch, tmp_path
):
    """Resumed after the clean-up had chosen it, and before its Pod is there."""
    w = await ended_asleep(db, monkeypatch)
    monkeypatch.setattr(job_final_save, "UNSAVED_VOLUME_KEEP_DAYS", 1)
    await a_day_passes(db, w, "since")
    choose = job_final_save.given_up_final_save_job_ids

    async def resumed_meanwhile(pool):
        chosen = await choose(pool)
        assert chosen == [str(w.job_id)]
        await _resume(db, tmp_path, w)
        return chosen

    monkeypatch.setattr(
        job_final_save, "given_up_final_save_job_ids", resumed_meanwhile
    )
    await service_of(db, w).tidy()

    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert (await record_of(db, w)).state == "due"


@pytest.mark.asyncio
@pytest.mark.parametrize("saves", [True, False], ids=["on", "off"])
async def test_the_daily_warning_counts_all_that_wait(db, monkeypatch, caplog, saves):
    """Without a store only one or two of them ask for it."""
    monkeypatch.setenv("JOB_FINAL_SAVE_ENABLED", str(saves))
    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, 4, AsyncMock())
    since = [
        json.loads((await db.get_job(job))["context"])["final_save"]["since"]
        for job in jobs
    ]
    clock = [1000.0]
    monkeypatch.setattr(
        job_final_save, "time", SimpleNamespace(monotonic=lambda: clock[0])
    )
    # A job that goes on keeps its record, and waits for nothing.
    await db.execute("UPDATE jobs SET status='processing' WHERE id=$1", UUID(jobs[3]))

    with caplog.at_level(logging.WARNING, logger=job_final_save.__name__):
        await service.tidy()
        nobody_failed = warnings_in(caplog)
        await db.execute(
            "UPDATE jobs SET context=jsonb_set(context,'{final_save,last_error}',"
            "'\"no room\"') WHERE id=$1",
            UUID(jobs[1]),
        )
        clock[0] += 24 * 3600
        caplog.clear()
        await service.tidy()
        await service.tidy()

    if saves:
        assert nobody_failed == []
        assert warnings_in(caplog) == [
            "3 ended jobs wait for the save of their files, and their volumes are "
            "kept. 1 of them could not be saved so far. The oldest of these waits "
            f"since {since[1]}: job {jobs[1]} (no room)"
        ]
    else:
        assert nobody_failed == warnings_in(caplog)
        assert nobody_failed == [
            "JOB_FINAL_SAVE_ENABLED is off: 3 ended jobs wait for the save of their "
            "files, and their volumes are kept. The oldest waits since "
            f"{since[0]}: job {jobs[0]}"
        ]


async def rounds(service, clock, minutes):
    for _ in range(minutes):
        assert await a_round(service) == 0
        clock[0] += 60


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["cluster", "image"])
async def test_what_stops_every_save_is_told_once(db, monkeypatch, caplog, why):
    """As with the store: two of them find out, and all of them wait."""
    jobs, service = await jobs_with_a_kept_volume(db, monkeypatch, 6, None)
    monkeypatch.setattr(service, "save", functools.partial(type(service).save, service))
    provisioner, clock, asked = service._provisioner, [1000.0], []

    async def claim(owner, *, pvc_uid):
        asked.append(clock[0])
        return ("unknown", None) if why == "cluster" else ("present", pvc_uid)

    provisioner.read_volume_claim = claim
    provisioner.remove_job_save_pod = AsyncMock(return_value=True)
    provisioner.start_job_save_pod = AsyncMock(
        side_effect=provisioner_module.InstallationImagePullError("no such image")
    )
    if why == "cluster":
        provisioner.list_job_save_pods = AsyncMock(side_effect=ApiException(status=503))
    monkeypatch.setattr(
        job_final_save, "time", SimpleNamespace(monotonic=lambda: clock[0])
    )

    with caplog.at_level(logging.INFO, logger=job_final_save.__name__):
        await rounds(service, clock, 30)

    # Both places may have begun before the first one knew.
    assert set(asked) == {1000.0, 1600.0, 2200.0} and len(asked) <= 6
    said = {"cluster": "its volume could not be read", "image": "no such image"}[why]
    [told] = [m for m in warnings_in(caplog) if "could not be saved" in m]
    assert f"({said})" in told
    assert [r for r in caplog.records if r.levelno > logging.WARNING] == []
    assert f"The saves of ended jobs pause for 10 minutes: {said}" in caplog.messages
    tries = [
        json.loads((await db.get_job(job))["context"])["final_save"]["attempts"]
        for job in jobs
    ]
    # An image can be missing for this job only: it is one of its tries.
    assert sum(tries) == (0 if why == "cluster" else len(asked))


@pytest.mark.asyncio
async def test_a_store_that_fills_up_during_a_save_holds_up_all(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    service = service_of(db, w)
    w.snapshots.verify_answer = (False, "it is not there")

    async def fills_up(_job_id):
        w.snapshots.write_answer = False

    w.snapshots.hook = fills_up

    assert await a_round(service) == 0

    save = await record_of(db, w)
    assert (save.state, save.attempts) == ("due", 1)
    assert service._all_wait_until > 0.0


@pytest.mark.asyncio
async def test_a_claim_that_cannot_be_read_holds_up_no_other(db, monkeypatch):
    """The cluster answers, only this claim was changed by hand."""
    w = await ended_asleep(db, monkeypatch)
    w.provisioner.read_volume_claim = AsyncMock(return_value=("unknown", None))
    service = service_of(db, w)

    assert await a_round(service) == 0

    save = await record_of(db, w)
    assert (save.attempts, save.last_error) == (1, "its volume could not be read")
    assert save.next_attempt_at is not None
    assert service._all_wait_until == 0.0


# =============================================================================
# A claim that stays after its save
# =============================================================================


@pytest.mark.asyncio
async def test_with_a_limit_a_volume_that_was_used_again_waits_anew(db, monkeypatch):
    """Resumed and ended once more after the clean-up had chosen it."""
    w = await ended_asleep(db, monkeypatch)
    monkeypatch.setattr(job_final_save, "UNSAVED_VOLUME_KEEP_DAYS", 1)

    async def chosen_long_ago(_pool):
        return [str(w.job_id)]

    monkeypatch.setattr(job_final_save, "given_up_final_save_job_ids", chosen_long_ago)
    await service_of(db, w).tidy()

    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert (await record_of(db, w)).state == "due"


@pytest.mark.asyncio
async def test_with_a_limit_a_claim_changed_by_hand_holds_up_no_other(db, monkeypatch):
    first, second = str(uuid4()), str(uuid4())
    monkeypatch.setattr(
        job_final_save,
        "given_up_final_save_job_ids",
        AsyncMock(return_value=[first, second]),
    )
    reclaim = AsyncMock(side_effect=[RuntimeError("its labels are not"), True])
    service = JobFinalSaveService(
        db=db,
        provisioner=SimpleNamespace(reclaim_kept_job_volume=reclaim),
        snapshot_service=None,
    )

    await service._delete_saved()

    assert [call.args[0].id for call in reclaim.await_args_list] == [first, second]


@pytest.mark.asyncio
async def test_a_claim_that_does_not_go_is_told_after_an_hour(db, monkeypatch, caplog):
    w = await ended_asleep(db, monkeypatch)
    api = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
    works, api.side_effect = api.side_effect, ApiException(status=500)
    service, job_id = service_of(db, w), str(w.job_id)

    with caplog.at_level(logging.WARNING, logger=job_final_save.__name__):
        assert await service.save(job_id) == "claim_left"
        await service.tidy()
        assert warnings_in(caplog) == []
        await a_day_passes(db, w, "since")
        for _ in range(2):
            await service.tidy()
        [told] = warnings_in(caplog)
        assert job_id in told and w.claim in told
        await a_day_passes(db, w, "warned_at")
        await service.tidy()
        assert warnings_in(caplog) == [told, told]

    api.side_effect = works
    assert await service.save(job_id) == "saved"
    assert w.cluster.resources == {} and w.events.count("strict") == 1


@pytest.mark.asyncio
async def test_a_volume_that_stayed_after_its_save_is_saved_again_after_a_claim(
    db, monkeypatch
):
    """A worker took the resumed job, and it was cancelled before it had a Pod."""
    w = await ended_asleep(db, monkeypatch)
    api = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
    works, api.side_effect = api.side_effect, ApiException(status=500)
    service = service_of(db, w)
    assert await service.save(str(w.job_id)) == "claim_left"
    api.side_effect = works
    await was_claimed(db, w, "pinned", lease_ends_in=timedelta(minutes=1))

    await service.tidy()

    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert (await context_of(db, w))["final_save"]["state"] == "due"
    assert await a_round(service) == 1
    assert w.cluster.resources == {} and w.events.count("strict") == 2


@pytest.mark.asyncio
async def test_a_claim_that_was_changed_by_hand_is_told_once(db, monkeypatch, caplog):
    w = await ended_asleep(db, monkeypatch)
    api = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
    works, api.side_effect = api.side_effect, ApiException(status=500)
    service = service_of(db, w)
    assert await service.save(str(w.job_id)) == "claim_left"
    api.side_effect = works
    labels = w.cluster.resources["pvc"].metadata.labels
    taken = labels.pop("srw/component")

    with caplog.at_level(logging.WARNING):
        for _ in range(3):
            await service.tidy()
        [told] = warnings_in(caplog)
        assert "the labels or the specification of its volume claim" in told
        with pytest.raises(HTTPException) as refused:
            await delete(db, w, await controls_of(db, w))

    assert (refused.value.status_code, refused.value.detail["code"]) == (
        503,
        "job_volume_changed",
    )
    assert w.cluster.resources["pvc"].metadata.name in refused.value.detail["message"]
    labels["srw/component"] = taken
    await service.tidy()
    assert w.cluster.resources == {}


@pytest.mark.asyncio
@pytest.mark.parametrize("beside", [False, True], ids=["own", "beside"])
async def test_a_claim_whose_archive_is_gone_is_saved_again(db, monkeypatch, beside):
    """Its delete failed, and the archive was removed from the store since."""
    w = await ended_asleep(db, monkeypatch)
    if beside:
        await goes_on_in_a_vm(db, w)
    w.snapshots = VolumeSnapshots(db)
    api = w.provisioner._core_api.delete_namespaced_persistent_volume_claim
    works, api.side_effect = api.side_effect, ApiException(status=500)
    service = service_of(db, w)
    assert await service.save(str(w.job_id)) == "claim_left"
    [archive] = [
        key
        for key in w.snapshots.stored
        if key.endswith("env.tar.zst") and "/volume-" not in key
    ]
    api.side_effect = works
    ask = w.snapshots._ask_for_object
    w.snapshots._ask_for_object = AsyncMock(side_effect=ConnectionError)
    await service.tidy()
    # No answer is no reason to save again, and none to delete.
    assert (await record_of(db, w)).state == "saved"
    w.snapshots._ask_for_object = ask
    del w.snapshots.stored[archive]

    await service.tidy()

    assert (await record_of(db, w)).state == "due"
    assert set(w.cluster.resources) == {"pvc"}
    assert await a_round(service) == 1
    assert w.cluster.resources == {}
    assert w.snapshots.files in w.snapshots.stored.values()


@pytest.mark.asyncio
async def test_a_clean_up_asks_for_the_archive_before_it_deletes_the_claim(
    db, monkeypatch
):
    """The end saved, was cut off, and the store lost the archive."""
    w = await job_on_a_volume(db, monkeypatch)
    clean_up = w.provisioner.reconcile_workspace_cleanup_intent
    with monkeypatch.context() as patch:
        patch.setattr(
            w.provisioner,
            "reconcile_workspace_cleanup_intent",
            AsyncMock(side_effect=Killed),
        )
        with pytest.raises(Killed):
            await cancel(db, w, await controls_of(db, w))
    assert w.provisioner.reconcile_workspace_cleanup_intent == clean_up
    w.snapshots.stored_answer = False

    await past_the_snapshot_hold(db, w)
    await sweep(w)

    await assert_kept(db, w)


@pytest.mark.asyncio
@pytest.mark.parametrize("claim", ["its_own", "of_another", "never_used"])
async def test_the_orphan_sweep_notes_a_volume_nobody_knows_about(
    db, monkeypatch, tmp_path, caplog, claim
):
    """An ended job from before, whose clean-up is long finished: without a
    record its volume would stay for ever, and nobody would be told."""
    if claim == "never_used":
        w = await job_on_a_volume(db, monkeypatch)
        await falls_asleep(db, monkeypatch, w)
        lose_the_claim(w, "gone")
        await cancel(db, w, await controls_of(db, w))
        await sweep(w)
        await resume_for_a_new_workspace(db, tmp_path, w)
        refuse_pod_creations(w)
        assert not await w.provisioner.create_workspace(w.owner)
        made = w.cluster.resources["pvc"]
        await cancel(db, w, await controls_of(db, w))
        await past_the_open_call(db, w)
        await sweep(w)
        w.cluster.resources["pvc"] = made
    else:
        w = await ended_asleep(db, monkeypatch)
        await job_final_save.drop_final_save(db, job_id=str(w.job_id))
    if claim == "of_another":
        w.cluster.resources["pvc"] = a_claim(w, str(uuid4()))
    api = w.provisioner._core_api
    api.list_namespaced_persistent_volume_claim.side_effect = lambda **_: (
        SimpleNamespace(items=[w.cluster.resources["pvc"]])
    )
    api.list_namespaced_pod.side_effect = lambda **_: SimpleNamespace(items=[])
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=suspension_for(db, w, FakeExtract(db)),
        snapshot_service=w.snapshots,
        db=db,
    )

    caplog.clear()
    with caplog.at_level(logging.INFO):
        for _ in range(2):
            await manager.reap_orphans()

    kept = [m for m in caplog.messages if "stays until its files are saved" in m]
    if claim == "its_own":
        await assert_kept(db, w)
        assert len(kept) == 1
    else:
        assert await record_of(db, w) is None and kept == []
        assert "pvc" in w.cluster.resources


@pytest.mark.asyncio
async def test_without_a_store_a_left_volume_is_not_looked_at(db, monkeypatch):
    """The sweep finds it every minute, and there may be hundreds."""
    w = await ended_asleep(db, monkeypatch)
    await job_final_save.drop_final_save(db, job_id=str(w.job_id))
    w.snapshots.is_available, w.snapshots.needs_reprobe = False, False
    looked = AsyncMock(return_value=True)
    monkeypatch.setattr(w.provisioner, "_claim_is_foreign", looked)

    assert not await w.provisioner.note_unsaved_job_volume(
        w.owner, w.cluster.resources["pvc"]
    )

    looked.assert_not_awaited()


async def ends_once_more(db, w, monkeypatch, tmp_path, files):
    """The Job is resumed, gets a new and empty home, and is cancelled."""
    await runs_on_a_new_pod(db, monkeypatch, tmp_path, w)
    w.snapshots.files = files
    await write_past_the_guards(
        db,
        "UPDATE jobs SET status='pending_review',assigned_agent_id=NULL WHERE id=$1",
        w.job_id,
    )
    await cancel(db, w, await controls_of(db, w))
    await sweep(w)


@pytest.mark.asyncio
@pytest.mark.parametrize("first_end", ["asleep", "with_a_pod"])
async def test_the_archive_that_freed_a_volume_outlives_later_ends(
    db, monkeypatch, tmp_path, no_dispatcher_error, first_end
):
    """It is the only copy, and the next homes start without its files."""
    monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "1")
    asleep = first_end == "asleep"
    w = await (ended_asleep if asleep else job_on_a_volume)(db, monkeypatch)
    w.snapshots = w.provisioner._snapshot_service = VolumeSnapshots(db)
    if asleep:
        assert await a_round(service_of(db, w)) == 1
    else:
        await cancel(db, w, await controls_of(db, w))
        await sweep(w)
    assert "pvc" not in w.cluster.resources
    kept = f"jobs/{w.job_id}/history/volume-{w.claim}/env.tar.zst"
    assert w.snapshots.stored[kept] == b"never pushed: notes.txt"

    for files in (b"from Git", b"from Git again"):
        await ends_once_more(db, w, monkeypatch, tmp_path, files)

    assert w.snapshots.stored[f"jobs/{w.job_id}/env.tar.zst"] == b"from Git again"
    assert w.snapshots.stored[kept] == b"never pushed: notes.txt"


@pytest.mark.asyncio
async def test_a_volume_stays_while_its_archive_has_no_copy(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    w.snapshots = VolumeSnapshots(db)
    copy = w.snapshots._s3.copy

    def refuses(source, bucket, key, **how):
        if "/history/volume-" in key:
            raise ClientError({"Error": {"Code": "SlowDown"}}, "CopyObject")
        copy(source, bucket, key, **how)

    w.snapshots._s3.copy = refuses
    service = service_of(db, w)

    assert await a_round(service) == 0

    assert set(w.cluster.resources) == {"pvc"}
    save = await record_of(db, w)
    assert (save.state, save.last_error) == (
        "due",
        "the archive could not be copied inside the store",
    )
    w.snapshots._s3.copy = copy
    await the_pause_is_over(db, w)
    assert await a_round(service) == 1
    assert w.cluster.resources == {}


@pytest.mark.asyncio
async def test_a_try_that_is_not_good_pushes_no_good_archive_out(db, monkeypatch):
    w = await ended_asleep(db, monkeypatch)
    await goes_on_in_a_vm(db, w)
    monkeypatch.setenv("SNAPSHOT_KEEP_GENERATIONS", "1")
    w.snapshots = VolumeSnapshots(db)
    good = f"jobs/{w.job_id}/history/container-2026-12-20/env.tar.zst"
    w.snapshots.stored[good] = b"of an earlier end"
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=context || jsonb_build_object('container_snapshot',"
        "jsonb_build_object('generation','container-2026-12-20')) WHERE id=$1",
        w.job_id,
    )
    w.snapshots._streaming_sha256_from_s3 = lambda _key: "0" * 64

    assert await service_of(db, w).save(str(w.job_id)) == "failed"

    assert w.snapshots.stored[good] == b"of an earlier end"
