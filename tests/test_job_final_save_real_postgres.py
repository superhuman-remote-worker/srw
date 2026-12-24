"""The volume of an ended Job goes only after its files were saved.

On real PostgreSQL with the real job end (Cancel, Approve, the workspace
release of a completion command), the real clean-up sweeps, Delete and Resume.
Only the Kubernetes API, SSH and the snapshot store are faked. The quiesce is
the recorder of the release suite's autouse fixture: nothing here runs the
real one.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import json
import logging
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import pytest
from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

from orchestrator.schemas.job_create import JobCreate
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services import job_final_save, thread_retirement
from orchestrator.services.container_idle_release import ReleaseOutcome
from orchestrator.services.job_workspace_quiesce import QuiesceResult
from orchestrator.services.job_workspace_restore_record import git_rebuild_expected
from orchestrator.services.lifecycle import WorkspaceInstanceManager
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
from tests.test_job_restore_creation_real_postgres import refuse_pod_creations
from tests.test_job_workspace_wake_real_postgres import (
    FakeExtract,
    a_claim,
    context_of,
    dispatch_once,
    lose_the_claim,
    restorable,
    resume_for_a_new_workspace,
    running_volume_job,
    suspension_for,
    teardown_dependencies,
    terminates_when_deleted,
    volumes_on,
)
from tests.test_job_workspace_wake_real_postgres import no_dispatcher_error  # noqa: F401

db = _db_fixture


LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
COMMANDS = pytest.mark.parametrize("commands_on", [False, True], ids=["plain", "cmds"])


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
    step(provisioner_module, "quiesce_job_workspace", "quiesce")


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

    # The program of a completion command stopped the job's processes itself.
    stop = [] if how == "completion_command" else ["quiesce"]
    assert w.events == [
        *stop,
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
@pytest.mark.parametrize(
    "fails", ["capture_false", "not_strict", "verify_false", "store_down"]
)
async def test_the_volume_stays_when_the_save_fails(
    db,
    monkeypatch,
    fails,
):
    w = await job_on_a_volume(db, monkeypatch)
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
    assert await cancel(db, w, await controls_of(db, w)) == {"status": "cancelled"}

    await assert_kept(db, w)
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
    assert await job_final_save.record_final_save(
        db,
        job_id=str(w.job_id),
        pvc_uid=w.claim,
        runtime_incarnation=w.runtime,
        checksum_sha256="a" * 64,
    )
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
    """Its end reads no Pod: the sweep removes it, and the save is due."""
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
async def test_a_save_of_an_earlier_run_does_not_free_the_volume(
    db,
    monkeypatch,
    tmp_path,
    no_dispatcher_error,
):
    """Saved after its first Pod, resumed on a second one before the volume
    was deleted, and cancelled while the store is down."""
    w = await ended_asleep(db, monkeypatch)
    assert await job_final_save.record_final_save(
        db,
        job_id=str(w.job_id),
        pvc_uid=w.claim,
        runtime_incarnation=w.runtime,
        checksum_sha256="a" * 64,
    )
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

    async def capture(job_id, *_args, history_only=False, on_history_stored, **kwargs):
        assert history_only and kwargs["strict_terminal"]
        stored["container-1"] = "c" * 64
        on_history_stored("container-1")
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
