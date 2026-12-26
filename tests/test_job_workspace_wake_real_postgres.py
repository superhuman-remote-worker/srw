"""Waking a released job's workspace, on real PostgreSQL.

Each job is released by Stage 2's real release service on the fixtures of
``tests/test_container_idle_release_real_postgres.py``; its autouse quiesce
recorder stays in place, so no test here runs the real quiesce. The switch is
on while a job is released and off while it wakes: the wake does not read it.

The restore is real: the settled suspension it starts from, the creation
reservation, the publication of the new Pod, the restore-work lease, its
completion and the restore record. Faked (:func:`restorable`): the Kubernetes
API (a created Pod runs and is ready at once), the exec that reads the new
Pod's host key, the SSH readiness wait, the plan inputs (IDE seed files and
extensions, network tier), the metering hooks, and
``WorkspaceSuspensionService._extract_snapshot`` (:class:`FakeExtract`).
"""

from __future__ import annotations

import asyncio
import dataclasses
import functools
import hashlib
import json
import logging
import threading
from contextlib import asynccontextmanager
from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from fastapi import HTTPException
from kubernetes.client.exceptions import ApiException

from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services import container_idle_release as release_module
from orchestrator.services import job_dispatcher as job_dispatcher_module
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services import job_workspace_runtime, thread_retirement
from orchestrator.services import job_workspace_wake as wake_module
from orchestrator.services import workspace_suspension as suspension_module
from orchestrator.services.container_idle_release import ReleaseOutcome
from orchestrator.services.container_idle_release_store import (
    IdleReleaseRecord,
    due_idle_release_job_ids,
    record_idle_release,
)
from orchestrator.services.container_lifecycle_view import container_job_lifecycle_view
from orchestrator.services.job_workspace_authority import (
    prepare_job_workspace_runtime,
    resolve_subjob_inherited_workspace,
)
from orchestrator.services.job_workspace_restore_record import (
    pending_notice_fields,
    record_restore_attempt,
    workspace_restored_from,
)
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    WakeResult,
    WakeState,
    job_workspace_needs_wake,
    wake_job_workspace,
)
from orchestrator.services.workspace_lifecycle import WorkspaceOwner
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from shared.operator_pause_hold import operator_pause_lift_token
from tests.test_container_idle_release_real_postgres import (
    HOST_KEY,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    lose_the_last_write,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
    waiting_pod_job,
)
from tests.test_container_idle_release_store_real_postgres import (
    ELAPSED,
    INHERITS,
    SNAPSHOT,
    advance_to,
    insert_job,
    recorded_job,
    set_context_key,
)
from tests import test_b11_job_dispatcher as dispatch_tests
from tests.test_container_idle_wait_real_postgres import (
    job_row,
    move_to_a_new_pod,
    reconcile,
    set_status,
    waiting_job,
    write_past_the_guards,
)
from tests.test_dispatcher_workspace_isolation_real_postgres import DispatchStore
from tests.test_container_provisioner import (
    _pod_from_manifest,
    _pvc_from_manifest,
    _service_from_manifest,
)
from tests.test_sandbox_workspace_provisioner import stub_plan_inputs

db = _db_fixture
no_dispatcher_error = dispatch_tests.no_dispatcher_error

MARKER = "_snapshot_restore_required"
EXTRACT_FAILED = "snapshot extraction failed on restore"


def restorable(w, monkeypatch):
    """Let the fake cluster of a released job create its restore Pod.

    A created Pod runs and is ready at once. ``hold`` (a ``threading.Event``)
    makes the Pod create wait until it is set; ``holding`` is set when it
    waits. Every Pod create and delete is recorded.
    """
    p, resources = w.provisioner, w.cluster.resources
    cluster = SimpleNamespace(
        created=[], deleted=[], hold=None, holding=threading.Event()
    )

    def read_pod(*, name, **_):
        pod = resources.get("pod")
        if pod is None or pod.metadata.name != name:
            raise ApiException(status=404)
        return pod

    def create_pod(*, body, **_):
        if cluster.hold is not None:
            cluster.holding.set()
            assert cluster.hold.wait(20)
        if "pod" in resources:
            raise ApiException(status=409, reason="AlreadyExists")
        pod = _pod_from_manifest(body, uid=str(uuid4()))
        pod.metadata.finalizers = list(body["metadata"].get("finalizers") or [])
        pod.metadata.creation_timestamp = datetime.now(timezone.utc)
        (status,) = pod.status.container_statuses
        status.started = True
        status.restart_count = 0
        status.state = SimpleNamespace(
            waiting=None, running=SimpleNamespace(), terminated=None
        )
        resources["pod"] = pod
        cluster.created.append(pod.metadata.uid)
        return pod

    def delete_pod(*, name, body=None, **_):
        pod = read_pod(name=name)
        assert body["preconditions"]["uid"] == pod.metadata.uid
        cluster.deleted.append(pod.metadata.uid)
        del resources["pod"]

    p._core_api.read_namespaced_pod.side_effect = read_pod
    p._core_api.create_namespaced_pod.side_effect = create_pod
    p._core_api.delete_namespaced_pod.side_effect = delete_pod

    async def pod_identity(*_args, **_kwargs):
        uid = resources["pod"].metadata.uid
        return (f"k8s-pod:{p._namespace}:{uid}", HOST_KEY, uid)

    p._trusted_pod_ssh_identity = pod_identity
    stub_plan_inputs(monkeypatch, p)
    for name in ("open_interval", "close_interval"):
        monkeypatch.setattr(
            provisioner_module.workspace_metering, name, AsyncMock(return_value=None)
        )
    monkeypatch.setattr(
        provisioner_module,
        "wait_for_agent_ssh",
        AsyncMock(return_value=(True, 1, None)),
    )
    monkeypatch.setattr(
        provisioner_module, "workspace_private_key_fingerprint", lambda _: HOST_KEY
    )
    monkeypatch.setattr(
        provisioner_module,
        "_isolated_pod_exec",
        lambda *args, **kwargs: f"256 {HOST_KEY} workspace (ED25519)",
    )
    return cluster


class FakeExtract:
    """Stands in for ``WorkspaceSuspensionService._extract_snapshot``.

    Records each call with the job's restore record at that moment, and
    answers from ``answers`` (True once they are used up).
    """

    def __init__(self, db, answers=()):
        self.db = db
        self.answers = list(answers)
        self.calls: list[dict] = []

    async def __call__(self, job_id, ssh_host, **kwargs):
        context = (await job_row(self.db, UUID(str(job_id))))["context"]
        self.calls.append(
            {
                "ssh_host": ssh_host,
                "expected_checksum_sha256": kwargs.get("expected_checksum_sha256"),
                "workspace_restore": context.get("workspace_restore"),
            }
        )
        return self.answers.pop(0) if self.answers else True


def suspension_for(db, w, extract):
    service = WorkspaceSuspensionService()
    service.connect(db, w.snapshots, w.provisioner)
    service._extract_snapshot = extract
    return service


async def released_job(db, monkeypatch):
    w = await waiting_pod_job(db)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.restore = restorable(w, monkeypatch)
    return w


async def wake(db, w, service, **kwargs):
    return await wake_job_workspace(
        str(w.job_id),
        dependencies=WakeDependencies(store=db, workspace_suspension=service),
        **kwargs,
    )


async def context_of(db, w):
    return (await job_row(db, w.job_id))["context"]


async def restore_reservations(db, w):
    return [
        dict(row)
        for row in await db.fetch(
            "SELECT * FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='job' AND owner_id=$1 AND operation_kind='restore'",
            w.job_id,
        )
    ]


async def step_past_the_restore_backoff(db, w):
    """A released restore work is claimable again after 30 s."""
    await db.execute(
        "UPDATE managed_repository_workspace_creation_reservations "
        "SET restore_work_next_attempt_at=now() "
        "WHERE owner_kind='job' AND owner_id=$1 AND operation_kind='restore'",
        w.job_id,
    )


def assert_restored(context, w):
    workspace = context["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace[MARKER] is False
    assert workspace.get("restored_at")
    [created] = w.restore.created
    assert workspace["_runtime_incarnation"] == created != w.runtime
    restore = context["workspace_restore"]
    assert restore["attempts"] == 0 and restore["held"] is False
    assert restore["notice_pending"] is True and restore["source"] == "snapshot"


@pytest.mark.asyncio
async def test_wake_restores_when_the_snapshot_record_is_not_available(db, monkeypatch):
    w = await released_job(db, monkeypatch)
    # A capture stopped because a person acted leaves this while the
    # released archive is whole.
    await db.merge_snapshot_context(str(w.job_id), {"status": "capturing"})
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_restored(await context_of(db, w), w)
    [call] = extract.calls
    assert call["expected_checksum_sha256"] == w.snapshots.checksums[0]
    assert await wake(db, w, service) == WakeResult(WakeState.READY)
    assert len(extract.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("child", ["created", "resumed"])
async def test_a_child_the_settle_could_not_see_wakes_its_parents_workspace(
    db, monkeypatch, child
):
    """The settle asks for a child under the parent's row lock. A child that
    is created after that, or a finished one whose Resume is not committed
    yet (it does not touch the parent's row), comes too late to keep the Pod.
    Its dispatch wakes the parent's workspace before it uses it."""
    w = await waiting_pod_job(db)
    w.cluster.fail_deletes = True
    settle_pending = ReleaseOutcome("skipped", "settle_pending")
    if child == "resumed":
        child_id = await insert_job(
            db, parent_id=w.job_id, context=INHERITS, status="completed"
        )
        async with db.acquire() as conn, conn.transaction():
            await conn.execute("UPDATE jobs SET status='paused' WHERE id=$1", child_id)
            assert await w.service.release_job(str(w.job_id)) == settle_pending
    else:
        assert await w.service.release_job(str(w.job_id)) == settle_pending
        child_id = await insert_job(db, parent_id=w.job_id, context=INHERITS)
    workspace = (await context_of(db, w))["workspace_container"]
    assert workspace["status"] == "retiring_process_zero"

    extract = FakeExtract(db)
    dependencies = SimpleNamespace(
        store=db,
        logger=logging.getLogger("child-of-a-sleeping-parent"),
        workspace_provisioner=w.provisioner,
        workspace_suspension=suspension_for(db, w, extract),
        preflight_timeout_seconds=lambda: None,
    )

    async def dispatch():
        job = dict(await db.get_job(str(child_id)))
        answer = await resolve_subjob_inherited_workspace(
            job, dependencies=dependencies
        )
        return answer, _context_of_row(job).get("workspace_container")

    # The Pod is going away: the child waits and does not ride it.
    assert await dispatch() == (("wait", None), None)

    w.cluster.fail_deletes = False
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "resumed"
    )
    w.restore = restorable(w, monkeypatch)
    assert await dispatch() == (("wait", None), None)
    await wake_module._restore_tasks[str(w.job_id)]

    answer, rides = await dispatch()
    assert answer == ("proceed", None)
    assert_restored(await context_of(db, w), w)
    assert rides["_runtime_incarnation"] == w.restore.created[0]
    assert len(extract.calls) == 1
    assert (await job_row(db, w.job_id))["status"] == "pending_review"


@pytest.mark.asyncio
async def test_a_released_job_is_restored_without_a_volume_when_volumes_are_on(
    db, monkeypatch
):
    """Volumes were turned on while a job whose Pod had no volume slept: its
    restore Pod has no claim either, and its home comes back from the
    snapshot, as it was saved."""
    w = await released_job(db, monkeypatch)
    w.provisioner._pvc_enabled = True
    claim_creates = []

    def create_claim(**kwargs):
        claim_creates.append(kwargs)
        raise ApiException(status=500, reason="no claim may be created here")

    w.provisioner._core_api.create_namespaced_persistent_volume_claim.side_effect = (
        create_claim
    )
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_restored(await context_of(db, w), w)
    assert claim_creates == []
    assert "pvc" not in w.cluster.resources
    assert len(extract.calls) == 1


@pytest.mark.asyncio
async def test_a_failed_extract_leaves_a_ready_pod_with_the_marker_and_the_wake_continues(
    db, monkeypatch
):
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    # What the row holds after a failed extract: the new Pod as its creation
    # published it, with the marker, and one counted attempt.
    row = await job_row(db, w.job_id)
    workspace = row["context"]["workspace_container"]
    [created] = w.restore.created
    assert workspace["status"] == "ready"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == created
    assert workspace["pod_ip"]
    restore = row["context"]["workspace_restore"]
    assert restore["attempts"] == 1 and restore["held"] is False
    assert restore["last_error"] == EXTRACT_FAILED
    assert row["status"] == "pending_review"

    # A ready Pod with the marker is not ready: the wake continues the
    # restore into the same Pod once its restore work may be claimed again.
    await step_past_the_restore_backoff(db, w)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_restored(await context_of(db, w), w)
    assert len(extract.calls) == 2
    assert {call["expected_checksum_sha256"] for call in extract.calls} == {
        w.snapshots.checksums[0]
    }
    assert len(await restore_reservations(db, w)) == 1


class _ManifestModel(dict):
    """A manifest entry that also reads like a client model (``.name``)."""

    def __getattr__(self, name):
        try:
            return self[name]
        except KeyError as exc:
            raise AttributeError(name) from exc


def stop_every_container(pod, *, exit_code):
    """Every container of the fake Pod has stopped, as its kubelet reports."""
    pod.status.phase = "Failed"
    for spec_field, status_field in (
        ("containers", "container_statuses"),
        ("init_containers", "init_container_statuses"),
        ("ephemeral_containers", "ephemeral_container_statuses"),
    ):
        declared = [_ManifestModel(c) for c in getattr(pod.spec, spec_field)]
        setattr(pod.spec, spec_field, declared)
        setattr(
            pod.status,
            status_field,
            [
                SimpleNamespace(
                    name=c["name"],
                    ready=False,
                    restart_count=0,
                    state=SimpleNamespace(
                        waiting=None,
                        running=None,
                        terminated=SimpleNamespace(exit_code=exit_code, reason="Error"),
                    ),
                )
                for c in declared
            ],
        )


@pytest.mark.asyncio
async def test_an_unhealthy_pod_under_restore_goes_back_to_suspended_and_is_restored(
    db, monkeypatch
):
    from orchestrator.services.lifecycle import (
        InstanceLifecycleReconciler,
        WorkspaceInstanceManager,
    )

    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    [failed] = w.restore.created
    # A stopped capture can leave this while the released archive is whole;
    # the settle of a Pod under restore does not read it.
    await db.merge_snapshot_context(str(w.job_id), {"status": "capturing"})
    # The restore's new Pod failed: every container stopped. The lifecycle
    # tick lists it; its delete leaves it terminating until its process-zero
    # finalizer is released.
    pod = w.cluster.resources["pod"]
    stop_every_container(pod, exit_code=1)
    deleted = []

    def delete_pod(*, name, body=None, **_):
        assert body["preconditions"]["uid"] == pod.metadata.uid
        pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
        deleted.append(pod.metadata.uid)

    def release_finalizer(*, name, body, **_):
        assert {"op": "test", "path": "/metadata/uid", "value": failed} in body
        assert any(op["op"] == "remove" and "finalizers" in op["path"] for op in body)
        del w.cluster.resources["pod"]
        return pod

    w.provisioner._core_api.delete_namespaced_pod.side_effect = delete_pod
    w.provisioner._core_api.patch_namespaced_pod.side_effect = release_finalizer
    w.provisioner._core_api.list_namespaced_pod.side_effect = lambda **_: (
        SimpleNamespace(items=[pod])
    )
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=service,
        snapshot_service=w.snapshots,
        db=db,
        wake_dependencies=WakeDependencies(store=db, workspace_suspension=service),
    )
    manager.reap_orphans = AsyncMock(return_value=0)
    # The tick deletes an unhealthy Pod only where automatic cleanup is on
    # (``WORKSPACE_CLEANUP_RECONCILIATION_ENABLED``, read when the provisioner
    # is built); the release and the restore never read it.
    w.provisioner._workspace_cleanup_reconciliation_enabled = True
    try:
        report = await InstanceLifecycleReconciler([manager]).tick()
    finally:
        w.provisioner._workspace_cleanup_reconciliation_enabled = False

    stats = report["workspace"]
    assert (stats["unhealthy"], stats["restores_continued"]) == (1, 0)
    assert deleted == [failed]
    assert "pod" not in w.cluster.resources
    context = await context_of(db, w)
    workspace = context["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == failed
    # Nothing was captured from it: the release's capture is the only one.
    assert len(w.snapshots.captures) == 1
    assert context["snapshot"]["status"] == "capturing"
    assert len(extract.calls) == 1

    # Asleep again; the next wake restores into a new Pod.
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    workspace = context["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace[MARKER] is False
    assert workspace["_runtime_incarnation"] == w.restore.created[1] != failed
    assert len(extract.calls) == 2
    # The new Pod's restore starts from the failed Pod's suspension; the chain
    # of restores leads back to the released Pod, so the release's checksum
    # is still checked.
    assert extract.calls[1]["expected_checksum_sha256"] == w.snapshots.checksums[0]


@pytest.mark.asyncio
async def test_the_tick_continues_a_restore_nobody_asks_for_in_the_background(
    db, monkeypatch
):
    from orchestrator.services.lifecycle import (
        InstanceLifecycleReconciler,
        WorkspaceInstanceManager,
    )

    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", True)
    await step_past_the_restore_backoff(db, w)

    # Nobody asks for the job. The tick lists its Pod, healthy, with the
    # marker, and asks the real wake once, in the background.
    w.provisioner._core_api.list_namespaced_pod.side_effect = lambda **_: (
        SimpleNamespace(items=[w.cluster.resources["pod"]])
    )
    manager = WorkspaceInstanceManager(
        container_provisioner=w.provisioner,
        suspension_service=service,
        snapshot_service=w.snapshots,
        db=db,
        wake_dependencies=WakeDependencies(store=db, workspace_suspension=service),
    )
    manager.reap_orphans = AsyncMock(return_value=0)
    report = await InstanceLifecycleReconciler([manager]).tick()

    assert report["workspace"]["restores_continued"] == 1
    task = wake_module._restore_tasks[str(w.job_id)]
    assert await task is True
    assert str(w.job_id) not in wake_module._restore_tasks
    context = await context_of(db, w)
    assert_restored(context, w)
    assert len(extract.calls) == 2
    assert extract.calls[1]["expected_checksum_sha256"] == w.snapshots.checksums[0]
    assert len(await restore_reservations(db, w)) == 1


@pytest.mark.asyncio
async def test_a_background_restore_cut_off_by_its_bound_is_counted_and_holds(
    db, monkeypatch
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    # The hold gives the restore's Pod back; the cluster deletes it as a real
    # one does, so its cleanup settles.
    terminates_when_deleted(w)
    entered = asyncio.Event()

    class UnendingExtract(FakeExtract):
        async def __call__(self, job_id, ssh_host, **kwargs):
            await super().__call__(job_id, ssh_host, **kwargs)
            entered.set()
            await asyncio.Event().wait()

    extract = UnendingExtract(db)
    service = suspension_for(db, w, extract)
    dependencies = WakeDependencies(
        store=db, workspace_suspension=service, preflight_timeout_seconds=3
    )

    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.WAKING)
    task = wake_module._restore_tasks[str(w.job_id)]
    assert await asyncio.wait_for(task, 30) is False

    assert entered.is_set()
    assert str(w.job_id) not in wake_module._restore_tasks
    context = await context_of(db, w)
    restore = context["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, True)
    assert restore["last_error"] == "restore timed out"
    # The cancelled restore let go of its work before it was counted.
    [reservation] = await restore_reservations(db, w)
    assert reservation["restore_work_claimed_by"] is None
    assert reservation["restore_work_completed_at"] is None
    assert context["workspace_container"][MARKER] is True
    # The count held: the restore's Pod was given back.
    await assert_its_pod_was_given_back(db, w)

    # At the limit the next wake answers HELD with that reason and starts
    # nothing.
    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.HELD, "restore timed out")
    assert str(w.job_id) not in wake_module._restore_tasks
    assert len(extract.calls) == 1


@pytest.mark.asyncio
async def test_a_background_restore_that_finished_as_its_bound_expired_is_not_counted(
    db, monkeypatch
):
    """The restore completed its work (the marker is cleared) and the bound
    expired in its last database round trip, ``record_restore_success``.
    The workspace is restored: no attempt is counted and nothing is held."""
    from orchestrator.services import workspace_suspension as suspension_module

    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    entered = asyncio.Event()

    async def hanging_success(*args, **kwargs):
        entered.set()
        await asyncio.Event().wait()

    monkeypatch.setattr(suspension_module, "record_restore_success", hanging_success)
    service = suspension_for(db, w, FakeExtract(db))
    dependencies = WakeDependencies(
        store=db, workspace_suspension=service, preflight_timeout_seconds=3
    )

    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.WAKING)
    task = wake_module._restore_tasks[str(w.job_id)]
    finished = await asyncio.wait_for(task, 30)

    assert entered.is_set()
    context = await context_of(db, w)
    workspace = context["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    restore = context.get("workspace_restore") or {}
    assert restore.get("attempts", 0) == 0
    assert restore.get("held") is not True
    assert finished is True
    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.READY)


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "archive",
    ["the_released_one", "replaced", "capturing", "capture_failed", "no_record"],
)
async def test_wake_finishes_a_release_whose_last_write_is_missing(
    db, monkeypatch, archive
):
    w = await waiting_pod_job(db)
    real_finish = release_module.finish_idle_release
    lost = []

    async def finish_once_lost(pool, **kwargs):
        if not lost:
            lost.append(kwargs["release_id"])
            raise ConnectionError("orchestrator died before the last write")
        return await real_finish(pool, **kwargs)

    monkeypatch.setattr(release_module, "finish_idle_release", finish_once_lost)
    # The Pod is deleted; the record waits in `settling`.
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "settle_pending"
    )
    monkeypatch.setattr(release_module, "finish_idle_release", real_finish)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.restore = restorable(w, monkeypatch)
    before = await context_of(db, w)
    assert before["idle_release"]["phase"] == "settling"
    assert before["workspace_container"]["status"] == "suspended"
    assert before["workspace_container"][MARKER] is True
    assert "last_idle_release" not in before
    [checksum] = w.snapshots.checksums
    if archive == "replaced":
        # Another capture replaced the archive after the release's verify.
        await db.merge_snapshot_context(str(w.job_id), {"checksum_sha256": "e" * 64})
    elif archive in ("capturing", "capture_failed"):
        # Another capture was cut off, or failed: the archive in the store is
        # the released one or that capture's, and the record does not say which.
        await db.merge_snapshot_context(str(w.job_id), {"status": archive})
    elif archive == "no_record":
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET context = context - 'snapshot' WHERE id = $1",
                w.job_id,
            )
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert_restored(context, w)
    [call] = extract.calls
    # No "kept" notice was armed before the restore.
    assert call["workspace_restore"] is None
    # What the release verified can still be looked up.
    assert context["last_idle_release"]["snapshot"]["checksum_sha256"] == checksum
    # The release is over either way: this restore was the last to need its
    # record, and the job can be released again.
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["outcome"], last["release_id"]) == ("released", lost[0])
    if archive == "the_released_one":
        assert last["reason"] == "ok"
        assert call["expected_checksum_sha256"] == checksum
    else:
        assert last["reason"] == "snapshot_changed"
        assert call["expected_checksum_sha256"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize("phase", ["recorded", "quiesced"])
async def test_wake_drops_a_release_whose_pod_went_before_it_saved_anything(
    db, monkeypatch, phase
):
    """The Pod crashed under an open release, and what is restored is an older
    archive. Files written since are lost, so the history must not say that
    the release let the Pod go."""
    w = await waiting_pod_job(db)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    await advance_to(db, w.job_id, record, phase)
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "checksum_sha256": "e" * 64}
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    # Not the release's own settle: that would name its record.
    assert await service.settle_container_suspension(
        WorkspaceOwner.job(str(w.job_id)),
        runtime_incarnation=w.runtime,
        suspended_at=datetime.now(timezone.utc).isoformat(),
        snapshot_restore_required=True,
    )
    before = await context_of(db, w)
    assert before["workspace_container"]["status"] == "suspended"
    assert before["idle_release"]["phase"] == phase
    w.restore = restorable(w, monkeypatch)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert_restored(context, w)
    [call] = extract.calls
    assert call["expected_checksum_sha256"] is None
    # Nothing said "Its files are unchanged".
    assert call["workspace_restore"] is None
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["release_id"], last["phase"]) == (record.release_id, phase)
    assert (last["outcome"], last["reason"]) == ("abandoned", "pod_gone")


@pytest.mark.asyncio
async def test_wake_checks_the_archive_of_a_release_whose_pod_went_after_the_verify(
    db, monkeypatch
):
    """The Pod went between the verify and the release's own delete. Its
    processes had stopped before the capture, so the archive is whole, and the
    restore takes no other one."""
    w = await waiting_pod_job(db)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    await advance_to(db, w.job_id, record, "verified")
    checksum = SNAPSHOT["checksum_sha256"]
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "checksum_sha256": checksum}
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    assert await service.settle_container_suspension(
        WorkspaceOwner.job(str(w.job_id)),
        runtime_incarnation=w.runtime,
        suspended_at=datetime.now(timezone.utc).isoformat(),
        snapshot_restore_required=True,
    )
    assert (await context_of(db, w))["idle_release"]["phase"] == "verified"
    w.restore = restorable(w, monkeypatch)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert_restored(context, w)
    [call] = extract.calls
    assert call["expected_checksum_sha256"] == checksum
    last = context["last_idle_release"]
    assert (last["release_id"], last["outcome"], last["reason"]) == (
        record.release_id,
        "released",
        "ok",
    )


@pytest.mark.asyncio
async def test_no_restore_after_a_replaced_archive_asks_for_the_released_one(
    db, monkeypatch
):
    w = await waiting_pod_job(db)
    lose_the_last_write(monkeypatch)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "settle_pending"
    )
    await db.merge_snapshot_context(str(w.job_id), {"checksum_sha256": "e" * 64})
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.restore = restorable(w, monkeypatch)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    # A pass of the release finds nothing left to finish. A record kept open by
    # the wake would become `released` here, and the next restore would ask for
    # an archive that is no longer the current one, at every try.
    assert await w.service.finish_interrupted(str(w.job_id)) == ReleaseOutcome(
        "skipped", "no_record"
    )
    await step_past_the_restore_backoff(db, w)
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_restored(await context_of(db, w), w)
    assert [call["expected_checksum_sha256"] for call in extract.calls] == [None, None]


@pytest.mark.asyncio
async def test_cancel_while_a_wake_holds_its_reservation(db, monkeypatch):
    w = await released_job(db, monkeypatch)
    w.restore.hold = threading.Event()
    service = suspension_for(db, w, FakeExtract(db))
    waking = asyncio.create_task(wake(db, w, service, inline=True))
    try:
        async with asyncio.timeout(10):
            while not w.restore.holding.is_set():
                await asyncio.sleep(0.01)
        # The restore's creation is reserved and unsettled; the record still
        # says the workspace is asleep.
        context = await context_of(db, w)
        assert context["workspace_container"]["status"] == "suspended"
        [reservation] = await restore_reservations(db, w)
        assert reservation["settled_at"] is None

        refusal = None
        try:
            cancelled = await db.cancel_job(str(w.job_id))
        except asyncpg.PostgresError as exc:
            refusal = exc
        if refusal is None:
            assert cancelled is True
        else:
            # The pair the cancel route answers with 409 and Retry-After: 1.
            assert refusal.sqlstate == "40001"
            assert str(refusal) == "Workspace mutation is still in progress"
            assert (await job_row(db, w.job_id))["status"] == "pending_review"

        w.restore.hold.set()
        assert await asyncio.wait_for(waking, 20) == WakeResult(WakeState.WAKING)
        if refusal is not None:
            assert await db.cancel_job(str(w.job_id)) is True
        assert (await job_row(db, w.job_id))["status"] == "cancelled"

        # No Pod is left: the cancel admitted the reclaim of the restored Pod,
        # and carrying it out deletes it. (The intent itself stays open here:
        # the fake Pod leaves no termination record for the settlement.)
        [created] = w.restore.created
        intents = await db.fetch(
            "SELECT runtime_incarnation,intent_generation,target_disposition "
            "FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NULL",
            w.job_id,
        )
        assert [
            (str(row["runtime_incarnation"]), row["target_disposition"])
            for row in intents
        ] == [(created, "deleted")]
        await w.provisioner.reconcile_workspace_cleanup_intent(
            w.owner,
            expected_runtime_incarnation=created,
            intent_generation=intents[0]["intent_generation"],
        )
        assert w.restore.deleted == [created]
        assert "pod" not in w.cluster.resources
    finally:
        w.restore.hold.set()
        if not waking.done():
            waking.cancel()
        await asyncio.gather(waking, return_exceptions=True)


@pytest.mark.asyncio
async def test_release_then_wake_restores_once_across_two_services(db, monkeypatch):
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db)
    first, second = suspension_for(db, w, extract), suspension_for(db, w, extract)

    results = await asyncio.gather(
        first.restore_workspace(str(w.job_id)),
        second.restore_workspace(str(w.job_id)),
    )

    assert True in results
    assert len(extract.calls) == 1
    suspension = await w.provisioner.get_settled_workspace_suspension(
        w.owner, expected_runtime_incarnation=w.runtime
    )
    [reservation] = await restore_reservations(db, w)
    assert reservation["claimed_by"] == f"container-restore:{suspension['id']}"
    context = await context_of(db, w)
    assert_restored(context, w)
    assert context["workspace_restore"]["notice_pending"] is True


NEW_KEY = "SHA256:" + "N" * 43


@pytest.mark.asyncio
async def test_a_restored_workspace_is_released_again(db, monkeypatch, quiesce):  # noqa: F811
    w = await released_job(db, monkeypatch)
    # The restore's Pod presents its own host key, as a real Pod does.
    p, resources = w.provisioner, w.cluster.resources

    async def pod_identity(*_args, **_kwargs):
        uid = resources["pod"].metadata.uid
        key = HOST_KEY if uid == w.runtime else NEW_KEY
        return (f"k8s-pod:{p._namespace}:{uid}", key, uid)

    p._trusted_pod_ssh_identity = pod_identity
    assert await wake(
        db, w, suspension_for(db, w, FakeExtract(db)), inline=True
    ) == WakeResult(WakeState.WAKING)
    [new_uid] = w.restore.created
    # Only a fresh creation writes a job's binding: it still names the
    # released Pod's key.
    context = await context_of(db, w)
    assert context["_workspace_binding"]["ssh_host_key_fingerprint"] == HOST_KEY

    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    assert await reconcile(db, w.job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    outcome = await w.service.release_job(str(w.job_id))

    # The fake delete writes no process-zero receipt: the settle waits for it.
    assert outcome == ReleaseOutcome("skipped", "settle_pending")
    assert quiesce[-1]["host_key_fingerprint"] == NEW_KEY
    assert w.snapshots.captures[-1]["expected_host_key_fingerprint"] == NEW_KEY
    assert w.restore.deleted == [new_uid]

    # The fake Pod delete skips the process-zero finalizer that writes this.
    await db.execute(
        "INSERT INTO managed_repository_process_zero_receipts "
        "(owner_kind, owner_id, scope, provisioner, runtime_incarnation) "
        "VALUES ('job', $1, 'workspace_container', 'k8s', $2)",
        w.job_id,
        new_uid,
    )
    assert await w.service.finish_interrupted(str(w.job_id)) == ReleaseOutcome(
        "released", "resumed"
    )
    workspace = (await context_of(db, w))["workspace_container"]
    assert workspace["status"] == "suspended"
    assert workspace["_runtime_incarnation"] == new_uid


class QueuedJobStore(DispatchStore):
    """Discovery offers this case's queued jobs; everything else is real."""

    async def get_dispatchable_jobs(self, **_):
        rows = [await self.database.get_job(job) for job in self.jobs]
        return [row for row in rows if row["status"] in {"created", "paused"}]


async def dispatcher_for(db, w, service, monkeypatch):
    """The real dispatcher over this case's job and one ready agent."""
    for variable in ("AGENT_IMAGE", "PERSISTENT_AGENT_IMAGE", "VM_MODE"):
        monkeypatch.delenv(variable, raising=False)
    agent = await db.register_agent(
        "worker_base", "10.42.1.9", hostname=f"wake-dispatch-{uuid4()}"
    )
    assert await db.heartbeat(str(agent["agent_id"]), "ready")
    store = QueuedJobStore(db, [str(w.job_id)], [str(agent["agent_id"])])
    delivery = dispatch_tests.FakeDelivery()
    authority = SimpleNamespace(store=db, workspace_provisioner=w.provisioner)
    deps = dataclasses.replace(
        dispatch_tests._deps(store, delivery=delivery),
        completion_control_boundary=SimpleNamespace(dispatch_guard_kwargs=lambda: {}),
        container_provisioner=w.provisioner,
        workspace_suspension=service,
        job_needs_sandbox=functools.partial(
            job_workspace_runtime.job_needs_sandbox,
            dependencies=SimpleNamespace(vm_mode=lambda: "external"),
        ),
        prepare_job_workspace_runtime=lambda job: prepare_job_workspace_runtime(
            job, dependencies=authority
        ),
    )
    return SimpleNamespace(
        deps=deps, delivery=delivery, agent_id=str(agent["agent_id"])
    )


@pytest.mark.asyncio
async def test_a_dispatcher_pass_after_a_failed_extract_claims_nothing_and_counts(
    db, monkeypatch, no_dispatcher_error
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "2")
    w = await released_job(db, monkeypatch)
    # The hold gives the restore's Pod back; the cluster deletes it as a real
    # one does, so its cleanup settles.
    terminates_when_deleted(w)
    # Queued for its next turn, as Resume leaves a job whose workspace is asleep.
    await set_status(db, w.job_id, "paused")
    extract = FakeExtract(db, answers=[False] * 5)
    service = suspension_for(db, w, extract)
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    deps, delivery = dispatcher.deps, dispatcher.delivery

    async def assert_queued_and_not_restored():
        row = await job_row(db, w.job_id)
        assert row["status"] == "paused"
        assert row["assigned_agent_id"] is None
        workspace = row["context"]["workspace_container"]
        assert workspace[MARKER] is True
        delivery.dispatch.assert_not_awaited()
        delivery.resume.assert_not_awaited()
        return row["context"]["workspace_restore"]

    try:
        # The first pass restores; the extract fails. Its new Pod is ready
        # and attested, so the pass re-queues the job at once: the next
        # preflight goes to the mutation lane and asks the wake again, which
        # finds the restore work in its 30-second backoff.
        await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
        restore = await assert_queued_and_not_restored()
        assert len(extract.calls) == 1
        assert (restore["attempts"], restore["held"]) == (1, False)
        assert (await job_row(db, w.job_id))["context"]["workspace_container"][
            "status"
        ] == "ready"

        # The next pass continues the restore into the same Pod: it fails
        # again and reaches the limit.
        await step_past_the_restore_backoff(db, w)
        await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
        restore = await assert_queued_and_not_restored()
        assert len(extract.calls) == 2
        assert (restore["attempts"], restore["held"]) == (2, True)
        # The count held: the restore's Pod was given back.
        await assert_its_pod_was_given_back(db, w)

        # Held: a further pass restores nothing.
        await step_past_the_restore_backoff(db, w)
        await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
        await assert_queued_and_not_restored()
        assert len(extract.calls) == 2
        assert len(w.restore.created) == 1
    finally:
        await deps.state.drain()


# =============================================================================
# The held state, Resume, and no capture from a Pod that is not restored
# =============================================================================

ASLEEP = "Workspace asleep — queued; it is restored before the agent continues"
RETRYING = "Workspace could not be restored — trying again"


async def resume(db, tmp_path, w, **kwargs):
    """The real Resume with a note, on the job's own row as the route loads it."""
    from tests.test_job_control_operations import _operations

    operations = _operations(tmp_path, store=db, **kwargs)
    result = await operations.resume_job_internal(
        str(w.job_id),
        user={"id": str(uuid4())},
        job=await db.get_job(str(w.job_id)),
        request=JobResumeRequest(feedback=NOTE),
    )
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    return result


async def assert_waiting_on_the_unrestored_pod(db, w, dispatcher):
    """Queued, no agent, the restore's new Pod as its creation left it."""
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace[MARKER] is True
    assert workspace["_runtime_incarnation"] == w.restore.created[0]
    dispatcher.delivery.dispatch.assert_not_awaited()
    dispatcher.delivery.resume.assert_not_awaited()
    return row["context"]["workspace_restore"]


async def cleanup_intents_of_pod(db, w, runtime):
    """The cleanup intents of the job's workspace Pod ``runtime``."""
    return [
        dict(row)
        for row in await db.fetch(
            "SELECT * FROM managed_repository_workspace_cleanup_intents "
            "WHERE owner_kind='job' AND owner_id=$1 "
            "AND scope='workspace_container' AND runtime_incarnation=$2",
            w.job_id,
            UUID(runtime),
        )
    ]


async def assert_its_pod_was_given_back(db, w):
    """The restore is held and its new Pod is gone: deleted with its own UID
    as the precondition (the fake asserts it) and put back to sleep with the
    marker, as a lost restore Pod is. Returns the job's row."""
    row = await job_row(db, w.job_id)
    [given_back] = w.restore.created
    assert w.restore.deleted == [given_back]
    assert "pod" not in w.cluster.resources
    workspace = row["context"]["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert workspace["_runtime_incarnation"] == given_back
    [retirement] = await cleanup_intents_of_pod(db, w, given_back)
    assert (retirement["target_disposition"], retirement["result_kind"]) == (
        "suspended",
        "settled",
    )
    assert retirement["snapshot_restore_required"] is True
    assert row["context"]["workspace_restore"]["held"] is True
    return row


async def held_after_the_attempt_limit(db, w, extract, dispatcher, tmp_path):
    """Resume an asleep job and run the dispatcher until its restore holds
    (``CONTAINER_RESTORE_MAX_ATTEMPTS=3``, every extract fails). Below the
    limit the restore's new Pod stays for the next try; the count that holds
    gives it back (:func:`assert_its_pod_was_given_back`)."""
    terminates_when_deleted(w)
    result = await resume(db, tmp_path, w)
    assert result == {"status": "queued", "message": ASLEEP, "job_id": str(w.job_id)}
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["workspace_container"]["status"] == "suspended"
    for attempt in (1, 2, 3):
        if attempt > 1:
            # The failed restore's work is offered again only after 30 s.
            await step_past_the_restore_backoff(db, w)
        await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
        if attempt < 3:
            restore = await assert_waiting_on_the_unrestored_pod(db, w, dispatcher)
            assert w.restore.deleted == []
        else:
            row = await assert_its_pod_was_given_back(db, w)
            assert (row["status"], row["assigned_agent_id"]) == ("paused", None)
            dispatcher.delivery.dispatch.assert_not_awaited()
            dispatcher.delivery.resume.assert_not_awaited()
            restore = row["context"]["workspace_restore"]
        assert len(extract.calls) == attempt
        assert (restore["attempts"], restore["held"]) == (attempt, attempt == 3)
        assert restore["last_error"] == EXTRACT_FAILED
    return restore


@pytest.mark.asyncio
async def test_corrupt_archive_holds_after_the_attempt_limit(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "3")
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False] * 10)
    service = suspension_for(db, w, extract)
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    try:
        held = await held_after_the_attempt_limit(db, w, extract, dispatcher, tmp_path)
        assert held["held_at"]

        # Held: a fourth pass restores nothing and creates no Pod. The Pod
        # that could not be restored was given back at the hold.
        await step_past_the_restore_backoff(db, w)
        await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
        row = await assert_its_pod_was_given_back(db, w)
        assert row["context"]["workspace_restore"] == held
        assert (row["status"], row["assigned_agent_id"]) == ("paused", None)
        assert len(extract.calls) == 3
        assert len(w.restore.created) == 1
    finally:
        await dispatcher.deps.state.drain()


@pytest.mark.asyncio
async def test_resume_retries_a_held_workspace(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "3")
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False] * 3)
    service = suspension_for(db, w, extract)
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    try:
        await held_after_the_attempt_limit(db, w, extract, dispatcher, tmp_path)
        [given_back] = w.restore.created

        # The held workspace is asleep again (its Pod was given back at the
        # hold). Resume resets the hold and queues the job for the wake.
        result = await resume(db, tmp_path, w)

        assert result == {
            "status": "queued",
            "message": RETRYING,
            "job_id": str(w.job_id),
        }
        row = await job_row(db, w.job_id)
        assert (row["status"], row["assigned_agent_id"]) == ("paused", None)
        workspace = row["context"]["workspace_container"]
        assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
        assert workspace["_runtime_incarnation"] == given_back
        restore = row["context"]["workspace_restore"]
        assert (restore["attempts"], restore["held"], restore["held_at"]) == (
            0,
            False,
            None,
        )

        # The next pass restores from the given-back Pod's suspension into a
        # new Pod; the extract now works and still expects the release's
        # checksum.
        await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
        assert len(extract.calls) == 4
        assert (
            extract.calls[-1]["expected_checksum_sha256"] == (w.snapshots.checksums[0])
        )
        [_, restored] = w.restore.created
        assert restored != given_back
        context = await context_of(db, w)
        workspace = context["workspace_container"]
        assert (workspace["status"], workspace[MARKER]) == ("ready", False)
        assert workspace["_runtime_incarnation"] == restored
        restore = context["workspace_restore"]
        assert restore["attempts"] == 0 and restore["held"] is False
        assert restore["notice_pending"] is True and restore["source"] == "snapshot"

        # A restored workspace is dispatched as any other.
        for _ in range(2):
            delivered = (
                dispatcher.delivery.dispatch.await_count
                + dispatcher.delivery.resume.await_count
            )
            if delivered:
                break
            await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
        assert delivered == 1
        row = await job_row(db, w.job_id)
        assert str(row["assigned_agent_id"]) == dispatcher.agent_id
        assert row["context"]["workspace_container"][MARKER] is False
        assert len(extract.calls) == 4
        assert len(w.restore.created) == 2
    finally:
        await dispatcher.deps.state.drain()


@pytest.mark.asyncio
async def test_a_held_restore_gives_its_pod_back(db, monkeypatch):
    """A corrupt archive, three attempts. Below the limit the restore's new
    Pod stays for the next try; the count that holds gives it back, after its
    restore work was released, and nothing is captured from it."""
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "3")
    w = await released_job(db, monkeypatch)
    terminates_when_deleted(w)
    extract = FakeExtract(db, answers=[False] * 10)
    service = suspension_for(db, w, extract)
    snapshot = (await context_of(db, w))["snapshot"]
    captures = list(w.snapshots.captures)

    for attempt in (1, 2):
        if attempt > 1:
            await step_past_the_restore_backoff(db, w)
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
        workspace = (await context_of(db, w))["workspace_container"]
        assert (workspace["status"], workspace[MARKER]) == ("ready", True)
        assert workspace["_runtime_incarnation"] == w.restore.created[0]
        assert w.restore.deleted == []

    await step_past_the_restore_backoff(db, w)
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, EXTRACT_FAILED
    )

    row = await assert_its_pod_was_given_back(db, w)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["last_error"]) == (3, EXTRACT_FAILED)
    assert restore["held_at"]
    assert len(extract.calls) == 3
    # Its restore work was let go, not completed, before the cleanup.
    [reservation] = await restore_reservations(db, w)
    assert reservation["restore_work_claimed_by"] is None
    assert reservation["restore_work_completed_at"] is None
    # Nothing was captured from it: the released archive stays the job's
    # snapshot.
    assert w.snapshots.captures == captures
    assert row["context"]["snapshot"] == snapshot
    assert (row["status"], row["assigned_agent_id"]) == ("pending_review", None)

    # Held: the wake starts nothing and asks for no Pod.
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, EXTRACT_FAILED
    )
    assert len(w.restore.created) == 1
    assert len(extract.calls) == 3


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("limit", "held"), [("1", True), ("2", False)], ids=["holds", "below-the-limit"]
)
async def test_the_timed_out_background_restore_that_holds_gives_its_pod_back(
    db, monkeypatch, limit, held
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", limit)
    w = await released_job(db, monkeypatch)
    terminates_when_deleted(w)
    entered = asyncio.Event()

    class UnendingExtract(FakeExtract):
        async def __call__(self, job_id, ssh_host, **kwargs):
            await super().__call__(job_id, ssh_host, **kwargs)
            entered.set()
            await asyncio.Event().wait()

    extract = UnendingExtract(db)
    service = suspension_for(db, w, extract)
    dependencies = WakeDependencies(
        store=db, workspace_suspension=service, preflight_timeout_seconds=3
    )

    assert await wake_job_workspace(
        str(w.job_id), dependencies=dependencies
    ) == WakeResult(WakeState.WAKING)
    task = wake_module._restore_tasks[str(w.job_id)]
    assert await asyncio.wait_for(task, 30) is False

    assert entered.is_set()
    row = await job_row(db, w.job_id)
    restore = row["context"]["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (1, held)
    assert restore["last_error"] == "restore timed out"
    [created] = w.restore.created
    if held:
        await assert_its_pod_was_given_back(db, w)
        assert await wake_job_workspace(
            str(w.job_id), dependencies=dependencies
        ) == WakeResult(WakeState.HELD, "restore timed out")
        assert str(w.job_id) not in wake_module._restore_tasks
    else:
        # Below the limit the Pod stays for the next try.
        workspace = row["context"]["workspace_container"]
        assert (workspace["status"], workspace[MARKER]) == ("ready", True)
        assert workspace["_runtime_incarnation"] == created
        assert w.restore.deleted == []
        assert await cleanup_intents_of_pod(db, w, created) == []
    assert len(w.restore.created) == 1
    assert len(extract.calls) == 1


@pytest.mark.asyncio
@pytest.mark.parametrize("retry", ["resume", "ide-retry"])
async def test_resume_of_a_held_job_whose_pod_was_given_back_restores_into_a_new_pod(
    db, monkeypatch, tmp_path, no_dispatcher_error, retry
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    terminates_when_deleted(w)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, EXTRACT_FAILED
    )
    await assert_its_pod_was_given_back(db, w)
    [given_back] = w.restore.created

    if retry == "resume":
        result = await resume(db, tmp_path, w)
        assert result == {
            "status": "queued",
            "message": RETRYING,
            "job_id": str(w.job_id),
        }
        dispatcher = await dispatcher_for(db, w, service, monkeypatch)
        try:
            await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
        finally:
            await dispatcher.deps.state.drain()
    else:
        # Opening the IDE asks the wake with ``retry_held``.
        assert await wake(db, w, service, retry_held=True, inline=True) == WakeResult(
            WakeState.WAKING
        )

    # A new Pod from the same snapshot: the restore starts from the
    # given-back Pod's suspension and still expects the release's checksum.
    [_, restored] = w.restore.created
    assert restored != given_back
    context = await context_of(db, w)
    workspace = context["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    assert workspace["_runtime_incarnation"] == restored
    assert len(extract.calls) == 2
    assert extract.calls[-1]["expected_checksum_sha256"] == w.snapshots.checksums[0]
    restore = context["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (0, False)
    assert w.restore.deleted == [given_back]
    assert await wake(db, w, service) == WakeResult(WakeState.READY)


@asynccontextmanager
async def _no_vector_connection():
    yield SimpleNamespace(execute=AsyncMock())


async def job_controls_for(db, w, snapshots, *, commands_on=False):
    """The real Cancel and Delete of a job: its real job-end teardown and the
    real reclaim of its workspace history. The agent, the repository, the
    vector store and the notifications are stand-ins. ``commands_on``: with
    the completion commands of the shared deployment."""
    from orchestrator.services.job_mutation_controls import JobControlOperations
    from orchestrator.services.job_workspace_history_cleanup import (
        reclaim_job_workspace_history,
    )

    dependencies = await teardown_dependencies(db, w)
    return JobControlOperations(
        SimpleNamespace(
            store=db,
            logger=logging.getLogger(__name__),
            completion_commands_enabled=lambda: commands_on,
            completion_control=SimpleNamespace(
                dispatch_guard_kwargs=lambda: (
                    {"completion_commands_enabled": True} if commands_on else {}
                ),
                active_claim=lambda _job: False,
            ),
            manifest_cancel=AsyncMock(return_value=False),
            archive_and_cleanup_workspace=functools.partial(
                thread_retirement.archive_and_cleanup_workspace,
                dependencies=dependencies,
            ),
            handle_scholar_completion=AsyncMock(),
            maybe_wake_session=AsyncMock(),
            kick_session_wake_drain=MagicMock(),
            trigger_dispatch=MagicMock(),
            resolve_job_notifications=AsyncMock(),
            snapshot_service=snapshots,
            gitea_client=SimpleNamespace(is_initialized=False),
            revoke_and_delete_managed_repository=AsyncMock(return_value=True),
            vector_db=SimpleNamespace(acquire=_no_vector_connection),
            reclaim_job_workspace_history=lambda job_id: (
                reclaim_job_workspace_history(db, w.provisioner, job_id)
            ),
            reclaim_kept_job_volume=lambda job_id: (
                w.provisioner.reclaim_kept_job_volume(
                    WorkspaceOwner.job(job_id), without_save=True
                )
            ),
        )
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("state", ["asleep", "held-pod-given-back"])
async def test_a_held_job_whose_pod_was_given_back_can_be_cancelled_and_deleted(
    db, monkeypatch, state
):
    """Cancel answers as for a job asleep: its workspace record becomes
    `deleted` for its last Pod, no Pod is deleted and nothing is captured.
    Delete then removes the job and its snapshot."""
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    terminates_when_deleted(w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    last_pod = w.runtime
    if state == "held-pod-given-back":
        service = suspension_for(db, w, FakeExtract(db, answers=[False]))
        assert await wake(db, w, service, inline=True) == WakeResult(
            WakeState.HELD, EXTRACT_FAILED
        )
        await assert_its_pod_was_given_back(db, w)
        [last_pod] = w.restore.created
    before = await job_row(db, w.job_id)
    assert before["context"]["workspace_container"]["status"] == "suspended"
    deleted = list(w.restore.deleted)
    captures = list(w.snapshots.captures)
    snapshots = SimpleNamespace(
        is_available=True,
        delete_snapshot=AsyncMock(return_value=True),
        delete_blob=AsyncMock(),
    )
    controls = await job_controls_for(db, w, snapshots)

    cancelled = await controls.cancel(
        str(w.job_id), job=await db.get_job(str(w.job_id))
    )

    assert cancelled == {"status": "cancelled"}
    row = await job_row(db, w.job_id)
    assert row["status"] == "cancelled"
    gone = row["context"]["workspace_container"]
    assert (gone["status"], gone["_runtime_incarnation"]) == ("deleted", last_pod)
    assert w.restore.deleted == deleted
    assert "pod" not in w.cluster.resources
    assert w.snapshots.captures == captures
    assert row["context"]["snapshot"] == before["context"]["snapshot"]
    # The cancel admitted the terminal reclaim of that Pod; Delete waits for
    # it until the cleanup sweep has settled it.
    unsettled = [
        intent
        for intent in await cleanup_intents_of_pod(db, w, last_pod)
        if intent["settled_at"] is None
    ]
    assert [intent["target_disposition"] for intent in unsettled] == ["deleted"]
    assert await db.job_workspace_delete_blocker(str(w.job_id)) == "releasing"
    await w.provisioner.reconcile_pending_workspace_cleanup_intents()
    [terminal] = [
        intent
        for intent in await cleanup_intents_of_pod(db, w, last_pod)
        if intent["resource_policy"] == "terminal_reclaim"
    ]
    assert (terminal["target_disposition"], terminal["result_kind"]) == (
        "deleted",
        "settled",
    )
    # An earlier Pod's history (the released Pod, for a job whose restore
    # Pod was given back) is completed by Delete itself.

    result = await controls.delete(
        str(w.job_id),
        caller={"id": str(uuid4()), "is_admin": True},
        job=await db.get_job(str(w.job_id)),
    )

    assert result["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None
    snapshots.delete_snapshot.assert_awaited_once_with(str(w.job_id))
    assert w.restore.deleted == deleted
    assert w.restore.created == ([] if state == "asleep" else [last_pod])


ARCHIVE = b"the released home, as tar.zst"
ARCHIVE_SHA256 = hashlib.sha256(ARCHIVE).hexdigest()


class SnapshotStore:
    """The snapshot store the real extract reads, down until ``down`` is
    False. A store that is down fails every call with a connection error."""

    def __init__(self):
        self.down = True
        self.calls: list[str] = []

    def _reach(self, name):
        self.calls.append(name)
        if self.down:
            raise ConnectionError("snapshot store unreachable")

    async def get_manifest(self, job_id, entity_type="jobs", **_):
        self._reach("get_manifest")
        return {"checksum_sha256": ARCHIVE_SHA256}

    async def download_snapshot(self, job_id, dest_path, entity_type="jobs", **_):
        self._reach("download_snapshot")
        with open(dest_path, "wb") as archive:
            archive.write(ARCHIVE)
        return True


@pytest.mark.asyncio
async def test_unreachable_store_counts_as_a_failed_attempt_and_recovers(
    db, monkeypatch, tmp_path
):
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "5")
    w = await waiting_pod_job(db)
    capture = w.snapshots.capture_vm_snapshot

    async def capture_the_archive(job_id, *args, **kwargs):
        # The release records the SHA-256 of the archive the store serves.
        captured = await capture(job_id, *args, **kwargs)
        if captured:
            await db.merge_snapshot_context(
                str(job_id), {"checksum_sha256": ARCHIVE_SHA256}
            )
            w.snapshots.checksums[-1] = ARCHIVE_SHA256
        return captured

    w.snapshots.capture_vm_snapshot = capture_the_archive
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.restore = restorable(w, monkeypatch)
    store = SnapshotStore()
    w.snapshots.get_manifest = store.get_manifest
    w.snapshots.download_snapshot = store.download_snapshot
    # The real extract down to the SSH stream, which is faked: no Pod is
    # reached over SSH.
    extracted = []

    async def stream_extract(host, port, tar_path, **kwargs):
        with open(tar_path, "rb") as archive:
            extracted.append((host, archive.read(), kwargs["remote_cmd"]))
        return 0, ""

    monkeypatch.setattr(suspension_module, "stream_extract_snapshot", stream_extract)
    monkeypatch.setattr(suspension_module, "resolve_ssh_key_path", lambda: None)
    monkeypatch.setenv("SNAPSHOT_TMPDIR", str(tmp_path))
    service = WorkspaceSuspensionService()
    service.connect(db, w.snapshots, w.provisioner)
    workspace_statuses = []

    async def wake_once():
        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
        row = await job_row(db, w.job_id)
        workspace_statuses.append(row["context"]["workspace_container"]["status"])
        assert row["status"] == "pending_review"
        return row["context"]["workspace_restore"]

    for attempt in (1, 2):
        if attempt > 1:
            await step_past_the_restore_backoff(db, w)
        restore = await wake_once()
        # With the released archive's checksum the manifest is read first:
        # a store that is down fails there, before any download, and is
        # named as such (not as a broken archive).
        assert store.calls == ["get_manifest"] * attempt
        assert (restore["attempts"], restore["held"]) == (attempt, False)
        assert restore["last_error"] == "snapshot store unavailable"
        assert extracted == []

    store.down = False
    await step_past_the_restore_backoff(db, w)
    await wake_once()

    assert store.calls[2:] == ["get_manifest", "download_snapshot"]
    [(host, data, remote_cmd)] = extracted
    assert data == ARCHIVE
    assert host == (await context_of(db, w))["workspace_container"]["pod_ip"]
    assert remote_cmd == suspension_module.EXTRACT_HOME_REMOTE_CMD
    assert_restored(await context_of(db, w), w)
    assert "failed" not in workspace_statuses
    assert len(await restore_reservations(db, w)) == 1


async def teardown_dependencies(db, w):
    from orchestrator.services.vm_workspace_policy import vm_needs_release

    return SimpleNamespace(
        store=db,
        container_provisioner=w.provisioner,
        vm_provisioner=SimpleNamespace(lifecycle_available=False),
        recovery_store=SimpleNamespace(),
        docker_provisioner=None,
        get_container_context=job_workspace_runtime.get_container_context,
        get_vm_context=job_workspace_runtime.get_vm_context,
        vm_needs_release=vm_needs_release,
    )


@pytest.mark.asyncio
async def test_job_end_after_a_failed_restore_captures_nothing(db, monkeypatch):
    """The cancelled job's teardown deletes the unrestored Pod without a
    capture: the released archive stays the job's snapshot."""
    w = await released_job(db, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db, answers=[False]))
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    before = await context_of(db, w)
    assert before["workspace_container"][MARKER] is True
    captures = list(w.snapshots.captures)
    assert await db.cancel_job(str(w.job_id)) is True
    # The teardown captures through the provisioner's snapshot service.
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    releases = []
    release = w.provisioner.release_workspace

    async def recorded_release(owner, **kwargs):
        releases.append(kwargs)
        return await release(owner, **kwargs)

    monkeypatch.setattr(w.provisioner, "release_workspace", recorded_release)

    # The Pod is deleted; the fake Pod leaves no termination record for the
    # settlement, so the strict teardown reports itself incomplete.
    with pytest.raises(RuntimeError, match="exact teardown is incomplete"):
        await thread_retirement.archive_and_cleanup_workspace(
            str(w.job_id), dependencies=await teardown_dependencies(db, w)
        )

    assert w.restore.deleted == w.restore.created
    assert w.snapshots.captures == captures
    after = await context_of(db, w)
    assert after["snapshot"] == before["snapshot"]
    assert after["snapshot"]["checksum_sha256"] == w.snapshots.checksums[0]
    [kwargs] = releases
    assert (kwargs["capture_snapshot"], kwargs["require_snapshot"]) == (False, False)


@pytest.mark.asyncio
async def test_resume_of_a_stateless_job_keeps_the_unrestored_pod_and_its_unit_closed(
    db, monkeypatch, tmp_path
):
    w = await released_job(db, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db, answers=[False]))
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", w.job_id)
    before = (await context_of(db, w))["workspace_container"]
    assert before["status"] == "ready" and before[MARKER] is True

    result = await resume(db, tmp_path, w)

    assert result == {"status": "queued", "message": ASLEEP, "job_id": str(w.job_id)}
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["workspace_container"] == before
    assert "last_workspace_container" not in row["context"]
    # No worker can claim the job before the dispatcher's wake has restored
    # its workspace and admitted it.
    assert (
        await db.fetchval("SELECT state FROM run_queue WHERE unit_id=$1", w.job_id)
        == "done"
    )


REPROVISIONING = "No live sandbox workspace — queued for re-provisioning"


def terminates_when_deleted(w):
    """The fake cluster deletes the job's Pod as a real one does: its kubelet
    stops every container, and the Pod stays, terminating, until its
    process-zero finalizer is released. Applies to whichever Pod the job has
    when it is deleted, also one created after this call."""
    resources = w.cluster.resources

    def delete_pod(*, name, body=None, **_):
        pod = resources.get("pod")
        if pod is None or pod.metadata.name != name:
            raise ApiException(status=404)
        assert body["preconditions"]["uid"] == pod.metadata.uid
        if pod.metadata.deletion_timestamp is None:
            pod.metadata.deletion_timestamp = datetime.now(timezone.utc)
            stop_every_container(pod, exit_code=143)
        w.restore.deleted.append(pod.metadata.uid)

    def release_finalizer(*, name, body, **_):
        pod = resources["pod"]
        assert {
            "op": "test",
            "path": "/metadata/uid",
            "value": pod.metadata.uid,
        } in body
        assert any(op["op"] == "remove" and "finalizers" in op["path"] for op in body)
        del w.cluster.resources["pod"]
        return pod

    w.provisioner._core_api.delete_namespaced_pod.side_effect = delete_pod
    w.provisioner._core_api.patch_namespaced_pod.side_effect = release_finalizer


async def cancelled_under_restore(
    db, w, service, monkeypatch, *, answer=WakeResult(WakeState.WAKING)
):
    """Wake the released job with an extract that fails (the wake answers
    ``answer``), cancel it, and run the job-end teardown. Returns the
    workspace record the teardown leaves: the restore's new Pod is deleted
    without a capture, and its record is `deleted` with the marker left on
    it."""
    assert await wake(db, w, service, inline=True) == answer
    [created] = w.restore.created
    assert (await context_of(db, w))["workspace_container"][MARKER] is True

    assert await db.cancel_job(str(w.job_id)) is True
    terminates_when_deleted(w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )

    assert w.restore.deleted == [created]
    assert "pod" not in w.cluster.resources
    row = await job_row(db, w.job_id)
    gone = row["context"]["workspace_container"]
    assert row["status"] == "cancelled"
    assert gone["status"] == "deleted"
    assert gone["_runtime_incarnation"] == created
    assert gone[MARKER] is True
    # The released archive stays the job's snapshot: nothing was captured.
    assert len(w.snapshots.captures) == 1
    return gone


async def resume_for_a_new_workspace(db, tmp_path, w):
    """The real Resume, with the deployment's own test of a missing workspace
    (``resume_missing_workspace``) and its context keys. At a review it says
    what to change."""
    from orchestrator.services.job_controls import JobControlOperations
    from tests.test_job_control_operations import _operations

    base = _operations(tmp_path, store=db)
    operations = JobControlOperations(
        dataclasses.replace(
            base.dependencies,
            resume_missing_workspace=functools.partial(
                job_workspace_runtime.resume_missing_workspace,
                dependencies=SimpleNamespace(vm_mode=lambda: "external"),
            ),
            workspace_context_keys=job_workspace_runtime.WORKSPACE_CONTEXT_KEYS,
            container_provisioner=w.provisioner,
        )
    )
    job = await db.get_job(str(w.job_id))
    result = await operations.resume_job_internal(
        str(w.job_id),
        user={"id": str(uuid4())},
        job=job,
        request=(
            JobResumeRequest(feedback=NOTE)
            if job["status"] == "pending_review"
            else None
        ),
    )
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    return result


async def creation_reservations(db, w):
    return [
        (row["id"], row["operation_kind"], str(row["runtime_incarnation"]))
        for row in await db.fetch(
            "SELECT id, operation_kind, runtime_incarnation "
            "FROM managed_repository_workspace_creation_reservations "
            "WHERE owner_kind='job' AND owner_id=$1 AND scope='workspace_container' "
            "ORDER BY created_at",
            w.job_id,
        )
    ]


async def startup_protocol_of(db, runtime):
    return await db.fetchval(
        "SELECT startup_protocol_version "
        "FROM managed_repository_workspace_creation_reservations "
        "WHERE runtime_incarnation=$1",
        UUID(runtime),
    )


async def ready_published_by_the_startup_observer(db, w, runtime):
    """What ``JobCreationContinuation`` does for an open v1 job creation, once
    the new Pod reports itself scheduled and Ready."""
    pod = w.cluster.resources["pod"]
    assert pod.metadata.uid == runtime
    now = datetime.now(timezone.utc)
    pod.spec.node_name = "node-1"
    pod.status.conditions = [
        SimpleNamespace(type="PodScheduled", status="True", last_transition_time=now),
        SimpleNamespace(type="Ready", status="True", last_transition_time=now),
    ]
    row = await db.fetchrow(
        "SELECT id, claim_token FROM managed_repository_workspace_creation_reservations "
        "WHERE runtime_incarnation=$1 AND operation_kind='create' AND settled_at IS NULL",
        UUID(runtime),
    )
    return await w.provisioner.continue_job_workspace_creation(
        str(w.job_id), str(row["id"]), int(row["claim_token"]), runtime
    )


async def one_dispatcher_pass(db, w, service, monkeypatch):
    """One pass of the real dispatcher, on a fake cluster that creates the
    job's Pod again. Returns the reservations the pass made, the Pods it
    created, and its agent."""
    w.provisioner._core_api.patch_namespaced_pod.side_effect = None
    w.restore = restorable(w, monkeypatch)
    before = await creation_reservations(db, w)
    agent = await dispatch_once(db, w, service, monkeypatch)
    made = [r for r in await creation_reservations(db, w) if r not in before]
    made = [(kind, runtime) for _id, kind, runtime in made]
    return made, w.restore.created, agent


async def dispatch_once(db, w, service, monkeypatch):
    """One pass of the real dispatcher with one ready agent; returns the
    agent."""
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    try:
        await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
    finally:
        await dispatcher.deps.state.drain()
    return dispatcher.agent_id


async def assert_a_new_workspace_without_the_marker(db, w, made, created, attempts):
    """The pass created one new Pod from a `create`; its record carries no
    leftover of the restore; nothing was restored."""
    [fresh] = created
    assert made == [("create", fresh)]
    row = await job_row(db, w.job_id)
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace["_runtime_incarnation"] == fresh
    assert MARKER not in workspace
    assert "suspended_at" not in workspace
    assert job_workspace_needs_wake(row) is False
    assert row["context"]["workspace_restore"]["attempts"] == attempts
    return row


#: How the new Pod's create publishes Ready: on the v1 startup protocol
#: (``complete_job_workspace_creation``, the chart's default) or without it
#: (the provisioner's merge of its Ready record).
STARTUP_PROTOCOLS = [
    pytest.param("true", 1, id="startup-protocol-v1"),
    pytest.param(None, None, id="without-startup-protocol"),
]


@pytest.mark.asyncio
@pytest.mark.parametrize(("startup_authority", "startup_version"), STARTUP_PROTOCOLS)
async def test_resume_of_a_job_cancelled_under_restore_is_queued_for_a_new_workspace(
    db, monkeypatch, tmp_path, no_dispatcher_error, startup_authority, startup_version
):
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    gone = await cancelled_under_restore(db, w, service, monkeypatch)

    result = await resume_for_a_new_workspace(db, tmp_path, w)

    assert result == {
        "status": "queued",
        "message": REPROVISIONING,
        "job_id": str(w.job_id),
    }
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    # The settled `deleted` record stays (``shed_workspace_context`` keeps
    # it); the dispatcher creates a new Pod in its place.
    assert row["context"]["workspace_container"] == gone
    attempts = row["context"]["workspace_restore"]["attempts"]
    assert job_workspace_needs_wake(row) is False

    if startup_authority is None:
        monkeypatch.delenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", raising=False)
    else:
        monkeypatch.setenv(
            "CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", startup_authority
        )
    made, created, _agent = await one_dispatcher_pass(db, w, service, monkeypatch)
    assert await startup_protocol_of(db, created[-1]) == startup_version
    if startup_version == 1:
        # On the v1 startup protocol the pass leaves the new Pod `creating`,
        # and the creation's observer (``JobCreationContinuation``) publishes
        # Ready through ``complete_job_workspace_creation``.
        assert await ready_published_by_the_startup_observer(db, w, created[-1])

    await assert_a_new_workspace_without_the_marker(db, w, made, created, attempts)
    assert len(extract.calls) == 1


@pytest.mark.asyncio
async def test_resume_of_a_job_cancelled_while_its_restore_was_held(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    """The hold makes the predicate true whatever the workspace record says,
    but nothing is restored from a `deleted` record: once the cleanup sweep
    has settled the end of its last Pod, Resume asks for a new workspace, as
    for a job asleep, and resets the hold. Without the hold the `deleted`
    record counts for nothing: the next dispatcher pass makes a new
    workspace and hands the job to its agent. A Resume before the sweep:
    ``test_resume_of_a_held_job_cancelled_waits_for_the_cleanup_sweep``."""
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    terminates_when_deleted(w)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    # The count that holds gives the restore's new Pod back: the job is
    # asleep again when it is cancelled.
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, EXTRACT_FAILED
    )
    await assert_its_pod_was_given_back(db, w)
    [created] = w.restore.created
    assert await db.cancel_job(str(w.job_id)) is True
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )
    # The teardown found no Pod: nothing more was deleted or captured. As
    # for any job asleep, the cancel admitted the terminal reclaim of that
    # Pod and the cleanup sweep settles it.
    assert w.restore.deleted == [created]
    assert len(w.snapshots.captures) == 1
    await w.provisioner.reconcile_pending_workspace_cleanup_intents()
    row = await job_row(db, w.job_id)
    assert row["status"] == "cancelled"
    gone = row["context"]["workspace_container"]
    assert (gone["status"], gone["_runtime_incarnation"]) == ("deleted", created)
    # As for a job asleep: the marker and the time it went to sleep are
    # dropped with the move to `deleted`.
    assert MARKER not in gone and "suspended_at" not in gone
    held = row["context"]["workspace_restore"]
    assert (held["held"], held["attempts"]) == (True, 1)
    assert job_workspace_needs_wake(row) is True

    result = await resume_for_a_new_workspace(db, tmp_path, w)

    assert result == {
        "status": "queued",
        "message": REPROVISIONING,
        "job_id": str(w.job_id),
    }
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    assert row["context"]["workspace_container"] == gone
    restore = row["context"]["workspace_restore"]
    assert (restore["held"], restore["held_at"], restore["attempts"]) == (
        False,
        None,
        0,
    )
    assert job_workspace_needs_wake(row) is False

    monkeypatch.delenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", raising=False)
    made, created, agent = await one_dispatcher_pass(db, w, service, monkeypatch)

    row = await assert_a_new_workspace_without_the_marker(db, w, made, created, 0)
    assert row["status"] == "processing"
    assert str(row["assigned_agent_id"]) == agent
    assert len(extract.calls) == 1


async def resume_refused(db, tmp_path, w):
    """The real Resume, which refuses: its answer."""
    from fastapi import HTTPException

    with pytest.raises(HTTPException) as refused:
        await resume_for_a_new_workspace(db, tmp_path, w)
    return refused.value.status_code, refused.value.detail


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
@pytest.mark.parametrize(
    "state", ["asleep", "asleep-at-the-hold", "held-pod-given-back"]
)
async def test_resume_of_a_held_job_cancelled_waits_for_the_cleanup_sweep(
    db, monkeypatch, tmp_path, no_dispatcher_error, state, lane
):
    """Cancel, then Resume before the cleanup sweep has settled the terminal
    reclaim of the last Pod: a held job gets the answer a job asleep gets,
    and the refused Resume changes nothing. After the sweep, Resume resets
    the hold and arms the Git rebuild notice as for the job asleep, and the
    dispatcher gives the job a new workspace."""
    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    terminates_when_deleted(w)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    last_pod = w.runtime
    if state == "held-pod-given-back":
        assert await wake(db, w, service, inline=True) == WakeResult(
            WakeState.HELD, EXTRACT_FAILED
        )
        await assert_its_pod_was_given_back(db, w)
        [last_pod] = w.restore.created
    elif state == "asleep-at-the-hold":
        # An older hold (a lost or overdue restore Pod) left the job asleep,
        # its record naming its released Pod.
        await a_ready_pod_without_the_marker_and_a_held_restore(db, w.job_id)
    controls = await job_controls_for(
        db,
        w,
        SimpleNamespace(
            is_available=True, delete_snapshot=AsyncMock(), delete_blob=AsyncMock()
        ),
    )
    assert await controls.cancel(
        str(w.job_id), job=await db.get_job(str(w.job_id))
    ) == {"status": "cancelled"}
    # The job's repository, and the `emptyDir` home of its last Pod: the new
    # Pod starts empty and the agent is told it clones the repository again.
    await db.execute("UPDATE jobs SET repo_name='repo' WHERE id=$1", w.job_id)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,backing_id}',to_jsonb($2::text)) WHERE id=$1",
        w.job_id,
        f"k8s-pod:srw:{last_pod}",
    )
    # It had failed before somebody cancelled it.
    await db.execute(
        "UPDATE jobs SET error_message='no such model' WHERE id=$1", w.job_id
    )
    cancelled = await job_row(db, w.job_id)
    gone = cancelled["context"]["workspace_container"]
    assert (gone["status"], gone["_runtime_incarnation"]) == ("deleted", last_pod)
    hold = cancelled["context"].get("workspace_restore")
    if state == "asleep":
        assert hold is None
    else:
        assert (hold["held"], hold["attempts"]) == (True, 1)
        assert job_workspace_needs_wake(cancelled) is True

    # Before the sweep: refused as for a job asleep, and nothing is written.
    status, detail = await resume_refused(db, tmp_path, w)
    assert (status, detail["code"]) == (409, "workspace_cleanup_in_progress")
    row = await job_row(db, w.job_id)
    assert row["status"] == "cancelled"
    assert row["assigned_agent_id"] is None
    assert row["context"] == cancelled["context"]
    assert row["error_message"] == "no such model"
    assert w.restore.created == ([] if state != "held-pod-given-back" else [last_pod])
    if lane == "stateless":
        assert await worker_unit(db, w) is None

    await w.provisioner.reconcile_pending_workspace_cleanup_intents()

    result = await resume_for_a_new_workspace(db, tmp_path, w)

    assert result == {
        "status": "queued",
        "message": REPROVISIONING,
        "job_id": str(w.job_id),
    }
    row = await job_row(db, w.job_id)
    assert (row["status"], row["error_message"]) == ("paused", None)
    assert row["assigned_agent_id"] is None
    assert row["context"]["workspace_container"] == gone
    # The hold is reset, and the Git rebuild notice is armed as for the job
    # asleep.
    restore = row["context"]["workspace_restore"]
    assert (restore["held"], restore["held_at"], restore["attempts"]) == (
        False,
        None,
        0,
    )
    assert (restore["source"], restore["notice_pending"]) == ("git", True)
    assert job_workspace_needs_wake(row) is False
    # The repository has no managed repository authority here, which the
    # dispatcher's claim asks for.
    await db.execute("UPDATE jobs SET repo_name=NULL WHERE id=$1", w.job_id)

    monkeypatch.delenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", raising=False)
    if lane == "stateless":
        # The worker batch stays closed until the dispatcher has given the
        # job its new workspace and admitted it.
        assert (await worker_unit(db, w))["state"] == "done"
        w.provisioner._core_api.patch_namespaced_pod.side_effect = None
        w.restore = restorable(w, monkeypatch)
        before = await creation_reservations(db, w)
        row = await admit_and_claim_the_stateless_job(db, w, service, monkeypatch)
        made = [
            (kind, runtime)
            for _id, kind, runtime in await creation_reservations(db, w)
            if (_id, kind, runtime) not in before
        ]
        created = w.restore.created
    else:
        made, created, agent = await one_dispatcher_pass(db, w, service, monkeypatch)

    [fresh] = created
    assert made == [("create", fresh)]
    row = await job_row(db, w.job_id)
    workspace = row["context"]["workspace_container"]
    assert (workspace["status"], workspace["_runtime_incarnation"]) == ("ready", fresh)
    assert MARKER not in workspace
    assert row["status"] == "processing"
    if lane == "pinned":
        assert str(row["assigned_agent_id"]) == agent
    assert len(extract.calls) == (1 if state == "held-pod-given-back" else 0)


@pytest.mark.asyncio
async def test_a_job_that_ended_under_an_interrupted_release_runs_again_and_is_released(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    """A release of the waiting job's Pod reached ``captured`` and the
    orchestrator stopped: no release worker carries it on. The job is
    cancelled and its job-end teardown deletes the Pod; the ``deleted``
    record keeps the Pod's UID and the release record stays open. That
    record holds nothing: Resume queues the job for a new workspace, a
    dispatcher pass hands it to an agent, and once the job waits again the
    release worker drops the leftover and a release of the new Pod can be
    recorded."""
    w = await waiting_pod_job(db)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    await advance_to(db, w.job_id, record, "captured")

    assert await db.cancel_job(str(w.job_id)) is True
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await thread_retirement.archive_and_cleanup_workspace(
        str(w.job_id), dependencies=await teardown_dependencies(db, w)
    )

    assert "pod" not in w.cluster.resources
    row = await job_row(db, w.job_id)
    assert row["status"] == "cancelled"
    gone = row["context"]["workspace_container"]
    assert gone["status"] == "deleted"
    assert gone["_runtime_incarnation"] == w.runtime == record.runtime_incarnation
    left = row["context"]["idle_release"]
    assert (left["release_id"], left["phase"]) == (record.release_id, "captured")

    result = await resume_for_a_new_workspace(db, tmp_path, w)

    # The answer of a job without a live workspace, not the wake's.
    assert result == {
        "status": "queued",
        "message": REPROVISIONING,
        "job_id": str(w.job_id),
    }
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    assert job_workspace_needs_wake(row) is False

    service = suspension_for(db, w, FakeExtract(db))
    monkeypatch.delenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", raising=False)
    made, created, agent = await one_dispatcher_pass(db, w, service, monkeypatch)

    [fresh] = created
    assert made == [("create", fresh)]
    row = await job_row(db, w.job_id)
    assert row["status"] == "processing"
    assert str(row["assigned_agent_id"]) == agent
    workspace = row["context"]["workspace_container"]
    assert (workspace["status"], workspace["_runtime_incarnation"]) == ("ready", fresh)
    assert MARKER not in workspace
    # The leftover names the deleted Pod: it waits for a release turn.
    assert row["context"]["idle_release"]["release_id"] == record.release_id

    # The job waits for a person again, on its new Pod.
    await db.execute(
        "UPDATE jobs SET status='pending_review', assigned_agent_id=NULL WHERE id=$1",
        w.job_id,
    )
    assert await reconcile(db, w.job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    # The tick offers a job with an open record first, whatever its age.
    assert await due_idle_release_job_ids(
        db, job_ids=[str(w.job_id)], wait_seconds=1
    ) == [str(w.job_id)]

    # Younger than the stale age, the leftover is kept as a release that may
    # still be running somewhere.
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "release_open"
    )
    assert (await context_of(db, w))["idle_release"]["release_id"] == (
        record.release_id
    )

    # Older than the stale age, it is dropped as interrupted.
    long_ago = datetime.now(timezone.utc) - timedelta(minutes=20)
    await set_context_key(
        db,
        w.job_id,
        "idle_release",
        {
            **(await context_of(db, w))["idle_release"],
            "recorded_at": long_ago.isoformat(),
        },
    )
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "abandoned", "interrupted"
    )

    context = await context_of(db, w)
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["release_id"], last["phase"], last["outcome"], last["reason"]) == (
        record.release_id,
        "captured",
        "abandoned",
        "interrupted",
    )
    # The agent never worked in the Pod that release stopped: no "kept" notice.
    assert (context.get("workspace_restore") or {}).get("source") != "kept"
    assert (context.get("workspace_restore") or {}).get("notice_pending") is not True

    # After the drop's back-off (the one-second wait), a release of the new
    # Pod is recorded.
    await asyncio.sleep(ELAPSED)
    again = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    assert isinstance(again, IdleReleaseRecord)
    assert again.runtime_incarnation == fresh
    assert again.release_id != record.release_id
    assert (await context_of(db, w))["last_idle_release"]["release_id"] == (
        record.release_id
    )


@pytest.mark.asyncio
async def test_dispatcher_passes_while_the_new_pod_starts_count_nothing(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    """On the default startup path the pass that creates the new Pod returns
    while it starts, and the startup observer publishes Ready later. Passes
    in between must not take the new Pod for a restore in progress."""
    monkeypatch.delenv("CONTAINER_RESTORE_MAX_ATTEMPTS", raising=False)
    w = await released_job(db, monkeypatch)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    await cancelled_under_restore(db, w, service, monkeypatch)
    result = await resume_for_a_new_workspace(db, tmp_path, w)
    assert result["message"] == REPROVISIONING
    restore = (await job_row(db, w.job_id))["context"]["workspace_restore"]
    unchanged = (restore["attempts"], restore["held"])
    monkeypatch.setenv("CONTAINER_STARTUP_STAGE_AUTHORITY_ENABLED", "true")
    # Every write of the job's record from here on, and what the predicate
    # says of the row each leaves.
    writes = []
    set_context = w.provisioner._set_context

    async def watched(owner, updates, **kwargs):
        written = await set_context(owner, updates, **kwargs)
        row = await job_row(db, w.job_id)
        writes.append((updates.get("status"), job_workspace_needs_wake(row)))
        return written

    monkeypatch.setattr(w.provisioner, "_set_context", watched)

    # The pass that starts the creation, and four more while the Pod starts.
    made, created, _agent = await one_dispatcher_pass(db, w, service, monkeypatch)
    [fresh] = created
    assert made == [("create", fresh)]
    assert await startup_protocol_of(db, fresh) == 1
    passes = []
    for _ in range(4):
        await dispatch_once(db, w, service, monkeypatch)
        row = await job_row(db, w.job_id)
        restore = row["context"]["workspace_restore"]
        passes.append(
            (
                row["context"]["workspace_container"]["status"],
                job_workspace_needs_wake(row),
                (restore["attempts"], restore["held"]),
            )
        )

    assert writes[0][0] == "created"
    assert ([needs for _status, needs in writes], passes) == (
        [False] * len(writes),
        [("creating", False, unchanged)] * 4,
    )
    assert [kind for _id, kind, _runtime in await creation_reservations(db, w)] == [
        "create",
        "restore",
        "create",
    ]
    assert "Failed to create pod for restore" not in no_dispatcher_error.text
    assert len(extract.calls) == 1

    # Ready, published by the startup observer: the next pass hands the job
    # to its agent.
    assert await ready_published_by_the_startup_observer(db, w, fresh)
    row = await assert_a_new_workspace_without_the_marker(
        db, w, made, created, unchanged[0]
    )
    agent = await dispatch_once(db, w, service, monkeypatch)
    row = await job_row(db, w.job_id)
    assert row["status"] == "processing"
    assert str(row["assigned_agent_id"]) == agent
    assert job_workspace_needs_wake(row) is False


# =============================================================================
# The other ways a waiting job becomes runnable
# =============================================================================

REPLY = "Use the staging database, not production."


class WaitingExtract(FakeExtract):
    """An extract that waits for ``proceed`` before it answers."""

    def __init__(self, db):
        super().__init__(db)
        self.started = asyncio.Event()
        self.proceed = asyncio.Event()

    async def __call__(self, job_id, ssh_host, **kwargs):
        self.started.set()
        await self.proceed.wait()
        return await super().__call__(job_id, ssh_host, **kwargs)


async def reply_to(db, tmp_path, job_id, message):
    """The real reply path of a Cockpit message to a job that is not running."""
    from orchestrator.services.inbound_reply import (
        InboundReplyDependencies,
        route_inbound_reply,
    )
    from tests.test_job_control_operations import _operations

    operations = _operations(tmp_path, store=db)
    strategy, _sequence = await route_inbound_reply(
        str(job_id),
        "thread-under-restore",
        message,
        urgent=True,
        dependencies=InboundReplyDependencies(
            store=db,
            notifier=SimpleNamespace(resolve_source=AsyncMock()),
            guard_completion_control=AsyncMock(),
            completion_dispatch_guard_kwargs=lambda: {},
            internal_resume_job=operations.internal_resume_job,
            kick_officer_event_drain=lambda _store: None,
        ),
    )
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    return strategy


async def worker_unit(db, w):
    return await db.fetchrow(
        "SELECT state, attempts_since_completion FROM run_queue WHERE unit_id=$1",
        w.job_id,
    )


async def claim_as_a_worker(db):
    from shared.worker_queue import claim_worker_batch

    return await claim_worker_batch(db, pod_name="stateless-worker-under-test")


@pytest.mark.asyncio
async def test_a_reply_during_a_running_restore_starts_no_worker(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    w = await waiting_pod_job(db)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", w.job_id)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "released", "ok"
    )
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    w.restore = restorable(w, monkeypatch)
    extract = WaitingExtract(db)
    service = suspension_for(db, w, extract)
    waking = asyncio.create_task(wake(db, w, service, inline=True))
    try:
        async with asyncio.timeout(10):
            await extract.started.wait()
        # The restore's new Pod is published and its extract runs.
        restoring = (await context_of(db, w))["workspace_container"]
        assert restoring["status"] == "ready" and restoring[MARKER] is True

        assert await reply_to(db, tmp_path, w.job_id, REPLY) == "immediate_interrupt"

        row = await job_row(db, w.job_id)
        assert row["status"] == "paused"
        assert row["assigned_agent_id"] is None
        assert row["context"]["queued_feedback"] == REPLY
        assert row["context"]["workspace_container"] == restoring
        assert "last_workspace_container" not in row["context"]
        # No runnable worker unit, and no worker can claim the job.
        assert (await worker_unit(db, w))["state"] == "done"
        assert await claim_as_a_worker(db) is None
        assert (await job_row(db, w.job_id))["status"] == "paused"

        extract.proceed.set()
        assert await asyncio.wait_for(waking, 20) == WakeResult(WakeState.WAKING)
        assert_restored(await context_of(db, w), w)
        assert (await worker_unit(db, w))["state"] == "done"
    finally:
        extract.proceed.set()
        await asyncio.gather(waking, return_exceptions=True)

    # The dispatcher admits the restored job to the worker queue.
    monkeypatch.setattr(w.provisioner, "_in_cluster", True)
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    deps = dataclasses.replace(
        dispatcher.deps, auto_assign_enabled=False, stateless_worker_enabled=True
    )
    try:
        for _ in range(5):
            await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
            if (await worker_unit(db, w))["state"] == "queued":
                break
            await asyncio.sleep(0.05)
        assert (await worker_unit(db, w))["state"] == "queued"
    finally:
        await deps.state.drain()

    claim = await claim_as_a_worker(db)
    assert claim is not None and claim.unit_id == w.job_id
    row = await job_row(db, w.job_id)
    assert row["status"] == "processing"
    # What the worker's bundle is built from carries the reply, once.
    assert row["context"]["queued_feedback"] == REPLY
    assert row["context"]["workspace_container"][MARKER] is False
    assert len(extract.calls) == 1


# =============================================================================
# Text queued behind the wake, and the stateless queue's own check
# =============================================================================

SECOND_REPLY = "Keep the old index until the backfill has run."
NOTE = "Resumed: check the migration before you continue."
#: Texts queued for a job waiting for the wake are appended with this reason.
APPENDED = (
    "This job waited for its workspace before it could continue. Every message "
    "that arrived while it waited is included below, oldest first."
)
SEPARATOR = "\n\n---\n\n"


async def admit_and_claim_the_stateless_job(db, w, service, monkeypatch):
    """Run the dispatcher until it restores the workspace and admits the job;
    then claim it as a worker. Returns the row the worker's bundle reads."""
    monkeypatch.setattr(w.provisioner, "_in_cluster", True)
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    deps = dataclasses.replace(
        dispatcher.deps, auto_assign_enabled=False, stateless_worker_enabled=True
    )
    try:
        for _ in range(8):
            await step_past_the_restore_backoff(db, w)
            await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
            if (await worker_unit(db, w))["state"] == "queued":
                break
            await asyncio.sleep(0.05)
        assert (await worker_unit(db, w))["state"] == "queued"
    finally:
        await deps.state.drain()
    claim = await claim_as_a_worker(db)
    assert claim is not None and claim.unit_id == w.job_id
    row = await job_row(db, w.job_id)
    assert row["status"] == "processing"
    return row


async def delivered_to_the_pinned_agent(db, w, service, monkeypatch):
    """Run the dispatcher until it restores the workspace and delivers the
    job to its agent. Returns the job the delivery was given."""
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    delivery = dispatcher.delivery
    try:
        for _ in range(8):
            await step_past_the_restore_backoff(db, w)
            await dispatch_tests.dispatch_pending_jobs(dependencies=dispatcher.deps)
            if delivery.dispatch.await_count + delivery.resume.await_count:
                break
        assert delivery.dispatch.await_count + delivery.resume.await_count == 1
    finally:
        await dispatcher.deps.state.drain()
    send = delivery.resume if delivery.resume.await_count else delivery.dispatch
    return send.await_args.args[0]


def _context_of_row(job) -> dict:
    context = job["context"]
    return json.loads(context) if isinstance(context, str) else context


@pytest.mark.asyncio
@pytest.mark.parametrize("lane", ["pinned", "stateless"])
async def test_a_second_reply_to_a_held_job_keeps_the_first(
    db, monkeypatch, tmp_path, no_dispatcher_error, lane
):
    from tests.test_job_control_operations import _operations

    monkeypatch.setenv("CONTAINER_RESTORE_MAX_ATTEMPTS", "1")
    w = await released_job(db, monkeypatch)
    # The hold gives the restore's Pod back; the cluster deletes it as a real
    # one does, so its cleanup settles and the retry restores into a new Pod.
    terminates_when_deleted(w)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane)
    extract = FakeExtract(db, answers=[False])
    service = suspension_for(db, w, extract)
    await wake(db, w, service, inline=True)
    assert (await context_of(db, w))["workspace_restore"]["held"] is True

    # Two replies while the restore is held: each is queued, neither resets
    # the hold, and the second is appended to the first.
    for message in (REPLY, SECOND_REPLY):
        assert await reply_to(db, tmp_path, w.job_id, message) == "immediate_interrupt"
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["workspace_restore"]["held"] is True
    assert row["context"]["queued_feedback"] == SEPARATOR.join([REPLY, SECOND_REPLY])
    assert row["context"]["queued_feedback_reason"] == APPENDED
    if lane == "stateless":
        assert (await worker_unit(db, w))["state"] == "done"

    # Resume with a note: the hold is reset and the note is appended too.
    operations = _operations(tmp_path, store=db)
    result = await operations.resume_job_internal(
        str(w.job_id),
        user={"id": str(uuid4())},
        job=await db.get_job(str(w.job_id)),
        request=JobResumeRequest(feedback=NOTE),
    )
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    assert result == {"status": "queued", "message": RETRYING, "job_id": str(w.job_id)}
    queued = SEPARATOR.join([REPLY, SECOND_REPLY, NOTE])
    context = await context_of(db, w)
    assert context["workspace_restore"]["held"] is False
    assert context["queued_feedback"] == queued
    assert context["queued_feedback_reason"] == APPENDED

    # After the restore the delivery carries the three texts, once each.
    if lane == "stateless":
        delivered = _context_of_row(
            await admit_and_claim_the_stateless_job(db, w, service, monkeypatch)
        )
    else:
        delivered = _context_of_row(
            await delivered_to_the_pinned_agent(db, w, service, monkeypatch)
        )
    assert delivered["workspace_container"][MARKER] is False
    assert delivered["queued_feedback"] == queued
    assert len(extract.calls) == 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "recorded", [True, False], ids=["a_release_record_appeared", "no_record"]
)
async def test_the_stateless_queue_holds_the_batch_when_a_release_record_appeared(
    db, monkeypatch, no_dispatcher_error, recorded
):
    w = await waiting_pod_job(db)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", w.job_id)
    # A control reads the row: its workspace runs and needs no wake.
    assert not job_workspace_needs_wake(await db.get_job(str(w.job_id)))
    if recorded:
        # The release is recorded before the control writes.
        record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
        assert isinstance(record, IdleReleaseRecord)

    assert await db.queue_stateless_job_for_resume(
        str(w.job_id),
        {"queued_feedback": REPLY},
        expected_status="pending_review",
    )

    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    assert row["context"]["queued_feedback"] == REPLY
    if not recorded:
        # As before: the worker batch is runnable at once.
        assert (await worker_unit(db, w))["state"] == "queued"
        return

    # Held for the leader's preflight: no worker can claim the job.
    assert row["context"]["idle_release"]["phase"] == "recorded"
    assert (await worker_unit(db, w))["state"] == "done"
    assert await claim_as_a_worker(db) is None

    # The next dispatcher pass asks the wake, which keeps the job waiting
    # while the release's quiesce may still run.
    asked: list[tuple[str, WakeResult]] = []

    async def recorded_wake(job_id, **kwargs):
        answer = await wake_job_workspace(job_id, **kwargs)
        asked.append((str(job_id), answer))
        return answer

    monkeypatch.setattr(job_dispatcher_module, "wake_job_workspace", recorded_wake)
    monkeypatch.setattr(w.provisioner, "_in_cluster", True)
    service = suspension_for(db, w, FakeExtract(db))
    dispatcher = await dispatcher_for(db, w, service, monkeypatch)
    deps = dataclasses.replace(
        dispatcher.deps, auto_assign_enabled=False, stateless_worker_enabled=True
    )
    try:
        await dispatch_tests.dispatch_pending_jobs(dependencies=deps)
    finally:
        await deps.state.drain()
    assert asked == [
        (str(w.job_id), WakeResult(WakeState.RELEASING, "quiesce may be running"))
    ]
    assert (await worker_unit(db, w))["state"] == "done"
    assert (await job_row(db, w.job_id))["status"] == "paused"


@pytest.mark.asyncio
async def test_the_stateless_queue_does_not_hold_the_batch_for_a_record_of_another_pod(
    db,
):
    """The release settled on its Pod; a capture replaced the archive after
    its verify, so the record stayed, and a restore made a new Pod. The wake
    leaves that record alone and answers READY: the queue does not hold the
    worker batch for it."""
    w = await waiting_pod_job(db)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", w.job_id)
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{idle_release,phase}',"
        "to_jsonb('settling'::text)) WHERE id=$1",
        w.job_id,
    )
    new_pod, _ = await move_to_a_new_pod(db, w.job_id)
    context = (await job_row(db, w.job_id))["context"]
    assert context["idle_release"]["runtime_incarnation"] == w.runtime
    assert context["workspace_container"]["_runtime_incarnation"] == new_pod

    assert await db.queue_stateless_job_for_resume(
        str(w.job_id),
        {"queued_feedback": REPLY},
        expected_status="pending_review",
    )

    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["queued_feedback"] == REPLY
    # The record is left as it was, and the worker batch is runnable at once.
    assert row["context"]["idle_release"]["phase"] == "settling"
    assert (await worker_unit(db, w))["state"] == "queued"


@pytest.mark.asyncio
async def test_the_stateless_queue_holds_the_batch_of_a_sleeping_workspace(
    db, monkeypatch
):
    w = await released_job(db, monkeypatch)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", w.job_id)

    assert await db.queue_stateless_job_for_resume(
        str(w.job_id),
        {"queued_feedback": REPLY},
        expected_status="pending_review",
    )

    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["workspace_container"]["status"] == "suspended"
    # Held for the leader's preflight: no worker can claim the job.
    assert (await worker_unit(db, w))["state"] == "done"
    assert await claim_as_a_worker(db) is None


@pytest.mark.asyncio
async def test_the_stateless_queue_does_not_hold_a_legacy_vm_job_for_its_old_container(
    db, monkeypatch
):
    """A legacy row without a stamped contract whose configuration assigns
    the VM tier, with a sleeping container left from before. Only
    ``config_override`` says it is a VM job: the locked re-read must select
    it, or the predicate holds the batch for a container that is not the
    job's workspace."""
    w = await released_job(db, monkeypatch)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET execution_lane='stateless',"
        "config_override=$2::jsonb,"
        "context=context - '_workspace_contract' WHERE id=$1",
        w.job_id,
        json.dumps({"workspace": {"backend": "vm"}}),
    )
    full = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", w.job_id))
    assert full["context"] and "_workspace_contract" not in _context_of_row(full)
    assert _context_of_row(full)["workspace_container"]["status"] == "suspended"
    # The premise: the whole row is the VM tier's; without config_override
    # the same row reads as a container job whose workspace is asleep.
    assert job_workspace_needs_wake(full) is False
    assert (
        job_workspace_needs_wake(
            {key: full[key] for key in ("id", "parent_job_id", "context")}
        )
        is True
    )

    assert await db.queue_stateless_job_for_resume(
        str(w.job_id),
        {"queued_feedback": REPLY},
        expected_status="pending_review",
    )

    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["queued_feedback"] == REPLY
    # As for any VM job: the worker batch is runnable at once.
    assert (await worker_unit(db, w))["state"] == "queued"


@pytest.mark.asyncio
async def test_resume_waiting_for_attestation_holds_the_batch_of_a_job_under_a_release(
    db, monkeypatch, tmp_path
):
    """Resume's adoption branch queues through the stateless queue, before the
    wake branch is reached: an adopted Pod whose Kubernetes attestation is
    unavailable answers ``wait``. Under an open release record the queue
    holds the worker batch for the leader's preflight."""
    from orchestrator.services.job_workspace_authority import (
        prepare_job_workspace_runtime,
    )
    from shared.workspace_contract import LEGACY_K8S_RUNTIME_ADOPTION_KEY
    from tests.test_job_control_operations import _operations

    w = await waiting_pod_job(db)
    # An adopted historical Pod: its adoption marker names this runtime.
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,$2::text[],$3::jsonb) WHERE id=$1",
        w.job_id,
        ["workspace_container", LEGACY_K8S_RUNTIME_ADOPTION_KEY],
        json.dumps(
            {
                "version": 1,
                "runtime_incarnation": w.runtime,
                "workspace_generation": str(uuid4()),
                "ssh_host_key_fingerprint": HOST_KEY,
            }
        ),
    )
    record = await record_idle_release(db, job_id=str(w.job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)
    await db.execute("UPDATE jobs SET execution_lane='stateless' WHERE id=$1", w.job_id)
    job = await db.get_job(str(w.job_id))
    assert job_workspace_needs_wake(job)

    unattested = SimpleNamespace(
        attest_workspace_runtime=AsyncMock(side_effect=RuntimeError("API unavailable"))
    )
    authority = SimpleNamespace(store=db, workspace_provisioner=unattested)
    operations = _operations(tmp_path, store=db)
    operations = type(operations)(
        dataclasses.replace(
            operations.dependencies,
            prepare_job_workspace_runtime=lambda job: prepare_job_workspace_runtime(
                job, dependencies=authority
            ),
        )
    )

    result = await operations.resume_job_internal(
        str(w.job_id),
        user={"id": str(uuid4())},
        job=job,
        request=JobResumeRequest(feedback=NOTE),
    )

    assert result == {
        "status": "queued",
        "message": "Workspace authority recovery is pending live Kubernetes attestation",
        "job_id": str(w.job_id),
    }
    unattested.attest_workspace_runtime.assert_awaited()
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["context"]["idle_release"]["phase"] == "recorded"
    assert (await worker_unit(db, w))["state"] == "done"
    assert await claim_as_a_worker(db) is None


@pytest.mark.asyncio
async def test_a_stateless_approval_with_commands_on_consumes_its_claim_and_holds_the_batch(
    db, monkeypatch, tmp_path
):
    from tests.test_vm_idle_terminal_review_real_postgres import controls_for

    w = await released_job(db, monkeypatch)
    service = suspension_for(db, w, FakeExtract(db, answers=[False]))
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    await db.execute(
        "UPDATE jobs SET execution_lane='stateless', freeze_data=$2::jsonb WHERE id=$1",
        w.job_id,
        json.dumps(
            {
                "freeze_type": "phase_boundary",
                "summary": "phase 1 done",
                "phase_type": "build",
                "phase_number": 1,
            }
        ),
    )
    from shared.worker_queue import hold_worker_batch_for_preflight

    async with db.acquire() as conn, conn.transaction():
        # The closed worker batch a stateless job keeps after its last run.
        await hold_worker_batch_for_preflight(conn, job_id=w.job_id)
    before = (await context_of(db, w))["workspace_container"]
    assert before["status"] == "ready" and before[MARKER] is True

    controls = await controls_for(db, monkeypatch, tmp_path)
    boundary = controls.dependencies.completion_control
    boundary.runtime.dependencies.commands_enabled = lambda: True
    controls.dependencies.forge.is_initialized = False
    aborted = AsyncMock(wraps=boundary.abort)
    monkeypatch.setattr(boundary, "abort", aborted)

    result = await controls.approve_job(
        str(w.job_id),
        user={"id": "reviewer"},
        job=await db.get_job(str(w.job_id)),
        request=None,
    )

    assert result["status"] == "approved_continue"
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused"
    assert row["freeze_data"] is None
    # The approval's control claim was consumed by the write, not left open
    # and not aborted.
    assert "_completion_control_claim" not in row["context"]
    aborted.assert_not_awaited()
    # Held for the leader's preflight, the unrestored Pod kept for the wake.
    assert (await worker_unit(db, w))["state"] == "done"
    assert row["context"]["workspace_container"] == before
    assert await claim_as_a_worker(db) is None
    controls.dependencies.trigger_dispatch.assert_called_once_with()


# =============================================================================
# The claim's own check
# =============================================================================


async def ready_agent(db) -> str:
    agent = await db.register_agent(
        "worker_base", "10.42.1.9", hostname=f"wake-claim-{uuid4()}"
    )
    assert await db.heartbeat(str(agent["agent_id"]), "ready")
    return str(agent["agent_id"])


async def paused_under_a_public_hold_whose_wait_is_due(db):
    """A job paused by a person on a live Pod, its idle wait over: a release
    can be recorded for it. Returns the job and its hold."""
    job_id = await waiting_job(db, "paused")
    hold = {"version": 1, "source": "public_pause", "hold_id": "hold-" + uuid4().hex}
    await set_context_key(db, job_id, "_operator_pause_hold", hold)
    assert await reconcile(db, job_id) == "entered"
    await asyncio.sleep(ELAPSED)
    return job_id, hold


@pytest.mark.asyncio
async def test_an_assignment_claim_refuses_a_job_whose_release_was_recorded_after_its_read(
    db,
):
    job_id, hold = await paused_under_a_public_hold_whose_wait_is_due(db)
    agent_id = await ready_agent(db)
    # Manual assignment reads the row: its workspace runs and needs no wake,
    # and the hold it lifts is the one it read.
    job = await db.get_job(str(job_id))
    assert not job_workspace_needs_wake(job)
    token = operator_pause_lift_token(job)
    assert token == hold["hold_id"]
    # A release is recorded before the assignment claims.
    record = await record_idle_release(db, job_id=str(job_id), wait_seconds=1)
    assert isinstance(record, IdleReleaseRecord)

    assert (
        await db.claim_job_for_agent(
            str(job_id), agent_id, lift_operator_pause_hold=token
        )
        is False
    )

    row = await job_row(db, job_id)
    assert row["status"] == "paused"
    assert row["assigned_agent_id"] is None
    assert row["context"]["_operator_pause_hold"] == hold
    assert row["context"]["idle_release"]["release_id"] == record.release_id
    assert row["context"]["idle_release"]["phase"] == "recorded"


async def a_ready_pod_with_the_marker(db, job_id):
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_container,_snapshot_restore_required}','true') WHERE id=$1",
        job_id,
    )


async def a_ready_pod_without_the_marker_and_a_held_restore(db, job_id):
    record = await record_restore_attempt(
        db, job_id=str(job_id), error=EXTRACT_FAILED, max_attempts=1
    )
    assert record["held"] is True


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "unrestored",
    [a_ready_pod_with_the_marker, a_ready_pod_without_the_marker_and_a_held_restore],
    ids=["marked", "held"],
)
async def test_a_claim_refuses_a_marked_or_held_workspace(db, unrestored):
    # Queued for its next turn, as Resume leaves a job whose workspace needs
    # the wake.
    job_id = await waiting_job(db, "paused")
    await unrestored(db, job_id)
    row = await job_row(db, job_id)
    workspace = row["context"]["workspace_container"]
    assert workspace["status"] == "ready"
    assert workspace.get(MARKER, False) is (unrestored is a_ready_pod_with_the_marker)
    agent_id = await ready_agent(db)

    assert await db.claim_job_for_agent(str(job_id), agent_id) is False

    after = await job_row(db, job_id)
    assert after["status"] == "paused"
    assert after["assigned_agent_id"] is None
    assert after["context"] == row["context"]


async def a_record_of_another_pod(db, monkeypatch):
    """S41: the release settled on its Pod; a capture replaced the archive
    after its verify, so the record stayed, and a restore made a new Pod."""
    job_id, record = await recorded_job(db)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,'{idle_release,phase}',"
        "to_jsonb('settling'::text)) WHERE id=$1",
        job_id,
    )
    new_pod, _ = await move_to_a_new_pod(db, job_id)
    context = (await job_row(db, job_id))["context"]
    assert context["idle_release"]["runtime_incarnation"] == record.runtime_incarnation
    assert context["workspace_container"]["_runtime_incarnation"] == new_pod
    await set_status(db, job_id, "paused")
    return job_id, {}


async def a_legacy_vm_job_with_its_old_container(db, monkeypatch):
    """S40: a legacy row without a stamped contract whose configuration
    assigns the VM tier, with a sleeping container left from before. Only
    ``config_override`` says it is a VM job."""
    w = await released_job(db, monkeypatch)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET config_override=$2::jsonb,"
        "context=context - '_workspace_contract' WHERE id=$1",
        w.job_id,
        json.dumps({"workspace": {"backend": "vm"}}),
    )
    full = dict(await db.fetchrow("SELECT * FROM jobs WHERE id=$1", w.job_id))
    assert _context_of_row(full)["workspace_container"]["status"] == "suspended"
    assert (
        job_workspace_needs_wake(
            {key: full[key] for key in ("id", "parent_job_id", "context")}
        )
        is True
    )
    await set_status(db, w.job_id, "paused")
    return w.job_id, {}


async def a_failed_job_whose_retired_workspace_kept_the_marker(db, monkeypatch):
    """The job ended while its restore ran: the job-end teardown retired the
    workspace to ``deleted`` and left the marker. Resume of it gets a new
    workspace."""
    job_id = await waiting_job(db, "pending_review")
    await set_status(db, job_id, "failed")
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(jsonb_set(context,"
        "'{workspace_container,_snapshot_restore_required}','true'),"
        "'{workspace_container,status}','\"deleted\"') WHERE id=$1",
        job_id,
    )
    return job_id, {"allow_failed": True}


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape",
    [
        a_record_of_another_pod,
        a_legacy_vm_job_with_its_old_container,
        a_failed_job_whose_retired_workspace_kept_the_marker,
    ],
    ids=["record_of_another_pod", "vm_tier", "deleted_with_the_marker"],
)
async def test_a_claim_takes_a_job_whose_record_names_another_pod_or_that_runs_in_a_vm(
    db, monkeypatch, shape
):
    job_id, claim_kwargs = await shape(db, monkeypatch)
    assert not job_workspace_needs_wake(await db.get_job(str(job_id)))
    agent_id = await ready_agent(db)

    assert await db.claim_job_for_agent(str(job_id), agent_id, **claim_kwargs) is True

    row = await job_row(db, job_id)
    assert row["status"] == "processing"
    assert str(row["assigned_agent_id"]) == agent_id


@pytest.mark.asyncio
async def test_a_release_is_not_recorded_after_a_claim(db):
    job_id, hold = await paused_under_a_public_hold_whose_wait_is_due(db)
    agent_id = await ready_agent(db)

    assert (
        await db.claim_job_for_agent(
            str(job_id), agent_id, lift_operator_pause_hold=hold["hold_id"]
        )
        is True
    )

    assert await record_idle_release(db, job_id=str(job_id), wait_seconds=1) == (
        "not_waiting"
    )
    row = await job_row(db, job_id)
    assert row["status"] == "processing"
    assert str(row["assigned_agent_id"]) == agent_id
    assert "idle_release" not in row["context"]


# =============================================================================
# A job asleep on its own volume
# =============================================================================

VOLUME_MISSING = "workspace volume is gone"
VOLUME_REPLACED = "workspace volume was replaced"
VOLUME_NOTICE = (
    "Your workspace was asleep. The files in your home folder are as you left "
    "them. Processes you started, shell tabs, browser sessions and packages "
    "installed outside the home folder are gone. Start again what you still "
    "need, and reinstall a package if a command is missing."
)
GOES_ON_FROM_GIT = "The storage of this job is gone — queued; the job goes on from Git"
STORAGE_REPLACED = (
    "The storage of this job was replaced, so it can't go on by itself. "
    "Ask an administrator before you delete it."
)
STORAGE_BEING_DELETED = (
    "The storage of this job is still being deleted. Try again in a moment."
)
ONLY_A_PERSON = (
    "Only a person can decide this, in the app: Resume there goes on from Git."
)
VOLUME_LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])


def a_claim(w, uid):
    """The job's volume claim as the provisioner makes it, with this UID."""
    p = w.provisioner
    return _pvc_from_manifest(
        {
            "metadata": {
                "name": provisioner_module._pvc_name_for(w.owner),
                "namespace": p._namespace,
                "labels": {
                    "app": "srw-workspace",
                    "srw/component": "workspace-pvc",
                    "srw.io/component": "agent-workspace",
                    w.owner.label_key: w.owner.id,
                },
            },
            "spec": {
                "accessModes": ["ReadWriteOnce"],
                "storageClassName": p._storage_class,
            },
        },
        uid=uid,
    )


def volumes_on(w, monkeypatch):
    """Volumes are on, and the fake cluster makes claims and Services.

    A new Pod is attested by the provisioner's own reads (Pod, claim,
    Service); only the exec that prints its host key is faked. Every claim
    the cluster is asked to make is in ``w.new_claims``.
    """
    p, resources = w.provisioner, w.cluster.resources
    p._pvc_enabled = True
    w.new_claims = []

    def create_claim(*, body, **_):
        if "pvc" in resources:
            raise ApiException(status=409, reason="AlreadyExists")
        resources["pvc"] = _pvc_from_manifest(body, uid=str(uuid4()))
        w.new_claims.append(resources["pvc"].metadata.uid)
        return resources["pvc"]

    def create_service(*, body, **_):
        if "service" in resources:
            raise ApiException(status=409, reason="AlreadyExists")
        resources["service"] = _service_from_manifest(body, uid=str(uuid4()))
        return resources["service"]

    p._core_api.create_namespaced_persistent_volume_claim.side_effect = create_claim
    p._core_api.create_namespaced_service.side_effect = create_service
    del p._trusted_pod_ssh_identity  # the provisioner's own
    monkeypatch.setattr(provisioner_module, "k8s_stream", object())


async def volume_job(db, monkeypatch, *, lane="pinned"):
    """A job asleep whose files are on its volume claim ``w.claim``.

    ``released_job`` with that claim in the fake cluster
    (:func:`volumes_on`), in the job's binding and in the settled suspension
    the wake starts from.
    """
    w = await released_job(db, monkeypatch)
    await db.execute("UPDATE jobs SET execution_lane=$2 WHERE id=$1", w.job_id, lane)
    w.claim = str(uuid4())
    w.cluster.resources["pvc"] = a_claim(w, w.claim)
    volumes_on(w, monkeypatch)
    p = w.provisioner
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{_workspace_binding,backing_id}',to_jsonb($2::text)) WHERE id=$1",
        w.job_id,
        f"k8s-pvc:{p._namespace}:{w.claim}",
    )
    await write_past_the_guards(
        db,
        "UPDATE managed_repository_workspace_cleanup_intents SET pvc_uid=$2 "
        "WHERE owner_kind='job' AND owner_id=$1 AND settled_at IS NOT NULL",
        w.job_id,
        UUID(w.claim),
    )
    return w


def lose_the_claim(w, how):
    """The claim that keeps the job's files is not there any more."""
    resources = w.cluster.resources
    if how == "gone":
        del resources["pvc"]
    elif how == "replaced":  # as a restore from a backup makes it
        resources["pvc"] = a_claim(w, str(uuid4()))
    else:
        resources["pvc"].metadata.deletion_timestamp = datetime.now(timezone.utc)


LOST = pytest.mark.parametrize("how", ["gone", "replaced", "deleting"])


def claims_mounted(w):
    """The names of the claims the workspace Pod mounts."""
    return [
        volume["persistentVolumeClaim"]["claimName"]
        for volume in w.cluster.resources["pod"].spec.volumes
        if "persistentVolumeClaim" in volume
    ]


def assert_awake(context, w, *, source):
    """READY on a new Pod, and the agent is told once where its files are
    from."""
    workspace = context["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", False)
    assert workspace["_runtime_incarnation"] == w.restore.created[-1] != w.runtime
    assert claims_mounted(w) == [provisioner_module._pvc_name_for(w.owner)]
    restore = context["workspace_restore"]
    assert (restore["attempts"], restore["held"]) == (0, False)
    assert (restore["source"], restore["notice_pending"]) == (source, True)
    assert "volume_loss_accepted" not in restore


async def assert_held_for_its_volume(db, w, *, attempts=1, reason=VOLUME_MISSING):
    """Held, asleep, without a Pod or an open creation; no claim was made."""
    row = await db.get_job(str(w.job_id))
    context = _context_of_row(row)
    restore = context["workspace_restore"]
    assert (restore["held"], restore["last_error"]) == (True, reason)
    assert restore["attempts"] == attempts
    assert "volume_loss_accepted" not in restore
    workspace = context["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("suspended", True)
    assert "pod" not in w.cluster.resources
    assert w.new_claims == []
    assert [
        r for r in await restore_reservations(db, w) if r["settled_at"] is None
    ] == []
    view = container_job_lifecycle_view(dict(row))
    assert (view["state"], view["reason_code"]) == (
        "wake_held",
        "volume_replaced" if reason == VOLUME_REPLACED else "volume_missing",
    )


async def person_resumes(
    db,
    tmp_path,
    monkeypatch,
    w,
    *,
    commands_on=False,
    user=True,
    provisioner=True,
    feedback=NOTE,
):
    """The real Resume of the job, as the deployment composes it. At a review
    it says what to change."""
    from orchestrator.services.job_controls import JobControlOperations
    from tests.test_job_control_operations import _operations
    from tests.test_vm_idle_terminal_review_real_postgres import controls_for

    base = (
        await controls_for(db, monkeypatch, tmp_path)
        if commands_on
        else _operations(tmp_path, store=db)
    )
    operations = JobControlOperations(
        dataclasses.replace(
            base.dependencies,
            completion_commands_enabled=lambda: commands_on,
            container_provisioner=w.provisioner if provisioner else None,
        )
    )
    job = await db.get_job(str(w.job_id))
    result = await operations.resume_job_internal(
        str(w.job_id),
        user={"id": str(uuid4())} if user else None,
        job=job,
        request=(
            JobResumeRequest(feedback=feedback)
            if job["status"] == "pending_review"
            else None
        ),
    )
    operations.dependencies.resume_job_on_agent.assert_not_awaited()
    assert (result["status"], result["job_id"]) == ("queued", str(w.job_id))
    return result["message"]


async def runs_again(db, w, service, monkeypatch, lane):
    """The dispatcher wakes the queued job and hands it to its worker or its
    agent. Returns the context the agent is given."""
    if lane == "stateless":
        return _context_of_row(
            await admit_and_claim_the_stateless_job(db, w, service, monkeypatch)
        )
    return _context_of_row(
        await delivered_to_the_pinned_agent(db, w, service, monkeypatch)
    )


@pytest.mark.asyncio
async def test_a_job_wakes_on_its_own_volume_and_unpacks_nothing(db, monkeypatch):
    w = await volume_job(db, monkeypatch)
    # The store still has an older archive of this job.
    await db.merge_snapshot_context(
        str(w.job_id), {"status": "available", "checksum_sha256": "0" * 64}
    )
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert_awake(context, w, source="volume")
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert w.new_claims == [] and extract.calls == []
    assert pending_notice_fields(context)["workspace_notice"] == VOLUME_NOTICE
    assert workspace_restored_from(context) == (None, None)
    assert await wake(db, w, service) == WakeResult(WakeState.READY)


@pytest.mark.asyncio
async def test_a_second_try_on_the_same_volume_unpacks_nothing(db, monkeypatch):
    w = await volume_job(db, monkeypatch)
    first = suspension_for(db, w, FakeExtract(db))
    reached = asyncio.Event()

    async def cut_off(*_args, **_kwargs):
        reached.set()
        await asyncio.Event().wait()

    # The process ends after its new Pod became ready, before its restore
    # work is claimed.
    first._claim_workspace_restore_work = cut_off
    waking = asyncio.create_task(wake(db, w, first, inline=True))
    async with asyncio.timeout(20):
        await reached.wait()
    waking.cancel()
    await asyncio.gather(waking, return_exceptions=True)
    workspace = (await context_of(db, w))["workspace_container"]
    assert (workspace["status"], workspace[MARKER]) == ("ready", True)

    extract = FakeExtract(db)
    second = suspension_for(db, w, extract)
    assert await wake(db, w, second, inline=True) == WakeResult(WakeState.WAKING)

    assert_awake(await context_of(db, w), w, source="volume")
    assert len(w.restore.created) == 1
    assert w.new_claims == [] and extract.calls == []


@pytest.mark.asyncio
async def test_a_volume_wake_needs_no_store(db, monkeypatch):
    w = await volume_job(db, monkeypatch)
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    service._snapshot_service = SimpleNamespace(is_available=False)
    assert service.is_enabled is False

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_awake(await context_of(db, w), w, source="volume")
    assert await wake(db, w, service) == WakeResult(WakeState.READY)
    assert extract.calls == []


@pytest.mark.asyncio
@LOST
async def test_a_missing_volume_stops_the_wake(db, monkeypatch, caplog, how):
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, how)
    there = w.cluster.resources.get("pvc")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    reason = VOLUME_REPLACED if how == "replaced" else VOLUME_MISSING
    held = WakeResult(WakeState.HELD, reason)

    with caplog.at_level(logging.INFO):
        assert await wake(db, w, service, inline=True) == held
        await assert_held_for_its_volume(db, w, reason=reason)
        assert await wake(db, w, service, inline=True) == held
        assert await wake(db, w, service, inline=True) == held

    await assert_held_for_its_volume(db, w, reason=reason)
    assert await restore_reservations(db, w) == []
    assert w.restore.created == [] and extract.calls == []
    assert w.cluster.resources.get("pvc") is there
    [warning] = [r for r in caplog.records if r.levelno >= logging.WARNING]
    text = warning.getMessage()
    assert str(w.job_id) in text and w.claim in text
    if how == "replaced":
        assert there.metadata.uid in text and "from a backup" in text
        assert "goes on from its Git" not in text
    else:
        assert "goes on from its Git repository" in text


@pytest.mark.asyncio
async def test_an_unreachable_api_counts_nothing(db, monkeypatch):
    w = await volume_job(db, monkeypatch)
    read = w.provisioner._core_api.read_namespaced_persistent_volume_claim
    answers = read.side_effect
    read.side_effect = ApiException(status=500, reason="etcd leader changed")
    service = suspension_for(db, w, FakeExtract(db))

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert "workspace_restore" not in context
    assert context["workspace_container"]["status"] == "suspended"
    assert await restore_reservations(db, w) == []
    assert w.restore.created == [] and w.new_claims == []

    read.side_effect = answers
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert_awake(await context_of(db, w), w, source="volume")


@pytest.mark.asyncio
@pytest.mark.parametrize("then", ["goes_on_from_git", "cancelled_and_deleted"])
async def test_the_claim_vanishes_between_check_and_creation(
    db, monkeypatch, tmp_path, then
):
    w = await volume_job(db, monkeypatch)
    check = w.provisioner.read_volume_claim

    async def then_it_goes(owner, **kwargs):
        answer = await check(owner, **kwargs)
        w.cluster.resources.pop("pvc", None)
        return answer

    w.provisioner.read_volume_claim = then_it_goes
    service = suspension_for(db, w, FakeExtract(db))

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert w.new_claims == [] and w.restore.created == []
    assert (await context_of(db, w))["workspace_restore"]["held"] is False

    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )
    await assert_held_for_its_volume(db, w, attempts=2)
    assert w.restore.created == []

    if then == "cancelled_and_deleted":
        await cancelled_and_deleted(db, w, monkeypatch)
        return
    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)
    assert_awake(await context_of(db, w), w, source="git")
    assert len(w.new_claims) == 1


@pytest.mark.asyncio
@VOLUME_LANES
@pytest.mark.parametrize(
    "commands_on", [False, True], ids=["commands_off", "commands_on"]
)
async def test_resume_after_a_missing_volume_goes_on_from_git(
    db, monkeypatch, tmp_path, no_dispatcher_error, lane, commands_on
):
    w = await volume_job(db, monkeypatch, lane=lane)
    lose_the_claim(w, "gone")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    await wake(db, w, service, inline=True)
    await assert_held_for_its_volume(db, w)

    message = await person_resumes(
        db, tmp_path, monkeypatch, w, commands_on=commands_on
    )

    assert message == GOES_ON_FROM_GIT
    restore = (await context_of(db, w))["workspace_restore"]
    assert restore["held"] is False
    assert restore["volume_loss_accepted"] == w.claim

    delivered = await runs_again(db, w, service, monkeypatch, lane)

    [new_claim] = w.new_claims
    assert new_claim != w.claim
    assert_awake(delivered, w, source="git")
    assert workspace_restored_from(delivered)[0] == "git"
    assert len(w.restore.created) == 1 and extract.calls == []


@pytest.mark.asyncio
@VOLUME_LANES
async def test_a_job_at_a_review_gives_its_lost_volume_up_only_with_feedback(
    db, monkeypatch, tmp_path, no_dispatcher_error, lane
):
    """Going on from Git gives the files on the volume up. A Resume that is
    refused for its missing feedback has given nothing up."""
    w = await volume_job(db, monkeypatch, lane=lane)
    lose_the_claim(w, "gone")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    await wake(db, w, service, inline=True)
    await assert_held_for_its_volume(db, w)
    before = await db.get_job(str(w.job_id))
    assert before["status"] == "pending_review"

    for nothing_said in (None, "  "):
        with pytest.raises(HTTPException) as refused:
            await person_resumes(db, tmp_path, monkeypatch, w, feedback=nothing_said)
        assert refused.value.status_code == 422
        assert refused.value.detail["code"] == "feedback_required"

    # Neither the hold, nor the record of the volume, nor the status.
    assert await db.get_job(str(w.job_id)) == before
    await assert_held_for_its_volume(db, w)
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )

    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    restore = (await context_of(db, w))["workspace_restore"]
    assert (restore["held"], restore["volume_loss_accepted"]) == (False, w.claim)
    delivered = await runs_again(db, w, service, monkeypatch, lane)
    assert_awake(delivered, w, source="git")
    assert len(w.new_claims) == 1 and extract.calls == []


@pytest.mark.asyncio
async def test_a_second_try_on_the_new_claim_is_still_told_as_git(
    db, monkeypatch, tmp_path
):
    """The new Pod of a job that goes on from Git is lost before the wake
    ends; the next one finds the new claim there and takes it."""
    w = await volume_job(db, monkeypatch)
    terminates_when_deleted(w)
    lose_the_claim(w, "gone")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    await wake(db, w, service, inline=True)
    await person_resumes(db, tmp_path, monkeypatch, w)
    lost = service._attest_claimed_workspace_restore_target

    async def its_pod_failed(*args, **kwargs):
        stop_every_container(w.cluster.resources["pod"], exit_code=1)
        return await lost(*args, **kwargs)

    service._attest_claimed_workspace_restore_target = its_pod_failed
    await wake(db, w, service, inline=True)
    context = await context_of(db, w)
    assert context["workspace_container"]["status"] == "suspended"
    assert context["workspace_restore"]["volume_loss_accepted"] == w.claim
    [new_claim] = w.new_claims

    service._attest_claimed_workspace_restore_target = lost
    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    assert_awake(await context_of(db, w), w, source="git")
    assert w.new_claims == [new_claim] and extract.calls == []


@pytest.mark.asyncio
@VOLUME_LANES
async def test_resume_wakes_a_job_whose_claim_is_back(
    db, monkeypatch, tmp_path, no_dispatcher_error, lane
):
    w = await volume_job(db, monkeypatch, lane=lane)
    claim = w.cluster.resources["pvc"]
    lose_the_claim(w, "gone")
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)
    await wake(db, w, service, inline=True)
    await assert_held_for_its_volume(db, w)
    w.cluster.resources["pvc"] = claim

    assert await person_resumes(db, tmp_path, monkeypatch, w) == RETRYING
    restore = (await context_of(db, w))["workspace_restore"]
    assert restore["held"] is False and "volume_loss_accepted" not in restore

    delivered = await runs_again(db, w, service, monkeypatch, lane)
    assert_awake(delivered, w, source="volume")
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    assert w.new_claims == [] and extract.calls == []


@pytest.mark.asyncio
@pytest.mark.parametrize("why", ["api_does_not_answer", "no_provisioner"])
async def test_resume_that_cannot_check_the_volume_changes_nothing(
    db, monkeypatch, tmp_path, why
):
    w = await volume_job(db, monkeypatch)
    lose_the_claim(w, "gone")
    await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    before = await job_row(db, w.job_id)
    if why == "api_does_not_answer":
        w.provisioner._core_api.read_namespaced_persistent_volume_claim.side_effect = (
            ApiException(status=500, reason="etcd leader changed")
        )

    with pytest.raises(HTTPException) as refused:
        await person_resumes(
            db, tmp_path, monkeypatch, w, provisioner=why != "no_provisioner"
        )

    assert (refused.value.status_code, refused.value.detail) == (
        503,
        "The storage of this job could not be checked. Try again.",
    )
    after = await job_row(db, w.job_id)
    assert after["status"] == before["status"]
    assert after["context"] == before["context"]


@pytest.mark.asyncio
@VOLUME_LANES
async def test_a_reply_to_a_job_held_for_its_volume_leaves_it_held(
    db, monkeypatch, tmp_path, lane
):
    """The person's Resume after it needs no second text, and keeps the first."""
    w = await volume_job(db, monkeypatch, lane=lane)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)

    assert await reply_to(db, tmp_path, w.job_id, REPLY) == "immediate_interrupt"

    row = await job_row(db, w.job_id)
    assert row["status"] == "paused" and row["context"]["queued_feedback"] == REPLY
    assert "volume_loss_accepted" not in row["context"]["workspace_restore"]
    assert await wake(db, w, service, inline=True) == WakeResult(
        WakeState.HELD, VOLUME_MISSING
    )
    await assert_held_for_its_volume(db, w)

    assert await person_resumes(db, tmp_path, monkeypatch, w) == GOES_ON_FROM_GIT
    row = await job_row(db, w.job_id)
    assert row["status"] == "paused" and row["context"]["queued_feedback"] == REPLY


async def cancelled_and_deleted(db, w, monkeypatch, *, commands_on=False):
    """The person cancels the job, the clean-up sweep runs, the person
    deletes it: 200 and 200, and nothing of it is left in the cluster."""
    terminates_when_deleted(w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    snapshots = SimpleNamespace(
        is_available=True,
        delete_snapshot=AsyncMock(return_value=True),
        delete_blob=AsyncMock(),
    )
    controls = await job_controls_for(db, w, snapshots, commands_on=commands_on)
    captures = list(w.snapshots.captures)

    assert await controls.cancel(
        str(w.job_id), job=await db.get_job(str(w.job_id))
    ) == {"status": "cancelled"}
    await w.provisioner.reconcile_pending_workspace_creation_reservations()
    await w.provisioner.reconcile_pending_workspace_cleanup_intents()
    result = await controls.delete(
        str(w.job_id),
        caller={"id": str(uuid4()), "is_admin": True},
        job=await db.get_job(str(w.job_id)),
    )

    assert result["status"] == "deleted"
    assert await db.get_job(str(w.job_id)) is None
    assert "pod" not in w.cluster.resources and w.new_claims == []
    assert w.snapshots.captures == captures


@pytest.mark.asyncio
@VOLUME_LANES
@pytest.mark.parametrize(
    ("how", "commands_on"),
    [("gone", False), ("gone", True), ("replaced", True), ("deleting", False)],
)
async def test_cancel_and_delete_of_a_job_held_for_its_volume(
    db, monkeypatch, lane, how, commands_on
):
    w = await volume_job(db, monkeypatch, lane=lane)
    lose_the_claim(w, how)
    await wake(db, w, suspension_for(db, w, FakeExtract(db)), inline=True)
    await assert_held_for_its_volume(
        db, w, reason=VOLUME_REPLACED if how == "replaced" else VOLUME_MISSING
    )
    if how == "deleting":  # no Pod uses it: the cluster finishes its delete
        del w.cluster.resources["pvc"]

    await cancelled_and_deleted(db, w, monkeypatch, commands_on=commands_on)


@pytest.mark.asyncio
async def test_an_accepted_loss_ends_with_the_workspace_it_was_accepted_for(
    db, monkeypatch, tmp_path, no_dispatcher_error
):
    """Cancelled before it went on from Git, and resumed: the job gets a new
    workspace, whose own volume is not told as rebuilt from Git later."""
    w = await volume_job(db, monkeypatch)
    terminates_when_deleted(w)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    await db.execute("UPDATE jobs SET repo_name=NULL WHERE id=$1", w.job_id)
    lose_the_claim(w, "gone")
    service = suspension_for(db, w, FakeExtract(db))
    await wake(db, w, service, inline=True)
    await person_resumes(db, tmp_path, monkeypatch, w)
    controls = await job_controls_for(db, w, SimpleNamespace(is_available=False))
    await controls.cancel(str(w.job_id), job=await db.get_job(str(w.job_id)))
    await w.provisioner.reconcile_pending_workspace_cleanup_intents()
    restore = (await context_of(db, w))["workspace_restore"]
    assert restore["volume_loss_accepted"] == w.claim

    await resume_for_a_new_workspace(db, tmp_path, w)
    await one_dispatcher_pass(db, w, service, monkeypatch)

    context = await context_of(db, w)
    assert len(w.new_claims) == 1
    assert (
        context["workspace_container"]["_runtime_incarnation"]
        == (w.restore.created[-1])
    )
    assert "volume_loss_accepted" not in context["workspace_restore"]


# --- A job whose own release put it to sleep on its volume -----------------


async def running_volume_job(db, monkeypatch, *, lane="pinned"):
    """A waiting job on a live Pod whose files are on the claim ``w.claim``."""
    w = await waiting_pod_job(db, volume=True, lane=lane)
    w.cluster.resources["pvc"] = a_claim(w, w.claim)
    return w


@pytest.mark.asyncio
@VOLUME_LANES
async def test_a_job_released_on_its_volume_wakes_on_the_claim_of_its_record(
    db, monkeypatch, lane
):
    """Twice: the second release finds the claim in the wake's own creation."""
    w = await running_volume_job(db, monkeypatch, lane=lane)
    extract, asleep_on = FakeExtract(db), []
    for turn in range(2):
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
            "released", "ok"
        )
        context = await context_of(db, w)
        assert context["idle_release"]["phase"] == "released"
        asleep_on.append(context["idle_release"]["pvc_uid"])
        assert "pod" not in w.cluster.resources
        # What the wake looks for is what the release recorded.
        looked_for = await db.get_job_workspace_claim(
            str(w.job_id),
            runtime_incarnation=context["workspace_container"]["_runtime_incarnation"],
        )
        assert looked_for == w.claim
        # The switch decides who falls asleep, never who wakes.
        monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
        if turn == 0:
            w.restore = restorable(w, monkeypatch)
            terminates_when_deleted(w)
            volumes_on(w, monkeypatch)
        service = suspension_for(db, w, extract)

        assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

        assert_awake(await context_of(db, w), w, source="volume")
        assert "idle_release" not in await context_of(db, w)
        assert await wake(db, w, service) == WakeResult(WakeState.READY)
        monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
        assert await reconcile(db, w.job_id) == "entered"
        await asyncio.sleep(ELAPSED)
    assert asleep_on == [w.claim, w.claim]
    assert w.cluster.resources["pvc"].metadata.uid == w.claim
    # One volume for all of it, and no archive was made or unpacked.
    assert w.new_claims == [] and extract.calls == []
    assert w.snapshots.captures == [] and w.snapshots.verifies == []


@pytest.mark.asyncio
@pytest.mark.parametrize("old_archive", [False, True], ids=["none", "an-old-archive"])
async def test_a_wake_finishes_a_volume_release_whose_last_write_is_missing(
    db, monkeypatch, old_archive
):
    w = await running_volume_job(db, monkeypatch)
    if old_archive:
        # From before the job had a volume. It is never unpacked over it.
        await db.merge_snapshot_context(
            str(w.job_id), {"status": "available", "checksum_sha256": "a" * 64}
        )
    real_finish = release_module.finish_idle_release

    async def lost(pool, **kwargs):
        raise ConnectionError("orchestrator died before the last write")

    monkeypatch.setattr(release_module, "finish_idle_release", lost)
    assert await w.service.release_job(str(w.job_id)) == ReleaseOutcome(
        "skipped", "settle_pending"
    )
    monkeypatch.setattr(release_module, "finish_idle_release", real_finish)
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    before = await context_of(db, w)
    assert before["idle_release"]["phase"] == "settling"
    assert before["workspace_container"]["status"] == "suspended"
    w.restore = restorable(w, monkeypatch)
    volumes_on(w, monkeypatch)
    extract = FakeExtract(db)

    assert await wake(db, w, suspension_for(db, w, extract), inline=True) == WakeResult(
        WakeState.WAKING
    )

    context = await context_of(db, w)
    assert_awake(context, w, source="volume")
    assert "idle_release" not in context
    last = context["last_idle_release"]
    assert (last["outcome"], last["reason"]) == ("released", "ok")
    assert last["release_id"] == before["idle_release"]["release_id"]
    assert w.new_claims == [] and extract.calls == []
