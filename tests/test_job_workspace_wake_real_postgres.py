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
import threading
from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
from kubernetes.client.exceptions import ApiException

from orchestrator.services import container_idle_release as release_module
from orchestrator.services import container_provisioner as provisioner_module
from orchestrator.services.container_idle_release import ReleaseOutcome
from orchestrator.services.job_workspace_wake import (
    WakeDependencies,
    WakeResult,
    WakeState,
    wake_job_workspace,
)
from orchestrator.services.workspace_suspension import WorkspaceSuspensionService
from tests.test_container_idle_release_real_postgres import (
    HOST_KEY,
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
from tests.test_container_idle_wait_real_postgres import job_row
from tests.test_container_provisioner import _pod_from_manifest
from tests.test_sandbox_workspace_provisioner import stub_plan_inputs

db = _db_fixture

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


@pytest.mark.asyncio
@pytest.mark.parametrize("archive", ["the_released_one", "replaced"])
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
    extract = FakeExtract(db)
    service = suspension_for(db, w, extract)

    assert await wake(db, w, service, inline=True) == WakeResult(WakeState.WAKING)

    context = await context_of(db, w)
    assert_restored(context, w)
    [call] = extract.calls
    # No "kept" notice was armed before the restore.
    assert call["workspace_restore"] is None
    if archive == "the_released_one":
        assert context["last_idle_release"]["outcome"] == "released"
        assert context["last_idle_release"]["release_id"] == lost[0]
        # The finished record was this restore's; its success removed it.
        assert "idle_release" not in context
        assert call["expected_checksum_sha256"] == checksum
    else:
        assert context["idle_release"]["phase"] == "settling"
        assert "last_idle_release" not in context
        assert call["expected_checksum_sha256"] is None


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
