"""A job whose workspace ran out of time starting starts again by itself.

A batch run has no person who presses Resume: on 2026-12-06 five jobs waited
an hour in ``ssh_deadline`` attention with a healthy Pod, because a busy
orchestrator took longer than 30 seconds to attest it. The lifecycle tick now
does what Resume does, at most twice per start of the job, and then leaves the
job in attention for a person.
"""

from __future__ import annotations

import asyncio
from datetime import datetime, timezone
from types import SimpleNamespace

import pytest

from orchestrator.database.container_startup_stage import (
    ScheduledAt,
    StageBudgets,
    StartupAttention,
)
from orchestrator.database.workspace_start_retry import WORKSPACE_START_RETRY_KEY
from orchestrator.services.lifecycle import WorkspaceInstanceManager
from orchestrator.services.workspace_lifecycle import EnsureOutcome, ensure_workspace
from orchestrator.services.workspace_start_retry import retry_timed_out_job_starts
from tests import test_job_resume_during_workspace_creation_real_postgres as resume
from tests import test_workspace_pull_failure_real_postgres as fixtures
from tests.test_job_creation_continuation_real_postgres import _make_job_pod_ready

db = fixtures.db
pg_dsn = fixtures.pg_dsn
_schema_applied = fixtures._schema_applied


@pytest.fixture(autouse=True)
def _default_limit(monkeypatch):
    monkeypatch.delenv("WORKSPACE_START_RETRIES", raising=False)


def _pods_can_end(monkeypatch, cluster):
    """The kubelet stops a deleted Pod's container before the object goes."""

    delete_pod = cluster.delete_namespaced_pod

    def terminate_pod(**kwargs):
        delete_pod(**kwargs)
        if "pod" in cluster.objects:
            status = cluster.objects["pod"].status.container_statuses[0]
            status.ready = False
            status.started = False

    monkeypatch.setattr(cluster, "delete_namespaced_pod", terminate_pod)


async def _out_of_time(db, receipt, reason):
    if reason not in ("readiness_deadline", "pull_deadline"):
        await resume._drive_to_attention(db, receipt, reason)
        return
    observe = dict(
        owner_kind="job",
        owner_id=str(receipt["owner_id"]),
        reservation_id=str(receipt["id"]),
        claim_token=int(receipt["claim_token"]),
        pod_uid=str(receipt["pod_uid"]),
    )
    assert await db.observe_container_startup(
        **observe,
        observation=ScheduledAt(datetime.now(timezone.utc)),
        budgets=StageBudgets(
            ready_seconds=0.2,
            pull_seconds=0.2 if reason == "pull_deadline" else None,
            ssh_seconds=1,
        ),
        adopt_if_unmarked=True,
    )
    await asyncio.sleep(0.3)
    assert await db.observe_container_startup(
        **observe, observation=StartupAttention(reason)
    )


async def _record(db, job_id):
    return resume._context(await resume._job_row(db, job_id)).get(
        WORKSPACE_START_RETRY_KEY
    )


async def _view(db, job_id):
    views = await db.container_workspace_creation_views("job", [job_id])
    return views.get(job_id)


async def _dispatch(db, owner, provider):
    """What the dispatcher does for a job whose workspace is gone."""

    current = (await fixtures._workspace(db, owner.id)) or {}
    assert (
        await ensure_workspace(
            owner,
            provisioner=provider,
            suspension=SimpleNamespace(),
            current_status=current.get("status"),
        )
    ).outcome is EnsureOutcome.PENDING
    return await provider.get_current_workspace_creation_result(
        owner, operation_kind="create"
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "reason", ["ssh_deadline", "readiness_deadline", "pull_deadline"]
)
async def test_a_timed_out_start_is_retried_twice_and_then_waits_for_a_person(
    db, monkeypatch, tmp_path, reason
):
    (
        job_id,
        owner,
        cluster,
        provider,
        receipt,
    ) = await resume._created_with_creation_in_flight(db, monkeypatch)
    _pods_can_end(monkeypatch, cluster)
    pvc_uid = cluster.objects["pvc"].metadata.uid

    for attempt in (1, 2):
        await _out_of_time(db, receipt, reason)
        view = await _view(db, job_id)
        assert (view["automatic_retries"], view["automatic_retries_left"]) == (
            attempt - 1,
            3 - attempt,
        )
        old_pod = cluster.objects["pod"].metadata.uid

        assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 1

        assert "pod" not in cluster.objects
        record = await _record(db, job_id)
        assert record["count"] == attempt
        assert record["reservation_id"] == str(receipt["id"])
        assert record["reason_code"] == reason
        job = await resume._job_row(db, job_id)
        assert str(job["status"]) == "created"
        # Nothing is due until the dispatcher has started the new Pod.
        assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 0
        receipt = await _dispatch(db, owner, provider)
        assert cluster.objects["pod"].metadata.uid != old_pod
        assert cluster.objects["pvc"].metadata.uid == pvc_uid

    # The third start runs out of time too: it stays for a person, as before.
    await _out_of_time(db, receipt, reason)
    before = await resume._job_row(db, job_id)
    assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 0
    assert "pod" in cluster.objects
    assert resume._context(await resume._job_row(db, job_id)) == resume._context(before)
    view = await _view(db, job_id)
    assert (view["state"], view["reason_code"]) == ("attention", reason)
    assert (view["automatic_retries"], view["automatic_retries_left"]) == (2, 0)

    # A person's Resume is a new start with its own automatic retries.
    ops = resume._ops(tmp_path, db, provider)
    assert (await resume._resume(ops, db, job_id, None))["status"] == "queued"
    assert await _record(db, job_id) is None


@pytest.mark.asyncio
async def test_a_start_that_works_gives_the_next_one_its_retries_back(db, monkeypatch):
    (
        job_id,
        owner,
        cluster,
        provider,
        receipt,
    ) = await resume._created_with_creation_in_flight(db, monkeypatch)
    _pods_can_end(monkeypatch, cluster)
    await resume._drive_to_attention(db, receipt, "ssh_deadline")
    assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 1
    assert (await _record(db, job_id))["count"] == 1

    second = await _dispatch(db, owner, provider)
    pod = cluster.objects["pod"]
    _make_job_pod_ready(
        monkeypatch, provider, pod, second, ready_at=datetime.now(timezone.utc)
    )
    assert await provider.continue_job_workspace_creation(
        str(job_id), str(second["id"]), int(second["claim_token"]), pod.metadata.uid
    )

    assert (await fixtures._workspace(db, job_id))["status"] == "ready"
    assert await _record(db, job_id) is None


@pytest.mark.asyncio
async def test_two_replicas_count_and_retire_one_start_once(db, monkeypatch):
    (
        job_id,
        _owner,
        cluster,
        provider,
        receipt,
    ) = await resume._created_with_creation_in_flight(db, monkeypatch)
    _pods_can_end(monkeypatch, cluster)
    await resume._drive_to_attention(db, receipt, "ssh_deadline")

    await asyncio.gather(
        retry_timed_out_job_starts(store=db, provisioner=provider),
        retry_timed_out_job_starts(store=db, provisioner=provider),
    )

    assert (await _record(db, job_id))["count"] == 1
    assert "pod" not in cluster.objects
    assert await fixtures._open_authority(db, job_id) == {
        "reservations": 0,
        "intents": 0,
    }


@pytest.mark.asyncio
async def test_a_retry_cut_off_after_its_count_is_finished_without_a_second_count(
    db, monkeypatch
):
    """The orchestrator restarted between the count and the Pod's retirement."""

    (
        job_id,
        _owner,
        cluster,
        provider,
        receipt,
    ) = await resume._created_with_creation_in_flight(db, monkeypatch)
    _pods_can_end(monkeypatch, cluster)
    await resume._drive_to_attention(db, receipt, "ssh_deadline")
    refused = SimpleNamespace(prepare_workspace_cleanup_intent=_refuses_to_admit)
    assert await retry_timed_out_job_starts(store=db, provisioner=refused) == 0
    assert (await _record(db, job_id))["count"] == 1
    assert "pod" in cluster.objects
    # Decided, not made yet: the job does not claim to wait for a person.
    view = await _view(db, job_id)
    assert (view["automatic_retries"], view["automatic_retries_left"]) == (0, 2)

    assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 1
    assert (await _record(db, job_id))["count"] == 1
    assert "pod" not in cluster.objects


async def _refuses_to_admit(*_args, **_kwargs):
    return None


@pytest.mark.asyncio
async def test_a_paused_job_whose_new_pod_ran_out_of_time_is_retried_with_its_feedback(
    db, monkeypatch
):
    (
        job_id,
        _owner,
        cluster,
        provider,
        receipt,
    ) = await resume._paused_with_creation_in_flight(db, monkeypatch)
    _pods_can_end(monkeypatch, cluster)
    await resume._drive_to_attention(db, receipt, "ssh_deadline")

    assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 1

    job = await resume._job_row(db, job_id)
    assert str(job["status"]) == "paused"
    assert resume._context(job)["queued_feedback"] == resume.FIRST
    assert "pod" not in cluster.objects


@pytest.mark.asyncio
async def test_a_job_somebody_paused_is_left_alone(db, monkeypatch):
    (
        job_id,
        _owner,
        cluster,
        provider,
        receipt,
    ) = await resume._paused_with_creation_in_flight(db, monkeypatch)
    await resume._drive_to_attention(db, receipt, "ssh_deadline")
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET context=context || "
            '\'{"_operator_pause_hold": {"hold_id": "h"}}\'::jsonb WHERE id=$1',
            job_id,
        )

    assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 0

    assert "pod" in cluster.objects
    assert await _record(db, job_id) is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("reason", "limit"), [("invalid_image", None), ("ssh_deadline", "0")]
)
async def test_a_start_that_cannot_work_or_a_limit_of_zero_waits_for_a_person(
    db, monkeypatch, reason, limit
):
    (
        job_id,
        _owner,
        cluster,
        provider,
        receipt,
    ) = await resume._created_with_creation_in_flight(db, monkeypatch)
    if limit is not None:
        monkeypatch.setenv("WORKSPACE_START_RETRIES", limit)
    await resume._drive_to_attention(db, receipt, reason)

    assert await retry_timed_out_job_starts(store=db, provisioner=provider) == 0

    assert "pod" in cluster.objects
    assert await _record(db, job_id) is None
    assert (await _view(db, job_id))["automatic_retries_left"] == 0


@pytest.mark.asyncio
async def test_the_lifecycle_tick_starts_the_retry(db, monkeypatch):
    (
        job_id,
        _owner,
        cluster,
        provider,
        receipt,
    ) = await resume._created_with_creation_in_flight(db, monkeypatch)
    _pods_can_end(monkeypatch, cluster)
    await resume._drive_to_attention(db, receipt, "ssh_deadline")
    manager = WorkspaceInstanceManager(
        container_provisioner=provider,
        suspension_service=None,
        snapshot_service=None,
        db=db,
    )

    assert await manager.retry_timed_out_starts() == 1

    assert (await _record(db, job_id))["count"] == 1
    assert "pod" not in cluster.objects
