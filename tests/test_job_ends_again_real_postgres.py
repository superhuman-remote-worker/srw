"""A job that ended, was resumed and ends again, without completion commands.

Every end releases the workspace it finds: snapshot, then deletion, or kept
when the files could not be saved. Real PostgreSQL, admission and teardown;
Kubernetes and the snapshot store are the fakes of the other job-end suites.
"""

from __future__ import annotations

import json
from uuid import uuid4

import pytest

from orchestrator.database.unsaved_workspace import UNSAVED_WORKSPACE_KEY
from orchestrator.schemas.job_controls import JobResumeRequest
from orchestrator.services.completion_effects import run_completion_workspace_teardown
from orchestrator.services.completion_teardown_replay import (
    legacy_completion_cleanup_identity,
)
from orchestrator.services.unsaved_workspace import (
    KEPT_ACTION,
    retry_unsaved_workspaces,
)
from tests.test_container_idle_release_real_postgres import (
    HOST_KEY,
    POD_IP,
    live_pod_cluster,
    set_workspace,
)
from tests.test_job_end_snapshot_hold_real_postgres import end_job
from tests.test_job_resume_during_workspace_creation_real_postgres import _ops
from tests.test_non_pinned_workspace_lifecycle_real_postgres import (
    _create_settled_authoritative_runtime,
)
from tests.test_unsaved_workspace_completion_command_real_postgres import (
    Store,
    _schema_applied,  # noqa: F401
    admissions,
    effects,
    is_saved_and_gone,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
)
from tests.test_unsaved_workspace_real_postgres import (
    context_of,
    db as _db_fixture,
    ended_job,
    is_there,
    make_due,
    resume,
    view_of,
)

db = _db_fixture

RELEASED = ["k8s workspace released"]


async def failed_job(db, monkeypatch):
    """A job that has just failed on its first Pod, with a store that works."""
    w = await ended_job(db, monkeypatch, end="failed", snapshots=Store(db))
    w.snapshots.comes_back()
    return w


async def the_end(db, w):
    """What the job's end does with its workspace."""
    return await run_completion_workspace_teardown(
        str(w.job_id), None, dependencies=effects(db, w)
    )


async def fails_again_on_a_new_pod(db, w, monkeypatch, tmp_path):
    """Resume, the next Pod, and the job's next end."""
    ops = _ops(tmp_path, db, w.provisioner)
    assert (await resume(ops, db, w, JobResumeRequest()))["status"] == "queued"
    _, runtime, creation, state = await _create_settled_authoritative_runtime(
        db,
        owner_kind="job",
        scope="workspace_container",
        settle=False,
        owner_id=w.job_id,
    )
    state["_workspace_binding"] = {
        "kind": "remote",
        "generation": str(uuid4()),
        "backing_id": "k8s-emptydir:agent-workspaces:next-pod",
        "ssh_host_key_fingerprint": HOST_KEY,
    }
    await db.execute(
        "UPDATE jobs SET context=$2::jsonb WHERE id=$1", w.job_id, json.dumps(state)
    )
    assert await db.settle_managed_repository_workspace_creation_reservation(
        str(w.job_id),
        owner_kind="job",
        scope="workspace_container",
        reservation_generation=creation["reservation_generation"],
        claimant="authority-envelope-creator",
        claim_token=creation["claim_token"],
        runtime_incarnation=runtime,
    )
    await set_workspace(db, w.job_id, pod_name=w.owner.pod_name, pod_ip=POD_IP)
    assert runtime != w.runtime
    w.runtime = runtime
    w.provisioner, w.cluster = live_pod_cluster(db, w.owner, runtime)
    monkeypatch.setattr(w.provisioner, "_snapshot_service", w.snapshots)
    w.snapshots.captures.clear()
    w.intent = await end_job(db, w, "failed")


@pytest.mark.asyncio
async def test_the_second_end_saves_and_deletes_the_second_pod(
    db, monkeypatch, tmp_path
):
    w = await failed_job(db, monkeypatch)
    assert (await the_end(db, w))["actions"] == RELEASED
    await fails_again_on_a_new_pod(db, w, monkeypatch, tmp_path)

    second = await the_end(db, w)

    assert (second["actions"], second["teardown_disposition"]) == (
        RELEASED,
        "completed",
    )
    assert len(w.snapshots.captures) == 1
    await is_saved_and_gone(db, w)


@pytest.mark.asyncio
async def test_the_second_end_keeps_what_it_cannot_save(db, monkeypatch, tmp_path):
    w = await failed_job(db, monkeypatch)
    assert (await the_end(db, w))["actions"] == RELEASED
    await fails_again_on_a_new_pod(db, w, monkeypatch, tmp_path)
    w.snapshots.is_available = False

    second = await the_end(db, w)

    assert (second["actions"], second["teardown_disposition"]) == (
        [KEPT_ACTION],
        "kept",
    )
    assert is_there(w)
    assert (await view_of(db, w))["next_retry_at"] is not None
    assert (await context_of(db, w))[UNSAVED_WORKSPACE_KEY][
        "runtime_incarnation"
    ] == w.runtime

    w.snapshots.comes_back()
    await make_due(db, w)
    assert await retry_unsaved_workspaces(w.provisioner, db) == 1
    await is_saved_and_gone(db, w)


@pytest.mark.asyncio
async def test_the_same_end_asked_again_deletes_nothing_more(db, monkeypatch):
    w = await failed_job(db, monkeypatch)
    assert (await the_end(db, w))["actions"] == RELEASED
    deletes, captures = w.cluster.delete_attempts, len(w.snapshots.captures)

    again = await the_end(db, w)

    assert (again["actions"], again["teardown_disposition"]) == ([], "completed")
    assert (w.cluster.delete_attempts, len(w.snapshots.captures)) == (deletes, captures)
    assert await admissions(db, w) == ["completed"]


async def admission_from_before(db, w, outcome):
    """The admission an earlier version wrote for this job."""
    request_id, digest = legacy_completion_cleanup_identity(w.job_id)
    await db.execute(
        "INSERT INTO vm_workspace_cleanup_admissions (id, owner_kind, owner_id, "
        "source, request_id, intent_digest, completed_at, outcome) VALUES "
        "($1, 'job', $2, 'completion_workspace_teardown', $3, $4, "
        "CASE WHEN $5::text IS NULL THEN NULL ELSE now() END, $5::text)",
        uuid4(),
        w.job_id,
        request_id,
        digest,
        outcome,
    )


@pytest.mark.asyncio
@pytest.mark.parametrize("outcome", [None, "completed"], ids=["open", "completed"])
async def test_an_admission_from_before_the_update_does_not_stop_a_later_end(
    db, monkeypatch, outcome
):
    w = await failed_job(db, monkeypatch)
    await admission_from_before(db, w, outcome)

    assert (await the_end(db, w))["actions"] == RELEASED

    assert len(w.snapshots.captures) == 1
    await is_saved_and_gone(db, w)
    # The open one is taken over and closed; there is no second one.
    assert await admissions(db, w) == ["completed"]
