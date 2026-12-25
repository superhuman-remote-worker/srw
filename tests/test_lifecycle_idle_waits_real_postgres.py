"""The lifecycle tick's idle hook against a real database.

``WorkspaceInstanceManager.reconcile_idle_waits`` reconciles the listed job
workspaces (switch on) and every job that holds a container idle episode, each
in its own transaction. The reaper's shared-child guard
(``_live_shared_child_exists``) runs its query here too.
"""

import asyncio
import json
import logging
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from orchestrator.services.lifecycle import (
    Instance,
    VMInstanceManager,
    WorkspaceInstanceManager,
)
from shared.workspace_idle_policy import RuntimeIdentity
from shared.workspace_idle_store import apply_idle_transition_on_conn
from tests.test_container_idle_wait_real_postgres import (
    db as _db_fixture,
    job_row,
    postgres_db_fixture,  # noqa: F401
    pg_dsn,  # noqa: F401
    _schema_applied,  # noqa: F401
    set_status,
    waiting_job,
    write_past_the_guards,
)

db = _db_fixture

NOTHING = {"entered": 0, "rebound": 0, "exited": 0}


@pytest.fixture(autouse=True)
def switch_on(monkeypatch):
    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")


def listed(job_id, *, volume=False):
    """The instance ``list_instances`` makes of a job's workspace Pod."""
    return Instance(
        kind="workspace",
        id=f"workspace-{str(job_id)[:12]}",
        bound_to=str(job_id),
        metadata={
            "labels": {"srw/job-id": str(job_id)},
            "volume_ephemeral": not volume,
        },
    )


def manager(db):
    return WorkspaceInstanceManager(MagicMock(), None, None, db)


async def stamp(db, job_id):
    """What the idle hook may change on a job row."""
    row = await job_row(db, job_id)
    return (
        row["workspace_idle_revision"],
        row["workspace_idle_episode"],
        row["updated_at"],
    )


@pytest.mark.asyncio
async def test_a_listed_waiting_job_enters_once(db):
    job_id = await waiting_job(db, "pending_review")
    hook = manager(db)

    assert await hook.reconcile_idle_waits([listed(job_id)]) == {
        **NOTHING,
        "entered": 1,
    }
    entered = await stamp(db, job_id)
    assert entered[0] == 1
    assert entered[1]["runtime_identity"]["backend"] == "kubernetes"

    await asyncio.sleep(0.01)
    assert await hook.reconcile_idle_waits([listed(job_id)]) == NOTHING
    assert await stamp(db, job_id) == entered


@pytest.mark.asyncio
async def test_an_unlisted_job_whose_pod_is_gone_leaves_its_wait(db):
    job_id = await waiting_job(db, "pending_review")
    hook = manager(db)
    assert (await hook.reconcile_idle_waits([listed(job_id)]))["entered"] == 1

    # The Pod is gone: the workspace record is no longer ready and the Pod is
    # no longer listed.
    await write_past_the_guards(
        db,
        "UPDATE jobs SET context=jsonb_set(context,"
        "'{workspace_container,status}','\"suspended\"') WHERE id=$1",
        job_id,
    )
    assert await hook.reconcile_idle_waits([]) == {**NOTHING, "exited": 1}
    row = await job_row(db, job_id)
    assert row["status"] == "pending_review"
    assert row["workspace_idle_revision"] == 2
    assert row["workspace_idle_episode"] is None


@pytest.mark.asyncio
async def test_switch_off_ends_every_container_episode(db, monkeypatch):
    job_id = await waiting_job(db, "pending_review")
    hook = manager(db)
    assert (await hook.reconcile_idle_waits([listed(job_id)]))["entered"] == 1
    vm_job = await waiting_job(db, "pending_review")
    async with db.acquire() as conn, conn.transaction():
        await apply_idle_transition_on_conn(
            conn,
            runtime=RuntimeIdentity(
                "job", str(vm_job), "vm", str(uuid4()), str(uuid4())
            ),
            event="enter",
            expected_revision=0,
            expected_episode_id=None,
            wait_kind="human_review",
            wait_key=str(uuid4()),
        )
    vm_before = await stamp(db, vm_job)

    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    assert await hook.reconcile_idle_waits([]) == {**NOTHING, "exited": 1}
    row = await job_row(db, job_id)
    assert row["workspace_idle_revision"] == 2
    assert row["workspace_idle_episode"] is None
    assert await stamp(db, vm_job) == vm_before


@pytest.mark.asyncio
async def test_switch_off_without_an_episode_changes_no_row(db, monkeypatch):
    monkeypatch.delenv("CONTAINER_IDLE_RELEASE_ENABLED")
    jobs = [await waiting_job(db, "pending_review") for _ in range(2)]
    before = [await stamp(db, job_id) for job_id in jobs]
    await asyncio.sleep(0.01)

    assert await manager(db).reconcile_idle_waits([listed(jobs[0])]) == NOTHING
    assert [await stamp(db, job_id) for job_id in jobs] == before


@pytest.mark.asyncio
async def test_a_workspace_with_a_volume_enters_only_with_the_switch_on(
    db, monkeypatch
):
    job_id = await waiting_job(db, "pending_review")
    before = await stamp(db, job_id)
    hook = manager(db)

    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "false")
    assert await hook.reconcile_idle_waits([listed(job_id, volume=True)]) == NOTHING
    assert await stamp(db, job_id) == before

    monkeypatch.setenv("CONTAINER_IDLE_RELEASE_ENABLED", "true")
    assert await hook.reconcile_idle_waits([listed(job_id, volume=True)]) == {
        **NOTHING,
        "entered": 1,
    }
    assert (await stamp(db, job_id))[1]["wait_kind"] == "human_review"


@pytest.mark.asyncio
async def test_a_locked_job_is_left_for_the_next_tick(db, caplog):
    locked = await waiting_job(db, "pending_review")
    free = await waiting_job(db, "pending_review")
    caplog.set_level(
        logging.INFO, logger="orchestrator.services.lifecycle.workspace_manager"
    )

    async with db.acquire() as other, other.transaction():
        await other.execute("SELECT 1 FROM jobs WHERE id=$1 FOR UPDATE", locked)
        # The hook gives up on the row after its 2 s lock timeout; the outer
        # bound only keeps a regression from hanging the suite.
        counts = await asyncio.wait_for(
            manager(db).reconcile_idle_waits([listed(locked), listed(free)]),
            timeout=15,
        )

    assert counts == {**NOTHING, "entered": 1}
    assert (await job_row(db, locked))["workspace_idle_episode"] is None
    assert (await job_row(db, free))["workspace_idle_episode"] is not None
    records = [
        record
        for record in caplog.records
        if record.name == "orchestrator.services.lifecycle.workspace_manager"
    ]
    assert [(record.levelno, record.exc_info) for record in records] == [
        (logging.INFO, None)
    ]
    assert str(locked) in records[0].getMessage()


@pytest.mark.asyncio
async def test_the_holder_query_uses_the_partial_index(db):
    from orchestrator.services.lifecycle.workspace_manager import (
        _CONTAINER_EPISODE_HOLDERS,
    )

    name = "jobs_workspace_idle_episode_holders_idx"
    async with db.acquire() as conn:
        row = await conn.fetchrow(
            "SELECT i.indexdef, x.indisvalid FROM pg_indexes i "
            "JOIN pg_class c ON c.relname = i.indexname "
            "JOIN pg_index x ON x.indexrelid = c.oid "
            "WHERE i.tablename = 'jobs' AND i.indexname = $1",
            name,
        )
        assert row is not None
        assert "WHERE (workspace_idle_episode IS NOT NULL)" in row["indexdef"]
        assert row["indisvalid"] is True
        async with conn.transaction():
            await conn.execute("SET LOCAL enable_seqscan = off")
            plan = "\n".join(
                r[0] for r in await conn.fetch("EXPLAIN " + _CONTAINER_EPISODE_HOLDERS)
            )
    assert name in plan, plan


# --- the reaper's shared-child guard ---------------------------------------

#: What a scholar or a critic carries: the flag, and no workspace record of
#: its own. It rides its parent's Pod.
INHERITS = {"inherits_parent_workspace": True}
POD_NAME = "workspace-parent"


async def insert_job(db, *, parent_id=None, context=None, status="paused"):
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs(id,description,status,parent_job_id,context) "
        "VALUES($1,'job',$2,$3,$4::jsonb)",
        job_id,
        status,
        parent_id,
        json.dumps(context or {}),
    )
    return job_id


@pytest.mark.asyncio
@pytest.mark.parametrize("pod_name", [POD_NAME, None], ids=["pod-name", "no-pod-name"])
async def test_the_reaper_guard_sees_a_child_that_inherits_the_workspace(db, pod_name):
    parent = await insert_job(db, status="pending_review")
    child = await insert_job(db, parent_id=parent, context=INHERITS)
    guard = manager(db)._live_shared_child_exists

    assert await guard(str(parent), pod_name) is True

    # A finished child does not hold the Pod.
    for finished in ("completed", "failed", "cancelled"):
        await set_status(db, child, finished)
        assert await guard(str(parent), pod_name) is False


@pytest.mark.asyncio
async def test_the_reaper_guard_sees_a_live_talk(db):
    from tests.test_container_idle_release_store_real_postgres import (
        add_talk,
        end_talks,
    )

    job_id = await insert_job(db, status="pending_review")
    guard = manager(db)._live_talk_holds
    assert await guard(str(job_id)) is False

    await add_talk(db, job_id, "active", accepted=0)
    assert await guard(str(job_id)) is True
    await set_status(db, job_id, "cancelled")
    assert await guard(str(job_id)) is False

    await set_status(db, job_id, "pending_review")
    await end_talks(db, job_id)
    assert await guard(str(job_id)) is False
    # What cannot be read keeps the Pod.
    assert await guard("no-job-id") is True


@pytest.mark.asyncio
async def test_the_reaper_leaves_a_waiting_job_somebody_talks_to(db):
    from tests.test_container_idle_release_store_real_postgres import (
        add_talk,
        end_talks,
    )

    job_id = await insert_job(db, status="pending_review")
    pod = MagicMock()
    pod.metadata.name = POD_NAME
    pod.metadata.labels = {"srw/job-id": str(job_id)}
    pod.metadata.uid = str(uuid4())
    pod.status.phase = "Running"
    provisioner = MagicMock(_k8s_available=True)
    provisioner._core_api.list_namespaced_pod.return_value.items = [pod]
    containers = WorkspaceInstanceManager(provisioner, None, None, db)

    async def reapable():
        [inst] = await containers.list_instances()
        return await containers.is_reapable(inst)

    assert await reapable() is True
    await add_talk(db, job_id, "active", accepted=0)
    assert await reapable() is False
    await end_talks(db, job_id)
    assert await reapable() is True


@pytest.mark.asyncio
async def test_the_vm_reaper_leaves_a_waiting_job_somebody_talks_to(db):
    from tests.test_container_idle_release_store_real_postgres import (
        add_talk,
        end_talks,
    )

    job_id = await insert_job(
        db,
        status="pending_review",
        context={"vm": {"vm_name": "vm-of-a-call", "status": "ready"}},
    )
    vms = VMInstanceManager(None, None, None, db)

    async def reapable():
        [inst] = [vms._row_to_instance(row) for row in await vms._fetch_vm_rows()]
        return await vms.is_reapable(inst)

    assert await reapable() is True
    await add_talk(db, job_id, "active", accepted=0)
    assert await reapable() is False
    # The end of a job does not wait for the end of its talk.
    await set_status(db, job_id, "completed")
    assert await reapable() is True
    await set_status(db, job_id, "pending_review")
    await end_talks(db, job_id)
    assert await reapable() is True


@pytest.mark.asyncio
async def test_the_reaper_guard_ignores_a_child_of_another_job(db):
    parent = await insert_job(db, status="pending_review")
    other = await insert_job(db, status="waiting")
    await insert_job(db, parent_id=other, context=INHERITS)

    assert await manager(db)._live_shared_child_exists(str(parent), POD_NAME) is False


@pytest.mark.asyncio
async def test_the_reaper_guard_still_matches_a_child_by_its_pod_name(db):
    parent = await insert_job(db, status="pending_review")
    child = await insert_job(
        db,
        parent_id=parent,
        context={"workspace_container": {"pod_name": POD_NAME}},
    )
    guard = manager(db)._live_shared_child_exists

    assert await guard(str(parent), POD_NAME) is True
    assert await guard(str(parent), "workspace-another") is False
    await set_status(db, child, "completed")
    assert await guard(str(parent), POD_NAME) is False
