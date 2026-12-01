"""The lifecycle tick's idle hook against a real database.

``WorkspaceInstanceManager.reconcile_idle_waits`` reconciles the listed job
workspaces (switch on, no volume) and every job that holds a container idle
episode, each in its own transaction.
"""

import asyncio
import logging
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from orchestrator.services.lifecycle import Instance, WorkspaceInstanceManager
from shared.workspace_idle_policy import RuntimeIdentity
from shared.workspace_idle_store import apply_idle_transition_on_conn
from tests.test_container_idle_wait_real_postgres import (
    db as _db_fixture,
    job_row,
    postgres_db_fixture,  # noqa: F401
    pg_dsn,  # noqa: F401
    _schema_applied,  # noqa: F401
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
async def test_a_workspace_with_a_volume_gets_no_episode(db):
    job_id = await waiting_job(db, "pending_review")
    before = await stamp(db, job_id)

    hook = manager(db)
    assert await hook.reconcile_idle_waits([listed(job_id, volume=True)]) == NOTHING
    assert await stamp(db, job_id) == before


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
