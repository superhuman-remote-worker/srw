"""A person cancels an ended Job whose clean-up an older version left open.

Its child Jobs stop with the next pass, also while its own clean-up waits. Its VM
goes like that of any cancelled Job, unless it is not proven that nothing was done
under the old claim. The database, Cancel, the pass once a minute, the reaper and
Delete are the real ones.
"""

# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

from unittest.mock import AsyncMock

import pytest

from orchestrator.services import job_mutation_controls
from tests.test_container_completion_checkpoint_prune_real_postgres import (
    checkpoint_row_counts,
    prepare_checkpoint_rows,
)
from tests.test_ended_vm_job_release_real_postgres import (
    BROAD,
    SHAPES,
    TOUCHED,
    UNDELIVERED,
    WHY,
    Clock,
    _admissions,
    _children,
    _parent,
    _stuck,
)
from tests.test_job_end_saves_first_real_postgres import _open_admissions, _unchecked
from tests.test_uncharged_vm_job_cancel_real_postgres import (
    SAVED,
    _its_claim_is_old,
    _job,
)
from tests.test_uncharged_vm_job_delete_real_postgres import (
    DELETED,
    LANES,
    _schema_applied,  # noqa: F401
    controller_settings,  # noqa: F401
    db,  # noqa: F401
    no_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    profiled_idle_image_policy,  # noqa: F401
)


async def _stuck_job(db, monkeypatch, tmp_path, shape, touched=None):
    """It failed, so a person can still cancel it."""
    job = await _job(db, monkeypatch, tmp_path, shape)
    await _stuck(job)
    await _unchecked(db, "UPDATE jobs SET status='failed' WHERE id=$1", job.owner)
    if touched:
        await _unchecked(db, TOUCHED[touched], job.owner)
    await _its_claim_is_old(job)
    await _its_agent_is_free(job)
    return job


async def _its_agent_is_free(job):
    """The next heartbeat of the agent that did the work of a pinned Job."""
    if "agent_id" in job.executor:
        await job.agent_is("ready", None)


async def _cancel(job):
    assert await job.cancel() == "cancelled"
    await _its_agent_is_free(job)


async def _statuses(db, parent):
    return await db.fetchval(
        "SELECT array_agg(DISTINCT status::text) FROM jobs WHERE parent_job_id=$1",
        parent,
    )


@pytest.mark.asyncio
@LANES
async def test_the_children_stop_while_the_clean_up_waits(
    db, monkeypatch, tmp_path, lane
):
    clock = Clock()
    monkeypatch.setattr(job_mutation_controls, "time", clock)
    job = await _stuck_job(db, monkeypatch, tmp_path, lane, "sent")
    owner = str(job.owner)
    controls = job.controls()
    for _ in range(7):
        await controls.reconcile_terminal_vm_cleanups()
        due = controls._stuck_vm_cleanups[owner][1]
        clock.now = due
    clock.now = due - 3500
    await _children(db, job.owner, workspace="{}")
    await controls.reconcile_terminal_vm_cleanups()
    assert set(await _statuses(db, owner)) == {"processing", "waiting_for_reply"}

    answer = await controls.cancel(owner, job=await job.row())
    assert answer == {"status": "cancelled", "cleanup_pending": True}
    await _its_agent_is_free(job)
    await controls.reconcile_terminal_vm_cleanups()

    assert await _statuses(db, owner) == ["cancelled"]
    # The rest waits on, and takes no place in the passes until it is due.
    tries, due = waits = controls._stuck_vm_cleanups[owner]
    assert due == clock.now + 3600
    clock.now = due - 1
    await controls.reconcile_terminal_vm_cleanups()
    assert controls._stuck_vm_cleanups[owner] == waits
    # Whatever works under it later is reached too, also below a child that ended.
    below = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,parent_job_id) "
        "SELECT 'below','processing','stateless',id FROM jobs "
        "WHERE parent_job_id=$1 LIMIT 1 RETURNING id",
        job.owner,
    )
    await controls.reconcile_terminal_vm_cleanups()
    assert (await db.get_job(str(below)))["status"] == "cancelled"
    tries, due = controls._stuck_vm_cleanups[owner]
    clock.now = due
    await controls.reconcile_terminal_vm_cleanups()
    assert controls._stuck_vm_cleanups[owner][0] == tries + 1
    assert (job.store.saves, job.controller.deletes) == ([], [])


@pytest.mark.asyncio
@pytest.mark.parametrize("stuck", [False, True])
async def test_a_cancel_after_an_undelivered_end_reaches_the_children(
    db, monkeypatch, tmp_path, stuck
):
    """Its row says ``cancelled`` already, so the Cancel leaves no trace on it."""
    job = await _job(db, monkeypatch, tmp_path, "pinned")
    await (_stuck(job) if stuck else job.end_without_teardown())
    await _unchecked(db, UNDELIVERED, job.owner)
    await _children(db, job.owner, workspace="{}")

    assert await job.cancel() == "cancelled"

    assert await _statuses(db, job.owner) == ["cancelled"]


@pytest.mark.asyncio
@pytest.mark.parametrize("shape", SHAPES)
async def test_the_vm_of_a_stuck_job_goes_after_a_cancel(
    db, monkeypatch, tmp_path, shape
):
    job = await _stuck_job(db, monkeypatch, tmp_path, shape)
    await prepare_checkpoint_rows(db, job.owner, checkpoint_count=2)
    await _cancel(job)
    assert await _admissions(db, job.owner) == [(BROAD, None)]

    await job.minutes()

    assert await job.how_it_ended() == SAVED
    if shape.startswith("stateless"):
        assert await checkpoint_row_counts(db, job.owner) == (0, 0, 0)


@pytest.mark.asyncio
@LANES
async def test_a_stuck_job_that_was_cancelled_can_be_deleted(
    db, monkeypatch, tmp_path, lane
):
    job = await _stuck_job(db, monkeypatch, tmp_path, lane)
    await _cancel(job)

    assert await job.delete() == DELETED

    await job.is_gone()
    assert job.store.saves == []


@pytest.mark.asyncio
@LANES
async def test_no_vm_goes_after_a_cancel_without_the_proof(
    db, monkeypatch, tmp_path, lane
):
    job = await _stuck_job(db, monkeypatch, tmp_path, lane, "sent")
    before = await _open_admissions(db, job.owner)
    await _cancel(job)

    await job.minutes()

    assert job.controller.vm_present and job.controller.deletes == []
    assert await _open_admissions(db, job.owner) == before


@pytest.mark.asyncio
@LANES
async def test_a_stuck_child_does_not_hold_a_cancelled_parent(
    db, monkeypatch, tmp_path, lane
):
    """It does not run any more. Its VM has a clean-up of its own."""
    job = await _stuck_job(db, monkeypatch, tmp_path, lane, "sent")
    parent = await _parent(db)
    await _unchecked(
        db, "UPDATE jobs SET parent_job_id=$2 WHERE id=$1", job.owner, parent
    )

    await _cancel(job)

    assert await job.controls().cascade_cancel_to_children(str(parent)) is True

    assert job.controller.vm_present


GONE = (
    "UPDATE jobs SET context=jsonb_set(context,'{vm,status}','\"deleted\"') WHERE id=$1"
)


@pytest.mark.asyncio
@pytest.mark.parametrize("what", ["disk_kept_by_name", "gone"])
async def test_a_cancelled_job_without_a_vm_to_save_is_said_once(
    db, monkeypatch, tmp_path, caplog, what
):
    """The old claim refuses the prune of its checkpoints then, on the shared pool."""
    clock = Clock()
    monkeypatch.setattr(job_mutation_controls, "time", clock)
    job = await _stuck_job(db, monkeypatch, tmp_path, "stateless")
    owner = str(job.owner)
    await _unchecked(db, GONE if what == "gone" else TOUCHED[what], job.owner)
    job.controller._storage_context = AsyncMock(return_value={})
    await prepare_checkpoint_rows(db, job.owner, checkpoint_count=2)
    kept = await checkpoint_row_counts(db, job.owner)
    controls = job.controls()

    answer = await controls.cancel(owner, job=await job.row())
    assert answer == {"status": "cancelled", "cleanup_pending": True}

    caplog.set_level("INFO")
    for level in ("WARNING", "INFO"):
        caplog.clear()
        await controls.reconcile_terminal_vm_cleanups()
        assert not any(record.exc_info for record in caplog.records)
        [record] = [r for r in caplog.records if "is not released" in r.getMessage()]
        assert record.levelname == level and owner in record.getMessage()
        assert WHY["suspended" if what == "gone" else what] in record.getMessage()
        due = controls._stuck_vm_cleanups[owner][1]
        clock.now = due - 1
        assert await controls.reconcile_terminal_vm_cleanups() == 0
        assert controls._stuck_vm_cleanups[owner][1] == due
        clock.now = due
    assert await checkpoint_row_counts(db, job.owner) == kept
    assert await _open_admissions(db, job.owner) == [(BROAD, None)]
    assert (job.store.saves, job.controller.deletes) == ([], [])

    if what == "gone":
        # What the message asks for.
        await db.execute(
            "UPDATE vm_workspace_cleanup_admissions SET completed_at=now(),"
            "outcome='completed' WHERE owner_id=$1",
            job.owner,
        )
        assert await controls.reconcile_terminal_vm_cleanups() == 1
        assert await checkpoint_row_counts(db, job.owner) == (0, 0, 0)
        assert await db.stateless_cancel_cleanup_pending(owner) is False


@pytest.mark.asyncio
async def test_a_job_comes_back_only_for_children_that_the_cancel_reaches(
    db, monkeypatch, tmp_path
):
    job = await _stuck_job(db, monkeypatch, tmp_path, "stateless", "sent")
    owner = str(job.owner)
    await job.controls().cancel(owner, job=await job.row())
    reached = []
    parent = job.owner

    for _ in range(23):
        await db.execute("UPDATE jobs SET status='completed' WHERE id<>$1", job.owner)
        parent = await db.fetchval(
            "INSERT INTO jobs(description,status,execution_lane,parent_job_id) "
            "VALUES('below','processing','stateless',$1) RETURNING id",
            parent,
        )
        nominated = await db.list_terminal_vm_cleanup_jobs(without=[owner])
        found = await db.get_descendant_jobs(owner)
        assert [row["id"] for row in nominated] == [owner] * len(found)
        reached.append(len(found))

    assert reached == [1] * 21 + [0] * 2
