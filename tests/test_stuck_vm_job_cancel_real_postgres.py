"""A person cancels an ended Job whose clean-up an older version left open.

Its child Jobs stop with the next pass, also while its own clean-up waits. Its VM
goes like that of any cancelled Job, unless it is not proven that nothing was done
under the old claim. The database, Cancel, the pass once a minute, the reaper and
Delete are the real ones.
"""

# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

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
    Clock,
    _admissions,
    _children,
    _parent,
    _stuck,
)
from tests.test_job_end_saves_first_real_postgres import _open_admissions, _unchecked
from tests.test_uncharged_vm_job_cancel_real_postgres import SAVED, _job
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
    await job.agent_is("ready", None)
    return job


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
    assert await job.cancel() == "cancelled"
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
    assert await job.cancel() == "cancelled"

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
    assert await job.cancel() == "cancelled"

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

    assert await job.cancel() == "cancelled"

    assert await job.controls().cascade_cancel_to_children(str(parent)) is True

    assert job.controller.vm_present
