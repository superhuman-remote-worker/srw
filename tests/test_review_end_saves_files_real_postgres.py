"""A report that ends the review of a job saves the files of that job.

A critic works in the Pod of the job it judges, and its report ends that job:
with an approval at full autonomy, or without one if the job is of a loop. On
real PostgreSQL with the real completion route, job end and clean-up. Only the
Kubernetes API, SSH and the snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio

import pytest
from fastapi import HTTPException

from orchestrator.services import job_end_teardown
from tests.test_container_idle_release_real_postgres import (
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
)
from tests.test_container_idle_wait_real_postgres import job_row
from tests.test_job_end_during_wake_real_postgres import past_the_snapshot_hold
from tests.test_job_final_save_real_postgres import (
    every_quiesce_is_recorded,  # noqa: F401
    open_cleanups,
    sweep,
)
from tests.test_late_critic_report_real_postgres import (
    COMMANDS,
    LANES,
    a_person_approves,
    route,  # noqa: F401
    status_of,
    the_critic_reports,
    under_review,
)

db = _db_fixture


async def all_is_done(db, w):
    """What the report started, and the clean-up after its ten minutes."""
    await asyncio.gather(*job_end_teardown._TEARDOWNS)
    await past_the_snapshot_hold(db, w)
    await sweep(w)


@pytest.mark.asyncio
@LANES
@COMMANDS
@pytest.mark.parametrize(
    ("verdict", "loop"),
    [("approved", False), (None, True)],
    ids=["approved", "loop_without_a_verdict"],
)
async def test_the_files_are_saved_before_the_pod_goes(
    db, monkeypatch, route, lane, commands_on, verdict, loop
):
    route(commands_on)
    w = await under_review(db, monkeypatch, lane, verdict=verdict, loop=loop)
    seen = []

    async def while_it_reads(_job_id):
        seen.append(
            ("pod" in w.cluster.resources, await status_of(db, w.critic)),
        )

    w.snapshots.hook = while_it_reads

    await the_critic_reports(db, w, commands_on=commands_on)
    assert await status_of(db, w.job_id) == "completed"
    await all_is_done(db, w)

    # The critic worked there until its report.
    assert seen == [(True, "completed")]
    assert [c.get("strict_terminal") for c in w.snapshots.captures] == [True]
    context = (await job_row(db, w.job_id))["context"]
    assert context["snapshot"]["status"] == "available"
    assert "pod" not in w.cluster.resources
    assert await open_cleanups(db, w) == 0
    assert w.torn_down == [str(w.critic), str(w.job_id)]


@pytest.mark.asyncio
@LANES
@COMMANDS
async def test_a_volume_goes_after_the_save(db, monkeypatch, route, lane, commands_on):
    """The critic has written there too: it counts as nobody after its report."""
    route(commands_on)
    w = await under_review(db, monkeypatch, lane, volume=True, verdict="approved")

    await the_critic_reports(db, w, commands_on=commands_on)
    assert await status_of(db, w.job_id) == "completed"
    await all_is_done(db, w)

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
@LANES
@COMMANDS
async def test_a_job_that_waits_for_a_person_keeps_its_pod(
    db, monkeypatch, route, lane, commands_on
):
    route(commands_on)
    w = await under_review(db, monkeypatch, lane, autonomy="review", verdict="approved")

    await the_critic_reports(db, w, commands_on=commands_on)
    assert await status_of(db, w.job_id) == "pending_review"
    await all_is_done(db, w)

    assert "pod" in w.cluster.resources and w.snapshots.captures == []
    assert w.torn_down == [str(w.critic)]


@pytest.mark.asyncio
@LANES
@COMMANDS
@pytest.mark.parametrize("when", ["before_the_save", "during_the_save"])
async def test_a_report_beside_an_approval_starts_no_save_of_its_own(
    db, monkeypatch, tmp_path, route, lane, commands_on, when
):
    """A second save would stop the first one: it stops every process of the
    workspace before it reads."""
    route(commands_on)
    w = await under_review(db, monkeypatch, lane, verdict="approved")
    meanwhile, answers = None, []

    async def the_critic_is_through(*_, **__):
        w.snapshots.hook = None
        assert await status_of(db, w.job_id) == "completed"
        answers.append(await the_critic_reports(db, w, commands_on=commands_on))

    if when == "before_the_save":
        meanwhile = the_critic_is_through
    else:
        w.snapshots.hook = the_critic_is_through

    await a_person_approves(
        db, monkeypatch, tmp_path, w, commands_on=commands_on, meanwhile=meanwhile
    )
    await all_is_done(db, w)

    # Approve goes on when its call to the forge fails, so ask for the answer.
    assert [answer["status"] for answer in answers] == ["handled"]
    assert await status_of(db, w.critic) == "completed"
    assert sorted(w.torn_down) == sorted([str(w.job_id), str(w.critic)])
    assert [c.get("strict_terminal") for c in w.snapshots.captures] == [True]
    context = (await job_row(db, w.job_id))["context"]
    assert context["snapshot"]["status"] == "available"
    assert "pod" not in w.cluster.resources
    assert await open_cleanups(db, w) == 0


@pytest.mark.asyncio
@LANES
@COMMANDS
async def test_an_approval_after_the_report_starts_no_second_save(
    db, monkeypatch, tmp_path, route, lane, commands_on
):
    """The critic completes the job while the person's click is on its way."""
    route(commands_on)
    w = await under_review(db, monkeypatch, lane, verdict="approved")
    seen = await db.get_job(str(w.job_id))
    await the_critic_reports(db, w, commands_on=commands_on)
    assert await status_of(db, w.job_id) == "completed"

    with pytest.raises(HTTPException) as refused:
        await a_person_approves(
            db, monkeypatch, tmp_path, w, commands_on=commands_on, seen=seen
        )
    await all_is_done(db, w)

    assert refused.value.status_code == 409
    assert w.torn_down == [str(w.critic), str(w.job_id)]
    assert len(w.snapshots.captures) == 1
