"""A critic's report changes the job it judges only while that is in review.

A person can approve the job, or get it handed over, while its critic still
works. On real PostgreSQL with the real Approve, hand-over and completion route,
with and without completion commands. Only the Kubernetes API, SSH and the
snapshot store are faked.
"""
# ruff: noqa: F811 -- imported pytest fixtures and their parameter names

from __future__ import annotations

import asyncio
import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import pytest
from fastapi import HTTPException

from orchestrator import main
from orchestrator.schemas.job_runtime import JobCompleteRequest
from orchestrator.services import (
    completion,
    job_dispatcher,
    job_end_teardown,
    session_wake,
    thread_retirement,
)
from orchestrator.services.completion_finalizer import CompletionFinalizer
from orchestrator.services.job_completion_commands import accept_completion_command
from tests import b08_completion_helpers as b08_helpers
from tests.test_container_idle_release_real_postgres import (
    FakeSnapshots,
    _schema_applied,  # noqa: F401
    db as _db_fixture,
    no_cleanup_flag,  # noqa: F401
    one_second_wait,  # noqa: F401
    pg_dsn,  # noqa: F401
    postgres_db_fixture,  # noqa: F401
    quiesce,  # noqa: F401
    switch_on,  # noqa: F401
)
from tests.test_container_idle_wait_real_postgres import (
    approve,
    job_row,
    write_past_the_guards,
)
from tests.test_job_end_snapshot_hold_real_postgres import teardown_dependencies
from tests.test_job_final_save_real_postgres import job_on_a_volume
from tests.test_unsaved_workspace_real_postgres import job_in_review

db = _db_fixture

LEASE = 7
LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])
COMMANDS = pytest.mark.parametrize("commands_on", [False, True], ids=["plain", "cmds"])
SAYS = pytest.mark.parametrize("says", ["fails", "approved", "returned"])


@pytest.fixture
def route(db, monkeypatch):
    """The route that takes the reports, without Git, sessions and dispatcher."""
    resources = main.app.state.resources
    monkeypatch.setattr(resources, "postgres_db", db)
    monkeypatch.setattr(
        resources, "gitea_client", SimpleNamespace(is_initialized=False)
    )
    monkeypatch.setattr(resources, "vector_db", None)
    monkeypatch.setattr(session_wake, "maybe_wake_session", AsyncMock())
    monkeypatch.setattr(session_wake, "kick_drain", MagicMock())
    monkeypatch.setattr(job_dispatcher, "trigger_dispatch", MagicMock())
    monkeypatch.setattr(
        completion,
        "apply_terminal_job_side_effects",
        AsyncMock(return_value={"actions": []}),
    )

    def commands(on):
        monkeypatch.setattr(resources.settings, "completion_commands_enabled", on)

    return commands


async def under_review(
    db, monkeypatch, lane, *, volume=False, autonomy="full", loop=False, verdict=None
):
    """A job in review whose critic works in its Pod. ``verdict`` is what the
    critic has said so far."""
    if volume:
        w = await job_on_a_volume(db, monkeypatch, lane=lane)
    else:
        w = await job_in_review(db, monkeypatch, lane, FakeSnapshots(db))
    w.lane, w.agent, w.torn_down = lane, None, []
    if lane == "pinned":
        w.agent = await db.fetchval(
            "INSERT INTO agents(config_name,hostname,status) "
            "VALUES('critic',$1,'working') RETURNING id",
            f"critic-{uuid4().hex[:10]}",
        )
    w.critic = await db.fetchval(
        "INSERT INTO jobs(description,status,execution_lane,assigned_agent_id,"
        "parent_job_id,context,resolved_config) VALUES('critic','processing',$2,$3,"
        "$1,jsonb_build_object('verification_target',$1::uuid::text,"
        '\'inherits_parent_workspace\',true),\'{"agent":{"autonomy":"full"}}\') '
        "RETURNING id",
        w.job_id,
        lane,
        w.agent,
    )
    if lane == "stateless":
        await db.execute(
            "INSERT INTO run_queue(unit_id,unit_kind,state,lease_token,leased_by,"
            "last_leased_by,leased_until,attempts_since_completion,input_seq,"
            "consumed_seq) VALUES($1,'worker_batch','leased',$2,'worker','worker',"
            "now()+interval '1 hour',1,1,0)",
            w.critic,
            LEASE,
        )
        await db.execute(
            "INSERT INTO worker_batch_attempts(job_id,lease_token,claimed_attempt) "
            "VALUES($1,$2,1)",
            w.critic,
            LEASE,
        )
    more = {"loop_id": str(uuid4())} if loop else {}
    if verdict is not None:
        more["verification_rounds"] = [
            {
                "round": 1,
                "critic_job_id": str(w.critic),
                "verdict": verdict,
                "opened": [],
            }
        ]
    await db.execute(
        "UPDATE jobs SET status='reviewing',context=context||$2::jsonb,"
        "resolved_config=$3::jsonb WHERE id=$1",
        w.job_id,
        json.dumps(more),
        json.dumps(
            {"agent": {"autonomy": autonomy, "verification": {"enabled": True}}}
        ),
    )

    async def archive(_self, job_id, **_):
        w.torn_down.append(job_id)
        return await thread_retirement.archive_and_cleanup_workspace(
            job_id, dependencies=await teardown_dependencies(db, w)
        )

    monkeypatch.setattr(
        thread_retirement.ThreadRetirementOperations,
        "archive_and_cleanup_workspace",
        archive,
    )
    return w


async def the_critic_reports(db, w, *, commands_on, error=None):
    """The critic's work is over; returns the answer to its report."""
    report = {"should_stop": True, "goal_achieved": error is None, "error": error}
    lease = LEASE if w.lane == "stateless" else None
    agent = str(w.agent) if w.agent else None
    body = JobCompleteRequest(**report, lease_token=lease, agent_id=agent)
    if not commands_on:
        return await b08_helpers.complete_job_legacy(
            None, str(w.critic), body, _authorized=True
        )
    accepted = await accept_completion_command(
        db,
        job_id=str(w.critic),
        payload=report,
        lease_token=lease,
        agent_id=agent,
        client_report_id=str(uuid4()),
        requested_by="review-end-test",
    )

    async def workflow(runner):
        return await b08_helpers.complete_job_legacy(
            None, str(w.critic), body, _authorized=True, _effect_runner=runner
        )

    result = await CompletionFinalizer(db).finalize_command(
        accepted.command_id, callback=workflow
    )
    return {**(result.outcome or {}), "command": result.state}


async def status_of(db, job_id):
    return (await job_row(db, job_id))["status"]


async def a_person_approves(db, monkeypatch, tmp_path, w, *, commands_on, **options):
    """The real Approve, and the teardown that it starts."""

    async def archive(job_id):
        return await thread_retirement.ThreadRetirementOperations(
            None
        ).archive_and_cleanup_workspace(job_id)

    with monkeypatch.context() as patched:
        await approve(
            db,
            patched,
            tmp_path,
            w.job_id,
            commands=commands_on,
            teardown=archive,
            **options,
        )
    await asyncio.gather(*job_end_teardown._TEARDOWNS)


async def review(db, monkeypatch, lane, says, **options):
    verdict = None if says == "fails" else says
    return await under_review(db, monkeypatch, lane, verdict=verdict, **options)


async def report(db, w, says, *, commands_on):
    error = {"type": "tool", "message": "no shell"} if says == "fails" else None
    return await the_critic_reports(db, w, commands_on=commands_on, error=error)


async def as_people_see_it(db, w):
    return dict(
        await db.fetchrow(
            "SELECT status::text, error_message, completed_at, freeze_data, "
            "assigned_agent_id, context->'queued_feedback' AS feedback "
            "FROM jobs WHERE id=$1",
            w.job_id,
        )
    )


def told_about(w):
    """The status changes of the job that its session heard of."""
    return [
        call.args[2]
        for call in session_wake.maybe_wake_session.await_args_list
        if call.args[1] == str(w.job_id)
    ]


@pytest.mark.asyncio
@LANES
@COMMANDS
@SAYS
async def test_an_approved_job_stays_approved(
    db, monkeypatch, tmp_path, route, lane, commands_on, says
):
    route(commands_on)
    w = await review(db, monkeypatch, lane, says, autonomy="review")
    await a_person_approves(db, monkeypatch, tmp_path, w, commands_on=commands_on)
    before = await as_people_see_it(db, w)
    assert before["status"] == "completed"
    session_wake.maybe_wake_session.reset_mock()

    await report(db, w, says, commands_on=commands_on)

    assert await as_people_see_it(db, w) == before
    assert told_about(w) == []


@pytest.mark.asyncio
@LANES
@COMMANDS
@SAYS
async def test_a_job_handed_to_a_person_waits_for_that_person(
    db, monkeypatch, route, lane, commands_on, says
):
    """The critic said nothing for an hour, and says it afterwards."""
    route(commands_on)
    w = await review(db, monkeypatch, lane, says)
    await write_past_the_guards(
        db,
        "UPDATE jobs SET updated_at=now()-interval '61 minutes' WHERE id=$1",
        w.job_id,
    )
    handed_over = await db.unstick_reviewing_parents_wallclock(
        60, completion_commands_enabled=commands_on
    )
    assert [str(row["id"]) for row in handed_over] == [str(w.job_id)]
    before = await as_people_see_it(db, w)
    assert before["status"] == "pending_review"
    assert "did not render a verdict in 60 minutes" in before["error_message"]

    await report(db, w, says, commands_on=commands_on)

    assert await as_people_see_it(db, w) == before
    assert told_about(w) == []


@pytest.mark.asyncio
@LANES
@COMMANDS
@pytest.mark.parametrize(
    ("says", "autonomy", "then"),
    [
        ("fails", "full", "pending_review"),
        ("approved", "full", "completed"),
        ("approved", "review", "pending_review"),
        ("returned", "full", "paused"),
    ],
)
async def test_a_report_in_time_counts(
    db, monkeypatch, route, lane, commands_on, says, autonomy, then
):
    route(commands_on)
    w = await review(db, monkeypatch, lane, says, autonomy=autonomy)

    await report(db, w, says, commands_on=commands_on)

    after = await as_people_see_it(db, w)
    assert after["status"] == then
    assert ("ended in status 'failed'" in (after["error_message"] or "")) is (
        says == "fails"
    )
    assert (after["feedback"] is not None) is (says == "returned")
    assert told_about(w) == ([] if says == "returned" else [then])


@pytest.mark.asyncio
@LANES
@COMMANDS
async def test_a_critic_whose_verdicts_are_refused_leaves_an_approved_job_alone(
    db, monkeypatch, tmp_path, route, lane, commands_on
):
    """Three refused verdicts hand the job to a person, who has approved it."""
    route(commands_on)
    w = await review(db, monkeypatch, lane, "fails", autonomy="review")
    await a_person_approves(db, monkeypatch, tmp_path, w, commands_on=commands_on)
    before = await as_people_see_it(db, w)

    for _ in range(3):
        with pytest.raises(HTTPException) as refused:
            await b08_helpers.record_verification_round(
                target_job_id=str(w.job_id),
                critic_job_id=str(w.critic),
                asserted_verdict="returned",  # without a finding
                opened=[],
                dispositions=[],
                head_commit=None,
            )
        assert refused.value.status_code == 409

    # The critic hears that it is over.
    assert refused.value.detail["escalated"] is True
    assert await as_people_see_it(db, w) == before


@pytest.mark.asyncio
@LANES
@COMMANDS
@SAYS
async def test_an_approval_that_comes_second_is_refused(
    db, monkeypatch, tmp_path, route, lane, commands_on, says
):
    """The critic reports while the person's click is on its way."""
    route(commands_on)
    w = await review(db, monkeypatch, lane, says, autonomy="review")
    seen = await db.get_job(str(w.job_id))
    await report(db, w, says, commands_on=commands_on)
    before = await as_people_see_it(db, w)
    assert before["status"] != "reviewing"

    with pytest.raises(HTTPException) as refused:
        await a_person_approves(
            db, monkeypatch, tmp_path, w, commands_on=commands_on, seen=seen
        )

    assert refused.value.status_code == 409
    assert await as_people_see_it(db, w) == before
    assert w.torn_down == [str(w.critic)]
