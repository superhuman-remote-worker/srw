"""What an idle release learns when it asks a workspace for its uploads.

Before its point of no return the release asks every cloud folder of the
Session's workspace whether its files are uploaded. No is one answer
(``uploads_pending``), none is another (``uploads_unanswered``): both give the
release back, and each is warned of once per idle period. The production code
runs over real PostgreSQL; the workspace is a fake that answers one command.
"""

import asyncio
import logging
import threading
import time
from dataclasses import replace
from unittest.mock import AsyncMock

import pytest

from orchestrator.services import stateless_session_retirement as protocol
from orchestrator.services.container_idle_release import ReleaseOutcome
from tests import test_stateless_idle_release_real_postgres as release

actor = release.actor
database = release.database
postgres_url = release.postgres_url

PENDING = ReleaseOutcome("skipped", "uploads_pending")
UNANSWERED = ReleaseOutcome("skipped", "uploads_unanswered")
RELEASED = ReleaseOutcome("released", "ok")


def warnings(caplog, case):
    return [
        record.getMessage()
        for record in caplog.records
        if record.name == "orchestrator.services.container_idle_release"
        and record.levelno == logging.WARNING
        and case.thread_id in record.getMessage()
    ]


async def assert_given_back(database, case, reason):
    """The Session is as it was, and nothing of its workspace was stopped."""
    thread = await database.get_thread(case.thread_id)
    assert thread["status"] == "awaiting_user"
    state = release.metadata(thread)
    release.assert_no_pending_release(state)
    record = state["last_idle_release"]
    assert (record["outcome"], record["reason"]) == ("cancelled", reason)
    assert case.process_stage == [] and case.pod_deletes == []


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "answer,outcome,says",
    [
        ("pending", PENDING, "has not confirmed that its files are uploaded"),
        ("none", UNANSWERED, "could not be asked"),
    ],
)
async def test_each_answer_is_warned_of_once_per_idle_period(
    database, actor, monkeypatch, caplog, answer, outcome, says
):
    case = await release.idle_case(database, actor, monkeypatch)
    await release.with_a_cloud_folder(database, case)
    release.answer_uploads(monkeypatch, answer, answer, answer, "done")

    for _ in range(2):
        assert await case.service.release_session(case.thread_id) == outcome
    await assert_given_back(database, case, outcome.reason)
    (warning,) = warnings(caplog, case)
    assert says in warning

    # A turn, and a new wait.
    await database.execute(
        "UPDATE threads SET awaiting_user_since = awaiting_user_since "
        "+ interval '1 minute' WHERE id=$1::uuid",
        case.thread_id,
    )
    assert await case.service.release_session(case.thread_id) == outcome
    assert len(warnings(caplog, case)) == 2
    assert await case.service.release_session(case.thread_id) == RELEASED


@pytest.mark.asyncio
async def test_no_answer_and_then_a_no_are_told_apart(
    database, actor, monkeypatch, caplog
):
    case = await release.idle_case(database, actor, monkeypatch)
    await release.with_a_cloud_folder(database, case)
    release.answer_uploads(monkeypatch, "none", "pending", "none", "pending")

    outcomes = [await case.service.release_session(case.thread_id) for _ in range(4)]

    assert outcomes == [UNANSWERED, PENDING, UNANSWERED, PENDING]
    assert len(warnings(caplog, case)) == 2


@pytest.mark.asyncio
async def test_a_workspace_last_given_no_folder_is_asked_for_the_earlier_ones(
    database, actor, monkeypatch
):
    """Its last folder was detached; that folder's client may still run."""
    case = await release.idle_case(database, actor, monkeypatch)
    monkeypatch.setattr(release, "DELIVERED_MOUNTS", [])
    await release.with_a_cloud_folder(database, case)
    asked = release.answer_uploads(monkeypatch, "pending", "done")

    assert await case.service.release_session(case.thread_id) == PENDING
    assert len(asked) == 1
    await assert_given_back(database, case, "uploads_pending")
    assert await case.service.release_session(case.thread_id) == RELEASED


@pytest.mark.asyncio
@pytest.mark.parametrize("broken", ("mounts", "payload"))
async def test_a_question_that_cannot_be_put_is_no_answer(
    database, actor, monkeypatch, broken
):
    case = await release.idle_case(database, actor, monkeypatch)
    await release.with_a_cloud_folder(database, case)
    asked = release.answer_uploads(monkeypatch, "done")
    failing = AsyncMock(side_effect=RuntimeError("no such row"))
    if broken == "mounts":
        monkeypatch.setattr(database, "list_thread_mounts", failing)
    else:
        case.dependencies = replace(case.dependencies, build_agent_cloud_mount=failing)

    assert await case.service.release_session(case.thread_id) == UNANSWERED

    assert failing.await_count == 1 and asked == []
    await assert_given_back(database, case, "uploads_unanswered")


@pytest.mark.asyncio
@pytest.mark.parametrize("hangs", ("payload", "workspace"))
async def test_the_whole_question_has_one_time_limit(
    database, actor, monkeypatch, hangs
):
    monkeypatch.setattr(protocol, "UPLOAD_QUESTION_LIMIT_SECONDS", 0.3)
    monkeypatch.setattr(protocol, "UPLOAD_QUESTION_CLOSE_SECONDS", 0.3)
    case = await release.idle_case(database, actor, monkeypatch)
    await release.with_a_cloud_folder(database, case)
    let_go = threading.Event()
    if hangs == "payload":

        async def build(*args, **kwargs):
            await asyncio.sleep(30)

        case.dependencies = replace(case.dependencies, build_agent_cloud_mount=build)
    else:

        class Workspace:
            """Its SSH hangs, and so does closing it: both take one lock."""

            def resolve_home_path(self, relative_path):
                return f"/home/agent-host/{relative_path}"

            def exec_command(self, command, timeout=30):
                let_go.wait(20)
                return "__SRW_RCLONE_MOUNT_OK__\n"

            def retire(self):
                let_go.wait(20)

        monkeypatch.setattr(protocol, "_workspace_backend", lambda _a: Workspace())
    started = time.monotonic()
    try:
        assert await case.service.release_session(case.thread_id) == UNANSWERED
        assert time.monotonic() - started < 5
    finally:
        let_go.set()
    await assert_given_back(database, case, "uploads_unanswered")
