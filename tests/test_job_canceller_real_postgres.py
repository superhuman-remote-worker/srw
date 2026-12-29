"""A cancelled job says who cancelled it.

Status ``cancelled`` alone left an officer guessing. One of its jobs was
cancelled by a person while its workspace still started, the job's view named
the missing workspace as a failure, and the officer started the work again.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from uuid import UUID, uuid4

import pytest

from orchestrator.services.job_canceller import (
    CANCELLER_CONTEXT_KEY,
    cancelled_by,
    canceller_of_request,
)
from orchestrator.services.job_create_ingress import PUBLIC_JOB_CONTEXT_RESERVED_KEYS
from orchestrator.services.job_projection import redact_job_config_override
from orchestrator.services.runtime_actor import RUNTIME_ACTOR_HEADER, _digest
from shared.orch_surface.formatters import format_job_detail, format_job_summary
from tests.test_operator_pause_hold_real_postgres import (  # noqa: F401 - fixtures
    CANCELS,
    _dispatched_job,
    _held_by_its_workspace,
    _row,
    _schema_applied,
    db,
    pg_dsn,
)

ANNA = "5a4a5b0e-3a44-4b39-9f16-0a7f7f3b0a01"
TOKEN = "sra_" + "a" * 43


async def _cancel(db, job_id, by, who):  # noqa: F811
    if by == "linearize_pinned_cancel":
        return await db.linearize_pinned_cancel(
            job_id, expected_status="paused", cancelled_by=who
        )
    if by == "cancel_stateless_job":
        return (await db.cancel_stateless_job(job_id, cancelled_by=who))[0]
    return await db.cancel_job(job_id, cancelled_by=who)


async def _anna(db):  # noqa: F811
    await db.execute(
        "INSERT INTO users (id, display_name, email) VALUES ($1::uuid, 'Anna Muster', "
        "'anna@example.org') ON CONFLICT (id) DO NOTHING",
        ANNA,
    )


@CANCELS
@pytest.mark.asyncio
async def test_the_cancel_keeps_who_asked_for_it(db, by, lane):  # noqa: F811
    await _anna(db)
    job_id = await _held_by_its_workspace(db, lane, source="public_pause")

    assert await _cancel(db, job_id, by, {"kind": "person", "user_id": ANNA})

    row = await _row(db, job_id)
    assert row["status"] == "cancelled"
    # The rest of the context is as it was.
    assert "_operator_pause_hold" in row["context"]
    shown = await cancelled_by(db, await db.get_job(job_id))
    assert (shown["kind"], shown["name"]) == ("person", "Anna Muster")
    assert shown["at"]


@CANCELS
@pytest.mark.asyncio
async def test_a_cancel_of_the_platform_takes_an_earlier_canceller_away(
    db,  # noqa: F811
    by,
    lane,
):
    """Cancelled by a person, resumed, then ended by its time limit."""
    job_id = await _held_by_its_workspace(db, lane, source="public_pause")
    await db.merge_job_context(
        job_id, {CANCELLER_CONTEXT_KEY: {"kind": "person", "user_id": ANNA}}
    )
    # It runs again: what is kept says nothing about it now.
    assert await cancelled_by(db, await db.get_job(job_id)) is None

    assert await _cancel(db, job_id, by, None)

    assert CANCELLER_CONTEXT_KEY not in (await _row(db, job_id))["context"]
    assert await cancelled_by(db, await db.get_job(job_id)) is None


@pytest.mark.asyncio
async def test_a_second_cancel_does_not_change_who_it_was(db):  # noqa: F811
    job_id = await _held_by_its_workspace(db, "stateless", source="public_pause")
    await _cancel(db, job_id, "cancel_stateless_job", {"kind": "person"})
    # Its clean-up is done, so the second one is accepted.
    await db.execute(
        "UPDATE jobs SET context = context - '_stateless_cancel_cleanup_pending' "
        "WHERE id=$1::uuid",
        job_id,
    )

    assert await _cancel(db, job_id, "cancel_stateless_job", {"kind": "agent"})

    assert (await _row(db, job_id))["context"][CANCELLER_CONTEXT_KEY]["kind"] == (
        "person"
    )


def _request(user_id=None, token=None):
    headers = {"X-Internal-Key": "k"}
    if user_id:
        headers["X-MCP-User-Id"] = user_id
    if token:
        headers[RUNTIME_ACTOR_HEADER] = token
    return SimpleNamespace(headers=headers)


async def _grant(db, kind, *, job_id=None, expired=False):  # noqa: F811
    grant_id = uuid4()
    await db.execute("DELETE FROM runtime_actor_grants")
    await db.execute(
        "INSERT INTO runtime_actor_grants (id, refresh_token_hash, caller_kind, "
        "user_id, refresh_expires_at) VALUES ($1, $2, $3, $4::uuid, "
        "now() + interval '1 day')",
        grant_id,
        uuid4().bytes,
        kind,
        ANNA,
    )
    await db.execute(
        "INSERT INTO runtime_actor_access_tokens (token_hash, grant_id, expires_at) "
        "VALUES ($1, $2, now() + make_interval(mins => $3))",
        _digest(TOKEN),
        grant_id,
        -5 if expired else 5,
    )
    if job_id:
        await db.execute(
            "INSERT INTO officer_job_grants (job_id, grant_id) VALUES ($1, $2)",
            UUID(job_id),
            grant_id,
        )


@pytest.mark.asyncio
async def test_a_person_is_a_person_on_every_way_in(db):  # noqa: F811
    await _anna(db)
    person = {"kind": "person", "user_id": ANNA}

    # The Cockpit, or a client with their own token.
    plain = SimpleNamespace(headers={})
    assert await canceller_of_request(db, plain, {"id": ANNA}) == person
    # Their MCP client.
    assert await canceller_of_request(db, _request(ANNA), None) == person
    # Their session, also when its short credential has just run out.
    for expired in (False, True):
        await _grant(db, "human", expired=expired)
        assert await canceller_of_request(db, _request(ANNA, TOKEN), None) == person


@pytest.mark.parametrize("expired", [False, True])
@pytest.mark.asyncio
async def test_an_officers_job_is_an_agent_and_names_itself(db, expired):  # noqa: F811
    await _anna(db)
    job_id, _ = await _dispatched_job(db)
    await _grant(db, "worker", job_id=job_id, expired=expired)

    # It carries its owner's name, and is not its owner.
    assert await canceller_of_request(db, _request(ANNA, TOKEN), None) == {
        "kind": "agent",
        "job_id": job_id,
    }


@pytest.mark.asyncio
async def test_the_bare_agent_runtime_is_an_agent(db):  # noqa: F811
    assert await canceller_of_request(db, _request(), None) == {"kind": "agent"}


def test_a_caller_cannot_bring_a_canceller_and_the_context_does_not_show_it():
    assert CANCELLER_CONTEXT_KEY in PUBLIC_JOB_CONTEXT_RESERVED_KEYS
    job = {
        "id": str(uuid4()),
        "status": "cancelled",
        "context": json.dumps({CANCELLER_CONTEXT_KEY: {"kind": "person"}, "kept": 1}),
    }
    shown = redact_job_config_override(
        job,
        redact_config_override=lambda value, **_: value,
        runtime_incarnation_key="_i",
        vm_mode=lambda: "external",
    )
    assert json.loads(shown["context"]) == {"kept": 1}


# -- what an agent reads ----------------------------------------------------------

WAITING = {"state": "waiting", "failure": "sandbox_runtime_not_ready"}


def _view(status="cancelled", contract=WAITING, **by):
    return format_job_detail(
        {
            "id": "j",
            "status": status,
            "workspace_contract": contract,
            "cancelled_by": by or None,
        }
    )


def test_the_job_view_says_who_and_does_not_blame_the_workspace():
    view = _view(kind="person", name="Anna Muster", at="2026-12-27T09:21:33+00:00")

    assert (
        "Status: cancelled\n"
        "Cancelled by: a person, Anna Muster (2026-12-27T09:21:33+00:00)\n"
    ) in view
    assert "mismatch/failure" not in view


@pytest.mark.parametrize(
    ("by", "line"),
    [
        ({"kind": "person", "name": None}, "Cancelled by: a person"),
        ({"kind": "agent", "job_id": "j-2"}, "Cancelled by: an agent, in job j-2"),
        (
            {"kind": "agent", "thread_id": "t-1"},
            "Cancelled by: an agent, in session t-1",
        ),
        ({"kind": "agent"}, "Cancelled by: an agent"),
    ],
)
def test_the_view_names_what_it_knows(by, line):
    assert line in _view(**by).splitlines()


def test_nobody_is_named_when_nobody_is_known():
    assert "Cancelled by" not in _view()


def test_a_workspace_that_failed_is_still_named():
    failed = {"state": "failed", "failure": "sandbox_provisioning_failed"}
    assert "Workspace mismatch/failure: sandbox_provisioning_failed" in _view(
        contract=failed
    )
    # And one that a running job waits for.
    assert "Workspace mismatch/failure: sandbox_runtime_not_ready" in _view("created")


def test_the_summary_says_it_too():
    job = {"status": "cancelled", "cancelled_by": {"kind": "person"}}
    text = format_job_summary("j", {"data": {"job": job}})
    assert "  Cancelled by: a person\n" in text
