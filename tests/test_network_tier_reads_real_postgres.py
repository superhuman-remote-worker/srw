"""The job and session reads say which network the work runs on, and why.

``GET /api/jobs/{id}`` and ``GET /api/persistent/threads/{id}`` pass the row's
``network_tier`` through and add ``network_tier_source``, read from the
server-owned ``workspace_sources`` record: ``job`` or ``session`` (its own
choice), ``lineage``, ``project`` or ``installation``. Both are null for work
admitted before jobs and sessions had a network. Real PostgreSQL, the real
store reads and the real job projection.
"""

from __future__ import annotations

import json
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID

import pytest

from orchestrator.application.jobs import redact_job_config_override
from orchestrator.routers import thread_session
from orchestrator.services.job_reads import JobReadDependencies, read_job
from tests import test_manifest_native_full_schema as full_schema

postgres_url = full_schema.postgres_url
database = full_schema.database
actor = full_schema.actor

THREE = json.dumps(
    {
        "internet-only": {"public": True},
        "home-allowed": {"public": True},
        "no-internet": {"public": False, "caller_extra_body": False},
    }
)


@pytest.fixture(autouse=True)
def three_tiers(monkeypatch):
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE)
    monkeypatch.delenv("WORKSPACE_NETWORK_DEFAULT", raising=False)
    monkeypatch.delenv("WORKSPACE_DEFAULTS", raising=False)
    monkeypatch.delenv("WORKSPACE_BUILTIN_TEMPLATES", raising=False)


async def _project(db, tier: str | None = None) -> str:
    return str(
        await db.fetchval(
            "INSERT INTO projects(name, network_tier) VALUES('Net', $1) RETURNING id",
            tier,
        )
    )


async def _read_job(db, job_id: str) -> dict:
    """``GET /api/jobs/{id}`` after the access gate: the gate's ``get_job``
    row, enriched and projected as the route does."""
    row = await db.get_job(job_id)
    return await read_job(
        job_id=job_id,
        authorized_job=row,
        dependencies=JobReadDependencies(
            store=db,
            audit_reader=SimpleNamespace(is_available=False),
            redact_job=redact_job_config_override,
            with_cloud_review_mode=lambda job: job,
            status_filter_values=(),
        ),
    )


async def _read_session(db, user: dict, thread_id: str) -> dict:
    """``GET /api/persistent/threads/{id}`` past the owner gate."""
    thread = await db.get_thread(thread_id)
    dependencies = thread_session.ThreadSessionDependencies(
        store=db,
        require_thread_owner=AsyncMock(return_value=(user, thread)),
        require_approved_user=AsyncMock(return_value=user),
        resolve_cloud_session_url=lambda *args, **kwargs: None,
        resolve_session_config=AsyncMock(return_value=None),
        enforce_session_create_grants=AsyncMock(),
        tool_view=MagicMock(),
    )
    return await thread_session.get_thread(
        thread_id, MagicMock(), dependencies=dependencies
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("project_tier", "requested", "tier", "source"),
    [
        (None, None, "internet-only", "installation"),
        ("no-internet", None, "no-internet", "project"),
        (None, "no-internet", "no-internet", "job"),
    ],
)
async def test_a_job_read_says_its_network_and_where_it_came_from(
    database, actor, project_tier, requested, tier, source
):
    project_id = await _project(database, project_tier)
    job = await database.create_job(
        "work",
        user_id=str(actor["id"]),
        project_id=project_id,
        requested_network_tier=requested,
    )

    result = await _read_job(database, str(job["id"]))

    assert result["network_tier"] == tier
    assert result["network_tier_source"] == source


@pytest.mark.asyncio
async def test_a_job_admitted_before_jobs_had_a_network_reads_null(database, actor):
    project_id = await _project(database, "no-internet")
    job = await database.create_job(
        "work", user_id=str(actor["id"]), project_id=project_id
    )
    # What a row from before the column looks like: no value, no record.
    await database.execute(
        "UPDATE jobs SET network_tier = NULL, "
        "context = context #- '{workspace_sources,network}' WHERE id = $1",
        job["id"],
    )

    result = await _read_job(database, str(job["id"]))

    # Not the project's current default: the read reports what the job was
    # admitted with, and it was admitted with nothing.
    assert result["network_tier"] is None
    assert result["network_tier_source"] is None


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("project_tier", "requested", "tier", "source"),
    [
        (None, None, "internet-only", "installation"),
        ("no-internet", None, "no-internet", "project"),
        ("home-allowed", "no-internet", "no-internet", "session"),
    ],
)
async def test_a_session_read_says_its_network_and_where_it_came_from(
    database, actor, project_tier, requested, tier, source
):
    project_id = await _project(database, project_tier)
    thread_id = await database.create_thread(
        user_id=str(actor["id"]),
        project_id=project_id,
        datasource_ids=[],
        requested_network_tier=requested,
    )

    result = await _read_session(database, actor, thread_id)

    assert result["network_tier"] == tier
    assert result["network_tier_source"] == source
    # The record stays where it is; the read only names it.
    assert result["metadata"]["workspace_sources"]["network"] == source


@pytest.mark.asyncio
async def test_a_session_from_before_sessions_had_a_network_reads_null(database, actor):
    thread_id = await database.create_thread(
        user_id=str(actor["id"]), datasource_ids=[]
    )
    await database.execute(
        "UPDATE threads SET network_tier = NULL, "
        "metadata = metadata #- '{workspace_sources,network}' WHERE id = $1",
        UUID(thread_id),
    )

    result = await _read_session(database, actor, thread_id)

    assert result["network_tier"] is None
    assert result["network_tier_source"] is None
