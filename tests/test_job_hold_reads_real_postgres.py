"""Who holds a job, as the job list and the single job read it from PostgreSQL.

``held_by`` is only right when it agrees with the dispatcher: a job that nothing
holds is picked up again by itself, and one that is held is not. So every case
here also asks the dispatcher's own candidate query about the same row.
"""

from __future__ import annotations

import json
import uuid
from pathlib import Path

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.security import crypto
from shared.operator_pause_hold import job_hold

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
PAUSE = {"_operator_pause_hold": {"version": 1, "source": "public_pause"}}
WORKER = {"_worker_execution_hold": {"version": 1}}


@pytest.fixture(scope="module")
def pg_dsn():
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"local Postgres container unavailable: {exc}")
    try:
        yield container.get_connection_url().replace(
            "postgresql+psycopg2", "postgresql"
        )
    finally:
        container.stop()


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied, monkeypatch):
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    monkeypatch.setenv("APP_ENCRYPTION_KEY", "P" * 32)
    crypto.reset_cipher_cache()
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=3)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute("TRUNCATE jobs CASCADE")
    try:
        yield store
    finally:
        await store.close()


async def _job(
    db,
    *,
    status: str = "paused",
    parent: uuid.UUID | None = None,
    context: dict | None = None,
    freeze: str | None = None,
    lane: str = "stateless",
) -> uuid.UUID:
    async with db.acquire() as conn:
        return await conn.fetchval(
            "INSERT INTO jobs (id, description, status, origin, parent_job_id, "
            "context, freeze_data, execution_lane) VALUES "
            "($1, 'job', $2, 'user', $3, $4::jsonb, $5::jsonb, $6) RETURNING id",
            uuid.uuid4(),
            status,
            parent,
            json.dumps(context or {}),
            json.dumps({"freeze_type": freeze}) if freeze else None,
            lane,
        )


async def _held(db, job_id: uuid.UUID) -> tuple:
    """``held_by`` and its job, the same from the list and from the single job."""
    job = await db.get_job(str(job_id))
    # Filtered by its status, so that a job below one of another status is a row.
    page = await db.query_jobs(statuses=[job["status"]])
    listed = {row["id"]: row for row in page.jobs}[job_id]
    assert "_stopped_ancestor_id" not in listed
    single = job_hold(
        job["context"],
        status=job["status"],
        stopped_ancestor_id=job["_stopped_ancestor_id"],
    )
    assert single == {key: listed[key] for key in ("held_by", "held_by_job_id")}
    return listed["held_by"], listed["held_by_job_id"]


async def _starts_by_itself(db, job_id: uuid.UUID) -> bool:
    rows = [
        *await db.get_dispatchable_jobs(),
        *await db.get_admittable_stateless_jobs(),
    ]
    return job_id in {row["id"] for row in rows}


LANES = pytest.mark.parametrize("lane", ["pinned", "stateless"])


@LANES
@pytest.mark.parametrize(
    ("context", "held_by"),
    [
        ({}, None),
        (PAUSE, "public_pause"),
        (WORKER, "worker_execution_outcome_unknown"),
        ({**PAUSE, **WORKER}, "worker_execution_outcome_unknown"),
    ],
)
@pytest.mark.asyncio
async def test_a_row_says_who_holds_the_job(db, lane, context, held_by):
    job = await _job(db, context=context, lane=lane)
    assert await _held(db, job) == (held_by, None)
    assert await _starts_by_itself(db, job) is (held_by is None)


@LANES
@pytest.mark.parametrize(
    "status",
    ["paused", "failed", "cancelled", "waiting", "processing", "pending_review"],
)
@pytest.mark.asyncio
async def test_a_subjob_waits_for_a_stopped_parent(db, lane, status):
    parent = await _job(db, status=status, lane=lane)
    child = await _job(db, parent=parent, lane=lane)
    stopped = status in {"paused", "failed", "cancelled"}
    assert await _held(db, child) == (None, parent if stopped else None)
    assert await _starts_by_itself(db, child) is not stopped


@pytest.mark.parametrize(
    ("status", "context", "queued"),
    [
        ("paused", PAUSE, False),
        ("paused", {}, True),
        ("failed", {}, True),
        ("cancelled", {}, True),
    ],
)
@pytest.mark.asyncio
async def test_a_resume_passes_a_stopped_parent_that_nobody_holds(
    db, status, context, queued
):
    """On the stateless lane. The dispatcher starts none of these subjobs."""
    parent = await _job(db, status=status, context=context)
    child = await _job(db, parent=parent)
    assert not await _starts_by_itself(db, child)
    assert await db.queue_stateless_job_for_resume(
        str(child), expected_status="paused", lift_operator_pause_hold=""
    )
    async with db.acquire() as conn:
        state = await conn.fetchval(
            "SELECT state FROM run_queue WHERE unit_id = $1", child
        )
    assert (state == "queued") is queued


@pytest.mark.asyncio
async def test_a_subjob_that_never_ran_waits_for_a_stopped_parent_too(db):
    parent = await _job(db)
    child = await _job(db, status="created", parent=parent)
    assert await _held(db, child) == (None, parent)


@pytest.mark.parametrize("status", ["cancelled", "failed", "completed", "processing"])
@pytest.mark.asyncio
async def test_only_a_paused_job_is_held(db, status):
    """A cancel leaves the hold of an earlier pause in the row."""
    job = await _job(db, status=status, context={**PAUSE, **WORKER})
    assert await _held(db, job) == (None, None)


@pytest.mark.asyncio
async def test_the_nearest_stopped_job_above_is_named(db):
    """A parent that waits for its subjobs is not paused with the job above it."""
    top = await _job(db, context=PAUSE)
    waiting = await _job(db, status="waiting", parent=top)
    grandchild = await _job(db, parent=waiting)
    assert await _held(db, grandchild) == (None, top)
    assert not await _starts_by_itself(db, grandchild)

    near = await _job(db, parent=top)
    below = await _job(db, parent=near)
    assert (await db.get_job(str(below)))["_stopped_ancestor_id"] == near


@pytest.mark.asyncio
async def test_the_own_hold_of_a_subjob_comes_first(db):
    """A Resume lifts it; after that the subjob waits for its parent."""
    parent = await _job(db)
    child = await _job(db, parent=parent, context=PAUSE)
    assert await _held(db, child) == ("public_pause", None)


@pytest.mark.parametrize("status", ["completed", "processing", "failed"])
@pytest.mark.asyncio
async def test_a_subjob_that_waits_for_nothing_names_no_parent(db, status):
    parent = await _job(db)
    child = await _job(db, status=status, parent=parent)
    assert await _held(db, child) == (None, None)


@pytest.mark.asyncio
async def test_a_cycle_of_parents_ends(db):
    """Nothing in the schema forbids one."""
    first = await _job(db, status="waiting")
    second = await _job(db, parent=first)
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET parent_job_id=$2 WHERE id=$1", first, second
        )
    assert (await db.get_job(str(second)))["_stopped_ancestor_id"] == second


@pytest.mark.asyncio
async def test_a_row_says_why_the_job_was_frozen(db):
    archived = await _job(db, freeze="project_archived")
    plain = await _job(db)
    rows = {row["id"]: row for row in (await db.query_jobs()).jobs}
    assert rows[archived]["freeze_type"] == "project_archived"
    assert rows[plain]["freeze_type"] is None
    assert "freeze_data" not in rows[archived]


@pytest.mark.asyncio
async def test_the_single_job_names_the_open_request_of_the_list(db):
    job = await _job(db, freeze="vm_upgrade_required")

    async def request(status: str, expires: str, asked: str) -> uuid.UUID:
        async with db.acquire() as conn:
            return await conn.fetchval(
                "INSERT INTO sudo_approval_requests (job_id, vm_name, command, "
                "requesting_user, request_type, status, requested_at, expires_at) "
                "VALUES ($1, 'none', 'apt', 'agent', 'vm_upgrade', "
                "$2::sudo_request_status, now() + $4::text::interval, "
                "now() + $3::text::interval) RETURNING id",
                job,
                status,
                expires,
                asked,
            )

    async def named() -> uuid.UUID | None:
        single = (await db.get_job(str(job)))["pending_approval_request_id"]
        (listed,) = (await db.query_jobs()).jobs
        assert listed["pending_approval_request_id"] == single
        assert listed["pending_approval"] is (single is not None)
        return single

    await request("expired", "1 hour", "0")
    await request("pending", "-1 hour", "-2 hours")
    assert await named() is None
    await request("pending", "1 hour", "-1 hour")
    newest = await request("pending", "1 hour", "-1 minute")
    assert await named() == newest
