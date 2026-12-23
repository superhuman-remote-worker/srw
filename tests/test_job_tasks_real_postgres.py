"""``job_tasks`` on a real PostgreSQL: numbering, the lease, the cascade."""

from __future__ import annotations

import asyncio
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from agent.api.lease_context import LeaseHandle, LeaseLostError, current_lease
from agent.database.postgres_db import PostgresDB
from agent.managers.session_tasks import JobTaskManager

DATABASE = Path(__file__).resolve().parents[1] / "src" / "orchestrator" / "database"
MIGRATION = DATABASE / "migrations" / "app" / "0633_job_tasks.sql"


@pytest.fixture(scope="module")
def pg_dsn():
    with PostgresContainer("postgres:15") as postgres:
        yield postgres.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute((DATABASE / "schema_current.sql").read_text())
        await conn.execute("RESET search_path")
        # The snapshot may be older than the migration.
        if await conn.fetchval("SELECT to_regclass('public.job_tasks')") is None:
            await conn.execute(MIGRATION.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied):
    database = PostgresDB(connection_string=pg_dsn)
    await database.connect()
    try:
        yield database
    finally:
        await database.close()


async def _job(db: PostgresDB) -> str:
    return str(
        await db.fetchval(
            "INSERT INTO jobs (description, status) "
            "VALUES ('a job with steps', 'processing') RETURNING id"
        )
    )


@pytest.fixture
def lease():
    """The executor's lease handle, as the stateless lane installs it."""
    handle = LeaseHandle()
    token = current_lease.set(handle)
    yield handle
    current_lease.reset(token)


async def _claimed(db: PostgresDB, job_id: str, token: int) -> None:
    await db.execute(
        "INSERT INTO run_queue (unit_id, unit_kind, state, lease_token, "
        "leased_by, leased_until) VALUES ($1::uuid, 'worker_batch', 'leased', "
        "$2, 'worker-a', now() + interval '5 minutes')",
        job_id,
        token,
    )


@pytest.mark.asyncio
async def test_the_list_outlives_the_process_that_wrote_it(db):
    job_id = await _job(db)
    first = JobTaskManager(job_id=job_id, postgres=db)
    await first.hydrate()
    # The model may add several steps in one turn.
    added = await asyncio.gather(*(first.add(f"step {n}") for n in range(5)))
    assert sorted(task.id for task in added) == [f"task_{n}" for n in range(1, 6)]
    assert (await first.complete("task_2", "looked it up")).status == "completed"
    assert await first.complete("task_2") is None
    assert await first.complete("task_9") is None
    assert (await first.start("task_3")).status == "in_progress"

    second = JobTaskManager(job_id=job_id, postgres=db)
    await second.hydrate()
    assert second.to_dict_list() == first.to_dict_list()
    assert (await second.add("one more")).id == "task_6"

    other = JobTaskManager(job_id=await _job(db), postgres=db)
    await other.hydrate()
    assert other.to_dict_list() == []


@pytest.mark.asyncio
async def test_deleting_the_job_deletes_its_list(db):
    job_id = await _job(db)
    manager = JobTaskManager(job_id=job_id, postgres=db)
    await manager.add("step")
    await db.execute("DELETE FROM jobs WHERE id = $1::uuid", job_id)
    count = "SELECT count(*) FROM job_tasks WHERE job_id = $1::uuid"
    assert await db.fetchval(count, job_id) == 0
    with pytest.raises(ValueError, match="no longer exists"):
        await manager.add("too late")


@pytest.mark.asyncio
async def test_a_stateless_batch_writes_only_under_its_own_lease(db, lease):
    job_id = await _job(db)
    await _claimed(db, job_id, 7)
    lease.update(job_id, 7)
    manager = JobTaskManager(job_id=job_id, postgres=db)
    await manager.hydrate()
    await manager.add("step")
    assert (await manager.complete("task_1")).status == "completed"

    # Another worker took the job over.
    await db.execute(
        "UPDATE run_queue SET lease_token = 8 WHERE unit_id = $1::uuid", job_id
    )
    with pytest.raises(LeaseLostError):
        await manager.add("written by the old worker")
    assert lease.lost.is_set()
    lease.update(job_id, 7)
    with pytest.raises(LeaseLostError):
        await manager.hydrate()

    lease.update(job_id, 8)
    assert [row["description"] for row in await db.list_job_tasks(job_id)] == ["step"]

    # A claim of one job opens no other job's list.
    lease.update(str(uuid4()), 8)
    with pytest.raises(LeaseLostError):
        await db.list_job_tasks(job_id)


@pytest.mark.asyncio
async def test_the_progress_read_carries_the_list_as_it_is_now(db, pg_dsn):
    from orchestrator.database.postgres import PostgresDB as OrchestratorDB
    from orchestrator.services import job_inspection

    job_id = await _job(db)
    manager = JobTaskManager(job_id=job_id, postgres=db)
    store = OrchestratorDB(connection_string=pg_dsn)
    await store.connect()
    try:

        async def tasks():
            payload = await job_inspection.get_job_progress(
                job_id=job_id,
                authorized_job={"id": job_id, "status": "processing"},
                dependencies=SimpleNamespace(
                    store=store,
                    audit_reader=SimpleNamespace(
                        is_available=False,
                        get_audit_time_range=AsyncMock(return_value=None),
                    ),
                    completion_commands_enabled=False,
                ),
            )
            return payload["tasks"]

        assert await tasks() == []
        await manager.add("read the reports", "low")
        await manager.add("write the summary", "high")
        await manager.complete("task_1", "three of them")
        listed = await tasks()
    finally:
        await store.close()
    # In the order they were written, in the shape the agent also uses.
    assert [task["id"] for task in listed] == ["task_1", "task_2"]
    assert sorted(manager.to_dict_list(), key=lambda task: task["id"]) == listed
