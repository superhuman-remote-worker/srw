"""The agent of a deleted job, and the job after it, against a real PostgreSQL.

Deleting a job empties its agent's ``current_job_id`` (ON DELETE SET NULL)
while the agent's process still works on it. Seen on local k3d on 24 December
2026: a sweep called that agent ``ready`` in the same second, the next job was
claimed for it, the agent answered 409 "busy", and the job stood still until
its claim's lease ran out four minutes later.
"""

from __future__ import annotations

import dataclasses
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

import agent.api.app as worker_app
import agent.api.dual_app as dual_app
from orchestrator.database.postgres import PostgresDB
from orchestrator.schemas.agent_runtime import AgentHeartbeat
from orchestrator.services.agent_provisioner import AgentProvisioner
from orchestrator.services.agent_registration import (
    AgentRegistrationDependencies,
    agent_heartbeat,
)
from tests import test_b11_job_dispatcher as dispatch_tests

no_dispatcher_error = dispatch_tests.no_dispatcher_error

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
CUSTOM_IMAGE = "example.invalid/front-desk@sha256:" + "d" * 64

pytestmark = pytest.mark.asyncio


@pytest.fixture(scope="module")
def pg_dsn():
    with PostgresContainer("postgres:15") as postgres:
        yield postgres.get_connection_url().replace("postgresql+psycopg2", "postgresql")


@pytest_asyncio.fixture(scope="module")
async def _schema_applied(pg_dsn):
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute(SCHEMA_FILE.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied, monkeypatch):
    for variable in ("AGENT_IMAGE", "PERSISTENT_AGENT_IMAGE", "VM_MODE"):
        monkeypatch.delenv(variable, raising=False)
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=4)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute("TRUNCATE jobs, agents CASCADE")
    try:
        yield store
    finally:
        await store.close()


async def _job(db: PostgresDB) -> str:
    job_id = str(uuid4())
    async with db.acquire() as conn:
        await conn.execute(
            "INSERT INTO jobs (id, description, status, execution_lane, "
            "config_override) VALUES ($1::uuid, 'front desk', 'created', "
            '\'pinned\', \'{"workspace": {"backend": "none"}}\'::jsonb)',
            job_id,
        )
    return job_id


async def _agent(db: PostgresDB, *, image: str | None = None) -> str:
    registered = await db.register_agent(
        "worker_base", "10.42.0.7", hostname=f"agent-{uuid4()}", image=image
    )
    agent_id = str(registered["agent_id"])
    assert await db.heartbeat(agent_id, "ready")
    return agent_id


async def _at_work(db: PostgresDB, *, image: str | None = None) -> tuple[str, str]:
    """An agent and the job it was just handed, as a dispatch leaves them."""
    agent_id, job_id = await _agent(db, image=image), await _job(db)
    assert await db.claim_job_for_agent(job_id, agent_id)
    assert await db.heartbeat(agent_id, "working", current_job_id=job_id)
    return agent_id, job_id


async def _free(db: PostgresDB) -> list[str]:
    return [str(row["id"]) for row in await db.get_available_agents(cooldown_seconds=0)]


async def _beat(db: PostgresDB, agent_id: str, status: str, job_id=None) -> dict:
    return await agent_heartbeat(
        MagicMock(),
        agent_id,
        AgentHeartbeat(status=status, current_job_id=job_id, metrics={"memory_mb": 7}),
        dependencies=AgentRegistrationDependencies(
            store=db,
            gitea_client=MagicMock(),
            logger=MagicMock(),
            require_internal=AsyncMock(),
            require_admin=AsyncMock(),
            is_internal_service_call=MagicMock(return_value=True),
            log_security_event=AsyncMock(),
            completion_commands_enabled=lambda: True,
            require_pinned_status_identity=lambda: True,
            thread_uses_pinned_execution=MagicMock(return_value=False),
            thread_accepts_runtime=MagicMock(return_value=False),
            protected_cloud_delivery_state=AsyncMock(return_value=("ready", None)),
            bind_registered_persistent_agent=AsyncMock(),
            slide_thread_grant_on_liveness=AsyncMock(),
            trigger_dispatch=MagicMock(),
            session_subagent_fanout=lambda lane: False,
        ),
    )


class TestTheAgentOfADeletedJob:
    async def test_it_gets_no_other_job_until_it_says_it_is_free(self, db):
        agent_id, deleted = await _at_work(db)
        assert await db.delete_job(deleted)

        assert await db.mark_stuck_working_agents_ready() == 0

        following = await _job(db)
        assert await _free(db) == []
        assert not await db.claim_job_for_agent(following, agent_id)
        assert (await db.get_job(following))["status"] == "created"

        await _beat(db, agent_id, "ready")
        assert await _free(db) == [agent_id]
        assert await db.claim_job_for_agent(following, agent_id)

    async def test_the_job_after_it_gets_an_agent_of_its_own_at_once(
        self, db, no_dispatcher_error
    ):
        _, deleted = await _at_work(db)
        assert await db.delete_job(deleted)
        await db.mark_stuck_working_agents_ready()
        following = await _job(db)
        pool, delivery = dispatch_tests._AgentPool(), dispatch_tests.FakeDelivery()

        await dispatch_tests.dispatch_pending_jobs(
            dependencies=dataclasses.replace(
                dispatch_tests._deps(db, delivery=delivery, agent_provisioner=pool),
                completion_control_boundary=SimpleNamespace(
                    dispatch_guard_kwargs=lambda: {}
                ),
            )
        )

        pool.provision_agent.assert_awaited_once_with(purpose="job")
        delivery.dispatch.assert_not_awaited()
        row = await db.get_job(following)
        assert (row["status"], row["assigned_agent_id"]) == ("created", None)

    async def test_a_heartbeat_that_names_it_is_taken_and_tells_the_agent_to_stop(
        self, db
    ):
        agent_id, deleted = await _at_work(db)
        assert await db.delete_job(deleted)
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE agents SET last_heartbeat = now() - interval '2 minutes'"
            )

        answer = await _beat(db, agent_id, "working", deleted)

        # The word both agent apps stop a run for.
        assert answer["job_status"] == "cancelled"
        assert worker_app._PREEMPTED_JOB_STATUSES[answer["job_status"]] == "cancel"
        assert dual_app._PREEMPTED_JOB_STATUSES[answer["job_status"]] == "cancel"
        assert answer["pending_guidance"] is None
        async with db.acquire() as conn:
            row = await conn.fetchrow(
                "SELECT status, current_job_id, metadata->>'memory_mb' AS memory, "
                "last_heartbeat > now() - interval '1 minute' AS alive "
                "FROM agents WHERE id = $1::uuid",
                agent_id,
            )
        assert dict(row) == {
            "status": "working",
            "current_job_id": None,
            "memory": "7",
            "alive": True,
        }
        assert await db.mark_stuck_working_agents_ready() == 0
        assert await _free(db) == []

    async def test_one_that_names_no_job_any_more_is_released_as_before(self, db):
        """``working`` without a job is the broken state the sweep is for."""
        agent_id, deleted = await _at_work(db)
        assert await db.delete_job(deleted)
        await _beat(db, agent_id, "working")

        assert await db.mark_stuck_working_agents_ready() == 1
        assert await _free(db) == [agent_id]

    async def test_a_heartbeat_for_a_living_job_answers_with_its_status(self, db):
        agent_id, job_id = await _at_work(db)

        answer = await _beat(db, agent_id, "working", job_id)

        assert answer["job_status"] == "processing"
        assert answer["pending_guidance"] == []
        assert str((await db.get_agent(agent_id))["current_job_id"]) == job_id

    async def test_its_pod_does_not_count_as_free_for_the_next_job_of_its_image(
        self, db
    ):
        """An image without a warm pool starts one pod per waiting job, less
        its live pods without work: this one is not without work."""
        provisioner = AgentProvisioner()
        provisioner._db = db
        agent_id, deleted = await _at_work(db, image=CUSTOM_IMAGE)
        await _agent(db, image=CUSTOM_IMAGE)
        assert await provisioner.busy_agent_count_for_image(CUSTOM_IMAGE) == 1

        assert await db.delete_job(deleted)
        assert await provisioner.busy_agent_count_for_image(CUSTOM_IMAGE) == 1

        await _beat(db, agent_id, "ready")
        assert await provisioner.busy_agent_count_for_image(CUSTOM_IMAGE) == 0
