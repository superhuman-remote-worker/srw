"""``idempotency_key`` on ``POST /api/jobs``: one key, one job.

The real route, admission and ``PostgresDB.create_job`` against real
PostgreSQL. The slow part of a creation is the provisioning after the INSERT
(the Git repository and its keys); it is held open here the way a loaded
installation holds it past the client's timeout.
"""

import asyncio
from pathlib import Path
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio

from orchestrator import main
from orchestrator.database.migrate import run_migrations
from orchestrator.database.postgres import PostgresDB
from orchestrator.security import auth as auth_module
from orchestrator.services import deployment_gates
from tests.test_job_create_wire import wire  # noqa: F401  (a fixture)

MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/app"
)


@pytest.fixture(scope="module")
def pg():
    from testcontainers.postgres import PostgresContainer

    with PostgresContainer("pgvector/pgvector:pg15") as container:
        yield {
            "dsn": container.get_connection_url().replace(
                "postgresql+psycopg2://", "postgresql://"
            ),
            "migrated": False,
        }


@pytest_asyncio.fixture
async def api(pg, wire, monkeypatch):  # noqa: F811
    db = PostgresDB(pg["dsn"], min_connections=1, max_connections=10)
    await db.connect()
    try:
        if not pg["migrated"]:
            await run_migrations(db.pool, MIGRATIONS)
            pg["migrated"] = True
        users = {
            name: dict(
                await db.fetchrow(
                    "INSERT INTO users(display_name, email, is_approved) "
                    "VALUES ($1, $2, TRUE) RETURNING *",
                    name,
                    f"{uuid4().hex}@example.test",
                )
            )
            for name in ("ada", "bob")
        }

        async def approved(request, _db):
            return users[request.headers["x-test-user"]]

        monkeypatch.setattr(auth_module, "require_approved_user", approved)
        monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
        # No stored Experts here: every job runs the installed worker profile.
        monkeypatch.setattr(deployment_gates, "is_experts_db_enabled", lambda: False)
        yield Api(wire, db)
    finally:
        await db.disconnect()


class Api:
    def __init__(self, wire, db):  # noqa: F811
        self.wire, self.db = wire, db

    async def create(self, key=None, *, user="ada", **fields):
        body = {
            "description": "Summarise the open issues",
            "datasource_ids": [],
            **fields,
        }
        if key is not None:
            body["idempotency_key"] = key
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.wire.app), base_url="http://test"
        ) as client:
            return await client.post(
                "/api/jobs", json=body, headers={"x-test-user": user}
            )

    async def jobs(self) -> int:
        return await self.db.fetchval("SELECT count(*) FROM jobs")


@pytest.mark.asyncio
async def test_a_repeat_gets_the_job_while_the_first_request_still_runs(api):
    key, started, release = uuid4().hex, asyncio.Event(), asyncio.Event()

    async def slow_provisioning(*, job_row, **_):
        started.set()
        await release.wait()
        return job_row

    api.wire.provision.side_effect = slow_provisioning
    before = await api.jobs()
    first = asyncio.create_task(api.create(key))
    await asyncio.wait_for(started.wait(), 30)

    # The client gave up on the first request and sends it again.
    repeat = await asyncio.wait_for(api.create(key), 30)
    assert repeat.status_code == 200, repeat.text
    assert not first.done()
    release.set()
    answered = await first
    assert answered.status_code == 200, answered.text
    assert repeat.json()["id"] == answered.json()["id"]
    # The same answer, field for field, but for what moves on by itself.
    moving = {"updated_at"}
    assert {k: v for k, v in repeat.json().items() if k not in moving} == {
        k: v for k, v in answered.json().items() if k not in moving
    }
    # And once more after it finished.
    assert (await api.create(key)).json()["id"] == answered.json()["id"]
    assert await api.jobs() == before + 1
    assert api.wire.provision.await_count == 1
    assert api.wire.dispatch.call_count == 1


@pytest.mark.asyncio
async def test_requests_that_race_to_the_insert_create_one_job(api):
    key, before = uuid4().hex, await api.jobs()
    answers = await asyncio.gather(*(api.create(key) for _ in range(5)))
    assert [answer.status_code for answer in answers] == [200] * 5
    assert len({answer.json()["id"] for answer in answers}) == 1
    assert await api.jobs() == before + 1
    assert api.wire.provision.await_count == 1


@pytest.mark.asyncio
async def test_the_key_with_another_body_is_refused(api):
    key = uuid4().hex
    created = await api.create(key)
    assert created.status_code == 200, created.text
    before = await api.jobs()
    refused = await api.create(key, description="Something else")
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "idempotency_key_reused"
    assert await api.jobs() == before


@pytest.mark.asyncio
async def test_a_key_belongs_to_its_caller(api):
    key = uuid4().hex
    mine = await api.create(key)
    theirs = await api.create(key, user="bob", description="Something else")
    assert (mine.status_code, theirs.status_code) == (200, 200)
    assert mine.json()["id"] != theirs.json()["id"]


@pytest.mark.asyncio
async def test_without_a_key_nothing_changes(api):
    first, second = await api.create(), await api.create()
    assert first.json()["id"] != second.json()["id"]


@pytest.mark.asyncio
async def test_a_refused_request_does_not_use_up_its_key(api):
    key = uuid4().hex
    refused = await api.create(key, network_tier="home-allowed")
    assert refused.status_code == 422, refused.text
    created = await api.create(key)
    assert created.status_code == 200, created.text


@pytest.mark.asyncio
async def test_the_key_of_a_deleted_job_does_not_start_the_work_again(api):
    key = uuid4().hex
    created = await api.create(key)
    await api.db.execute("DELETE FROM jobs WHERE id=$1::uuid", created.json()["id"])
    refused = await api.create(key)
    assert refused.status_code == 409
    assert refused.json()["detail"]["code"] == "idempotency_key_job_deleted"


@pytest.mark.asyncio
@pytest.mark.parametrize("key", ["", "k" * 129])
async def test_a_key_has_1_to_128_characters(api, key):
    assert (await api.create(key)).status_code == 422
