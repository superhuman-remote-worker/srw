"""Jobs that start once at a set time, on real PostgreSQL.

The real routes, the real admission, ``PostgresDB.create_job`` and the loop's
own functions. What costs time after the INSERT (the Git repository) is the
fixture's mock.
"""

import asyncio
import functools
import json
from dataclasses import replace
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import asyncpg
import httpx
import pytest
import pytest_asyncio
from fastapi import HTTPException

from orchestrator import main
from orchestrator.application import jobs as jobs_composition
from orchestrator.database.migrate import run_migrations
from orchestrator.database.postgres import PostgresDB
from orchestrator.database.repositories import scheduled_jobs as rows
from orchestrator.routers import scheduled_jobs as routes
from orchestrator.security import access as access_module
from orchestrator.security import auth as auth_module
from orchestrator.services import (
    deployment_gates,
    notification_service,
    runtime_actor,
    scheduled_jobs,
    session_wake,
    upload_retention,
)
from shared.runtime_actor import RUNTIME_ACTOR_HEADER
from tests.test_job_create_wire import wire  # noqa: F401  (a fixture)
from tests.test_network_tier_admission import THREE

MIGRATIONS = (
    Path(__file__).resolve().parents[1] / "src/orchestrator/database/migrations/app"
)
PATH = "/api/scheduled-jobs"
BERLIN = "Europe/Berlin"
TASK = "Summarise the open issues"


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


async def _user(db, name, **columns):
    user = dict(
        await db.fetchrow(
            "INSERT INTO users(display_name, email, is_approved, is_admin) "
            "VALUES ($1, $2, TRUE, $3) RETURNING *",
            name,
            f"{uuid4().hex}@example.test",
            columns.get("is_admin", False),
        )
    )
    await db.update_user_settings(str(user["id"]), {"timezone": BERLIN})
    return user


class World:
    """One person with a project, a project colleague, a reader, and a stranger."""

    def __init__(self, wire, db, notices):  # noqa: F811
        self.wire, self.db, self.notices = wire, db, notices
        self.users: dict = {}
        self.project = None

    async def create(self):
        for name in ("ada", "bob", "eve", "mallory"):
            self.users[name] = await _user(self.db, name)
        self.users["root"] = await _user(self.db, "root", is_admin=True)
        self.project = await self.new_project(ada="owner", bob="editor", eve="viewer")

    async def new_project(self, **members):
        project = await self.db.create_project(f"p-{uuid4().hex[:8]}")
        for name, role in members.items():
            await self.db.execute(
                "INSERT INTO project_members(project_id, user_id, role) "
                "VALUES ($1, $2, $3)",
                UUID(str(project["id"])),
                self.users[name]["id"],
                role,
            )
        return str(project["id"])

    def id_of(self, name):
        return str(self.users[name]["id"])

    async def call(self, method, path="", **kwargs):
        return await self.request(method, f"{PATH}{path}", **kwargs)

    async def request(self, method, url, *, user="ada", headers=None, **kwargs):
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=self.wire.app), base_url="http://test"
        ) as client:
            return await client.request(
                method,
                url,
                headers={"x-test-user": user, **(headers or {})},
                **kwargs,
            )

    async def plan(self, *, user="ada", headers=None, key=None, request=None, **start):
        body = {
            "request": {
                "description": TASK,
                "project_id": self.project,
                "datasource_ids": [],
                **(request or {}),
            },
            **(start or {"start_in": "3h"}),
        }
        if key:
            body["idempotency_key"] = key
        return await self.call("POST", user=user, headers=headers, json=body)

    async def planned(self, **kwargs):
        answer = await self.plan(**kwargs)
        assert answer.status_code == 200, answer.text
        return answer.json()

    async def session(self, *, user="ada", network=None):
        return str(
            await self.db.fetchval(
                "INSERT INTO threads(user_id, project_id, status, config_name, "
                "network_tier, metadata) VALUES ($1, $2, 'active', 'session_base', "
                "$3, '{}'::jsonb) RETURNING id",
                self.users[user]["id"],
                UUID(self.project),
                network,
            )
        )

    def as_session(self, thread, *, user="ada", **kwargs):
        request = {"thread_id": thread, **kwargs.pop("request", {})}
        headers = {"x-test-internal": "1", "X-MCP-User-Id": self.id_of(user)}
        return self.plan(user=user, headers=headers, request=request, **kwargs)

    async def running_job(self, *, network=None, **columns):
        job = await self.db.create_job(
            description="Manager",
            project_id=self.project,
            user_id=self.id_of("ada"),
            requested_network_tier=network,
            **columns,
        )
        await self.db.execute(
            "UPDATE jobs SET status='processing' WHERE id=$1", job["id"]
        )
        return str(job["id"])

    async def as_job(self, job_id, **kwargs):
        actor = await runtime_actor.mint_worker_runtime_actor(
            self.db, project_id=self.project, user_id=self.id_of("ada"), job_id=job_id
        )
        headers = {
            "x-test-internal": "1",
            RUNTIME_ACTOR_HEADER: actor.access_credential,
            "X-MCP-User-Id": self.id_of("ada"),
            "X-MCP-Scope": f"project:{self.project}",
        }
        return await self.plan(headers=headers, **kwargs)

    async def make_due(self, scheduled_id, *, late=timedelta(0)):
        await self.db.execute(
            "UPDATE scheduled_jobs SET start_at = now() - $2::interval, "
            "next_try_at = now() - $2::interval WHERE id = $1",
            UUID(scheduled_id),
            late,
        )

    @property
    def dependencies(self):
        built = jobs_composition.scheduled_jobs_dependencies(main.app.state.resources)
        return scheduled_jobs.ScheduledJobsDependencies(
            store=built.store, admit=built.admit, notices=self.notices
        )

    async def tick(self, dependencies=None):
        """One pass of the loop: claim what is due and start it."""
        claimed = await rows.claim_due(self.db, 50)
        for row in claimed:
            await scheduled_jobs.start_claimed(row, dependencies or self.dependencies)
        return len(claimed)

    async def run(self, planned, **kwargs):
        """Let its time come. The row and the job (or ``None``) afterwards."""
        await self.make_due(planned["id"], **kwargs)
        await self.tick()
        return await self.look(planned["id"])

    async def look(self, scheduled_id):
        row = await rows.get(self.db, scheduled_id)
        job = await self.db.get_job(str(row["job_id"])) if row["job_id"] else None
        return row, job

    async def count(self, table):
        return await self.db.fetchval(f"SELECT count(*) FROM {table}")

    async def allow_unattended(self, allowed=True):
        await self.db.execute(
            "DELETE FROM capability_grants WHERE scope_id = $1", UUID(self.project)
        )
        if allowed:
            await self.db.execute(
                "INSERT INTO capability_grants(scope_kind, scope_id, key, value_json) "
                "VALUES ('project', $1, 'unattended_operations', 'true'::jsonb)",
                UUID(self.project),
            )

    async def says(self, thread, role="human", content="x"):
        return await self.db.fetchval(
            "INSERT INTO thread_messages(thread_id, role, content, seq, created_at) "
            "VALUES ($1, $2, $3, (SELECT COALESCE(max(seq), 0) + 1 "
            "FROM thread_messages WHERE thread_id = $1), clock_timestamp()) "
            "RETURNING id",
            UUID(thread),
            role,
            content,
        )

    async def reports(self, thread, job):
        """The message a session gets when one of its jobs has ended."""
        text = await session_wake._format_wake_message(self.db, dict(job), thread)
        return await self.says(thread, "event", text)


@pytest_asyncio.fixture
async def world(pg, wire, monkeypatch):  # noqa: F811
    monkeypatch.setenv("WORKSPACE_NETWORK_TIERS", THREE)
    db = PostgresDB(pg["dsn"], min_connections=1, max_connections=10)
    await db.connect()
    try:
        if not pg["migrated"]:
            await run_migrations(db.pool, MIGRATIONS)
            pg["migrated"] = True
        await db.execute("DELETE FROM scheduled_jobs")
        notices = SimpleNamespace(
            record_scheduled_job_failed=AsyncMock(),
            record_scheduled_job_delayed=AsyncMock(),
            resolve_source=AsyncMock(return_value=[]),
        )
        built = World(wire, db, notices)

        async def approved(request, _db):
            user = dict(built.users[request.headers["x-test-user"]])
            if scope := request.headers.get("X-MCP-Scope"):
                user["scopes"] = [scope]
            return user

        for module in (auth_module, access_module, routes):
            monkeypatch.setattr(module, "require_approved_user", approved)
        monkeypatch.setattr(main.app.state.resources, "postgres_db", db)
        # No stored Experts here: every job runs the installed worker profile.
        monkeypatch.setattr(deployment_gates, "is_experts_db_enabled", lambda: False)
        await built.create()
        wire.app.state.scheduled_job_route_dependencies_factory = functools.partial(
            jobs_composition.scheduled_job_route_dependencies, main.app.state.resources
        )
        wire.app.include_router(routes.router)
        monkeypatch.setattr(
            notification_service, "notification_service", notices, raising=True
        )
        yield built
    finally:
        await db.disconnect()


def _text(answer):
    detail = answer.json()["detail"]
    return detail["message"] if isinstance(detail, dict) else detail


@pytest.mark.asyncio
class TestPlanning:
    async def test_is_stored_and_nothing_starts(self, world):
        jobs = await world.count("jobs")
        planned = await world.planned(start_at="2099-01-15T15:00")
        assert planned["state"] == "planned"
        assert planned["start_at"] == "2099-01-15T14:00:00+00:00"
        assert planned["start_local"] == "2099-01-15T15:00:00"
        assert planned["timezone"] == BERLIN
        assert planned["description"] == TASK
        assert planned["message"].startswith(
            "Runs once on Thursday, 15 January 2099 at 15:00 (Europe/Berlin, UTC+1)"
        )
        assert await world.tick() == 0
        assert await world.count("jobs") == jobs
        world.wire.provision.assert_not_awaited()

    async def test_the_check_writes_nothing(self, world):
        async def counts():
            names = [
                r["relname"]
                for r in await world.db.fetch(
                    "SELECT relname FROM pg_class WHERE relkind = 'r' "
                    "AND relnamespace = 'public'::regnamespace"
                )
            ]
            return {n: await world.count(f'public."{n}"') for n in names}

        before = await counts()
        refused = await world.plan(start_at="2001-01-01T10:00")
        assert refused.status_code == 422
        assert await counts() == before
        await world.planned()
        after = await counts()
        assert {n for n in after if after[n] != before[n]} == {"scheduled_jobs"}

    @pytest.mark.parametrize(
        "start, says",
        [
            ({"start_at": "2001-01-01T10:00"}, "Not planned:"),
            ({"start_at": "2099-01-15T15:00", "start_in": "3h"}, "Not planned:"),
            ({"start_at": "2099-01-15T15:00", "timezone": "EST"}, "Not planned:"),
        ],
    )
    async def test_a_time_that_cannot_be(self, world, start, says):
        answer = await world.plan(**start)
        assert answer.status_code == 422 and _text(answer).startswith(says)
        assert await world.count("scheduled_jobs") == 0

    async def test_no_zone_at_all_is_asked_for(self, world):
        await world.db.update_user_settings(world.id_of("ada"), {"timezone": None})
        answer = await world.plan(start_at="2099-01-15T15:00")
        assert answer.status_code == 422 and "time zone" in _text(answer)

    @pytest.mark.parametrize(
        "request_, word",
        [
            ({"ticket": "some-note"}, "ticket"),
            ({"live_session": True}, "live job"),
            ({"idempotency_key": "k"}, "idempotency_key"),
        ],
    )
    async def test_what_cannot_wait(self, world, request_, word):
        answer = await world.plan(request=request_)
        assert answer.status_code == 422, answer.text
        assert _text(answer).startswith("Not planned:") and word in _text(answer)

    async def test_a_sub_job_cannot_wait(self, world):
        parent = await world.running_job()
        headers = {"x-test-internal": "1", "X-MCP-User-Id": world.id_of("ada")}
        answer = await world.plan(headers=headers, request={"parent_job_id": parent})
        assert answer.status_code == 422 and "sub-job" in _text(answer)

    @pytest.mark.parametrize(
        "request_",
        [
            {"network_tier": "home-allowed"},
            {"expert": "no-such-expert"},
            {"expert": "developer", "expert_id": str(uuid4())},
            {"config_override": {"network": {"tier": "home-allowed"}}},
            {"required_deliverables": ["pr:nobody/nothing"]},
            {"project_id": str(uuid4())},
            {"upload_id": "upload_000000000000"},
        ],
    )
    async def test_is_refused_like_a_job_that_starts_now(self, world, request_):
        planned = await world.plan(request=request_)
        now = {"description": TASK, "project_id": world.project, "datasource_ids": []}
        started = await world.request("POST", "/api/jobs", json={**now, **request_})
        assert 400 <= started.status_code < 500, started.text
        assert (planned.status_code, planned.json()) == (
            started.status_code,
            started.json(),
        )
        assert await world.count("scheduled_jobs") == 0

    async def test_a_field_with_a_typing_error_is_refused(self, world):
        body = {"request": {"description": TASK}, "startAt": "2099-01-15T15:00"}
        assert (await world.call("POST", json=body)).status_code == 422

    async def test_a_repeat_says_what_became_of_the_first(self, world):
        planned = await world.planned(key="nightly")
        _, job = await world.run(planned)
        again = await world.planned(key="nightly")
        assert again["id"] == planned["id"] and again["state"] == "started"
        assert again["message"] == f"It already started, as job {job['id']}."
        other = await world.planned(key="weekly")
        await world.call("DELETE", f"/{other['id']}")
        again = await world.planned(key="weekly")
        assert again["state"] == "cancelled"
        assert again["message"] == "It was cancelled and will not run."

    async def test_a_repeat_plans_once(self, world):
        key = uuid4().hex
        answers = await asyncio.gather(*(world.plan(key=key) for _ in range(4)))
        assert [a.status_code for a in answers] == [200] * 4, answers[0].text
        assert len({a.json()["id"] for a in answers}) == 1
        assert await world.count("scheduled_jobs") == 1
        other = await world.plan(key=key, start_in="4h")
        assert other.status_code == 409
        assert other.json()["detail"]["code"] == "idempotency_key_reused"


@pytest.mark.asyncio
class TestStarting:
    async def test_starts_once_as_an_ordinary_job(self, world):
        planned = await world.planned(request={"kickoff_message": "Be brief."})
        row, job = await world.run(planned)
        assert row["state"] == "started" and row["request"] == {}
        assert job["description"] == TASK
        assert job["origin"] == "user" and job["parent_job_id"] is None
        assert str(job["user_id"]) == world.id_of("ada")
        assert str(job["project_id"]) == world.project
        context = json.loads(job["context"])
        assert context["kickoff_message"].startswith(
            "Be brief.\n\nThis job was planned to start on "
        )
        assert " late" not in context["kickoff_message"]
        world.wire.provision.assert_awaited_once()
        assert await world.tick() == 0

    async def test_three_days_late_is_told(self, world):
        _, job = await world.run(await world.planned(), late=timedelta(days=3))
        assert "It started 3 days late" in json.loads(job["context"])["kickoff_message"]

    async def test_two_loops_and_one_row_give_one_job(self, world):
        jobs = await world.count("jobs")
        planned = await world.planned()
        await world.make_due(planned["id"])
        claimed = await asyncio.gather(*(rows.claim_due(world.db, 5) for _ in range(4)))
        assert sorted(len(c) for c in claimed) == [0, 0, 0, 1]
        # And two that both hold it: the first one's claim ran out.
        row = next(c[0] for c in claimed if c)
        await asyncio.gather(
            *(scheduled_jobs.start_claimed(row, world.dependencies) for _ in range(3))
        )
        assert await world.count("jobs") == jobs + 1
        assert (await world.look(planned["id"]))[0]["state"] == "started"

    @pytest.mark.parametrize("how", ["cancelled", "moved", "taken over"])
    async def test_a_try_that_outlasts_its_claim_starts_nothing(self, world, how):
        jobs = await world.count("jobs")
        planned = await world.planned()
        path = f"/{planned['id']}"
        await world.make_due(planned["id"])
        [old] = await rows.claim_due(world.db, 5)
        await world.db.execute(
            "UPDATE scheduled_jobs SET claimed_until = now() - interval '1 second'"
        )
        if how == "cancelled":
            assert (await world.call("DELETE", path)).status_code == 200
        elif how == "moved":
            moved = await world.call("PATCH", path, json={"start_in": "20h"})
            assert moved.status_code == 200, moved.text
        else:
            await rows.claim_due(world.db, 5)
        before, _ = await world.look(planned["id"])
        await scheduled_jobs.start_claimed(old, world.dependencies)
        assert await world.count("jobs") == jobs
        assert (await world.look(planned["id"]))[0] == before
        world.notices.record_scheduled_job_failed.assert_not_awaited()

    async def test_a_cancel_waits_for_a_start_that_is_being_written(self, world):
        planned = await world.planned()
        await world.make_due(planned["id"])
        [row] = await rows.claim_due(world.db, 5)
        await world.db.execute(
            "UPDATE scheduled_jobs SET claimed_until = now() - interval '1 second'"
        )
        async with world.db.acquire() as conn, conn.transaction():
            assert await rows.confirm_claim(conn, row)
            cancel = asyncio.create_task(rows.cancel(world.db, planned["id"]))
            await asyncio.sleep(0.2)
            assert not cancel.done()
        assert await cancel is None

    async def test_a_crash_after_the_insert(self, world):
        """The job is there, but nobody wrote it down."""
        jobs = await world.count("jobs")
        planned = await world.planned()
        await world.make_due(planned["id"])
        [row] = await rows.claim_due(world.db, 5)
        await world.dependencies.admit(
            command=scheduled_jobs._stored_command(row, datetime.now(timezone.utc)),
            user_id=world.id_of("ada"),
            planned=scheduled_jobs._settled_then(row),
        )
        assert await world.tick() == 0  # still claimed
        # It has started, so it can be neither moved nor cancelled.
        await world.db.execute("UPDATE scheduled_jobs SET claimed_until = now()")
        late = await world.call("DELETE", f"/{planned['id']}")
        assert late.status_code == 409
        assert late.json()["detail"]["code"] == "already_started"
        assert await world.tick() == 1
        row, job = await world.look(planned["id"])
        assert row["state"] == "started" and job is not None
        assert await world.count("jobs") == jobs + 1

    async def test_the_answer_was_lost(self, world):
        planned, inner = await world.planned(), world.dependencies

        async def admit(**kwargs):
            await inner.admit(**kwargs)
            raise ConnectionResetError("gone")

        await world.make_due(planned["id"])
        await world.tick(
            scheduled_jobs.ScheduledJobsDependencies(
                store=world.db, admit=admit, notices=world.notices
            )
        )
        row, job = await world.look(planned["id"])
        assert row["state"] == "started" and job is not None

    async def test_an_outage_then_success(self, world):
        planned = await world.planned()
        failing = scheduled_jobs.ScheduledJobsDependencies(
            store=world.db,
            admit=AsyncMock(
                side_effect=[
                    asyncpg.CannotConnectNowError("starting up"),
                    HTTPException(503, "no model"),
                    HTTPException(500, "ours"),
                ]
            ),
            notices=world.notices,
        )
        await world.make_due(planned["id"])
        for minutes in (0, 5, 20):
            await world.db.execute(
                "UPDATE scheduled_jobs SET next_try_at = now(), "
                "first_try_at = now() - $1::interval",
                timedelta(minutes=minutes),
            )
            assert await world.tick(failing) == 1
            row, _ = await world.look(planned["id"])
            assert row["state"] == "planned" and row["claimed_until"] is None
            waits = row["next_try_at"] - datetime.now(timezone.utc)
            wanted = scheduled_jobs.wait_after(timedelta(minutes=minutes))
            assert abs(waits - wanted) < timedelta(seconds=20)
            assert await world.tick() == 0
        # Told once, after a quarter of an hour.
        world.notices.record_scheduled_job_delayed.assert_awaited_once()
        world.notices.record_scheduled_job_failed.assert_not_awaited()
        shown = (await world.call("GET", f"/{planned['id']}")).json()
        assert shown["delayed"] and "problem of its own" in shown["status_text"]

        await world.db.execute("UPDATE scheduled_jobs SET next_try_at = now()")
        await world.tick()
        row, job = await world.look(planned["id"])
        assert row["state"] == "started" and job is not None
        world.notices.resolve_source.assert_awaited_with(
            "scheduled_job", planned["id"], resolved_by="scheduled_jobs"
        )

    async def test_an_outage_while_the_session_is_read(self, world, monkeypatch):
        """The scope check calls every error a denial. This one passes."""
        planned = (await world.as_session(await world.session())).json()
        await world.make_due(planned["id"])
        with monkeypatch.context() as patch:
            patch.setattr(
                type(world.db), "get_thread", AsyncMock(side_effect=OSError("away"))
            )
            await world.tick()
        row, _ = await world.look(planned["id"])
        assert row["state"] == "planned" and row["next_try_at"] > row["start_at"]
        assert (await world.run(planned))[0]["state"] == "started"

    async def test_gives_up_after_a_day(self, world):
        planned = await world.planned()
        await world.make_due(planned["id"])
        await world.db.execute(
            "UPDATE scheduled_jobs SET first_try_at = now() - interval '25 hours'"
        )
        await world.tick(
            scheduled_jobs.ScheduledJobsDependencies(
                store=world.db,
                admit=AsyncMock(side_effect=OSError("away")),
                notices=world.notices,
            )
        )
        row, _ = await world.look(planned["id"])
        assert row["state"] == "failed" and "for a day" in row["status_text"]
        world.notices.record_scheduled_job_failed.assert_awaited_once()

    async def test_access_lost_before_the_start(self, world):
        planned = await world.planned(user="bob")
        await world.db.execute(
            "DELETE FROM project_members WHERE user_id = $1", world.users["bob"]["id"]
        )
        # The fixture answers "editor" for everybody unless the store is asked.
        row, job = await world.run(planned)
        assert row["state"] == "failed" and job is None
        notice = world.notices.record_scheduled_job_failed.await_args.kwargs
        assert notice["user_id"] == world.id_of("bob")
        assert notice["reason"] == row["status_text"] and notice["reason"]
        assert notice["description"] == TASK

    async def test_an_archived_project(self, world):
        planned = await world.planned()
        await world.db.execute(
            "UPDATE projects SET status = 'archived' WHERE id = $1", UUID(world.project)
        )
        row, _ = await world.run(planned)
        assert row["state"] == "failed" and "archived" in row["status_text"].lower()

    async def test_one_bad_row_does_not_stop_the_others(self, world):
        bad, good = await world.planned(), await world.planned()
        await world.db.execute(
            'UPDATE scheduled_jobs SET request = \'{"priority": "high"}\'::jsonb '
            "WHERE id = $1",
            UUID(bad["id"]),
        )
        await world.make_due(bad["id"], late=timedelta(minutes=1))
        await world.make_due(good["id"])
        assert await world.tick() == 2
        row, _ = await world.look(bad["id"])
        assert row["state"] == "failed" and "no longer fits" in row["status_text"]
        assert (await world.look(good["id"]))[0]["state"] == "started"

    async def test_the_loop_runs_and_stops(self, world):
        planned = await world.planned()
        await world.make_due(planned["id"])
        stop = asyncio.Event()
        loop = asyncio.create_task(
            scheduled_jobs.scheduled_jobs_loop(stop, world.dependencies)
        )
        for _ in range(200):
            if (await world.look(planned["id"]))[0]["state"] == "started":
                break
            await asyncio.sleep(0.05)
        stop.set()
        await asyncio.wait_for(loop, 10)
        assert (await world.look(planned["id"]))[0]["state"] == "started"

    async def test_a_zone_with_new_rules_moves_the_start(self, world):
        clock = await world.planned(start_at="2099-01-15T15:00")
        delay = await world.planned(start_in="3h")
        await world.db.execute(
            "UPDATE scheduled_jobs SET start_at = start_at + interval '1 hour', "
            "next_try_at = next_try_at + interval '1 hour'"
        )
        before = (await world.look(delay["id"]))[0]["start_at"]
        assert await scheduled_jobs.rework_start_times(world.db) == 1
        row, _ = await world.look(clock["id"])
        assert row["start_at"] == row["next_try_at"]
        assert row["start_at"].isoformat() == clock["start_at"]
        assert (await world.look(delay["id"]))[0]["start_at"] == before


@pytest.mark.asyncio
class TestChanging:
    async def test_another_time_and_text(self, world):
        planned = await world.planned()
        answer = await world.call(
            "PATCH",
            f"/{planned['id']}",
            json={"start_at": "2099-07-01T08:30", "description": "Something else"},
        )
        assert answer.status_code == 200, answer.text
        changed = answer.json()
        assert changed["start_at"] == "2099-07-01T06:30:00+00:00"
        assert changed["description"] == "Something else"
        assert "at 08:30 (Europe/Berlin, UTC+2)" in changed["message"]
        _, job = await world.run(planned)
        assert job["description"] == "Something else"

    async def test_only_the_text_keeps_the_time(self, world):
        planned = await world.planned(start_at="2099-01-15T15:00")
        answer = await world.call(
            "PATCH", f"/{planned['id']}", json={"description": "Other"}
        )
        assert answer.json()["start_at"] == planned["start_at"]
        assert answer.json()["start_local"] == planned["start_local"]

    async def test_cancel_and_repeat(self, world):
        planned = await world.planned()
        for _ in range(2):
            answer = await world.call("DELETE", f"/{planned['id']}")
            assert answer.status_code == 200 and answer.json()["state"] == "cancelled"
        row, job = await world.run(planned)
        assert row["state"] == "cancelled" and row["request"] == {} and job is None

    async def test_cancel_against_the_claim(self, world):
        planned = await world.planned()
        await world.make_due(planned["id"])
        cancelled, claimed = await asyncio.gather(
            world.call("DELETE", f"/{planned['id']}"), rows.claim_due(world.db, 5)
        )
        # Whoever came first wins, and the other one is told.
        assert (cancelled.status_code == 200) == (claimed == [])
        if claimed:
            assert cancelled.json()["detail"]["code"] == "starting_now"

    async def test_too_late(self, world):
        planned = await world.planned()
        _, job = await world.run(planned)
        for method, kwargs in (("DELETE", {}), ("PATCH", {"json": {"start_in": "1h"}})):
            answer = await world.call(method, f"/{planned['id']}", **kwargs)
            assert answer.status_code == 409
            detail = answer.json()["detail"]
            assert detail["code"] == "already_started"
            assert detail["job_id"] == str(job["id"])

    async def test_a_refused_one_gets_a_new_time_or_is_cleared_away(self, world):
        first, second = await world.planned(), await world.planned()
        await world.db.execute(
            "UPDATE scheduled_jobs SET state = 'failed', status_text = 'why', "
            "settled_at = now(), attempts = 3, first_try_at = now()"
        )
        only_text = await world.call(
            "PATCH", f"/{first['id']}", json={"description": "Other"}
        )
        assert only_text.json()["detail"]["code"] == "failed"
        again = await world.call("PATCH", f"/{first['id']}", json={"start_in": "1h"})
        assert again.status_code == 200, again.text
        assert again.json()["state"] == "planned"
        assert again.json()["status_text"] is None
        assert (await world.run(first))[0]["state"] == "started"
        gone = await world.call("DELETE", f"/{second['id']}")
        assert gone.json()["state"] == "cancelled"
        assert world.notices.resolve_source.await_count == 2

    async def test_two_changes_at_once_keep_both(self, world):
        planned = await world.planned()
        stale, _ = await world.look(planned["id"])
        path = f"/{planned['id']}"
        await world.call("PATCH", path, json={"description": "The new task"})
        await scheduled_jobs.change(
            stale,
            start=scheduled_jobs.StartRequest(start_in="20h"),
            description=None,
            dependencies=world.dependencies,
        )
        row, _ = await world.look(planned["id"])
        assert row["request"]["description"] == "The new task"
        assert row["start_at"] > stale["start_at"]
        assert {**row["request"], "description": TASK} == stale["request"]

    async def test_a_clock_time_for_one_whose_zone_nobody_said(self, world):
        await world.db.execute("UPDATE users SET settings = settings - 'timezone'")
        planned = await world.planned(start_in="3h")
        assert planned["timezone"] == "UTC"
        path, when = f"/{planned['id']}", {"start_at": "2099-01-15T15:00"}
        refused = await world.call("PATCH", path, json=when)
        assert refused.status_code == 422 and "which time zone" in _text(refused)
        berlin = {**when, "timezone": "Europe/Berlin"}
        assert (await world.call("PATCH", path, json=berlin)).status_code == 200
        # From now on the job has a zone.
        later = {"start_at": "2099-01-15T16:00"}
        moved = (await world.call("PATCH", path, json=later)).json()
        assert moved["timezone"] == "Europe/Berlin", moved

    async def test_a_new_time_does_not_help_while_the_reason_is_there(self, world):
        planned = await world.planned()
        archive = "UPDATE projects SET status = $2 WHERE id = $1"
        await world.db.execute(archive, UUID(world.project), "archived")
        assert (await world.run(planned))[0]["state"] == "failed"
        jobs = await world.count("jobs")
        path = f"/{planned['id']}"
        refused = await world.call("PATCH", path, json={"start_in": "1h"})
        assert refused.status_code in (400, 409, 422), refused.text
        assert refused.json()["detail"].startswith("Not planned: ")
        assert "archived" in refused.json()["detail"]
        assert (await world.look(planned["id"]))[0]["state"] == "failed"
        await world.db.execute(archive, UUID(world.project), "active")
        again = await world.call("PATCH", path, json={"start_in": "1h"})
        assert again.status_code == 200, again.text
        assert await world.count("jobs") == jobs  # checked, not created
        assert (await world.run(planned))[0]["state"] == "started"
        assert await world.count("jobs") == jobs + 1


@pytest.mark.asyncio
class TestWhoMaySee:
    async def test_the_rules_of_a_job(self, world):
        planned = await world.planned()
        path = f"/{planned['id']}"
        see = {"ada": 200, "bob": 200, "eve": 200, "root": 200, "mallory": 403}
        for name, status in see.items():
            assert (await world.call("GET", path, user=name)).status_code == status
            listed = await world.call("GET", user=name)
            ids = [r["id"] for r in listed.json()["scheduled_jobs"]]
            assert (planned["id"] in ids) == (status == 200), name
        change = {"eve": 403, "mallory": 403, "bob": 200, "root": 200}
        for name, status in change.items():
            answer = await world.call(
                "PATCH", path, user=name, json={"description": name}
            )
            assert answer.status_code == status, name
        assert (await world.call("DELETE", path, user="eve")).status_code == 403
        assert (await world.call("GET", f"/{uuid4()}")).status_code == 404
        # The person who planned it stays the owner.
        assert (await world.run(planned))[1]["user_id"] == world.users["ada"]["id"]

    async def test_a_project_token_sees_its_project(self, world):
        planned = await world.planned()
        other = await world.new_project(ada="owner")
        headers = {"X-MCP-Scope": f"project:{other}"}
        listed = await world.call("GET", headers=headers)
        assert listed.json()["scheduled_jobs"] == []
        answer = await world.call("GET", f"/{planned['id']}", headers=headers)
        assert answer.status_code == 403

    async def test_the_list_shows_what_is_to_come(self, world):
        later = await world.planned(start_in="5h")
        sooner = await world.planned(start_in="1h")
        done = await world.planned()
        await world.run(done)
        listed = (await world.call("GET")).json()
        assert [r["id"] for r in listed["scheduled_jobs"]] == [
            sooner["id"],
            later["id"],
        ]
        first = listed["scheduled_jobs"][0]
        assert first["user_name"] == "ada" and first["project_name"].startswith("p-")
        assert "request" not in first and not listed["has_more"]
        assert (await world.call("GET", params={"limit": 1})).json()["has_more"]
        started = await world.call("GET", params={"state": "started"})
        assert [r["id"] for r in started.json()["scheduled_jobs"]] == [done["id"]]


@pytest.mark.asyncio
class TestPlannedByOtherWork:
    async def test_a_session_gets_its_job_and_the_report(self, world):
        thread = await world.session(network="no-internet")
        planned = (await world.as_session(thread)).json()
        assert planned["planned_by_thread_id"] == thread, planned
        _, job = await world.run(planned)
        assert job["origin"] == "session"
        assert str(job["created_by_thread_id"]) == thread
        assert job["wake_on_complete"] is True
        assert job["network_tier"] == "no-internet"

    @pytest.mark.parametrize("report, wakes", [(False, False), (True, True)])
    async def test_the_session_decides_about_the_report(self, world, report, wakes):
        thread = await world.session()
        planned = await world.as_session(thread, request={"wake_on_complete": report})
        _, job = await world.run(planned.json())
        assert job["wake_on_complete"] is wakes
        assert str(job["created_by_thread_id"]) == thread

    async def test_the_session_is_gone(self, world):
        thread = await world.session(network="no-internet")
        planned = (await world.as_session(thread)).json()
        # What the foreign key does when the session is deleted.
        await world.db.execute("UPDATE scheduled_jobs SET planned_by_thread_id = NULL")
        row, job = await world.run(planned)
        assert row["state"] == "started", row["status_text"]
        assert job["origin"] == "session" and job["created_by_thread_id"] is None
        assert not job["wake_on_complete"]
        assert job["network_tier"] == "no-internet"

    async def test_an_administrators_session_widens_nothing(self, world):
        thread = await world.session(user="root", network="no-internet")
        answer = await world.as_session(
            thread, user="root", request={"network_tier": "home-allowed"}
        )
        assert answer.status_code == 422, answer.text
        assert "no-internet" in _text(answer)

    async def test_a_job_plans_with_its_own_network_as_the_limit(self, world):
        creator = await world.running_job(network="no-internet")
        planned = (await world.as_job(creator)).json()
        assert planned["planned_by_job_id"] == creator, planned
        # Its creator has ended by then, so its credential is worth nothing.
        await world.db.execute(
            "UPDATE jobs SET status = 'completed' WHERE id = $1", UUID(creator)
        )
        row, job = await world.run(planned)
        assert row["state"] == "started", row["status_text"]
        assert job["origin"] == "job" and job["network_tier"] == "no-internet"
        assert job["parent_job_id"] is None and not job["wake_on_complete"]

    async def test_a_narrower_project_counts_at_the_start(self, world):
        creator = await world.running_job(network="internet-only")
        planned = (await world.as_job(creator)).json()
        await world.db.execute(
            "UPDATE projects SET network_tier = 'no-internet' WHERE id = $1",
            UUID(world.project),
        )
        _, job = await world.run(planned)
        assert job["network_tier"] == "no-internet"


@pytest.mark.asyncio
class TestChains:
    async def _started_by_plan(self, world, **kwargs):
        _, job = await world.run(await world.planned(**kwargs))
        await world.db.execute(
            "UPDATE jobs SET status = 'processing' WHERE id = $1", job["id"]
        )
        return str(job["id"])

    async def test_a_planned_job_plans_only_with_the_grant(self, world):
        job = await self._started_by_plan(world)
        refused = await world.as_job(job)
        assert refused.status_code == 403
        assert _text(refused) == scheduled_jobs.CHAIN_REFUSED
        await world.allow_unattended()
        planned = await world.as_job(job)
        assert planned.status_code == 200, planned.text
        assert (await world.run(planned.json()))[0]["state"] == "started"

    async def test_the_grant_is_taken_away_before_the_start(self, world):
        job = await self._started_by_plan(world)
        await world.allow_unattended()
        planned = (await world.as_job(job)).json()
        await world.allow_unattended(False)
        row, started = await world.run(planned)
        assert row["state"] == "failed" and started is None
        assert row["status_text"] == scheduled_jobs.CHAIN_REFUSED_AT_START

    @pytest.mark.parametrize("edge", ["creator_job_id", "parent_job_id"])
    async def test_a_job_in_between_changes_nothing(self, world, edge):
        first = await self._started_by_plan(world)
        between = await world.running_job()
        await world.db.execute(
            f"UPDATE jobs SET {edge} = $2 WHERE id = $1", UUID(between), UUID(first)
        )
        assert (await world.as_job(between)).status_code == 403

    async def test_a_deleted_job_in_between_changes_nothing(self, world):
        first = await self._started_by_plan(world)
        between = await world.running_job()
        await world.db.execute(
            "UPDATE jobs SET creator_job_id = $2 WHERE id = $1",
            UUID(between),
            UUID(first),
        )
        await world.db.execute("DELETE FROM jobs WHERE id = $1", UUID(first))
        assert (await world.as_job(between)).status_code == 403

    async def test_an_ordinary_job_plans_freely(self, world):
        assert (await world.as_job(await world.running_job())).status_code == 200

    async def test_a_session_after_the_report_of_its_planned_job(self, world):
        thread = await world.session()
        await world.says(thread)
        # Several on a person's word are no chain.
        first, second = [(await world.as_session(thread)) for _ in range(2)]
        assert first.status_code == second.status_code == 200, second.text
        asked_for = await world.running_job(created_by_thread_id=thread)
        _, job = await world.run(first.json())
        await world.reports(thread, job)
        refused = await world.as_session(thread)
        assert refused.status_code == 403
        assert _text(refused) == scheduled_jobs.CHAIN_REFUSED
        # A job the session starts then is no way around it.
        between = await world.running_job(created_by_thread_id=thread)
        assert (await world.as_job(between)).status_code == 403
        # One that a person asked for before the report is not part of it.
        assert (await world.as_job(asked_for)).status_code == 200
        # A person says something: their word counts again, for the session.
        await world.says(thread)
        assert (await world.as_session(thread)).status_code == 200
        assert (await world.as_job(between)).status_code == 403

    @pytest.mark.parametrize(
        "then", ["nothing", "other report", "waiting report", "steered"]
    )
    async def test_a_session_still_at_work_on_a_persons_word(self, world, then):
        thread = await world.session()
        await world.says(thread)
        _, job = await world.run((await world.as_session(thread)).json())
        if then == "other report":
            other = await world.running_job(created_by_thread_id=thread)
            await world.reports(thread, await world.db.get_job(other))
        elif then == "waiting report":
            # It came while the person's turn runs, so nobody has read it yet.
            await world.db.execute(
                "INSERT INTO thread_input_deliveries"
                "(delivery_id, thread_id, message_id, source) "
                "VALUES (gen_random_uuid(), $1, $2, 'officer_wake')",
                UUID(thread),
                await world.reports(thread, job),
            )
        elif then == "steered":
            await world.reports(thread, job)
            await world.says(thread, "correction")
        answer = await world.as_session(thread)
        assert answer.status_code == 200, answer.text


@pytest.mark.asyncio
class TestWhatElseKnowsTheTable:
    async def test_files_of_a_planned_job_are_kept(self, world):
        upload = f"upload_{uuid4().hex[:12]}"
        await world.planned()
        await world.db.execute(
            "UPDATE scheduled_jobs SET request = $1::jsonb",
            json.dumps({"description": TASK, "upload_id": upload}),
        )
        found = await world.db.fetch(
            upload_retention._REFERENCED_IDS_SQL, "(upload_[0-9a-f]+)"
        )
        assert upload in {row["upload_id"] for row in found}

    async def test_the_project_takes_them_along(self, world):
        await world.planned()
        await world.db.execute(
            "DELETE FROM projects WHERE id = $1", UUID(world.project)
        )
        assert await world.count("scheduled_jobs") == 0

    async def test_a_refusal_reaches_the_inbox_and_leaves_it(self, world):
        service = notification_service.NotificationService.__new__(
            notification_service.NotificationService
        )
        service._db, service._available = world.db, True
        service._broadcast = service._broadcast_update = MagicMock()
        dependencies = replace(world.dependencies, notices=service)
        planned = await world.planned(
            request={"description": "\n" + "Water the plants. " * 40 + "\nSecond"}
        )
        await world.db.execute(
            "UPDATE projects SET status = 'archived' WHERE id = $1", UUID(world.project)
        )
        await world.make_due(planned["id"])
        await world.tick(dependencies)

        async def notices():
            return await world.db.fetch(
                "SELECT * FROM notifications WHERE source_id = $1", planned["id"]
            )

        [notice] = await notices()
        assert str(notice["recipient_id"]) == world.id_of("ada")
        assert notice["category"] == notice["source_kind"] == "scheduled_job"
        assert "archived" in notice["body"] and "Europe/Berlin" in notice["body"]
        assert "> Water the plants." in notice["body"]
        assert "Second" not in notice["body"] and notice["resolved_at"] is None
        row = await rows.get(world.db, planned["id"])
        await scheduled_jobs.cancel(row, dependencies=dependencies)
        assert (await notices())[0]["resolved_at"] is not None
