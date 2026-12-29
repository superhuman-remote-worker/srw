"""The notification feed of a token restricted to one project, on a real
PostgreSQL.

A notification names what it is about in its stored actions, not its project,
so the statements look the project up. Every category is asked with work of the
token's project, of another one and of none, through the routes: the page, its
cursor, the counts, the detail and everything that answers with the row.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock
from uuid import UUID, uuid4

import asyncpg
import httpx
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.routers import notifications as notification_routes
from orchestrator.services import notification_feed as feed_module
from orchestrator.services.notification_actions import (
    NotificationActionDependencies,
    register_notification_actions,
)
from orchestrator.services.notification_api import NotificationApiDependencies
from orchestrator.services.notification_catalog import (
    CATEGORIES,
    category_spec,
    notification_id,
    serialize_actions,
)
from orchestrator.services.notification_service import NotificationService
from tests._mounted_router import mount_router

SCHEMA_FILE = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "schema_current.sql"
)
T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)
MINE = UUID("aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaaa")
OTHER = UUID("bbbbbbbb-bbbb-4bbb-8bbb-bbbbbbbbbbbb")
PROJECTS = {"mine": MINE, "other": OTHER, "none": None}
TOKEN = [f"project:{MINE}"]
REFUSED = {"detail": "Access denied by MCP token scope"}


@pytest.fixture(scope="module")
def pg_dsn():
    try:
        container = PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"local PostgreSQL container unavailable: {exc}")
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
async def db(pg_dsn, _schema_applied):
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=4)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute(
            "TRUNCATE notifications, threads, jobs, automations, projects, users, "
            "security_events CASCADE"
        )
    try:
        yield store
    finally:
        await store.close()


class World:
    """One person with a job, a session and an automation in each place."""

    def __init__(self, db: PostgresDB):
        self.db = db
        self.user = uuid4()
        self.job: dict[str, str] = {}
        self.session: dict[str, str] = {}
        self.automation: dict[str, str] = {}
        self.count = 0

    async def create(self) -> None:
        async with self.db.acquire() as conn:
            await conn.execute(
                "INSERT INTO users (id, display_name, email) VALUES ($1, 'u', $2)",
                self.user,
                f"{self.user}@example.test",
            )
            for where, project in PROJECTS.items():
                if project:
                    await conn.execute(
                        "INSERT INTO projects (id, name) VALUES ($1, $2)",
                        project,
                        where,
                    )
                self.job[where] = str(
                    await conn.fetchval(
                        "INSERT INTO jobs (description, status, user_id, project_id) "
                        "VALUES ($1, 'pending_review', $2, $3) RETURNING id",
                        where,
                        self.user,
                        project,
                    )
                )
                self.session[where] = str(
                    await conn.fetchval(
                        "INSERT INTO threads (user_id, project_id, config_name, title) "
                        "VALUES ($1, $2, 'session_base', $3) RETURNING id",
                        self.user,
                        project,
                        where,
                    )
                )
                self.automation[where] = str(
                    await conn.fetchval(
                        "INSERT INTO automations (owner_id, project_id, name, "
                        "trigger_type, cron_expr, expert, prompt) "
                        "VALUES ($1, $2, $3, 'cron', '0 * * * *', 'worker_base', 'p') "
                        "RETURNING id",
                        self.user,
                        project,
                        where,
                    )
                )

    async def notify(
        self, category, source_kind, source_id, params, *, recipient=None
    ) -> str:
        self.count += 1
        recipient = str(recipient or self.user)
        nid = str(notification_id("user", recipient, f"k{self.count}"))
        await self.db.insert_notification_once(
            notification_id=nid,
            recipient_kind="user",
            recipient_id=recipient,
            category=category,
            severity="normal",
            subject="s",
            body="b",
            source_kind=source_kind,
            source_id=source_id,
            dedup_key=f"k{self.count}",
            actions=serialize_actions(category_spec(category), params),
            payload={},
        )
        async with self.db.acquire() as conn:
            await conn.execute(
                "UPDATE notifications SET created_at = $2 WHERE id = $1",
                UUID(nid),
                T0 + timedelta(minutes=self.count),
            )
        return nid

    def about(self, where: str) -> list[tuple]:
        """What each producer stores about work in one place."""
        job, session = self.job[where], self.session[where]
        project = str(PROJECTS[where]) if PROJECTS[where] else None
        request = str(uuid4())
        officer = {"thread_id": session, "project_id": project}
        return [
            ("review_queue", "job", job, {"job_id": job}),
            ("budget_exceeded", "job", job, {"job_id": job}),
            ("vm_upgrade", "job", job, {"job_id": job}),
            (
                "vm_upgrade",
                "sudo_request",
                request,
                {"job_id": job, "request_id": request},
            ),
            ("incident", "completion_command", str(uuid4()), {"job_id": job}),
            ("officer_woken", "job", job, {"job_id": job}),
            (
                "officer_still_running",
                "automation",
                self.automation[where],
                {"job_id": job},
            ),
            ("officer_failing", "automation", self.automation[where], {"job_id": job}),
            (
                "officer_wake_failing",
                "officer_wake",
                self.automation[where],
                {"automation_id": self.automation[where]},
            ),
            ("officer_question", "thread", session, officer),
            ("officer_runtime", "thread", session, officer),
            (
                "agent_message",
                "message_thread",
                "ab12cd34",
                {"job_id": job, "thread_id": "ab12cd34"},
            ),
            ("session_wake", "thread", session, {"thread_id": session, "job_id": job}),
            (
                "loop_event",
                "loop",
                str(uuid4()),
                {"loop_id": str(uuid4()), "project_id": project, "job_id": job},
            ),
            (
                "automation_disabled",
                "automation",
                self.automation[where],
                {"automation_id": self.automation[where]},
            ),
            (
                "scheduled_job",
                "scheduled_job",
                request,
                {"scheduled_job_id": request, "project_id": project, "kind": "failed"},
            ),
            (
                "session_permission",
                "permission_request",
                request,
                {"thread_id": session, "request_id": request},
            ),
            (
                "sudo_request",
                "sudo_request",
                request,
                {"request_id": request, "job_id": job, "thread_id": None},
            ),
            (
                "sudo_request",
                "sudo_request",
                request,
                {"request_id": request, "job_id": None, "thread_id": session},
            ),
        ]

    def of_the_account(self) -> list[tuple]:
        """About no work at all."""
        return [
            ("user_registered", "user", str(uuid4()), {"user_id": str(uuid4())}),
            ("chat_executors_unavailable", "chat_pool", "stateless", {}),
            ("ssh_key_added", "ssh_key", str(uuid4()), {}),
        ]


@pytest_asyncio.fixture
async def world(db) -> World:
    built = World(db)
    await built.create()
    return built


@pytest_asyncio.fixture
async def call(db, world, monkeypatch):
    """Requests to the mounted routes as the recipient, over the real store,
    notification service and action handlers."""
    caller = {"id": str(world.user), "is_approved": True}

    async def _approve(_request, _db):
        return dict(caller)

    monkeypatch.setattr(notification_routes, "require_approved_user", _approve)
    notifier = NotificationService.__new__(NotificationService)
    notifier._db = db
    notifier._available = True
    notifier._broadcast_update = MagicMock()
    unused = AsyncMock(side_effect=AssertionError("not a part of reading"))
    register_notification_actions(
        dependencies=NotificationActionDependencies(
            store=db,
            notifier=notifier,
            sudo_gate=SimpleNamespace(_get_request=AsyncMock(return_value=None)),
            kick_officer_event_drain=unused,
            deliver_officer_note=unused,
            route_inbound_reply=unused,
            resolve_job_notifications=unused,
            resume_job_internal=unused,
            approve_job_internal=unused,
            apply_vm_upgrade_decision=unused,
            decide_permission_request=unused,
            job_resume_request=SimpleNamespace,
            job_approve_request=SimpleNamespace,
        )
    )
    app = mount_router(
        notification_routes.router,
        factories={
            "notification_api_dependencies_factory": lambda: (
                NotificationApiDependencies(store=db, notifier=notifier)
            ),
        },
    )

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://test"
    ) as client:

        async def _call(method, path, *, scopes, **kwargs):
            caller["scopes"] = scopes
            return await client.request(method, f"/api/notifications{path}", **kwargs)

        yield _call


async def _everything(world: World) -> tuple[list[str], list[str]]:
    """Every category in every place: (ids of the token's project, all ids)."""
    mine, every = [], []
    for where in PROJECTS:
        for row in world.about(where):
            nid = await world.notify(*row)
            every.append(nid)
            if where == "mine":
                mine.append(nid)
    for row in world.of_the_account():
        every.append(await world.notify(*row))
    return mine, every


UNRESTRICTED = pytest.mark.parametrize(
    "scopes", [None, ["user"], ["all"]], ids=["browser", "user token", "all token"]
)


def test_the_cases_name_every_category():
    world = World(MagicMock())
    world.job = world.session = world.automation = {"mine": "x"}
    named = {row[0] for row in world.about("mine") + world.of_the_account()}
    assert named == set(CATEGORIES)


@pytest.mark.asyncio
async def test_a_project_token_lists_its_project_only(world, call):
    mine, _every = await _everything(world)

    listed, before = [], None
    while True:
        params = {"limit": 5, **({"before": before} if before else {})}
        page = (await call("GET", "", scopes=TOKEN, params=params)).json()
        listed += [item["id"] for item in page["items"]]
        before = page["next_before"]
        if before is None:
            break
        assert len(page["items"]) == 5

    assert listed == mine[::-1]


@pytest.mark.asyncio
async def test_its_counts_are_those_of_its_project(world, call):
    mine, _every = await _everything(world)
    await world.db.mark_notification_read_v2(
        recipient_kind="user", recipient_id=str(world.user), notification_id=mine[0]
    )

    counts = (await call("GET", "", scopes=TOKEN)).json()["counts"]

    assert (counts["pending"], counts["unseen"], counts["unread"]) == (
        len(mine),
        len(mine) - 1,
        len(mine) - 1,
    )
    assert counts["by_category"]["vm_upgrade"] == {"pending": 2, "unseen": 2}
    assert "ssh_key_added" not in counts["by_category"]


@UNRESTRICTED
@pytest.mark.asyncio
async def test_everybody_else_gets_the_whole_feed(world, call, scopes):
    _mine, every = await _everything(world)

    page = (await call("GET", "", scopes=scopes, params={"limit": 200})).json()

    assert [item["id"] for item in page["items"]] == every[::-1]
    assert page["counts"]["pending"] == len(every)


@pytest.mark.asyncio
async def test_a_malformed_project_token_lists_nothing(world, call):
    await _everything(world)
    page = (await call("GET", "", scopes=["project:nonsense"])).json()
    assert page["items"] == []
    assert page["counts"]["pending"] == 0


@pytest.mark.asyncio
async def test_the_filters_still_narrow(world, call):
    await _everything(world)
    page = (
        await call(
            "GET",
            "",
            scopes=TOKEN,
            params={
                "category": "officer_question",
                "source_kind": "thread",
                "source_id": world.session["other"],
            },
        )
    ).json()
    assert page["items"] == []


@pytest.mark.asyncio
async def test_a_row_that_names_work_elsewhere_too_is_outside(world, call):
    mine, session = world.job["mine"], world.session["mine"]
    async with world.db.acquire() as conn:
        two = await conn.fetchval(
            "INSERT INTO threads (user_id, project_id, config_name) "
            "VALUES ($1, $2, 'session_base') RETURNING id",
            world.user,
            MINE,
        )
        await conn.execute(
            "INSERT INTO thread_mounts "
            "(thread_id, mount_kind, target_path, source_kind, source_ref) "
            "VALUES ($1, 'project', 'm', 'project_folder', $2)",
            two,
            OTHER,
        )
    for row in (
        # A session of the project that started a job elsewhere, and the reverse.
        ("session_wake", "thread", session, {"thread_id": session, "job_id": world.job["other"]}),
        ("session_wake", "thread", world.session["other"], {"thread_id": world.session["other"], "job_id": mine}),
        # An older session with two projects.
        ("session_permission", "permission_request", "r", {"thread_id": str(two), "request_id": "r"}),
        # Work that is gone, ids that are none, and a message without its job.
        ("review_queue", "job", "x", {"job_id": str(uuid4())}),
        ("review_queue", "job", "x", {"job_id": "job-1"}),
        ("session_wake", "thread", "x", {"thread_id": "x"}),
        ("agent_message", "message_thread", "ab12cd34", {"thread_id": "ab12cd34"}),
        ("loop_event", "loop", "x", {"project_id": "x"}),
    ):  # fmt: skip
        await world.notify(*row)

    response = await call("GET", "", scopes=TOKEN)

    assert response.status_code == 200, response.text
    assert response.json()["items"] == []


ROUTES = pytest.mark.parametrize(
    ("method", "suffix", "body"),
    [
        ("GET", "", None),
        ("PATCH", "/read", None),
        ("PATCH", "/archive", None),
        ("POST", "/act", "open"),
    ],
    ids=["detail", "read", "archive", "open"],
)


def _body(category: str, body: str | None) -> dict:
    """The act request of the category's button that only opens something."""
    if body is None:
        return {}
    opens = [a.type for a in category_spec(category).actions if "open" in a.type]
    return {"json": {"action_type": opens[0]}} if opens else {}


@ROUTES
@pytest.mark.asyncio
async def test_what_answers_with_a_row_refuses_one_outside_the_project(
    world, call, method, suffix, body
):
    rows = [row for where in ("other", "none") for row in world.about(where)]
    for row in rows + world.of_the_account():
        extra = _body(row[0], body)
        if body and not extra:
            continue
        nid = await world.notify(*row)
        before = await world.db.get_notification(nid)

        response = await call(method, f"/{nid}{suffix}", scopes=TOKEN, **extra)

        assert (response.status_code, response.json()) == (403, REFUSED), row
        assert await world.db.get_notification(nid) == before


@ROUTES
@pytest.mark.parametrize(
    ("scopes", "where"),
    [(TOKEN, "mine"), (["user"], "other"), (None, "none")],
    ids=["its project", "user token", "browser"],
)
@pytest.mark.asyncio
async def test_what_a_caller_may_read_answers_as_before(
    world, call, method, suffix, body, scopes, where
):
    for row in world.about(where):
        extra = _body(row[0], body)
        if body and not extra:
            continue
        nid = await world.notify(*row)
        response = await call(method, f"/{nid}{suffix}", scopes=scopes, **extra)
        assert response.status_code == 200, (row, response.text)
        assert response.json()["notification"]["id"] == nid


@ROUTES
@pytest.mark.parametrize("scopes", [TOKEN, None], ids=["project token", "browser"])
@pytest.mark.asyncio
async def test_a_notification_of_somebody_else_is_not_found(
    world, call, method, suffix, body, scopes
):
    row = world.about("mine")[4]
    nid = await world.notify(*row, recipient=uuid4())
    for unknown in (nid, str(uuid4())):
        response = await call(
            method, f"/{unknown}{suffix}", scopes=scopes, **_body(row[0], body)
        )
        assert response.status_code == 404, response.text


@pytest.mark.asyncio
async def test_a_project_token_marks_only_its_project_seen(world, call):
    mine, every = await _everything(world)

    response = await call("POST", "/seen", scopes=TOKEN, json={"ids": every})
    assert sorted(response.json()["updated"]) == sorted(mine)

    response = await call("POST", "/seen", scopes=None, json={"ids": every})
    assert sorted(response.json()["updated"]) == sorted(set(every) - set(mine))


@pytest.mark.asyncio
async def test_the_live_stream_is_not_open_to_a_project_token(call, monkeypatch):
    """The stream carries every event of its user, content included."""
    subscribe = MagicMock(side_effect=AssertionError("subscribed"))
    monkeypatch.setattr(feed_module.notification_feed, "subscribe_sse", subscribe)

    response = await call("GET", "/events", scopes=TOKEN)

    assert (response.status_code, response.json()) == (403, REFUSED)
    subscribe.assert_not_called()
