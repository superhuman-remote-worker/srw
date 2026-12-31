"""Real-PostgreSQL proof for the whole legion read: its units equal the lists'.

knowledge-base/knowledge/features/legion_view_on_the_new_chat_landing.md,
§ Work packages WP2: "the unit ids equal an oracle per kind", for the same
caller and view. The plain lists cannot be the oracle as they are (the
Automations list shows only one's own; D26 and D27 show more), so each
oracle is a list the product already has, filtered by the spec's rule:

* jobs: the Jobs list's query (``query_jobs``, every origin) narrowed to the
  live statuses, top level, origin not ``bench``, ``lifecycle`` or
  ``automation``, project not being deleted;
* automations: the project listing of ``GET /api/automations?project_id=``
  over the caller's member projects (neither archived nor being deleted),
  plus the caller's own project-less automations; on "All data", every
  automation outside an archived or deleting project, by SQL (no list shows
  them all);
* sessions: the Sessions list without ownerless rows, officer threads,
  sessions without a turn and sessions in hidden projects, filtered by the
  window rule (a turn open, or the last turn ended within 24 hours);
* officers: the roster's commissioned posts in visible projects.

The read runs end to end through ``services.legion.read_legion`` against
``PostgresDB``: one snapshot, every statement, the models map from the
catalogue.
"""

from __future__ import annotations

import json
from collections.abc import Iterable
from datetime import timedelta
from pathlib import Path
from typing import Any
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.database.repositories.legion import (
    EXCLUDED_JOB_ORIGINS,
    LIVE_JOB_STATUSES,
)
from orchestrator.security.access import user_visible_project_ids
from orchestrator.services import legion
from shared.model_makers import stable_color_key

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_FILE = ROOT / "src" / "orchestrator" / "database" / "schema_current.sql"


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
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=3)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute(
            "TRUNCATE thread_events, thread_permission_requests, "
            "sudo_approval_requests, run_queue, session_wake_events, "
            "srw_execution_specs, automations, project_officers, project_members, "
            "jobs, threads, agents, models, projects, users CASCADE"
        )
    try:
        yield store
    finally:
        await store.close()


# --------------------------------------------------------------------------
# Seeding
# --------------------------------------------------------------------------


async def _replica(conn, sql: str, *values: Any) -> Any:
    """Row triggers off: the read is under test, not the writers."""
    async with conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = replica")
        return await conn.fetchval(sql, *values)


async def _user(conn, name: str) -> UUID:
    return await conn.fetchval(
        "INSERT INTO users (display_name, is_approved) VALUES ($1, true) RETURNING id",
        name,
    )


async def _project(
    conn, name: str, *, status: str = "active", personal_of: UUID | None = None
) -> UUID:
    project_id = await conn.fetchval(
        "INSERT INTO projects (name, status, is_default) VALUES ($1, $2, $3) "
        "RETURNING id",
        name,
        status,
        personal_of is not None,
    )
    if personal_of is not None:
        await conn.execute(
            "UPDATE users SET default_project_id = $1 WHERE id = $2",
            project_id,
            personal_of,
        )
    return project_id


async def _member(conn, project: UUID, user: UUID, role: str = "viewer") -> None:
    await conn.execute(
        "INSERT INTO project_members (project_id, user_id, role) VALUES ($1, $2, $3)",
        project,
        user,
        role,
    )


async def _job(
    conn,
    *,
    user: UUID | None,
    project: UUID | None,
    status: str = "created",
    origin: str = "user",
    parent: UUID | None = None,
    context: dict | None = None,
    model: str | None = None,
    age: timedelta = timedelta(hours=1),
) -> UUID:
    resolved = {"agent": {"llm": {"model": model}}} if model else None
    return await conn.fetchval(
        """
        INSERT INTO jobs (description, status, origin, user_id, project_id,
                          parent_job_id, context, resolved_config, created_at)
        VALUES ('a task', $1, $2, $3, $4, $5, COALESCE($6::jsonb, '{}'::jsonb),
                $7::jsonb, now() - $8::interval)
        RETURNING id
        """,
        status,
        origin,
        user,
        project,
        parent,
        json.dumps(context) if context is not None else None,
        json.dumps(resolved) if resolved is not None else None,
        age,
    )


async def _automation(
    conn,
    *,
    owner: UUID,
    project: UUID | None,
    name: str,
    enabled: bool = True,
    trigger_type: str = "cron",
) -> UUID:
    return await conn.fetchval(
        """
        INSERT INTO automations (owner_id, project_id, name, trigger_type,
                                 cron_expr, enabled, expert, prompt,
                                 config_override)
        VALUES ($1, $2, $3, $4, CASE WHEN $4 = 'cron' THEN '0 * * * *' END,
                $5, 'worker_base', 'do it', '{}'::jsonb)
        RETURNING id
        """,
        owner,
        project,
        name,
        trigger_type,
        enabled,
    )


async def _session(
    conn,
    *,
    user: UUID | None,
    project: UUID | None,
    status: str = "active",
    kind: str = "session",
    turns: int = 3,
    metadata: dict | None = None,
    parent: UUID | None = None,
    ended: timedelta | None = None,
    open_turn: bool = False,
) -> UUID:
    """A thread with a finished turn ``ended`` ago, or an open one."""
    thread = await _replica(
        conn,
        """
        INSERT INTO threads (user_id, project_id, status, execution_lane, kind,
                             parent_thread_id, total_turns, last_activity,
                             events_epoch, metadata, title)
        VALUES ($1, $2, $3, 'pinned', $4, $5, $6, now() - $7::interval, 0,
                $8::jsonb, 'A session')
        RETURNING id
        """,
        user,
        project,
        status,
        kind,
        parent,
        turns,
        ended or timedelta(0),
        json.dumps(metadata or {}),
    )
    frames: list[tuple[str, timedelta]] = []
    if ended is not None:
        frames += [("turn.started", ended + timedelta(minutes=1))]
        frames += [("turn.completed", ended), ("ready", ended)]
    if open_turn:
        frames.append(("turn.started", timedelta(minutes=3)))
    for seq, (kind_, age) in enumerate(frames, start=1):
        await _replica(
            conn,
            """
            INSERT INTO thread_events (thread_id, epoch, seq, kind, payload,
                                       created_at)
            VALUES ($1, 0, $2, $3, '{}'::jsonb, now() - $4::interval)
            RETURNING seq
            """,
            thread,
            seq,
            kind_,
            age,
        )
    return thread


async def _model(
    conn,
    model_id: str,
    label: str,
    family: str,
    *,
    color: str | None = None,
    enabled: bool = True,
    access: str = "everyone",
) -> None:
    await conn.execute(
        """
        INSERT INTO models (provider_kind, provider_ref, model_id, display_label,
                            capabilities, family, enabled, access, color)
        VALUES ('system', 'openrouter', $1, $2, ARRAY['chat'], $3, $4, $5, $6)
        """,
        model_id,
        label,
        family,
        enabled,
        access,
        color,
    )


@pytest_asyncio.fixture
async def scene(db):
    """Three people, five projects in every state, and units of every kind
    inside and outside each rule."""
    ids: dict[str, Any] = {}
    async with db.acquire() as conn:
        ada = ids["ada"] = await _user(conn, "Ada")
        bob = ids["bob"] = await _user(conn, "Bob")
        root = ids["root"] = await _user(conn, "Root")

        shared = ids["shared"] = await _project(conn, "Shared")
        ada_home = ids["ada_home"] = await _project(
            conn, "Ada's Project", personal_of=ada
        )
        bob_home = ids["bob_home"] = await _project(
            conn, "Bob's Project", personal_of=bob
        )
        old = ids["old"] = await _project(conn, "Old", status="archived")
        leaving = ids["leaving"] = await _project(conn, "Leaving")
        root_home = ids["root_home"] = await _project(conn, "Root's", personal_of=root)
        await _member(conn, shared, ada, "viewer")
        await _member(conn, shared, bob, "owner")
        await _member(conn, ada_home, ada, "owner")
        await _member(conn, bob_home, bob, "owner")
        await _member(conn, old, ada, "editor")
        await _member(conn, leaving, ada, "editor")
        await _member(conn, root_home, root, "owner")

        # Jobs: units, and rows that never are.
        busy = await _job(
            conn, user=ada, project=shared, status="processing", model="m-known"
        )
        await _job(conn, user=bob, project=shared, status="created")
        await _job(conn, user=bob, project=shared, status="pending_review")
        await _job(conn, user=bob, project=shared, status="paused")
        await _job(conn, user=bob, project=shared, status="completed")
        await _job(conn, user=bob, project=shared, status="created", origin="bench")
        await _job(conn, user=bob, project=shared, status="created", origin="lifecycle")
        await _job(
            conn,
            user=ada,
            project=shared,
            status="processing",
            origin="subjob",
            parent=busy,
        )
        await _job(
            conn, user=ada, project=ada_home, status="created", model="m-deleted"
        )
        await _job(conn, user=ada, project=ada_home, status="waiting_for_reply")
        await _job(conn, user=ada, project=ada_home, status="failed")
        await _job(conn, user=bob, project=bob_home, status="processing")
        await _job(conn, user=bob, project=bob_home, status="created")
        await _job(conn, user=ada, project=old, status="processing")
        await _job(conn, user=ada, project=leaving, status="created")
        await _job(conn, user=ada, project=None, status="created")
        await _job(conn, user=bob, project=None, status="reviewing")
        await _job(conn, user=root, project=root_home, status="waiting")
        # Her own job in a project she is no member of.
        await _job(conn, user=ada, project=bob_home, status="created")

        # Automations, one with a live run (which is no job unit). A ``live``
        # trigger needs a connector (CHECK); the service's suite maps it.
        bob_live = await _automation(conn, owner=bob, project=shared, name="Hourly")
        await _job(
            conn,
            user=bob,
            project=shared,
            status="processing",
            origin="automation",
            context={"automation_id": str(bob_live)},
        )
        await _automation(conn, owner=ada, project=shared, name="Audit")
        await _automation(conn, owner=bob, project=bob_home, name="Bob's checker")
        await _automation(conn, owner=ada, project=None, name="Brief", enabled=False)
        await _automation(conn, owner=bob, project=None, name="Bob's loose one")
        await _automation(conn, owner=ada, project=old, name="Old audit")
        await _automation(conn, owner=ada, project=leaving, name="Leaving audit")

        # Sessions.
        await _session(
            conn, user=ada, project=shared, open_turn=True, ended=timedelta(hours=2)
        )
        await _session(conn, user=ada, project=ada_home, ended=timedelta(hours=2))
        await _session(
            conn, user=ada, project=ada_home, status="ended", ended=timedelta(hours=1)
        )
        await _session(conn, user=ada, project=None, ended=timedelta(hours=3))
        await _session(
            conn, user=ada, project=None, status="ended", ended=timedelta(hours=30)
        )
        await _session(conn, user=ada, project=shared, turns=0)
        await _session(conn, user=ada, project=old, ended=timedelta(hours=1))
        await _session(conn, user=ada, project=leaving, ended=timedelta(hours=1))
        await _session(conn, user=bob, project=shared, open_turn=True)
        await _session(conn, user=None, project=None, open_turn=True)
        await _session(conn, user=root, project=root_home, ended=timedelta(hours=4))
        parent = await _session(
            conn, user=ada, project=shared, ended=timedelta(hours=5)
        )
        await _session(
            conn,
            user=ada,
            project=shared,
            kind="subagent",
            parent=parent,
            open_turn=True,
        )
        officer_thread = await _session(
            conn,
            user=ada,
            project=shared,
            open_turn=True,
            metadata={"config_override": {"officer": {"enabled": True}}},
        )
        await conn.execute(
            "INSERT INTO project_officers (project_id, thread_id) VALUES ($1, $2)",
            shared,
            officer_thread,
        )
        bob_officer = await _session(
            conn,
            user=bob,
            project=bob_home,
            metadata={"config_override": {"officer": {"enabled": True}}},
        )
        await conn.execute(
            "INSERT INTO project_officers (project_id, thread_id) VALUES ($1, $2)",
            bob_home,
            bob_officer,
        )

        await _model(
            conn,
            "m-known",
            "Known Model",
            "claude-opus-5-5",
            color="#AABBCC",
            enabled=False,
            access="restricted",
        )

        # Deleting is marked last: such a project refuses new jobs.
        await conn.execute(
            "UPDATE projects SET deletion_requested_at = now() WHERE id = $1", leaving
        )
    return ids


# --------------------------------------------------------------------------
# Oracles
# --------------------------------------------------------------------------


async def _hidden_projects(db: PostgresDB) -> set[str]:
    async with db.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id FROM projects WHERE status = 'archived' "
            "OR deletion_requested_at IS NOT NULL"
        )
    return {str(row["id"]) for row in rows}


def _scope(user: dict) -> str | None:
    scopes = user.get("scopes") or []
    if scopes and str(scopes[0]).startswith("project:"):
        return str(scopes[0]).split(":", 1)[1]
    return None


async def _oracle_jobs(db: PostgresDB, user: dict) -> set[str]:
    admin = bool(user.get("is_admin"))
    visible = await user_visible_project_ids(user, db)
    result = await db.query_jobs(
        owner_user_id=None if admin else str(user["id"]),
        visible_project_ids=None if admin else [str(p) for p in visible],
        scope_project_id=_scope(user),
        statuses=list(LIVE_JOB_STATUSES),
        limit=1000,
    )
    hidden = await _hidden_projects(db)
    return {
        str(row["id"])
        for row in result.jobs
        if row["parent_job_id"] is None
        and row["origin"] not in EXCLUDED_JOB_ORIGINS
        and str(row["project_id"]) not in hidden
    }


async def _oracle_automations(db: PostgresDB, user: dict) -> set[str]:
    hidden = await _hidden_projects(db)
    scope = _scope(user)
    if user.get("is_admin") and scope is None:
        async with db.acquire() as conn:
            rows = await conn.fetch(
                "SELECT a.id FROM automations a LEFT JOIN projects p "
                "ON p.id = a.project_id WHERE p.id IS NULL OR "
                "(p.status IS DISTINCT FROM 'archived' "
                "AND p.deletion_requested_at IS NULL)"
            )
        return {str(row["id"]) for row in rows}
    if scope is not None:
        projects = {scope}
    else:
        visible = await user_visible_project_ids(user, db)
        projects = {str(p) for p in visible}
    found: set[str] = set()
    for project_id in projects - hidden:
        found |= {a["id"] for a in await db.list_automations(project_id=project_id)}
    if scope is None:
        own = await db.list_automations(owner_id=str(user["id"]))
        found |= {a["id"] for a in own if a.get("project_id") is None}
    return {str(automation_id) for automation_id in found}


async def _oracle_sessions(db: PostgresDB, user: dict) -> set[str]:
    if _scope(user) is not None:
        return set()
    hidden = await _hidden_projects(db)
    threads = (await db.list_threads(user_id=str(user["id"])))["threads"]
    async with db.acquire() as conn:
        in_window = {
            str(row["id"])
            for row in await conn.fetch(
                """
                SELECT t.id FROM threads t
                 WHERE (SELECT max(e.created_at) FROM thread_events e
                         WHERE e.thread_id = t.id
                           AND e.kind IN ('turn.completed', 'turn.error',
                                          'turn.interrupted', 'turn.parked'))
                       >= now() - interval '24 hours'
                    OR (t.status IN ('created', 'active', 'awaiting_user')
                        AND (SELECT e.kind FROM thread_events e
                              WHERE e.thread_id = t.id AND e.epoch = t.events_epoch
                                AND e.kind IN ('turn.started', 'turn.completed',
                                               'turn.error', 'turn.interrupted',
                                               'turn.parked', 'ready')
                              ORDER BY e.seq DESC LIMIT 1) = 'turn.started')
                """
            )
        }
        officer_threads = {
            str(row["thread_id"])
            for row in await conn.fetch(
                "SELECT thread_id FROM project_officers WHERE thread_id IS NOT NULL"
            )
        }
    return {
        str(thread["id"])
        for thread in threads
        if thread["user_id"] is not None
        and str(thread["user_id"]) == str(user["id"])
        and thread["total_turns"] > 0
        and str(thread["id"]) not in officer_threads
        and str(thread.get("project_id")) not in hidden
        and str(thread["id"]) in in_window
    }


async def _oracle_officers(db: PostgresDB, user: dict) -> set[str]:
    visible = await user_visible_project_ids(user, db)
    posts = await db.list_project_officer_posts(
        None if visible == "all" else [str(p) for p in visible]
    )
    hidden = await _hidden_projects(db)
    return {
        str(post["thread_id"])
        for post in posts
        if post["thread_id"] is not None
        and post["thread_status"] != "ended"
        and str(post["project_id"]) not in hidden
    }


async def _read(db: PostgresDB, user: dict, **params: Any) -> dict[str, Any]:
    return await legion.read_legion(
        user,
        dependencies=legion.LegionDependencies(store=db),
        **{"dots": 200, **params},
    )


def _ids(answer: dict[str, Any], kind: str) -> set[str]:
    return {
        unit["id"]
        for century in answer["centuries"]
        for unit in century["units"]
        if unit["kind"] == kind
    }


def _officers(answer: dict[str, Any]) -> set[str]:
    return {
        century["officer"]["thread_id"]
        for century in answer["centuries"]
        if century["officer"] is not None
    }


def _users(scene: dict[str, Any]) -> Iterable[tuple[str, dict[str, Any]]]:
    yield "member", {"id": str(scene["ada"]), "is_admin": False}
    yield "admin-all-data", {"id": str(scene["root"]), "is_admin": True}
    yield (
        "admin-only-my-data",
        {"id": str(scene["root"]), "is_admin": False, "real_is_admin": True},
    )
    yield (
        "mcp-project-scope",
        {
            "id": str(scene["ada"]),
            "is_admin": False,
            "auth_method": "mcp",
            "scopes": [f"project:{scene['shared']}"],
        },
    )


# --------------------------------------------------------------------------
# Tests
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_unit_ids_equal_an_oracle_per_kind_for_every_viewer(db, scene):
    for label, user in _users(scene):
        answer = await _read(db, user)

        assert _ids(answer, "job") == await _oracle_jobs(db, user), label
        assert _ids(answer, "automation") == await _oracle_automations(db, user), label
        assert _ids(answer, "session") == await _oracle_sessions(db, user), label
        assert _officers(answer) == await _oracle_officers(db, user), label
        # Every unit is drawn (dots=200), so the totals are the units shown.
        shown = sum(len(c["units"]) for c in answer["centuries"])
        assert answer["totals"]["units"] == shown, label
        assert all(c["more"]["count"] == 0 for c in answer["centuries"]), label


@pytest.mark.asyncio
async def test_the_oracles_are_not_empty_and_tell_the_viewers_apart(db, scene):
    """A guard on the guard: each oracle sees something, and the views
    differ where the spec says they do."""
    member, admin, shadowed, scoped = (user for _, user in _users(scene))

    member_jobs = await _oracle_jobs(db, member)
    admin_jobs = await _oracle_jobs(db, admin)
    # Shared: four; Ada's: two; her own job in Bob's project; her loose one.
    assert len(member_jobs) == 8
    # Everyone's, outside the archived and the deleting project.
    assert len(admin_jobs) == 12 and member_jobs < admin_jobs
    # The admin on "Only my data": his own and his member projects' only.
    assert len(await _oracle_jobs(db, shadowed)) == 1
    assert len(await _oracle_jobs(db, scoped)) == 4
    assert len(await _oracle_automations(db, member)) == 3
    assert len(await _oracle_automations(db, admin)) == 5
    assert len(await _oracle_automations(db, scoped)) == 2
    assert len(await _oracle_sessions(db, member)) == 5
    assert len(await _oracle_sessions(db, admin)) == 1
    assert await _oracle_sessions(db, scoped) == set()
    assert len(await _oracle_officers(db, member)) == 1
    assert len(await _oracle_officers(db, admin)) == 2


@pytest.mark.asyncio
async def test_the_frames_names_owners_and_views_come_from_the_store(db, scene):
    member = {"id": str(scene["ada"]), "is_admin": False}
    admin = {"id": str(scene["ada"]), "is_admin": True}

    mine = await _read(db, member)
    everything = await _read(db, admin)

    assert mine["view"] == "mine" and everything["view"] == "all"
    names = {c["project_name"]: c["owner_name"] for c in everything["centuries"]}
    assert names["Bob's Project"] == "Bob"
    assert names["Ada's Project"] is None  # the caller's own
    assert names["Shared"] is None
    assert None in names  # the "No project" frame
    assert "Old" not in names and "Leaving" not in names
    shared = next(c for c in mine["centuries"] if c["project_name"] == "Shared")
    # Its turn is open, but no agent is bound to its thread: asleep.
    assert (shared["officer"]["state"], shared["officer"]["detail"]) == (
        "standing_by",
        "asleep",
    )
    assert shared["officer"]["can_open_session"] is True


@pytest.mark.asyncio
async def test_the_models_map_reads_disabled_and_restricted_rows_and_misses(db, scene):
    answer = await _read(db, {"id": str(scene["ada"]), "is_admin": False})

    assert answer["models"] == {
        "m-deleted": {
            "label": "m-deleted",
            "maker": None,
            "color": {"custom": None, "default": stable_color_key("m-deleted")},
            "in_catalog": False,
        },
        "m-known": {
            "label": "Known Model",
            "maker": "anthropic",
            "color": {"custom": "#aabbcc", "default": "copper"},
            "in_catalog": True,
        },
    }


@pytest.mark.asyncio
async def test_a_frame_read_and_a_capped_read_agree_with_the_full_one(db, scene):
    member = {"id": str(scene["ada"]), "is_admin": False}
    full = await _read(db, member)
    shared_id = str(scene["shared"])
    shared = next(c for c in full["centuries"] if c["project_id"] == shared_id)

    one = await _read(db, member, project=shared_id)
    capped = await _read(db, member, project=shared_id, dots=1)

    assert one["centuries"] == [shared]
    (frame,) = capped["centuries"]
    assert frame["units"] == shared["units"][:1]
    assert frame["more"]["count"] == len(shared["units"]) - 1
    assert sum(frame["more"]["by_state"].values()) == frame["more"]["count"]
    assert one["totals"] == full["totals"] == capped["totals"]
    # Bob's personal project is a frame for Ada only through her own job in it.
    foreign = str(scene["bob_home"])
    (bobs,) = (await _read(db, member, project=foreign))["centuries"]
    assert [unit["kind"] for unit in bobs["units"]] == ["job"]
    assert bobs == next(c for c in full["centuries"] if c["project_id"] == foreign)
    # A project she has nothing in is no frame, and its name is never sent.
    root_home = str(scene["root_home"])
    nothing = await _read(db, member, project=root_home)
    assert nothing["centuries"] == []
    assert "Root's" not in json.dumps(nothing)


@pytest.mark.asyncio
async def test_named_officers_share_a_row_without_counting_automation_halves(db):
    async with db.acquire() as conn:
        user = await _user(conn, "One")
        outsider = await _user(conn, "Two")
        project = await _project(conn, "Roster")
        await _member(conn, project, user, "owner")
        ordinary = await _automation(conn, owner=user, project=project, name="Ordinary")
        for name in ("resting", "busy", "held", "dry"):
            for role in ("wake", "worker"):
                aid = await _automation(
                    conn,
                    owner=user,
                    project=project,
                    name=f"{name}-{role}",
                    enabled=name != "held" and (name != "dry" or role == "wake"),
                    trigger_type="cron" if role == "wake" else "manual",
                )
                await conn.execute(
                    """
                    UPDATE automations SET officer=$2, officer_role=$3,
                        next_run_at=now()+interval '20 minutes',
                        config_override='{"llm":{"model":"configured"}}' WHERE id=$1
                """,
                    aid,
                    name,
                    role,
                )
                if (name, role) in (
                    ("busy", "worker"),
                    ("resting", "wake"),
                    ("dry", "worker"),
                ):
                    job = await _job(
                        conn,
                        user=user,
                        project=project,
                        status="pending_review" if name == "dry" else "processing",
                        origin="wake_check" if role == "wake" else "automation",
                        model="actual",
                    )
                    await conn.execute(
                        "UPDATE jobs SET automation_id=$2, officer_role=$3 WHERE id=$1",
                        job,
                        aid,
                        role,
                    )
    answer = await _read(db, {"id": str(user), "is_admin": False})
    (frame,) = answer["centuries"]
    assert answer["totals"]["officers"] == 4
    assert [unit["id"] for unit in frame["units"]] == [str(ordinary)]
    officers = {o["name"]: o for o in frame["officers"]}
    assert list(officers) == ["busy", "dry", "held", "resting"]
    assert officers["busy"]["detail"] == "awake"
    assert officers["busy"]["model"] == "actual"
    assert officers["busy"]["since"]
    assert officers["held"]["detail"] == "held"
    assert officers["held"]["next_wake_at"] is None
    for name in ("resting", "dry"):
        assert officers[name]["detail"] == "asleep"
        assert officers[name]["next_wake_at"]
        assert officers[name]["model"] == "configured"
    assert all(
        not o["can_open_session"] and not o["thread_id"] for o in officers.values()
    )
    for viewer in (
        {"id": str(outsider)},
        {"id": str(user), "auth_method": "mcp", "scopes": [f"project:{uuid4()}"]},
    ):
        scoped = await _read(db, {**viewer, "is_admin": False})
        assert scoped["totals"]["officers"] == 0
