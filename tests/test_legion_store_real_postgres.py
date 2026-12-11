"""Real-PostgreSQL proof for the legion read's job and automation statements.

The service's tests mock the store; only a real server proves what the
statements decide: which jobs are units and what each one carries, the
paused three-way split, whose units a caller sees, the per-frame cap, the
automation's most urgent run, and the plan the units statement keeps once a
pooled connection has run it often (knowledge-base/knowledge/features/
legion_view_on_the_new_chat_landing.md, § Data, "The SQL shape (measured)").

Times are printed (run with ``-s``), never asserted.
"""

from __future__ import annotations

import json
import re
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any, Iterator
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from testcontainers.postgres import PostgresContainer

from orchestrator.database.postgres import PostgresDB
from orchestrator.database.repositories import legion
from orchestrator.database.repositories.legion import LegionViewer
from orchestrator.services.container_lifecycle_view import (
    container_job_lifecycle_view,
)

ROOT = Path(__file__).resolve().parents[1]
SCHEMA_FILE = ROOT / "src" / "orchestrator" / "database" / "schema_current.sql"
INDEX_MIGRATION = (
    ROOT
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "app"
    / "0597_jobs_live_top_level_idx.notx.sql"
)
TERMINAL_STATUSES = {"completed", "failed", "cancelled"}


def _squash(text: str) -> str:
    return re.sub(r"\s+", " ", text).replace("( ", "(").replace(" )", ")").strip()


# --------------------------------------------------------------------------
# The texts stay in step with the index (no server needed)
# --------------------------------------------------------------------------


def test_the_statements_and_the_index_name_the_same_rank_statuses_and_columns():
    index = _squash(INDEX_MIGRATION.read_text())
    assert _squash(legion.job_rank_sql()) in index
    live = "status IN " + legion.sql_list(legion.LIVE_JOB_STATUSES)
    assert f"WHERE parent_job_id IS NULL AND {live}" in index
    assert "INCLUDE (status, user_id, origin)" in index
    assert "(project_id, " + _squash(legion.job_rank_sql()) in index
    assert "created_at DESC, id DESC)" in index

    viewer = LegionViewer(user_id=str(uuid4()), all_data=False)
    units = legion.job_units_statement(
        viewer, project_ids=[str(uuid4())], include_no_project=True, dots=9
    )
    assert units is not None
    for sql in (
        legion.job_counts_statement(viewer)[0],
        units[0],
        legion.automations_statement(viewer)[0],
    ):
        # Literal lists, never a bound status or origin list: a parameter
        # cannot match the partial index's predicate.
        assert "status = ANY" not in sql
        assert "origin = ANY" not in sql
    assert _squash(legion.job_rank_sql("j")) in _squash(units[0])
    assert "j.status IN " + legion.sql_list(legion.LIVE_JOB_STATUSES) in units[0]


def test_an_empty_request_reads_nothing_and_a_scope_has_no_no_project_frame():
    scope = str(uuid4())
    viewer = LegionViewer(user_id=str(uuid4()), all_data=False, project_scope=scope)
    assert (
        legion.job_units_statement(
            viewer, project_ids=[str(uuid4())], include_no_project=True, dots=9
        )
        is None
    )
    sql, values = legion.job_units_statement(
        viewer, project_ids=[scope], include_no_project=True, dots=9
    )
    assert "project_id IS NULL" not in sql
    assert values[-1] == [UUID(scope)]
    with pytest.raises(ValueError):
        legion.job_units_statement(
            viewer, project_ids=[scope], include_no_project=False, dots=0
        )


def _input_combinations() -> Iterator[tuple[LegionViewer, list[str], bool]]:
    """Every viewer shape with every frame request the service can make."""
    scope, other = str(uuid4()), str(uuid4())
    for all_data in (False, True):
        for project_scope in (None, scope):
            viewer = LegionViewer(str(uuid4()), all_data, project_scope)
            for frames in ([], [other], [scope], [scope, other]):
                for include_no_project in (False, True):
                    yield viewer, frames, include_no_project


def _statements() -> Iterator[tuple[str, str, list]]:
    for viewer, frames, include_no_project in _input_combinations():
        label = f"{viewer} frames={len(frames)} no_project={include_no_project}"
        units = legion.job_units_statement(
            viewer, project_ids=frames, include_no_project=include_no_project, dots=9
        )
        if units is not None:
            yield f"units {label}", *units
        yield f"counts {viewer}", *legion.job_counts_statement(viewer)
        yield f"automations {viewer}", *legion.automations_statement(viewer)


def test_every_bound_value_is_named_by_its_statement_for_every_input():
    """A value bound but never named has no type: PostgreSQL refuses the
    statement (an "All data" admin's "No project" list did, 2026-12-07)."""
    for label, sql, values in _statements():
        named = {int(n) for n in re.findall(r"\$(\d+)", sql)}
        assert named == set(range(1, len(values) + 1)), label


# --------------------------------------------------------------------------
# Server fixtures
# --------------------------------------------------------------------------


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
    # Installations build the index from the migration, whose expression the
    # catalog keeps in another form than a schema dump reloads it in; the
    # plans below are the production form's.
    conn = await asyncpg.connect(pg_dsn)
    try:
        await conn.execute("DROP INDEX idx_jobs_live_top_level")
        await conn.execute(INDEX_MIGRATION.read_text())
    finally:
        await conn.close()


@pytest_asyncio.fixture
async def db(pg_dsn, _schema_applied, monkeypatch):
    monkeypatch.setenv("EXPERTS_DB_ENABLED", "false")
    store = PostgresDB(connection_string=pg_dsn, min_connections=1, max_connections=3)
    await store.connect()
    async with store.acquire() as conn:
        await conn.execute(
            "TRUNCATE sudo_approval_requests, srw_execution_specs, automations, "
            "jobs, project_members, projects, users CASCADE"
        )
    try:
        yield store
    finally:
        await store.close()


# --------------------------------------------------------------------------
# Seeding
# --------------------------------------------------------------------------


async def _user(conn, name: str) -> UUID:
    return await conn.fetchval(
        "INSERT INTO users (display_name, is_approved) VALUES ($1, true) RETURNING id",
        name,
    )


async def _project(
    conn,
    name: str,
    *,
    status: str = "active",
    personal_of: UUID | None = None,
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
    title: str | None = None,
    description: str = "a task",
    context: dict | None = None,
    config_override: dict | None = None,
    resolved_config: dict | None = None,
    freeze_data: dict | None = None,
    age: timedelta = timedelta(0),
) -> UUID:
    return await conn.fetchval(
        """
        INSERT INTO jobs (description, title, status, origin, user_id, project_id,
                          parent_job_id, context, config_override,
                          resolved_config, freeze_data, created_at)
        VALUES ($1, $2, $3, $4, $5, $6, $7, COALESCE($8::jsonb, '{}'::jsonb),
                $9::jsonb, $10::jsonb, $11::jsonb, now() - $12::interval)
        RETURNING id
        """,
        description,
        title,
        status,
        origin,
        user,
        project,
        parent,
        json.dumps(context) if context is not None else None,
        json.dumps(config_override) if config_override is not None else None,
        json.dumps(resolved_config) if resolved_config is not None else None,
        json.dumps(freeze_data) if freeze_data is not None else None,
        age,
    )


async def _bulk_jobs(
    conn,
    count: int,
    *,
    user: UUID | None,
    project: UUID | None,
    status: str = "created",
    origin: str = "user",
    age: timedelta = timedelta(0),
) -> None:
    """``count`` plain jobs, newest first by one second each, from ``age``
    back. The row triggers stay off for bulk rows (``replica``): they take a
    lock per row, and twenty thousand overflow the lock table."""
    async with conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = replica")
        await conn.execute(
            """
            INSERT INTO jobs (description, status, origin, user_id, project_id,
                              created_at)
            SELECT 'bulk ' || g, $1, $2, $3, $4,
                   now() - $5::interval - g * interval '1 second'
              FROM generate_series(1, $6) AS g
            """,
            status,
            origin,
            user,
            project,
            age,
            count,
        )


async def _replica_insert(conn, sql: str, *values: Any) -> None:
    """A bulk INSERT with the row triggers off, as :func:`_bulk_jobs`."""
    async with conn.transaction():
        await conn.execute("SET LOCAL session_replication_role = replica")
        await conn.execute(sql, *values)


async def _settle(conn) -> None:
    """What autovacuum does to a steady table: statistics, visibility map."""
    await conn.execute("VACUUM ANALYZE")


async def _sudo(conn, job: UUID, *, expired: bool = False) -> None:
    await conn.execute(
        """
        INSERT INTO sudo_approval_requests
            (job_id, vm_name, command, requesting_user, status, expires_at)
        VALUES ($1, 'vm', 'apt-get install jq', 'agent', 'pending',
                now() + CASE WHEN $2 THEN interval '-1 minute'
                             ELSE interval '5 minutes' END)
        """,
        job,
        expired,
    )


def _srw_resolved(llm: dict) -> dict:
    return {
        "spec": {
            "execution": {
                "expert": {
                    "inline": {
                        "runtime": {"config": {"resolved": {"agent": {"llm": llm}}}}
                    }
                }
            }
        }
    }


async def _spec(conn, job: UUID, llm: dict, *, adapter: str = "srw/v1") -> None:
    await conn.execute(
        """
        INSERT INTO srw_execution_specs
            (work_kind, work_id, document, resolved, revision, harness_adapter)
        VALUES ('Job', $1, '{}'::jsonb, $2::jsonb, $3, $4)
        """,
        job,
        json.dumps(_srw_resolved(llm)),
        str(uuid4()),
        adapter,
    )


async def _automation(
    conn,
    *,
    owner: UUID,
    project: UUID | None,
    name: str,
    enabled: bool = True,
    trigger_type: str = "cron",
    model: str | None = None,
    last_job: UUID | None = None,
    last_status: str | None = None,
    next_run_at: datetime | None = None,
) -> UUID:
    return await conn.fetchval(
        """
        INSERT INTO automations (owner_id, project_id, name, trigger_type,
                                 cron_expr, event_filter, enabled, expert, prompt,
                                 config_override, next_run_at, last_job_id,
                                 last_status)
        VALUES ($1, $2, $3, $4,
                CASE WHEN $4 = 'cron' THEN '0 * * * *' END,
                CASE WHEN $4 = 'event' THEN '{}'::jsonb END,
                $5, 'worker_base', 'do it', $6::jsonb, $7, $8, $9)
        RETURNING id
        """,
        owner,
        project,
        name,
        trigger_type,
        enabled,
        json.dumps({"llm": {"model": model}} if model else {}),
        next_run_at,
        last_job,
        last_status,
    )


async def _run(
    conn,
    automation: UUID,
    *,
    owner: UUID,
    project: UUID | None,
    status: str,
    age: timedelta = timedelta(0),
    **extra: Any,
) -> UUID:
    return await _job(
        conn,
        user=owner,
        project=project,
        status=status,
        origin="automation",
        context={"automation_id": str(automation), **extra.pop("context", {})},
        age=age,
        **extra,
    )


def _ids(units) -> set[str]:
    return {unit.id for unit in units}


def _counts(rows) -> dict[tuple[str | None, str, str | None], int]:
    return {(r.project_id, r.status, r.paused_kind): r.count for r in rows}


def _nodes(plan: dict) -> Iterator[dict]:
    yield plan
    for child in plan.get("Plans", []):
        yield from _nodes(child)


async def _explain(conn, sql: str, values: list) -> dict:
    raw = await conn.fetchval("EXPLAIN (ANALYZE, FORMAT JSON) " + sql, *values)
    return (json.loads(raw) if isinstance(raw, str) else raw)[0]


def _jobs_scans(plan: dict) -> list[dict]:
    return [node for node in _nodes(plan) if node.get("Relation Name") == "jobs"]


def _jobs_rows_read(plan: dict) -> int:
    """Rows every ``jobs`` scan of the plan produced or filtered out."""
    return sum(
        (node["Actual Rows"] + node.get("Rows Removed by Filter", 0))
        * node["Actual Loops"]
        for node in _jobs_scans(plan)
    )


def _bad_plan_nodes(plan: dict) -> list[str]:
    """A ``jobs`` Seq Scan, or the caller's history through idx_jobs_user_id."""
    bad = []
    for node in _nodes(plan):
        if node.get("Node Type") == "Seq Scan" and node.get("Relation Name") == "jobs":
            bad.append("Seq Scan on jobs")
        if node.get("Index Name") == "idx_jobs_user_id":
            bad.append(f"{node['Node Type']} on idx_jobs_user_id")
    return bad


# --------------------------------------------------------------------------
# The snapshot and the vocabulary
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_the_snapshot_is_one_read_only_repeatable_read_without_jit_or_generic_plans(
    db,
):
    async with db.legion_snapshot() as conn:
        assert await conn.fetchval("SHOW transaction_isolation") == "repeatable read"
        assert await conn.fetchval("SHOW transaction_read_only") == "on"
        assert await conn.fetchval("SHOW jit") == "off"
        assert await conn.fetchval("SHOW plan_cache_mode") == "force_custom_plan"

    async with db.acquire() as conn:
        with pytest.raises(RuntimeError):
            await db.get_legion_job_counts(conn, LegionViewer(str(uuid4()), True))


@pytest.mark.asyncio
async def test_the_live_statuses_and_the_terminal_ones_are_the_whole_check(db):
    async with db.acquire() as conn:
        definition = await conn.fetchval(
            "SELECT pg_get_constraintdef(oid) FROM pg_constraint "
            "WHERE conname = 'valid_status' AND conrelid = 'public.jobs'::regclass"
        )
    allowed = set(re.findall(r"'([a-z_]+)'::character varying", definition))
    assert allowed == set(legion.LIVE_JOB_STATUSES) | TERMINAL_STATUSES


# --------------------------------------------------------------------------
# What a job unit is, and what it carries
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_each_live_status_and_each_paused_kind_returns_its_facts(db):
    asked_at = datetime(2026, 12, 3, 7, 55, tzinfo=timezone.utc)
    async with db.acquire() as conn:
        caller = await _user(conn, "Caller")
        project = await _project(conn, "Platform")
        await _member(conn, project, caller, "editor")

        def job(status: str, **kwargs: Any):
            return _job(conn, user=caller, project=project, status=status, **kwargs)

        by_status = {
            status: await job(status, age=timedelta(minutes=index))
            for index, status in enumerate(
                ("created", "processing", "reviewing", "waiting", "pending_review")
            )
        }
        asked = await job(
            "waiting_for_reply",
            freeze_data={"freeze_type": "message", "timestamp": asked_at.isoformat()},
        )
        naive = await job(
            "waiting_for_reply",
            freeze_data={"timestamp": "2026-12-03T07:55:00"},
        )
        held = await job("paused", context={"_operator_pause_hold": {"version": 1}})
        archived = await job("paused", freeze_data={"freeze_type": "project_archived"})
        sudo = await job("paused")
        await _sudo(conn, sudo)
        system = await job("paused")
        expired = await job("paused")
        await _sudo(conn, expired, expired=True)
        held_and_sudo = await job(
            "paused", context={"_operator_pause_hold": {"version": 1}}
        )
        await _sudo(conn, held_and_sudo)
        for status in TERMINAL_STATUSES:
            await job(status)

    viewer = LegionViewer(str(caller), all_data=False)
    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn, viewer, project_ids=[str(project)], include_no_project=True, dots=50
        )
        counts = await db.get_legion_job_counts(conn, viewer)

    by_id = {unit.id: unit for unit in units}
    assert set(by_id) == {
        str(job_id)
        for job_id in (
            *by_status.values(),
            asked,
            naive,
            held,
            archived,
            sudo,
            system,
            expired,
            held_and_sudo,
        )
    }
    for status, job_id in by_status.items():
        assert by_id[str(job_id)].status == status
        assert by_id[str(job_id)].paused_kind is None
    assert by_id[str(asked)].reply_requested_at == asked_at
    assert by_id[str(naive)].reply_requested_at is None
    assert by_id[str(held)].paused_kind == legion.PAUSED_HELD
    assert by_id[str(archived)].paused_kind == legion.PAUSED_ARCHIVED
    assert by_id[str(sudo)].paused_kind == legion.PAUSED_SUDO
    assert by_id[str(system)].paused_kind == legion.PAUSED_SYSTEM
    assert by_id[str(expired)].paused_kind == legion.PAUSED_SYSTEM
    # The hold wins over a pending request: the job waits for its Resume.
    assert by_id[str(held_and_sudo)].paused_kind == legion.PAUSED_HELD
    assert all(unit.project_id == str(project) for unit in units)
    assert all(unit.user_id == str(caller) for unit in units)
    assert all(unit.origin == "user" and unit.parent_job_id is None for unit in units)

    assert _counts(counts) == {
        (str(project), "created", None): 1,
        (str(project), "processing", None): 1,
        (str(project), "reviewing", None): 1,
        (str(project), "waiting", None): 1,
        (str(project), "pending_review", None): 1,
        (str(project), "waiting_for_reply", None): 2,
        (str(project), "paused", legion.PAUSED_HELD): 2,
        (str(project), "paused", legion.PAUSED_ARCHIVED): 1,
        (str(project), "paused", legion.PAUSED_SUDO): 1,
        (str(project), "paused", legion.PAUSED_SYSTEM): 2,
    }
    created = next(r for r in counts if r.status == "created")
    assert created.newest_created_at == next(
        u.created_at for u in units if u.status == "created"
    )


@pytest.mark.asyncio
async def test_a_unit_carries_its_name_its_frozen_model_and_its_workspace_row(db):
    async with db.acquire() as conn:
        caller = await _user(conn, "Caller")
        project = await _project(conn, "Platform")
        await _member(conn, project, caller)

        def job(**kwargs: Any):
            return _job(conn, user=caller, project=project, **kwargs)

        named = await job(title="  Fix flaky shard timing ", description="long text")
        unnamed = await job(
            title="  ", description="\n\n  Compare rerankers\nthen more"
        )
        long_task = await job(description="x" * 2000)
        spec_model = await job(resolved_config={"agent": {"llm": {"model": "late"}}})
        await _spec(conn, spec_model, {"model": "deepseek-v4.1-flash"})
        legacy_spec = await job()
        await _spec(
            conn,
            legacy_spec,
            {"strategic": {"model": "claude-opus-5-5"}, "model": "placeholder"},
        )
        generic = await job(resolved_config={"agent": {"llm": {"model": "frozen"}}})
        await _spec(conn, generic, {"model": "not-srw"}, adapter="generic")
        legacy_resolved = await job(
            resolved_config={
                "agent": {"llm": {"tactical": {"model": "gpt-5.6"}, "model": "x"}}
            }
        )
        override_only = await job(config_override={"llm": {"model": "kimi-k3"}})
        no_model = await job()
        held_restore = await job(
            status="created",
            context={
                "workspace_restore": {
                    "held": True,
                    "held_at": "2026-12-07T10:00:00+00:00",
                    "last_error": "pod_failed_to_start",
                }
            },
        )

    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn,
            LegionViewer(str(caller), all_data=False),
            project_ids=[str(project)],
            include_no_project=False,
            dots=50,
        )
    by_id = {unit.id: unit for unit in units}

    assert by_id[str(named)].title == "Fix flaky shard timing"
    assert by_id[str(unnamed)].title == "Compare rerankers\nthen more"
    assert by_id[str(long_task)].title == "x" * legion.TITLE_MAX_CHARS
    assert by_id[str(spec_model)].model == "deepseek-v4.1-flash"
    assert by_id[str(legacy_spec)].model == "claude-opus-5-5"
    assert by_id[str(generic)].model == "frozen"
    assert by_id[str(legacy_resolved)].model == "gpt-5.6"
    assert by_id[str(override_only)].model == "kimi-k3"
    assert by_id[str(no_model)].model is None

    unit = by_id[str(held_restore)]
    assert unit.context["workspace_restore"]["held"] is True
    assert unit.config_override == {}
    view = container_job_lifecycle_view(unit.lifecycle_row())
    assert view is not None and view["state"] == "wake_held"
    assert container_job_lifecycle_view(by_id[str(named)].lifecycle_row()) is None


@pytest.mark.asyncio
async def test_sub_jobs_bench_lifecycle_and_automation_runs_are_not_job_units(db):
    async with db.acquire() as conn:
        caller = await _user(conn, "Caller")
        project = await _project(conn, "Platform")
        await _member(conn, project, caller)
        parent = await _job(conn, user=caller, project=project, status="processing")
        for origin, parent_id in (
            ("subjob", parent),
            ("bench", None),
            ("lifecycle", None),
            ("automation", None),
        ):
            await _job(
                conn,
                user=caller,
                project=project,
                status="created",
                origin=origin,
                parent=parent_id,
            )
            await _job(
                conn,
                user=caller,
                project=None,
                status="paused",
                origin=origin,
                parent=parent_id,
            )
        # Officer jobs are units too; the schema admits them only through a
        # workspace-contract-aware replica, so the test leaves them out.
        for origin in ("session", "loop", "telephony"):
            await _job(conn, user=caller, project=project, origin=origin)

    viewer = LegionViewer(str(caller), all_data=False)
    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn, viewer, project_ids=[str(project)], include_no_project=True, dots=50
        )
        counts = await db.get_legion_job_counts(conn, viewer)

    assert sorted(unit.origin for unit in units) == [
        "loop",
        "session",
        "telephony",
        "user",
    ]
    assert str(parent) in _ids(units)
    assert _counts(counts) == {
        (str(project), "processing", None): 1,
        (str(project), "created", None): 3,
    }


# --------------------------------------------------------------------------
# Whose units
# --------------------------------------------------------------------------


@pytest_asyncio.fixture
async def world(db):
    """Owner O and viewer M share Platform; stranger S has a job in it all
    the same; O alone is in Side; Archive is archived, Doomed being deleted.
    Three paused jobs wait on a pending sudo request, which the units
    statement fetches in an arm of its own with its own visibility terms:
    O's in Platform, and S's in Side and in no project.
    """
    async with db.acquire() as conn:
        owner = await _user(conn, "Olga")
        member = await _user(conn, "Mia")
        stranger = await _user(conn, "Sam")
        admin = await _user(conn, "Ada")
        platform = await _project(conn, "Platform")
        side = await _project(conn, "Side")
        archive = await _project(conn, "Archive", status="archived")
        doomed = await _project(conn, "Doomed")
        await _member(conn, platform, owner, "owner")
        await _member(conn, platform, member, "viewer")
        for project in (side, archive, doomed):
            await _member(conn, project, owner, "owner")
        jobs = {
            "owner_platform": await _job(conn, user=owner, project=platform),
            "stranger_platform": await _job(conn, user=stranger, project=platform),
            "owner_side": await _job(conn, user=owner, project=side),
            "owner_none": await _job(conn, user=owner, project=None),
            "stranger_none": await _job(conn, user=stranger, project=None),
            "owner_archive": await _job(
                conn, user=owner, project=archive, status="processing"
            ),
            "owner_doomed": await _job(conn, user=owner, project=doomed),
            "owner_platform_sudo": await _job(
                conn, user=owner, project=platform, status="paused"
            ),
            "stranger_side_sudo": await _job(
                conn, user=stranger, project=side, status="paused"
            ),
            "stranger_none_sudo": await _job(
                conn, user=stranger, project=None, status="paused"
            ),
        }
        for name in ("owner_platform_sudo", "stranger_side_sudo", "stranger_none_sudo"):
            await _sudo(conn, jobs[name])
        automations = {
            "owner_platform": await _automation(
                conn, owner=owner, project=platform, name="Nightly audit"
            ),
            "stranger_none": await _automation(
                conn, owner=stranger, project=None, name="Sam's own"
            ),
            "owner_side": await _automation(
                conn, owner=owner, project=side, name="Side audit"
            ),
            "owner_none": await _automation(
                conn, owner=owner, project=None, name="Olga's own"
            ),
            "owner_archive": await _automation(
                conn, owner=owner, project=archive, name="Archived"
            ),
            "owner_doomed": await _automation(
                conn, owner=owner, project=doomed, name="Doomed"
            ),
        }
        # A decided delete refuses new work, so it is decided last.
        await conn.execute(
            "UPDATE projects SET deletion_requested_at = now() WHERE id = $1", doomed
        )
    return {
        "users": {
            "owner": owner,
            "member": member,
            "stranger": stranger,
            "admin": admin,
        },
        "projects": {
            "platform": platform,
            "side": side,
            "archive": archive,
            "doomed": doomed,
        },
        "jobs": jobs,
        "automations": automations,
    }


async def _read_as(db, world, viewer: LegionViewer):
    frames = [str(p) for p in world["projects"].values()]
    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn, viewer, project_ids=frames, include_no_project=True, dots=13
        )
        counts = await db.get_legion_job_counts(conn, viewer)
        automations = await db.get_legion_automations(conn, viewer)
    names = {str(v): k for k, v in world["jobs"].items()}
    automation_names = {str(v): k for k, v in world["automations"].items()}
    counted = {}
    for row in counts:
        counted[row.project_id] = counted.get(row.project_id, 0) + row.count
    return (
        {names[unit.id] for unit in units},
        counted,
        {automation_names[a.id] for a in automations},
    )


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("who", "all_data", "jobs", "automations"),
    [
        # A viewer sees every job and automation of a member project, and
        # only their own project-less ones.
        (
            "member",
            False,
            {"owner_platform", "stranger_platform", "owner_platform_sudo"},
            {"owner_platform"},
        ),
        # Not a member: only one's own, wherever it is.
        (
            "stranger",
            False,
            {
                "stranger_platform",
                "stranger_none",
                "stranger_side_sudo",
                "stranger_none_sudo",
            },
            {"stranger_none"},
        ),
        (
            "owner",
            False,
            {
                "owner_platform",
                "stranger_platform",
                "owner_side",
                "owner_none",
                "owner_platform_sudo",
                "stranger_side_sudo",
            },
            {"owner_platform", "owner_side", "owner_none"},
        ),
        # "All data": everything but archived and deleting projects.
        (
            "admin",
            True,
            {
                "owner_platform",
                "stranger_platform",
                "owner_side",
                "owner_none",
                "stranger_none",
                "owner_platform_sudo",
                "stranger_side_sudo",
                "stranger_none_sudo",
            },
            {"owner_platform", "owner_side", "owner_none", "stranger_none"},
        ),
        # An admin on "Only my data" (is_admin False, real_is_admin True)
        # sees what a member sees: here, nothing.
        ("admin", False, set(), set()),
    ],
)
async def test_whose_units_the_caller_sees(db, world, who, all_data, jobs, automations):
    viewer = LegionViewer(str(world["users"][who]), all_data=all_data)
    units, counted, seen_automations = await _read_as(db, world, viewer)
    assert units == jobs
    assert seen_automations == automations
    # The counts and the units cover the same jobs.
    assert sum(counted.values()) == len(jobs)
    hidden = {str(world["projects"]["archive"]), str(world["projects"]["doomed"])}
    assert not hidden & set(counted)


@pytest.mark.asyncio
async def test_a_sudo_job_shows_only_to_whom_its_job_shows(db, world):
    """The sudo arm's own visibility terms: a member reads the owner's
    paused-sudo job in a shared project, in the rows and in the counts, and
    neither the stranger's in a project the member is not in nor the
    stranger's project-less one."""
    viewer = LegionViewer(str(world["users"]["member"]), all_data=False)
    platform = str(world["projects"]["platform"])
    jobs = {name: str(job_id) for name, job_id in world["jobs"].items()}
    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn,
            viewer,
            project_ids=[str(p) for p in world["projects"].values()],
            include_no_project=True,
            dots=13,
        )
        counts = await db.get_legion_job_counts(conn, viewer)

    by_id = {unit.id: unit for unit in units}
    assert by_id[jobs["owner_platform_sudo"]].paused_kind == legion.PAUSED_SUDO
    assert jobs["stranger_side_sudo"] not in by_id
    assert jobs["stranger_none_sudo"] not in by_id
    assert _counts(counts) == {
        (platform, "created", None): 2,
        (platform, "paused", legion.PAUSED_SUDO): 1,
    }


@pytest.mark.asyncio
async def test_an_all_data_admin_reads_the_no_project_frame_alone(db, world):
    """The "No project" frame's own list on "All data": no project frames,
    so no term names the caller."""
    viewer = LegionViewer(str(world["users"]["admin"]), all_data=True)
    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn, viewer, project_ids=[], include_no_project=True, dots=200
        )
    names = {str(v): k for k, v in world["jobs"].items()}
    assert {names[unit.id] for unit in units} == {
        "owner_none",
        "stranger_none",
        "stranger_none_sudo",
    }


@pytest.mark.asyncio
async def test_every_statement_runs_for_every_input(db, world):
    """The server accepts each builder's text for every viewer and frame
    request (the static test proves the numbering; this, the types)."""
    platform = str(world["projects"]["platform"])
    async with db.legion_snapshot() as conn:
        for viewer, frames, include_no_project in _input_combinations():
            viewer = LegionViewer(
                str(world["users"]["owner"]),
                viewer.all_data,
                platform if viewer.project_scope else None,
            )
            frames = [
                platform if i == 0 else str(uuid4()) for i, _ in enumerate(frames)
            ]
            await db.get_legion_job_units(
                conn,
                viewer,
                project_ids=frames,
                include_no_project=include_no_project,
                dots=9,
            )
            await db.get_legion_job_counts(conn, viewer)
            await db.get_legion_automations(conn, viewer)
        await db.get_legion_projects(conn, [platform])


@pytest.mark.asyncio
async def test_an_mcp_project_scope_narrows_to_its_project_without_no_project(
    db, world
):
    platform = world["projects"]["platform"]
    viewer = LegionViewer(
        str(world["users"]["owner"]), all_data=False, project_scope=str(platform)
    )
    units, counted, automations = await _read_as(db, world, viewer)
    assert units == {"owner_platform", "stranger_platform", "owner_platform_sudo"}
    assert counted == {str(platform): 3}
    assert automations == {"owner_platform"}

    admin_scoped = LegionViewer(
        str(world["users"]["admin"]), all_data=True, project_scope=str(platform)
    )
    units, counted, automations = await _read_as(db, world, admin_scoped)
    assert units == {"owner_platform", "stranger_platform", "owner_platform_sudo"}
    assert counted == {str(platform): 3}
    assert automations == {"owner_platform"}


@pytest.mark.asyncio
async def test_projects_name_a_personal_project_by_its_owner(db):
    async with db.acquire() as conn:
        user = await _user(conn, "Max")
        personal = await _project(conn, "Max's Project", personal_of=user)
        shared = await _project(conn, "Platform")
    async with db.legion_snapshot() as conn:
        rows = await db.get_legion_projects(conn, [str(shared), str(personal)])
        assert await db.get_legion_projects(conn, []) == []
    by_id = {row.project_id: row for row in rows}
    assert by_id[str(personal)] == legion.LegionProject(
        str(personal), "Max's Project", True, str(user), "Max"
    )
    assert by_id[str(shared)] == legion.LegionProject(
        str(shared), "Platform", False, None, None
    )


# --------------------------------------------------------------------------
# Caps and volume
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_twelve_hundred_queued_jobs_give_thirteen_units_from_a_bounded_scan(db):
    async with db.acquire() as conn:
        caller = await _user(conn, "Caller")
        project = await _project(conn, "Thesis")
        await _member(conn, project, caller, "owner")
        # A thesis-like project: a long finished history, 1,200 queued.
        await _bulk_jobs(
            conn,
            10000,
            user=caller,
            project=project,
            status="completed",
            age=timedelta(days=2),
        )
        await _bulk_jobs(conn, 1200, user=caller, project=project)
        await _settle(conn)
        newest = [
            str(row["id"])
            for row in await conn.fetch(
                "SELECT id FROM jobs WHERE status = 'created' "
                "ORDER BY created_at DESC, id DESC LIMIT 13"
            )
        ]

    viewer = LegionViewer(str(caller), all_data=False)
    async with db.legion_snapshot() as conn:
        started = time.perf_counter()
        counts = await db.get_legion_job_counts(conn, viewer)
        units = await db.get_legion_job_units(
            conn, viewer, project_ids=[str(project)], include_no_project=True, dots=13
        )
        wall_ms = (time.perf_counter() - started) * 1000
        sql, values = legion.job_units_statement(
            viewer, project_ids=[str(project)], include_no_project=True, dots=13
        )
        plan = await _explain(conn, sql, values)
        count_plan = await _explain(conn, *legion.job_counts_statement(viewer))

    assert _counts(counts) == {(str(project), "created", None): 1200}
    assert [
        unit.id for unit in sorted(units, key=lambda u: u.created_at, reverse=True)
    ] == newest
    assert not _bad_plan_nodes(plan["Plan"])
    assert any(
        node.get("Index Name") == "idx_jobs_live_top_level"
        for node in _jobs_scans(plan["Plan"])
    ), "the frame's units come from the live index"
    # Bounded: the statement reads the 13 rows it draws, not the 1,200.
    assert _jobs_rows_read(plan["Plan"]) <= 13
    # The count reads the live rows only (an index, never the history). Which
    # index is the planner's choice: with the queued rows packed on a few
    # heap pages, as here, idx_jobs_status costs about the same.
    assert not _bad_plan_nodes(count_plan["Plan"])
    assert _jobs_rows_read(count_plan["Plan"]) == 1200
    print(
        f"\n[legion] 1,200 queued: counts+units {wall_ms:.1f} ms wall; "
        f"units plan {plan['Execution Time']:.2f} ms, "
        f"counts plan {count_plan['Execution Time']:.2f} ms; units scans {_scan_summary(plan)}; "
        f"counts scans {_scan_summary(count_plan)}"
    )


@pytest.mark.asyncio
async def test_five_thousand_paused_jobs_go_through_the_paused_count(db):
    async with db.acquire() as conn:
        caller = await _user(conn, "Caller")
        project = await _project(conn, "Thesis")
        await _member(conn, project, caller, "owner")
        await _bulk_jobs(
            conn,
            10000,
            user=caller,
            project=project,
            status="completed",
            age=timedelta(days=2),
        )
        await conn.execute(
            """
            INSERT INTO jobs (description, status, user_id, project_id, context,
                              freeze_data, created_at)
            SELECT 'paused ' || g, 'paused', $1, $2,
                   CASE WHEN g <= 1000
                        THEN '{"_operator_pause_hold": {"version": 1}}'::jsonb
                        ELSE '{}'::jsonb END,
                   CASE WHEN g > 1000 AND g <= 1500
                        THEN '{"freeze_type": "project_archived"}'::jsonb END,
                   now() - g * interval '1 second'
              FROM generate_series(1, 5000) AS g
            """,
            caller,
            project,
        )
        await conn.execute(
            """
            INSERT INTO sudo_approval_requests
                (job_id, vm_name, command, requesting_user, status, expires_at)
            SELECT id, 'vm', 'apt', 'agent', 'pending', now() + interval '5 minutes'
              FROM jobs
             WHERE description IN (SELECT 'paused ' || g
                                     FROM generate_series(1501, 1700) AS g)
            """
        )
        await _settle(conn)

    viewer = LegionViewer(str(caller), all_data=False)
    async with db.legion_snapshot() as conn:
        started = time.perf_counter()
        counts = await db.get_legion_job_counts(conn, viewer)
        wall_ms = (time.perf_counter() - started) * 1000
        plan = await _explain(conn, *legion.job_counts_statement(viewer))

    assert _counts(counts) == {
        (str(project), "paused", legion.PAUSED_HELD): 1000,
        (str(project), "paused", legion.PAUSED_ARCHIVED): 500,
        (str(project), "paused", legion.PAUSED_SUDO): 200,
        (str(project), "paused", legion.PAUSED_SYSTEM): 3300,
    }
    assert not _bad_plan_nodes(plan["Plan"])
    print(
        f"\n[legion] 5,000 paused: counts {wall_ms:.1f} ms wall, "
        f"plan {plan['Execution Time']:.2f} ms; scans {_scan_summary(plan)}"
    )


@pytest.mark.asyncio
async def test_a_paused_job_waiting_for_sudo_shows_behind_nine_queued_jobs(db):
    async with db.acquire() as conn:
        caller = await _user(conn, "Caller")
        project = await _project(conn, "Platform")
        await _member(conn, project, caller, "owner")
        frames = {}
        for project_id in (project, None):
            await _bulk_jobs(conn, 9, user=caller, project=project_id)
            asks = await _job(
                conn,
                user=caller,
                project=project_id,
                status="paused",
                age=timedelta(hours=3),
            )
            await _sudo(conn, asks)
            quiet = await _job(
                conn,
                user=caller,
                project=project_id,
                status="paused",
                age=timedelta(hours=1),
            )
            frames[project_id] = (asks, quiet)

    async with db.legion_snapshot() as conn:
        units = await db.get_legion_job_units(
            conn,
            LegionViewer(str(caller), all_data=False),
            project_ids=[str(project)],
            include_no_project=True,
            dots=9,
        )

    for project_id, (asks, quiet) in frames.items():
        frame = [u for u in units if u.project_id == (project_id and str(project_id))]
        assert len(frame) == 10
        assert sum(unit.status == "created" for unit in frame) == 9
        sudo = next(unit for unit in frame if unit.id == str(asks))
        assert sudo.paused_kind == legion.PAUSED_SUDO
        assert str(quiet) not in _ids(frame)


# --------------------------------------------------------------------------
# Automations
# --------------------------------------------------------------------------


@pytest.mark.asyncio
async def test_an_automation_takes_its_most_urgent_live_run_and_rests_otherwise(db):
    next_run = datetime(2026, 12, 4, 2, 0, tzinfo=timezone.utc)
    async with db.acquire() as conn:
        owner = await _user(conn, "Owner")
        project = await _project(conn, "Platform")
        await _member(conn, project, owner, "owner")

        def automation(name: str, **kwargs: Any):
            return _automation(conn, owner=owner, project=project, name=name, **kwargs)

        def run(automation_id: UUID, status: str, **kwargs: Any):
            return _run(
                conn,
                automation_id,
                owner=owner,
                project=project,
                status=status,
                **kwargs,
            )

        # Two overlapping cron runs: the one waiting for review wins over the
        # one still working, although it is older.
        reviewed = await automation("Nightly audit", model="claude-opus-5-5")
        await run(reviewed, "processing")
        review = await run(reviewed, "pending_review", age=timedelta(hours=1))
        await _spec(conn, review, {"model": "deepseek-v4.1-flash"})
        # Working beats queued, a sudo wait beats a system pause, and a Run-now
        # run (no last_job_id) is found through the reverse link.
        working = await automation("Working")
        await run(working, "created")
        processing = await run(working, "processing", age=timedelta(hours=2))
        asking = await automation("Asking")
        await run(asking, "paused")
        sudo = await run(asking, "paused", age=timedelta(hours=1))
        await _sudo(conn, sudo)
        held = await automation("Held")
        await run(held, "paused", context={"_operator_pause_hold": {"version": 1}})
        system = await run(held, "paused", age=timedelta(hours=1))
        newest = await automation("Newest")
        await run(newest, "created", age=timedelta(hours=1))
        newer = await run(newest, "created")
        # At rest: off, with the last run's frozen model; never ran.
        finished = await run(reviewed, "completed", age=timedelta(days=1))
        await _spec(conn, finished, {"model": "glm-5.4"})
        await automation(
            "Switched off",
            enabled=False,
            last_job=finished,
            last_status="refused: daily fire limit reached",
        )
        await automation("Never ran", next_run_at=next_run)
        await automation("Old event", trigger_type="event")
        # A sub-job of a run and a finished run do not count as its live run.
        sub_parent = await automation("Sub")
        sub_run = await run(sub_parent, "processing")
        await _job(
            conn,
            user=owner,
            project=project,
            status="pending_review",
            origin="subjob",
            parent=sub_run,
            context={"automation_id": str(sub_parent)},
        )

    async with db.legion_snapshot() as conn:
        rows = await db.get_legion_automations(
            conn, LegionViewer(str(owner), all_data=False)
        )
        job_units = await db.get_legion_job_units(
            conn,
            LegionViewer(str(owner), all_data=False),
            project_ids=[str(project)],
            include_no_project=True,
            dots=50,
        )
    by_name = {row.name: row for row in rows}

    assert by_name["Nightly audit"].live_job.id == str(review)
    assert by_name["Nightly audit"].live_job.status == "pending_review"
    assert by_name["Nightly audit"].live_job.model == "deepseek-v4.1-flash"
    assert by_name["Nightly audit"].rest_model == "claude-opus-5-5"
    assert by_name["Working"].live_job.id == str(processing)
    assert by_name["Asking"].live_job.id == str(sudo)
    assert by_name["Asking"].live_job.paused_kind == legion.PAUSED_SUDO
    assert by_name["Held"].live_job.id == str(system)
    assert by_name["Held"].live_job.paused_kind == legion.PAUSED_SYSTEM
    assert by_name["Newest"].live_job.id == str(newer)
    assert by_name["Sub"].live_job.id == str(sub_run)

    rest = by_name["Switched off"]
    assert rest.live_job is None
    assert rest.enabled is False
    assert rest.last_job_id == str(finished)
    assert rest.rest_model == "glm-5.4"
    assert rest.last_status == "refused: daily fire limit reached"
    assert by_name["Never ran"].rest_model is None
    assert by_name["Never ran"].live_job is None
    assert by_name["Never ran"].next_run_at == next_run
    assert by_name["Never ran"].trigger_type == "cron"
    assert by_name["Old event"].trigger_type == "event"
    assert all(row.project_id == str(project) for row in rows)
    assert all(row.owner_id == str(owner) for row in rows)
    # An automation's runs are its own dot's, never job units.
    assert not any(unit.origin == "automation" for unit in job_units)
    assert len(job_units) == 0


@pytest.mark.asyncio
async def test_automation_runs_at_volume(db):
    """Twenty automations, each with a hundred runs left in review (review
    autonomy is the default): the reverse link has no index and reads the
    live runs only."""
    async with db.acquire() as conn:
        owner = await _user(conn, "Owner")
        project = await _project(conn, "Platform")
        await _member(conn, project, owner, "owner")
        automations = [
            await _automation(conn, owner=owner, project=project, name=f"A{i:02}")
            for i in range(20)
        ]
        await _replica_insert(
            conn,
            """
            INSERT INTO jobs (description, status, origin, user_id, project_id,
                              context, created_at)
            SELECT 'run ' || g, CASE WHEN g % 100 = 0 THEN 'processing'
                                     ELSE 'pending_review' END,
                   'automation', $1, $2,
                   jsonb_build_object('automation_id', a.id::text,
                                      'automation_name', a.name,
                                      'padding', repeat('x', 3000)),
                   now() - g * interval '1 minute'
              FROM automations a, generate_series(1, 100) AS g
            """,
            owner,
            project,
        )
        await _bulk_jobs(
            conn,
            20000,
            user=owner,
            project=project,
            status="completed",
            origin="automation",
            age=timedelta(days=2),
        )
        await _settle(conn)
        expected = {
            str(row["automation_id"]): str(row["id"])
            for row in await conn.fetch(
                """
                SELECT DISTINCT ON (context->>'automation_id')
                       context->>'automation_id' AS automation_id, id
                  FROM jobs
                 WHERE status = 'pending_review'
                 ORDER BY context->>'automation_id', created_at DESC, id DESC
                """
            )
        }

    viewer = LegionViewer(str(owner), all_data=False)
    async with db.legion_snapshot() as conn:
        started = time.perf_counter()
        rows = await db.get_legion_automations(conn, viewer)
        wall_ms = (time.perf_counter() - started) * 1000
        plan = await _explain(conn, *legion.automations_statement(viewer))

    assert {row.id: row.live_job.id for row in rows} == expected
    assert len(automations) == 20
    assert not _bad_plan_nodes(plan["Plan"])
    print(
        f"\n[legion] 20 automations x 100 live runs: {wall_ms:.1f} ms wall, "
        f"plan {plan['Execution Time']:.2f} ms; scans {_scan_summary(plan)}"
    )


# --------------------------------------------------------------------------
# The plan check
# --------------------------------------------------------------------------


def _literal(value: Any) -> str:
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, int):
        return str(value)
    if isinstance(value, UUID):
        return f"'{value}'::uuid"
    if isinstance(value, list):
        return "ARRAY[" + ", ".join(f"'{v}'" for v in value) + "]::uuid[]"
    raise TypeError(value)


async def _prepare_run_explain(conn, name: str, sql: str, values: list) -> tuple:
    """PREPARE, EXECUTE six times, then EXPLAIN (ANALYZE) EXECUTE: the plan
    the seventh run of a cached statement gets."""
    arguments = ", ".join(_literal(value) for value in values)
    await conn.execute(f"PREPARE {name} AS {sql}")
    try:
        for _ in range(6):
            await conn.execute(f"EXECUTE {name}({arguments})")
        raw = await conn.fetchval(
            f"EXPLAIN (ANALYZE, FORMAT JSON) EXECUTE {name}({arguments})"
        )
        plans = await conn.fetchrow(
            "SELECT generic_plans, custom_plans FROM pg_prepared_statements "
            "WHERE name = $1",
            name,
        )
    finally:
        await conn.execute(f"DEALLOCATE {name}")
    explained = (json.loads(raw) if isinstance(raw, str) else raw)[0]
    return explained, plans["generic_plans"], plans["custom_plans"]


@pytest.mark.asyncio
async def test_the_units_statement_keeps_its_plan_after_six_runs(db):
    """§ Work packages WP2, the plan check.

    A caller with a long history in one project (20,000 finished jobs) and
    300 queued ones, among 200 other users and 400 project-less live jobs of
    theirs. Inside the read's transaction the seventh run of the prepared
    statement still has a custom plan, with no Seq Scan of ``jobs`` and no
    ``idx_jobs_user_id`` bitmap over the caller's history. Without
    ``plan_cache_mode`` the same statement goes generic after five runs:
    what the guard prevents.
    """
    async with db.acquire() as conn:
        caller = await _user(conn, "Thesis")
        project = await _project(conn, "Thesis big")
        await _member(conn, project, caller, "owner")
        await _bulk_jobs(
            conn,
            20000,
            user=caller,
            project=project,
            status="completed",
            age=timedelta(days=1),
        )
        await _bulk_jobs(conn, 300, user=caller, project=project)
        await _bulk_jobs(conn, 5, user=caller, project=None)
        await _replica_insert(
            conn,
            """
            WITH others AS (
                INSERT INTO users (display_name, is_approved)
                SELECT 'user ' || g, true FROM generate_series(1, 200) AS g
                RETURNING id
            ), placed AS (
                INSERT INTO projects (name)
                SELECT 'project ' || g FROM generate_series(1, 200) AS g
                RETURNING id
            ), paired AS (
                SELECT o.id AS user_id, p.id AS project_id
                  FROM (SELECT id, row_number() OVER () AS n FROM others) o
                  JOIN (SELECT id, row_number() OVER () AS n FROM placed) p
                    USING (n)
            )
            INSERT INTO jobs (description, status, user_id, project_id, created_at)
            SELECT 'other ' || g,
                   CASE WHEN g % 10 = 0 THEN 'created' ELSE 'completed' END,
                   paired.user_id,
                   CASE WHEN g % 10 = 0 AND g % 20 = 0 THEN NULL
                        ELSE paired.project_id END,
                   now() - g * interval '1 minute'
              FROM paired, generate_series(1, 40) AS g
            """,
        )
        await _settle(conn)

    viewer = LegionViewer(str(caller), all_data=False)
    sql, values = legion.job_units_statement(
        viewer, project_ids=[str(project)], include_no_project=True, dots=13
    )

    async with db.legion_snapshot() as conn:
        guarded, generic, custom = await _prepare_run_explain(
            conn, "legion_units_guarded", sql, values
        )
    assert generic == 0 and custom == 7
    assert not _bad_plan_nodes(guarded["Plan"])

    async with db.acquire() as conn:
        async with conn.transaction(isolation="repeatable_read", readonly=True):
            await conn.execute("SET LOCAL jit = off")
            unguarded, auto_generic, auto_custom = await _prepare_run_explain(
                conn, "legion_units_auto", sql, values
            )
    # Without the guard PostgreSQL plans the cached statement generically
    # once five custom plans are in, and the generic plan reads the caller's
    # history through idx_jobs_user_id (it cannot see that this caller has
    # 20,000 jobs); the guard keeps every run custom.
    assert auto_generic >= 1
    assert "Bitmap Index Scan on idx_jobs_user_id" in _bad_plan_nodes(unguarded["Plan"])
    print(
        "\n[legion] plan check: guarded custom plan "
        f"{guarded['Execution Time']:.2f} ms, jobs scans {_scan_summary(guarded)}; "
        f"unguarded generic={auto_generic} custom={auto_custom}, "
        f"{unguarded['Execution Time']:.2f} ms, jobs scans {_scan_summary(unguarded)}"
    )


def _scan_summary(explained: dict) -> list[tuple]:
    return [
        (
            node["Node Type"],
            node.get("Index Name"),
            node["Actual Rows"] + node.get("Rows Removed by Filter", 0),
            node["Actual Loops"],
        )
        for node in _nodes(explained["Plan"])
        if node.get("Relation Name") == "jobs"
        or node.get("Index Name", "").startswith("idx_jobs")
    ]
