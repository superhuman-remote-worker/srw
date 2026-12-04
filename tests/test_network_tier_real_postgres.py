"""The network columns of migrations 0586-0588 on a real PostgreSQL.

0586 adds ``jobs.network_tier`` and ``threads.network_tier`` and widens
``projects.network_tier`` to a third name, ``no-internet``. 0587 makes the
project's value optional (NULL = the installation's default) and turns the old
column default ``internet-only`` into NULL. 0588 validates the projects check;
the jobs and threads checks stay NOT VALID on purpose.

The database is a real upgrade: the runner applies every migration up to 0586,
rows are written the way an older release would have written them, and then the
runner applies 0587 and 0588.
"""

from __future__ import annotations

import asyncio
import re
from pathlib import Path
from uuid import uuid4

import asyncpg
import pytest

from orchestrator.database.migrate import discover, run_migrations

APP_MIGRATIONS = (
    Path(__file__).resolve().parents[1]
    / "src"
    / "orchestrator"
    / "database"
    / "migrations"
    / "app"
)
ADD_COLUMNS = APP_MIGRATIONS / "0586_network_tier_per_job_and_session.sql"
PROJECT_FOLLOWS_INSTALLATION = (
    APP_MIGRATIONS / "0587_project_network_tier_follows_the_installation.sql"
)
VALIDATE_PROJECTS = APP_MIGRATIONS / "0588_validate_projects_network_tier.sql"

NAMES = ("no-internet", "internet-only", "home-allowed")
REFUSED = ("offline", "Internet-only", "internet_only", "")
CHECKS = {
    "projects": "projects_network_tier_check",
    "jobs": "jobs_network_tier_check",
    "threads": "threads_network_tier_check",
}


def _asyncpg_dsn(url: str) -> str:
    return re.sub(r"^postgresql\+\w+://", "postgresql://", url)


async def _convalidated(conn: asyncpg.Connection) -> dict[str, bool]:
    rows = await conn.fetch(
        "SELECT conname, convalidated FROM pg_constraint WHERE conname = ANY($1)",
        list(CHECKS.values()),
    )
    return {row["conname"]: row["convalidated"] for row in rows}


async def _upgrade(dsn: str, staged: Path) -> dict:
    """Replay the chain to 0586, write rows as found, then apply 0587 and 0588."""

    seen: dict = {}
    pool = await asyncpg.create_pool(dsn, min_size=1, max_size=2)
    try:
        for path in discover(APP_MIGRATIONS):
            if path.name >= PROJECT_FOLLOWS_INSTALLATION.name:
                break
            (staged / path.name).write_bytes(path.read_bytes())
        await run_migrations(pool, staged)

        async with pool.acquire() as conn:
            # 0586 alone: the project column still has its old default and
            # NOT NULL, and the widened projects check is not validated yet.
            seen["checks_at_0586"] = await _convalidated(conn)
            projects = {}
            for key, value in (
                ("home-allowed", "home-allowed"),
                ("internet-only", "internet-only"),
                ("no-internet", "no-internet"),
            ):
                projects[key] = await conn.fetchval(
                    "INSERT INTO projects (name, network_tier) VALUES ($1, $2) "
                    "RETURNING id",
                    f"before 0587: {key}",
                    value,
                )
            projects["old default"] = await conn.fetchval(
                "INSERT INTO projects (name) VALUES ('before 0587: no value') "
                "RETURNING id"
            )
            seen["old_default_value"] = await conn.fetchval(
                "SELECT network_tier FROM projects WHERE id = $1",
                projects["old default"],
            )
            seen["projects"] = projects
            seen["job"] = await conn.fetchval(
                "INSERT INTO jobs (description) VALUES ('admitted before 0587') "
                "RETURNING id"
            )
            seen["thread"] = await conn.fetchval(
                "INSERT INTO threads DEFAULT VALUES RETURNING id"
            )

        for path in (PROJECT_FOLLOWS_INSTALLATION, VALIDATE_PROJECTS):
            (staged / path.name).write_bytes(path.read_bytes())
        await run_migrations(pool, staged)

        async with pool.acquire() as conn:
            seen["applied"] = [
                row["filename"]
                for row in await conn.fetch(
                    "SELECT filename FROM schema_migrations "
                    "WHERE success AND filename >= $1 ORDER BY filename",
                    ADD_COLUMNS.name,
                )
            ]
    finally:
        await pool.close()
    return seen


@pytest.fixture(scope="module")
def upgraded(tmp_path_factory):
    testcontainers = pytest.importorskip("testcontainers.postgres")
    try:
        container = testcontainers.PostgresContainer("postgres:15")
        container.start()
    except Exception as exc:
        pytest.skip(f"no container runtime for the network tier migrations: {exc}")
    try:
        dsn = _asyncpg_dsn(container.get_connection_url())
        staged = tmp_path_factory.mktemp("app-through-0586")
        seen = asyncio.run(_upgrade(dsn, staged))
        yield dsn, seen
    finally:
        container.stop()


async def _insert(conn: asyncpg.Connection, table: str, value: str | None):
    if table == "projects":
        return await conn.fetchval(
            "INSERT INTO projects (name, network_tier) VALUES ($1, $2) RETURNING id",
            f"check {uuid4().hex[:8]}",
            value,
        )
    if table == "jobs":
        return await conn.fetchval(
            "INSERT INTO jobs (description, network_tier) VALUES ('check', $1) "
            "RETURNING id",
            value,
        )
    return await conn.fetchval(
        "INSERT INTO threads (network_tier) VALUES ($1) RETURNING id", value
    )


def test_the_upgrade_applied_the_three_files_in_order(upgraded):
    _, seen = upgraded
    assert seen["applied"] == [
        ADD_COLUMNS.name,
        PROJECT_FOLLOWS_INSTALLATION.name,
        VALIDATE_PROJECTS.name,
    ]


@pytest.mark.asyncio
@pytest.mark.parametrize("table", sorted(CHECKS))
async def test_each_check_takes_exactly_the_three_names_and_null(upgraded, table):
    dsn, _ = upgraded
    conn = await asyncpg.connect(dsn)
    try:
        for value in (*NAMES, None):
            row_id = await _insert(conn, table, value)
            stored = await conn.fetchval(
                f"SELECT network_tier FROM {table} WHERE id = $1", row_id
            )
            assert stored == value
        row_id = await _insert(conn, table, None)
        for value in REFUSED:
            with pytest.raises(asyncpg.CheckViolationError, match=CHECKS[table]):
                await _insert(conn, table, value)
            with pytest.raises(asyncpg.CheckViolationError, match=CHECKS[table]):
                await conn.execute(
                    f"UPDATE {table} SET network_tier = $1 WHERE id = $2",
                    value,
                    row_id,
                )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_projects_check_is_validated_and_jobs_and_threads_checks_are_not(
    upgraded,
):
    dsn, seen = upgraded
    # 0586 re-adds the projects check NOT VALID; 0588 is what validates it.
    assert seen["checks_at_0586"] == dict.fromkeys(CHECKS.values(), False)
    conn = await asyncpg.connect(dsn)
    try:
        # The jobs and threads checks are left NOT VALID (every old row is
        # NULL); the parametrized test above proves they still hold for every
        # new write.
        assert await _convalidated(conn) == {
            "projects_network_tier_check": True,
            "jobs_network_tier_check": False,
            "threads_network_tier_check": False,
        }
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_0587_turns_the_old_default_into_null_and_keeps_a_choice(upgraded):
    dsn, seen = upgraded
    # Before 0587 a project written without a value got the old default.
    assert seen["old_default_value"] == "internet-only"
    conn = await asyncpg.connect(dsn)
    try:
        stored = {
            key: await conn.fetchval(
                "SELECT network_tier FROM projects WHERE id = $1", project_id
            )
            for key, project_id in seen["projects"].items()
        }
        assert stored == {
            "home-allowed": "home-allowed",
            "no-internet": "no-internet",
            "internet-only": None,
            "old default": None,
        }
        # No backfill of work admitted before the change: it stays NULL and
        # follows the project and then the installation's default.
        assert (
            await conn.fetchval(
                "SELECT network_tier FROM jobs WHERE id = $1", seen["job"]
            )
            is None
        )
        assert (
            await conn.fetchval(
                "SELECT network_tier FROM threads WHERE id = $1", seen["thread"]
            )
            is None
        )
    finally:
        await conn.close()


@pytest.mark.asyncio
async def test_a_new_project_without_a_value_has_null(upgraded):
    dsn, _ = upgraded
    conn = await asyncpg.connect(dsn)
    try:
        project_id = await conn.fetchval(
            "INSERT INTO projects (name) VALUES ('after 0587') RETURNING id"
        )
        assert (
            await conn.fetchval(
                "SELECT network_tier FROM projects WHERE id = $1", project_id
            )
            is None
        )
        columns = {
            row["table_name"]: (row["is_nullable"], row["column_default"])
            for row in await conn.fetch(
                "SELECT table_name, is_nullable, column_default "
                "FROM information_schema.columns "
                "WHERE table_schema = 'public' AND column_name = 'network_tier' "
                "AND table_name = ANY($1)",
                list(CHECKS),
            )
        }
        assert columns == dict.fromkeys(CHECKS, ("YES", None))
    finally:
        await conn.close()
