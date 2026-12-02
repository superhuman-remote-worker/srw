"""The name the agent sees (``datasources.tool_name``, 0584/0585) on a real
PostgreSQL.

The column is optional and not unique: one account can hold ``graph-c01`` and
``graph-c02`` that each reach their job as ``graph``. The store writes it on
create and update (left out = unchanged, ``None`` = cleared), both resolvers
read it, and the agent's payload entry carries it as the connector's ``name``
(knowledge-base/knowledge/features/connector_names_per_project.md).
"""

from __future__ import annotations

from uuid import UUID, uuid4

import asyncpg
import pytest

from orchestrator.services.connector_drivers.base import payload_entry
from shared.connectors.platform import connector_name_for_agent
from tests import test_manifest_native_full_schema as full_schema
from tests.test_project_connectors_real_postgres import _user

database = full_schema.database
postgres_url = full_schema.postgres_url


async def _project(db, name: str, owner: dict) -> str:
    project_id = await db.fetchval(
        "INSERT INTO projects(name) VALUES($1) RETURNING id", name
    )
    await db.execute(
        "INSERT INTO project_members(project_id,user_id,role) VALUES($1,$2,'owner')",
        project_id,
        UUID(owner["id"]),
    )
    return str(project_id)


async def _graph(db, owner: dict, cell: str, project_id: str) -> str:
    created = await db.create_datasource(
        name=f"graph-{cell}",
        tool_name="graph",
        ds_type="mcp",
        connection_url=f"https://graph-{cell}.example.test/mcp",
        credentials={"transport": "http"},
        created_by=owner["id"],
        scope_mode="projects",
        project_ids=[project_id],
        authority_user_id=owner["id"],
        authority_is_admin=True,
    )
    assert created["tool_name"] == "graph"
    return str(created["id"])


async def _job(db, project_id: str, datasource_id: str) -> str:
    job_id = uuid4()
    await db.execute(
        "INSERT INTO jobs (id, description, status, project_id) "
        "VALUES ($1, 'asks the graph', 'paused', $2)",
        job_id,
        UUID(project_id),
    )
    await db.execute(
        "INSERT INTO job_datasources (job_id, datasource_id) VALUES ($1, $2)",
        job_id,
        UUID(datasource_id),
    )
    return str(job_id)


@pytest.mark.asyncio
async def test_the_check_is_validated_and_holds(database):
    validated = await database.fetchval(
        "SELECT convalidated FROM pg_constraint "
        "WHERE conname = 'datasources_tool_name_check'"
    )
    assert validated is True
    owner = await _user(database, "Check owner")
    created = await database.create_datasource(
        name="Docs", ds_type="mcp", created_by=owner["id"]
    )
    row_id = created["id"]
    assert created["tool_name"] is None
    for refused in ("Graph", "graph db", "-graph", "graph-", "graph--db", "a" * 17):
        with pytest.raises(asyncpg.CheckViolationError):
            await database.execute(
                "UPDATE datasources SET tool_name=$1 WHERE id=$2", refused, row_id
            )
    for allowed in ("graph", "run-query-env", "g2_db", "a" * 16):
        await database.execute(
            "UPDATE datasources SET tool_name=$1 WHERE id=$2", allowed, row_id
        )


@pytest.mark.asyncio
async def test_one_account_holds_one_graph_per_cell_each_seen_as_graph(database):
    owner = await _user(database, "Thesis owner")
    cells = {}
    for cell in ("c01", "c02"):
        project_id = await _project(database, cell, owner)
        cells[cell] = (project_id, await _graph(database, owner, cell, project_id))

    # The account's own names stay unique: a second graph-c01 is refused.
    with pytest.raises(asyncpg.UniqueViolationError):
        await database.create_datasource(
            name="graph-c01", tool_name="graph", ds_type="mcp", created_by=owner["id"]
        )

    for cell, (project_id, row_id) in cells.items():
        job_id = await _job(database, project_id, row_id)
        [row] = await database.resolve_datasources_for_job(job_id, project_id)
        assert (row["name"], row["tool_name"]) == (f"graph-{cell}", "graph")
        # The wire name every driver's entry carries: what the agent sees.
        assert connector_name_for_agent(row) == "graph"
        assert payload_entry(row, credentials={}, read_only=False)["name"] == "graph"

        [session_row] = await database.resolve_datasources_for_thread(
            [row_id], [project_id]
        )
        assert session_row["tool_name"] == "graph"

    # Lists people read show both: the account's name and the agent's.
    listed = {
        str(row["id"]): (row["name"], row["tool_name"])
        for row in await database.list_project_datasources(cells["c01"][0])
    }
    assert listed[cells["c01"][1]] == ("graph-c01", "graph")
    fetched = await database.get_datasource(cells["c02"][1])
    assert (fetched["name"], fetched["tool_name"]) == ("graph-c02", "graph")


@pytest.mark.asyncio
async def test_update_leaves_it_out_changes_it_or_clears_it(database):
    owner = await _user(database, "Rename owner")
    project_id = await _project(database, "c09", owner)
    row_id = await _graph(database, owner, "c09", project_id)

    async def tool_name() -> str | None:
        return (await database.get_datasource(row_id))["tool_name"]

    assert await database.update_datasource(row_id, description="Edited")
    assert await tool_name() == "graph"
    assert await database.update_datasource(row_id, tool_name="kg")
    assert await tool_name() == "kg"
    assert await database.update_datasource(row_id, tool_name=None)
    assert await tool_name() is None

    revision = (await database.get_datasource(row_id))["policy_revision"]
    assert await database.update_datasource_with_policy(
        row_id,
        expected_policy_revision=revision,
        auto_attach=True,
        tool_name="graph",
    )
    assert await tool_name() == "graph"
    revision = (await database.get_datasource(row_id))["policy_revision"]
    assert await database.update_datasource_with_policy(
        row_id, expected_policy_revision=revision, auto_attach=False
    )
    assert await tool_name() == "graph"
