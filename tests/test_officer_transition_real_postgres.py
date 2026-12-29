"""Rehearse the database handoff without starting a runtime or touching a cluster."""

import json
from uuid import uuid4

import pytest

from orchestrator.database.repositories import officer_transition as transition
from tests._previous_release_seed import seed_previous_release_row
from tests import test_officer_loop_real_postgres as loop

pg, db, home = loop.pg, loop.db, loop.home


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "shape", ["vacant", "former", "active", "held", "suspended", "ended"]
)
async def test_officer_transition_is_repeatable(db, home, shape):
    thread_id = uuid4()
    linked = shape not in ("vacant", "former")
    history = [{"thread_id": str(thread_id)}] if shape == "former" else []
    async with db.acquire() as conn:
        if shape != "vacant":
            await seed_previous_release_row(
                conn,
                "threads",
                """INSERT INTO threads (id, project_id, user_id, status, metadata)
                    VALUES ($1,$2::text::uuid,$3::text::uuid,$4,$5::jsonb)""",
                thread_id,
                home.project,
                home.owner,
                "ended"
                if shape == "former"
                else "active"
                if shape == "held"
                else shape,
                json.dumps(
                    {
                        "existing": 7,
                        "config_override": {
                            "officer": {
                                "enabled": linked,
                                "hold": "maintenance" if shape == "held" else False,
                            }
                        },
                    }
                ),
            )
        await conn.execute(
            """
            UPDATE project_officers SET thread_id=$2,incarnations=$3::jsonb
            WHERE project_id=$1::text::uuid
        """,
            home.project,
            thread_id if linked else None,
            json.dumps(history),
        )
        await conn.execute(
            """
            INSERT INTO project_loops (project_id, scheduling)
            VALUES ($1::text::uuid,'officer')
        """,
            home.project,
        )
        if linked:
            for source in ("legate", "conference", "timer", "job_transition"):
                await conn.execute(
                    """
                    INSERT INTO session_wake_events (thread_id,project_id,source,dedup_key)
                    VALUES ($1,$2::text::uuid,$3,$3)
                """,
                    thread_id,
                    home.project,
                    source,
                )
            assert await transition.finish_project(conn, home.project) is None
    if linked:
        result = await db.decommission_project_officer(
            home.project,
            str(thread_id),
            reason=transition.REASON,
            force=True,
        )
        assert result["transitioned"]
        assert result["incarnation"]["pending_notes"] == 2
        retry = await db.decommission_project_officer(
            home.project,
            str(thread_id),
            reason=transition.REASON,
            force=True,
        )
        assert not retry["transitioned"]
        assert retry["incarnation"]["pending_notes"] == 2
    async with db.transaction_scope() as conn:
        if linked and shape != "ended":
            # The post handoff precedes the retirement service's final status.
            assert await transition.finish_project(conn, home.project) is None
            await conn.execute(
                "UPDATE threads SET status='ended' WHERE id=$1", thread_id
            )
        async with conn.transaction():
            assert await transition.finish_project(conn, home.project) == (
                int(shape != "vacant"),
                1,
            )
            assert await transition.finish_project(conn, home.project) == (0, 0)
        assert (
            await conn.fetchval(
                "SELECT status FROM project_loops WHERE project_id=$1::text::uuid",
                home.project,
            )
            == "paused"
        )
        if shape != "vacant":
            assert await conn.fetchval(
                """
                SELECT metadata @> '{"existing":7,"former_officer":true}'::jsonb
                FROM threads WHERE id=$1
            """,
                thread_id,
            )


@pytest.mark.asyncio
async def test_ordinary_loops_and_unrelated_sessions_survive(db, home):
    async with db.transaction_scope() as conn:
        await conn.execute(
            "INSERT INTO project_loops (project_id,max_iterations) VALUES ($1::text::uuid,4)",
            home.project,
        )
        await conn.execute(
            "INSERT INTO threads (project_id,status) VALUES ($1::text::uuid,'ended')",
            home.project,
        )
        assert await transition.finish_project(conn, home.project) == (0, 0)
        assert (
            await conn.fetchval(
                "SELECT status FROM project_loops WHERE project_id=$1::text::uuid",
                home.project,
            )
            == "running"
        )
