"""Agent processes that start together on a database without checkpoint tables.

LangGraph's ``setup()`` builds three indexes with ``CREATE INDEX CONCURRENTLY``
and takes no lock, so two agents running it at once deadlocked and one of them
failed its job. The race is between processes: each contender here is one.
"""

from __future__ import annotations

import asyncio
import os
import sys

import psycopg
import pytest

pytest.importorskip("testcontainers.postgres")

from testcontainers.postgres import PostgresContainer  # noqa: E402

from tests._pg_majors import PG_IMAGES  # noqa: E402

_PINNED = """
import asyncio, sys
from agent.agent import UniversalAgent

async def main():
    agent = UniversalAgent.__new__(UniversalAgent)
    agent._worker_lease_token = None
    print("ready", flush=True)
    sys.stdin.readline()
    await agent._make_checkpointer("job")
    await agent._cleanup_checkpointer()

asyncio.run(main())
"""
_STATELESS = """
import asyncio, os, sys, uuid
from agent.core import fenced_checkpointer

async def main():
    print("ready", flush=True)
    sys.stdin.readline()
    await fenced_checkpointer.make_fenced_checkpointer(
        os.environ["DATABASE_URL"], unit_id=str(uuid.uuid4()), lease_token=1
    )
    await fenced_checkpointer.close_fenced_checkpointer_pool()

asyncio.run(main())
"""


@pytest.fixture(scope="module", params=PG_IMAGES)
def server(request):
    container = PostgresContainer(request.param)
    try:
        container.start()
    except Exception as exc:
        pytest.skip(f"docker unavailable for testcontainers: {exc}")
    try:
        yield container
    finally:
        container.stop()


async def _start_agent(script: str, dsn: str) -> asyncio.subprocess.Process:
    env = {
        name: value
        for name, value in os.environ.items()
        if not name.startswith(("POSTGRES_", "CHECKPOINT"))
    }
    env.update(
        DATABASE_URL=dsn,
        CHECKPOINTER_BACKEND="postgres",
        LANGGRAPH_STRICT_MSGPACK="true",
    )
    process = await asyncio.create_subprocess_exec(
        sys.executable,
        "-c",
        script,
        stdin=asyncio.subprocess.PIPE,
        stdout=asyncio.subprocess.PIPE,
        stderr=asyncio.subprocess.PIPE,
        env=env,
    )
    assert process.stdout is not None
    ready = await asyncio.wait_for(process.stdout.readline(), 60)
    assert ready.strip() == b"ready", (await process.communicate())[1].decode()
    return process


async def _wait_for_query(conn, condition: str) -> None:
    for _ in range(600):
        found = conn.execute(
            "SELECT 1 FROM pg_stat_activity WHERE datname = current_database() "
            f"AND pid <> pg_backend_pid() AND {condition}"
        ).fetchone()
        if found:
            return
        await asyncio.sleep(0.05)
    raise AssertionError(f"no session with {condition}")


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("database", "first", "second"),
    [
        ("pinned_first", _PINNED, _STATELESS),
        ("stateless_first", _STATELESS, _PINNED),
    ],
    ids=["pinned_first", "stateless_first"],
)
async def test_agents_that_start_together_all_get_the_checkpoint_tables(
    server, database, first, second
):
    admin = server.get_connection_url(driver=None)
    with psycopg.connect(admin, autocommit=True) as conn:
        conn.execute(f"CREATE DATABASE {database}")
    dsn = admin.rsplit("/", 1)[0] + f"/{database}"
    agents = await asyncio.gather(_start_agent(first, dsn), _start_agent(second, dsn))

    with (
        psycopg.connect(dsn) as old_reader,
        psycopg.connect(dsn, autocommit=True) as watch,
    ):
        # A concurrent index build waits for every older snapshot, so this one
        # holds the first agent inside its build until the second is there too.
        old_reader.isolation_level = psycopg.IsolationLevel.REPEATABLE_READ
        old_reader.execute("SELECT 1")
        ends = [asyncio.create_task(agents[0].communicate(b"go\n"))]
        await _wait_for_query(
            watch, "query LIKE '%CREATE INDEX%' AND wait_event = 'virtualxid'"
        )
        ends.append(asyncio.create_task(agents[1].communicate(b"go\n")))
        await _wait_for_query(
            watch,
            "(query LIKE '%advisory%' OR "
            "(query LIKE '%CREATE INDEX%' AND wait_event = 'relation'))",
        )
        old_reader.rollback()
        try:
            results = await asyncio.wait_for(asyncio.gather(*ends), 60)
        finally:
            for agent in agents:
                if agent.returncode is None:
                    agent.kill()

        for agent, (_, stderr) in zip(agents, results):
            assert agent.returncode == 0, stderr.decode()[-2000:]
        indexes = watch.execute(
            "SELECT indexrelid::regclass::text, indisvalid FROM pg_index "
            "WHERE indexrelid::regclass::text LIKE '%_thread_id_idx'"
        ).fetchall()
    assert sorted(indexes) == [
        ("checkpoint_blobs_thread_id_idx", True),
        ("checkpoint_writes_thread_id_idx", True),
        ("checkpoints_thread_id_idx", True),
    ]
