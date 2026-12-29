"""Bounded checkpoint prune steps, and the retention pass and end-of-job
prune that run them, against PostgreSQL and LangGraph's own tables.

Runs on both majors the app database uses (``tests/_pg_majors.py``).
"""

from __future__ import annotations

import json
import logging
import os
from typing import Annotated, TypedDict
from uuid import UUID, uuid4

import asyncpg
import pytest
from langchain_core.messages import AIMessage
from langgraph.checkpoint.postgres.aio import AsyncPostgresSaver
from langgraph.graph import END, START, StateGraph
from langgraph.graph.message import add_messages

from orchestrator.database import checkpoint_prune_steps as steps
from orchestrator.database import postgres as postgres_module
from orchestrator.database.checkpoint_prune_steps import (
    ArchiveState,
    checkpoint_wal_rate_ceiling,
    is_prune_timeout,
    read_archive_state,
    read_wal_insert_lsn,
    run_checkpoint_prune_step,
    wal_bytes_since,
)
from orchestrator.database.postgres import (
    JobCheckpointPruneNotReady,
    PostgresDB,
    _checkpoint_retention_source,
)
from orchestrator.services.vm_workspace_recovery_store import VMWorkspaceRecoveryStore
from tests import test_vm_workspace_recovery_real_postgres as recovery
from tests._pg_majors import pg_dsn_on_both_majors
from tests.test_vm_workspace_recovery_real_postgres import (
    admission_kwargs,
    checkpoint_cleanup_admissions,
    checkpoint_row_counts,
    ensure_langgraph_checkpoint_schema,
    insert_leased_job,
    postgres_db,
    prepare_checkpoint_rows,
)

pg_dsn = pg_dsn_on_both_majors
_schema_applied = recovery._schema_applied
app_pg = recovery.app_pg

_LARGE_CAP = 1 << 40


async def _step(app_pg, thread_id: str, *, keep_n: int, byte_cap: int):
    async with app_pg.acquire() as conn:
        async with conn.transaction():
            return await run_checkpoint_prune_step(
                conn, thread_id, keep_n=keep_n, byte_cap=byte_cap
            )


async def _blob_versions(app_pg, thread_id: str) -> list[str]:
    async with app_pg.acquire() as conn:
        rows = await conn.fetch(
            "SELECT version FROM checkpoint_blobs WHERE thread_id=$1 ORDER BY version",
            thread_id,
        )
    return [row["version"] for row in rows]


async def _write_ids(app_pg, thread_id: str) -> list[str]:
    async with app_pg.acquire() as conn:
        rows = await conn.fetch(
            "SELECT checkpoint_id FROM checkpoint_writes WHERE thread_id=$1 "
            "ORDER BY checkpoint_id",
            thread_id,
        )
    return [row["checkpoint_id"] for row in rows]


@pytest.mark.asyncio
async def test_keep_mode_deletes_ranked_checkpoints_their_writes_and_old_blobs(
    app_pg,
):
    job_id = uuid4()
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=5)

    step = await _step(app_pg, str(job_id), keep_n=2, byte_cap=_LARGE_CAP)

    assert (step.checkpoints, step.writes, step.blob_rows) == (3, 3, 3)
    assert await checkpoint_row_counts(app_pg, job_id) == (2, 2, 2)
    assert step.drained is True


@pytest.mark.asyncio
async def test_byte_cap_takes_at_least_one_row_and_stops_at_the_cap(app_pg):
    job_id = uuid4()
    thread_id = str(job_id)
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=10, blob_bytes=65536)

    first = await _step(app_pg, thread_id, keep_n=1, byte_cap=1)
    assert first.blob_rows == 1
    assert first.drained is False

    second = await _step(app_pg, thread_id, keep_n=1, byte_cap=131072)
    assert second.blob_rows == 2

    deleted = first.blob_rows + second.blob_rows
    step = second
    for _ in range(20):
        if step.drained:
            break
        step = await _step(app_pg, thread_id, keep_n=1, byte_cap=131072)
        deleted += step.blob_rows
    assert step.drained is True
    assert deleted == 9
    assert await _blob_versions(app_pg, thread_id) == ["0010"]


@pytest.mark.asyncio
async def test_blob_ahead_of_its_checkpoint_survives(app_pg):
    job_id = uuid4()
    thread_id = str(job_id)
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=3)
    async with app_pg.acquire() as conn:
        await conn.execute(
            "INSERT INTO checkpoint_blobs "
            "(thread_id, checkpoint_ns, channel, version, type, blob) "
            "VALUES ($1, '', 'state', '0099', 'msgpack', $2)",
            thread_id,
            os.urandom(16),
        )

    await _step(app_pg, thread_id, keep_n=1, byte_cap=_LARGE_CAP)

    versions = await _blob_versions(app_pg, thread_id)
    assert "0099" in versions
    assert "0003" in versions
    assert "0001" not in versions


@pytest.mark.asyncio
async def test_old_blob_referenced_by_a_kept_checkpoint_survives(app_pg):
    job_id = uuid4()
    thread_id = str(job_id)
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=5)
    async with app_pg.acquire() as conn:
        await conn.execute(
            "UPDATE checkpoints SET checkpoint = jsonb_set("
            "checkpoint, '{channel_versions,state}', '\"0001\"') "
            "WHERE thread_id=$1 AND checkpoint_id='0005'",
            thread_id,
        )

    step = await _step(app_pg, thread_id, keep_n=1, byte_cap=_LARGE_CAP)

    assert await _blob_versions(app_pg, thread_id) == ["0001", "0005"]
    assert step.drained is True


@pytest.mark.asyncio
async def test_write_ahead_of_its_checkpoint_survives(app_pg):
    job_id = uuid4()
    thread_id = str(job_id)
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=3)
    async with app_pg.acquire() as conn:
        await conn.executemany(
            "INSERT INTO checkpoint_writes "
            "(thread_id, checkpoint_ns, checkpoint_id, task_id, idx, channel, type, "
            "blob) VALUES ($1, '', $2, 't', 0, 'state', 'msgpack', $3)",
            [(thread_id, "0099", b"\x00"), (thread_id, "0000", b"\x00")],
        )

    await _step(app_pg, thread_id, keep_n=1, byte_cap=_LARGE_CAP)

    assert await _write_ids(app_pg, thread_id) == ["0003", "0099"]


@pytest.mark.asyncio
async def test_delete_mode_removes_the_thread(app_pg):
    job_id = uuid4()
    other_id = uuid4()
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=3)
    await prepare_checkpoint_rows(app_pg, other_id, checkpoint_count=3, truncate=False)

    step = await _step(app_pg, str(job_id), keep_n=0, byte_cap=_LARGE_CAP)

    assert await checkpoint_row_counts(app_pg, job_id) == (0, 0, 0)
    assert step.drained is True
    assert await checkpoint_row_counts(app_pg, other_id) == (3, 3, 3)


@pytest.mark.asyncio
async def test_server_side_timeout_is_a_prune_timeout(app_pg, monkeypatch):
    # Keep 1 of 4: the blob batch deletes 3 rows, 3 x 0.3 s > 0.5 s.
    monkeypatch.setattr(steps, "STEP_STATEMENT_TIMEOUT", "500ms")
    job_id = uuid4()
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=4)
    async with app_pg.acquire() as conn:
        await conn.execute(
            "CREATE OR REPLACE FUNCTION slow_checkpoint_blob_delete() "
            "RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN PERFORM pg_sleep(0.3); RETURN OLD; END $$"
        )
        await conn.execute(
            "CREATE TRIGGER slow_checkpoint_blob_delete "
            "BEFORE DELETE ON checkpoint_blobs FOR EACH ROW "
            "EXECUTE FUNCTION slow_checkpoint_blob_delete()"
        )
    try:
        with pytest.raises(Exception) as caught:
            await _step(app_pg, str(job_id), keep_n=1, byte_cap=_LARGE_CAP)
        assert is_prune_timeout(caught.value), type(caught.value).__name__
        assert "statement timeout" in str(caught.value)
        assert await checkpoint_row_counts(app_pg, job_id) == (4, 4, 4)
    finally:
        async with app_pg.acquire() as conn:
            await conn.execute(
                "DROP TRIGGER IF EXISTS slow_checkpoint_blob_delete ON checkpoint_blobs"
            )
            await conn.execute("DROP FUNCTION IF EXISTS slow_checkpoint_blob_delete()")


@pytest.mark.asyncio
async def test_ceiling_matches_the_server_settings(app_pg):
    async with app_pg.acquire() as conn:
        ceiling = await checkpoint_wal_rate_ceiling(conn)
        settings = await conn.fetchrow(
            "SELECT pg_size_bytes(current_setting('max_wal_size')) AS max_wal, "
            "current_setting('checkpoint_completion_target')::float8 AS target, "
            "extract(epoch FROM current_setting('checkpoint_timeout')::interval)"
            "::float8 AS timeout_s"
        )

    assert isinstance(ceiling, float)
    assert ceiling > 0
    assert ceiling == pytest.approx(
        settings["max_wal"] / (1 + settings["target"]) / settings["timeout_s"]
    )


@pytest.mark.asyncio
async def test_archive_state_is_none_when_archiving_is_off(app_pg):
    async with app_pg.acquire() as conn:
        assert await conn.fetchval("SHOW archive_mode") == "off"
        assert await read_archive_state(conn) is None


@pytest.mark.asyncio
async def test_step_result_fields_are_ints(app_pg):
    job_id = uuid4()
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=5)

    step = await _step(app_pg, str(job_id), keep_n=2, byte_cap=_LARGE_CAP)

    for name in (
        "checkpoints",
        "writes",
        "blob_rows",
        "blob_bytes",
        "prunable_bytes",
        "deleted",
    ):
        assert type(getattr(step, name)) is int, name
    assert type(step.drained) is bool
    assert step.blob_bytes > 0


@pytest.mark.asyncio
async def test_wal_readers_return_a_position_and_int_bytes(app_pg):
    async with app_pg.acquire() as conn:
        lsn = await read_wal_insert_lsn(conn)
        await conn.execute("CREATE TABLE wal_reader_probe AS SELECT 1 AS x")
        await conn.execute("DROP TABLE wal_reader_probe")
        written = await wal_bytes_since(conn, lsn)

    assert isinstance(lsn, str) and "/" in lsn
    assert type(written) is int
    assert written > 0


class _ArchiveModeOn:
    """Reports ``archive_mode`` as on and runs the archiver statement for real."""

    def __init__(self, conn) -> None:
        self._conn = conn

    async def fetchval(self, sql, *args):
        if "archive_mode" in sql:
            return "on"
        return await self._conn.fetchval(sql, *args)

    async def fetchrow(self, sql, *args):
        return await self._conn.fetchrow(sql, *args)

    def transaction(self):
        return self._conn.transaction()


@pytest.mark.asyncio
async def test_archive_state_statement_runs_on_the_server(app_pg):
    async with app_pg.acquire() as conn:
        state = await read_archive_state(_ArchiveModeOn(conn))

    # Nothing has been archived, so the backlog reads 0 (the documented blind
    # spot) and no upload has failed.
    assert state == ArchiveState(backlog_bytes=0, failing=False)
    assert type(state.backlog_bytes) is int


# The keep-last pass. Its tests use 64 KiB blobs and a 128 KiB batch, so a
# step deletes two blob versions, and a rate high enough that pacing never
# sleeps.

_PASS_BLOB_BYTES = 65536
_PASS_BATCH_BYTES = 131072
_PASS_RATE = 1e12


class _HookPacer:
    """A pacer that never sleeps; ``after_step`` runs ``hook(step_number)``."""

    def __init__(self, hook) -> None:
        self._hook = hook
        self.steps = 0

    async def after_step(self, written_bytes, elapsed_s, *, max_sleep_s=None):
        self.steps += 1
        if self._hook is not None:
            await self._hook(self.steps)
        return 0.0

    async def wait(self, seconds) -> None:
        return None


def _install_hook_pacer(monkeypatch, hook) -> None:
    monkeypatch.setattr(
        postgres_module, "CheckpointPrunePacer", lambda rate, **kwargs: _HookPacer(hook)
    )


async def _retention_pass(db, keep_n: int, **kwargs):
    return await db.run_checkpoint_retention_pass(
        keep_n,
        batch_bytes=_PASS_BATCH_BYTES,
        wal_rate_bytes_s=_PASS_RATE,
        **kwargs,
    )


async def _fresh_checkpoint_tables(app_pg) -> None:
    await ensure_langgraph_checkpoint_schema(app_pg)
    async with app_pg.acquire() as conn:
        await conn.execute("TRUNCATE checkpoint_writes, checkpoint_blobs, checkpoints")


async def _admissions_by_completion(app_pg, job_id) -> list:
    async with app_pg.acquire() as conn:
        return list(
            await conn.fetch(
                "SELECT id, completed_at, outcome FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind='job' AND owner_id=$1 "
                "ORDER BY completed_at NULLS LAST, admitted_at, id",
                job_id,
            )
        )


async def _open_checkpoint_admissions(app_pg) -> int:
    async with app_pg.acquire() as conn:
        return await conn.fetchval(
            "SELECT count(*) FROM vm_workspace_cleanup_admissions "
            "WHERE completed_at IS NULL "
            "AND (source LIKE 'checkpoint_retention_prune:%' "
            "OR source = 'terminal_checkpoint_prune')"
        )


async def _checkpoints_missing_a_blob(app_pg, thread_id: str) -> list:
    """LangGraph's own join: each channel version of each checkpoint needs a blob."""

    async with app_pg.acquire() as conn:
        rows = await conn.fetch(
            "SELECT c.checkpoint_id, v.key AS channel "
            "FROM checkpoints c "
            "CROSS JOIN LATERAL jsonb_each_text(c.checkpoint -> 'channel_versions') v "
            "WHERE c.thread_id = $1 AND NOT EXISTS ("
            " SELECT 1 FROM checkpoint_blobs b WHERE b.thread_id = c.thread_id"
            " AND b.checkpoint_ns = c.checkpoint_ns AND b.channel = v.key"
            " AND b.version = v.value) "
            "ORDER BY 1, 2",
            thread_id,
        )
    return [(row["checkpoint_id"], row["channel"]) for row in rows]


@pytest.mark.asyncio
async def test_failed_later_step_keeps_earlier_steps_and_replay_completes_it(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=10, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    async with app_pg.acquire() as conn:
        await conn.execute("CREATE SEQUENCE checkpoint_blob_delete_firings")
        await conn.execute(
            "CREATE OR REPLACE FUNCTION fail_second_blob_delete() RETURNS trigger "
            "LANGUAGE plpgsql AS $$ BEGIN "
            "IF nextval('checkpoint_blob_delete_firings') = 2 THEN "
            "RAISE EXCEPTION 'injected failure of the second blob batch'; END IF; "
            "RETURN NULL; END $$"
        )
        await conn.execute(
            "CREATE TRIGGER fail_second_blob_delete BEFORE DELETE ON checkpoint_blobs "
            "FOR EACH STATEMENT EXECUTE FUNCTION fail_second_blob_delete()"
        )
    try:
        first = await _retention_pass(db, 1)

        assert first.threads[str(job_id)].stopped_on == "error"
        assert first.threads[str(job_id)].steps == 1
        assert (await checkpoint_row_counts(app_pg, job_id))[2] == 1
        after_first = await checkpoint_cleanup_admissions(app_pg, job_id)
        assert len(after_first) == 2
        assert after_first[0]["outcome"] == "completed"
        assert after_first[1]["completed_at"] is None
        left_open = after_first[1]["id"]
    finally:
        async with app_pg.acquire() as conn:
            await conn.execute(
                "DROP TRIGGER IF EXISTS fail_second_blob_delete ON checkpoint_blobs"
            )
            await conn.execute("DROP FUNCTION IF EXISTS fail_second_blob_delete()")
            await conn.execute("DROP SEQUENCE IF EXISTS checkpoint_blob_delete_firings")

    second = await _retention_pass(db, 1)

    assert second.threads[str(job_id)].drained is True
    assert await checkpoint_row_counts(app_pg, job_id) == (1, 1, 1)
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    assert all(row["outcome"] == "completed" for row in admissions)
    assert left_open in {row["id"] for row in admissions}


@pytest.mark.asyncio
async def test_recovery_hold_between_steps_refuses_the_next_step(app_pg, monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, lease_token = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=10, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    store = VMWorkspaceRecoveryStore(app_pg, worker_id="between-steps")
    holds = []

    async def _hold_after_first_step(step_number: int) -> None:
        if step_number == 1:
            holds.append(
                await store.admit_hold(**admission_kwargs(job_id, lease_token))
            )

    _install_hook_pacer(monkeypatch, _hold_after_first_step)

    result = await _retention_pass(db, 1)

    assert len(holds) == 1
    thread = result.threads[str(job_id)]
    assert thread.refused is True
    assert thread.steps == 1
    # Step 1 stays committed: the checkpoints past keep_n and two blobs are gone.
    assert await checkpoint_row_counts(app_pg, job_id) == (1, 8, 1)
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    assert [row["outcome"] for row in admissions] == ["completed"]
    assert await _open_checkpoint_admissions(app_pg) == 0


@pytest.mark.asyncio
async def test_step_timeout_halves_and_finishes(app_pg, monkeypatch, caplog):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    # The first attempt's 128 KiB cap takes 2 of the 64 KiB blobs,
    # 2 x 0.3 s > 0.5 s; halved to 64 KiB it takes 1, 0.3 s < 0.5 s.
    monkeypatch.setattr(steps, "STEP_STATEMENT_TIMEOUT", "500ms")
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=4, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    async with app_pg.acquire() as conn:
        await conn.execute(
            "CREATE OR REPLACE FUNCTION slow_checkpoint_blob_delete() "
            "RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN PERFORM pg_sleep(0.3); RETURN OLD; END $$"
        )
        await conn.execute(
            "CREATE TRIGGER slow_checkpoint_blob_delete "
            "BEFORE DELETE ON checkpoint_blobs FOR EACH ROW "
            "EXECUTE FUNCTION slow_checkpoint_blob_delete()"
        )
    try:
        with caplog.at_level("WARNING", logger=postgres_module.logger.name):
            result = await _retention_pass(db, 1)
    finally:
        async with app_pg.acquire() as conn:
            await conn.execute(
                "DROP TRIGGER IF EXISTS slow_checkpoint_blob_delete ON checkpoint_blobs"
            )
            await conn.execute("DROP FUNCTION IF EXISTS slow_checkpoint_blob_delete()")

    thread = result.threads[str(job_id)]
    assert thread.drained is True
    assert await checkpoint_row_counts(app_pg, job_id) == (1, 1, 1)
    assert any(
        "a step timed out for thread" in record.getMessage()
        for record in caplog.records
    )
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    # The timed-out step's admission was replayed by the next step.
    assert len(admissions) == thread.steps
    assert all(row["outcome"] == "completed" for row in admissions)
    assert await _open_checkpoint_admissions(app_pg) == 0


@pytest.mark.asyncio
async def test_writer_between_steps_never_leaves_a_kept_checkpoint_without_its_blob(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, _ = await insert_leased_job(app_pg)
    thread_id = str(job_id)
    await prepare_checkpoint_rows(
        app_pg,
        job_id,
        checkpoint_count=6,
        blob_bytes=_PASS_BLOB_BYTES,
        channels=("state", "other"),
    )
    db = postgres_db(app_pg)
    missing_after_steps = []

    async def _write_between_steps(step_number: int) -> None:
        missing_after_steps.append(await _checkpoints_missing_a_blob(app_pg, thread_id))
        if step_number > 3:
            return
        version = f"{100 + step_number:04d}"
        async with app_pg.acquire() as conn, conn.transaction():
            old_other = await conn.fetchval(
                "SELECT min(version) FROM checkpoint_blobs "
                "WHERE thread_id=$1 AND channel='other'",
                thread_id,
            )
            await conn.execute(
                "INSERT INTO checkpoint_blobs "
                "(thread_id, checkpoint_ns, channel, version, type, blob) "
                "VALUES ($1, '', 'state', $2, 'msgpack', $3)",
                thread_id,
                version,
                os.urandom(_PASS_BLOB_BYTES),
            )
            await conn.execute(
                "INSERT INTO checkpoints "
                "(thread_id, checkpoint_ns, checkpoint_id, type, checkpoint, metadata) "
                "VALUES ($1, '', $2, 'json', $3::jsonb, '{}')",
                thread_id,
                version,
                json.dumps(
                    {"channel_versions": {"state": version, "other": old_other}}
                ),
            )

    _install_hook_pacer(monkeypatch, _write_between_steps)

    result = await _retention_pass(db, 2)

    assert len(missing_after_steps) > 3
    assert all(missing == [] for missing in missing_after_steps)
    assert await _checkpoints_missing_a_blob(app_pg, thread_id) == []
    assert result.threads[thread_id].drained is True
    assert (await checkpoint_row_counts(app_pg, job_id))[2] == 2


@pytest.mark.asyncio
async def test_blob_without_a_checkpoint_survives_the_pass(app_pg, monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, _ = await insert_leased_job(app_pg)
    thread_id = str(job_id)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=3, blob_bytes=_PASS_BLOB_BYTES
    )
    async with app_pg.acquire() as conn:
        await conn.execute(
            "INSERT INTO checkpoint_blobs "
            "(thread_id, checkpoint_ns, channel, version, type, blob) "
            "VALUES ($1, '', 'state', '0099', 'msgpack', $2)",
            thread_id,
            os.urandom(_PASS_BLOB_BYTES),
        )

    result = await _retention_pass(postgres_db(app_pg), 1)

    assert await _blob_versions(app_pg, thread_id) == ["0003", "0099"]
    assert result.threads[thread_id].drained is True


@pytest.mark.asyncio
async def test_stuck_keep_last_admission_from_before_is_completed_by_the_first_step(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=10, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    stuck = await db._acquire_checkpoint_prune_authority(
        str(job_id),
        source=_checkpoint_retention_source(str(job_id), 3),
        intent={"mode": "keep_last", "keep_n": 3},
    )
    assert stuck.allowed and stuck.admission_id is not None

    result = await _retention_pass(db, 3)

    thread = result.threads[str(job_id)]
    assert thread.drained is True
    assert thread.steps > 1
    admissions = await _admissions_by_completion(app_pg, job_id)
    assert admissions[0]["id"] == stuck.admission_id
    assert all(row["outcome"] == "completed" for row in admissions)
    assert len(admissions) == thread.steps
    assert await checkpoint_row_counts(app_pg, job_id) == (3, 3, 3)


class _MessagesState(TypedDict):
    messages: Annotated[list, add_messages]


def _first_node(state: _MessagesState) -> dict:
    return {"messages": [AIMessage(content="first")]}


def _second_node(state: _MessagesState) -> dict:
    return {"messages": [AIMessage(content="second")]}


@pytest.mark.asyncio
async def test_graph_state_loads_complete_after_the_pass(app_pg, pg_dsn, monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    await _fresh_checkpoint_tables(app_pg)
    job_id, _ = await insert_leased_job(app_pg)
    builder = StateGraph(_MessagesState)
    builder.add_node("first", _first_node)
    builder.add_node("second", _second_node)
    builder.add_edge(START, "first")
    builder.add_edge("first", "second")
    builder.add_edge("second", END)
    config = {"configurable": {"thread_id": str(job_id)}}

    async with AsyncPostgresSaver.from_conn_string(pg_dsn) as saver:
        await saver.setup()
        graph = builder.compile(checkpointer=saver)
        for _ in range(5):
            await graph.ainvoke({"messages": []}, config)
        assert (await checkpoint_row_counts(app_pg, job_id))[2] > 1

        result = await _retention_pass(postgres_db(app_pg), 1)
        state = await graph.aget_state(config)

    assert result.threads[str(job_id)].drained is True
    assert [message.content for message in state.values["messages"]] == [
        "first",
        "second",
    ] * 5
    assert (await checkpoint_row_counts(app_pg, job_id))[2] == 1


@pytest.mark.asyncio
async def test_large_thread_drains_in_many_steps_with_one_completed_admission_each(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=40, blob_bytes=_PASS_BLOB_BYTES
    )

    result = await _retention_pass(postgres_db(app_pg), 3)

    thread = result.threads[str(job_id)]
    assert thread.drained is True
    assert thread.steps > 1
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    assert len(admissions) == thread.steps
    assert all(row["outcome"] == "completed" for row in admissions)
    assert await _open_checkpoint_admissions(app_pg) == 0
    assert await checkpoint_row_counts(app_pg, job_id) == (3, 3, 3)


@pytest.mark.asyncio
async def test_referenced_old_blob_is_kept_and_the_pass_moves_on(app_pg, monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    first, _ = await insert_leased_job(app_pg)
    second, _ = await insert_leased_job(app_pg)
    # The fork thread sorts first, so the pass has to move on past it.
    fork_id, other_id = sorted([first, second], key=str)
    await prepare_checkpoint_rows(
        app_pg, fork_id, checkpoint_count=5, blob_bytes=_PASS_BLOB_BYTES
    )
    async with app_pg.acquire() as conn:
        await conn.execute(
            "UPDATE checkpoints SET checkpoint = jsonb_set("
            "checkpoint, '{channel_versions,state}', '\"0001\"') "
            "WHERE thread_id=$1 AND checkpoint_id='0005'",
            str(fork_id),
        )
    await prepare_checkpoint_rows(
        app_pg,
        other_id,
        checkpoint_count=5,
        blob_bytes=_PASS_BLOB_BYTES,
        truncate=False,
    )

    result = await _retention_pass(postgres_db(app_pg), 1)

    assert list(result.threads) == [str(fork_id), str(other_id)]
    assert result.threads[str(fork_id)].drained is True
    assert await _blob_versions(app_pg, str(fork_id)) == ["0001", "0005"]
    assert result.threads[str(other_id)].drained is True
    assert await checkpoint_row_counts(app_pg, other_id) == (1, 1, 1)


@pytest.mark.asyncio
async def test_stale_open_admission_count_skips_completed_ones(app_pg, monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    await _fresh_checkpoint_tables(app_pg)
    open_job, _ = await insert_leased_job(app_pg)
    done_job, _ = await insert_leased_job(app_pg)
    db = postgres_db(app_pg)
    opened = await db._acquire_checkpoint_prune_authority(
        str(open_job),
        source=_checkpoint_retention_source(str(open_job), 3),
        intent={"mode": "keep_last", "keep_n": 3},
    )
    assert opened.admission_id is not None
    assert await db.delete_checkpoint_thread(str(done_job)) == 0
    done = await checkpoint_cleanup_admissions(app_pg, done_job)
    assert [row["outcome"] for row in done] == ["completed"]
    async with app_pg.acquire() as conn:
        opened_at = await conn.fetchval(
            "SELECT admitted_at FROM vm_workspace_cleanup_admissions WHERE id=$1",
            opened.admission_id,
        )

    result = await _retention_pass(db, 3, stale_admission_after_s=0)

    assert result.stale_open_admissions == 1
    assert result.oldest_open_admission == opened_at


@pytest.mark.asyncio
async def test_legacy_string_thread_is_pruned_in_steps_without_an_admission(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    thread_id = "legacy-thread"
    await prepare_checkpoint_rows(
        app_pg, thread_id, checkpoint_count=40, blob_bytes=_PASS_BLOB_BYTES
    )

    result = await _retention_pass(postgres_db(app_pg), 3)

    thread = result.threads[thread_id]
    assert thread.drained is True
    assert thread.steps > 1
    assert await checkpoint_row_counts(app_pg, thread_id) == (3, 3, 3)
    async with app_pg.acquire() as conn:
        assert (
            await conn.fetchval("SELECT count(*) FROM vm_workspace_cleanup_admissions")
            == 0
        )


# Delete mode: the end-of-job prune, and the sweeper finishing the threads of
# ended jobs.


async def _insert_job(app_pg, *, status: str, execution_lane: str) -> UUID:
    """A job row written the way ``insert_cleanup_owner_job`` writes one."""

    job_id = uuid4()
    async with app_pg.acquire() as conn:
        await conn.execute(
            "INSERT INTO jobs (id, description, status, execution_lane) "
            "VALUES ($1, 'cleanup owner', $2, $3)",
            job_id,
            status,
            execution_lane,
        )
    return job_id


def _record_steps(monkeypatch) -> list[tuple[str, int]]:
    """Record ``(thread_id, keep_n)`` of every step the pass runs."""

    calls: list[tuple[str, int]] = []
    real_step = steps.run_checkpoint_prune_step

    async def _recording_step(conn, thread_id, *, keep_n, byte_cap):
        calls.append((thread_id, keep_n))
        return await real_step(conn, thread_id, keep_n=keep_n, byte_cap=byte_cap)

    monkeypatch.setattr(steps, "run_checkpoint_prune_step", _recording_step)
    return calls


@pytest.mark.asyncio
async def test_each_step_leaves_no_dangling_reference_in_delete_mode(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=10, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)

    outcome = await db._prune_checkpoint_thread_steps(
        str(job_id),
        keep_n=0,
        source="terminal_checkpoint_prune",
        intent={"mode": "delete_thread"},
        strict=False,
        resume_retention_generation=False,
        deadline=None,
        max_steps=1,
        batch_bytes=_PASS_BATCH_BYTES,
        pacer=None,
    )

    assert outcome.steps == 1
    assert outcome.drained is False
    writes, blobs, checkpoints = await checkpoint_row_counts(app_pg, job_id)
    # Only blobs may remain: no checkpoint is left to reference a missing
    # blob, and no write is left without its checkpoint.
    assert (writes, checkpoints) == (0, 0)
    assert blobs == 8


@pytest.mark.asyncio
async def test_dacc25a0_shaped_thread_drains_and_its_admission_completes(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id = await _insert_job(app_pg, status="failed", execution_lane="pinned")
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=40, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    stuck = await db._acquire_checkpoint_prune_authority(
        str(job_id),
        source="terminal_checkpoint_prune",
        intent={"mode": "delete_thread"},
    )
    assert stuck.allowed and stuck.admission_id is not None

    result = await _retention_pass(db, 3, pass_budget_s=30)

    # Keep mode is refused by the open end-of-job admission; delete mode
    # replays it.
    assert result.threads[str(job_id)].refused is True
    deleted = result.threads[f"{job_id}:delete"]
    assert deleted.drained is True
    assert await checkpoint_row_counts(app_pg, job_id) == (0, 0, 0)
    admissions = await _admissions_by_completion(app_pg, job_id)
    assert admissions[0]["id"] == stuck.admission_id
    assert all(row["outcome"] == "completed" for row in admissions)
    assert len(admissions) == deleted.steps
    assert await _open_checkpoint_admissions(app_pg) == 0


@pytest.mark.asyncio
async def test_718a0ecc_shaped_thread_drains_through_both_modes(app_pg, monkeypatch):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id = await _insert_job(app_pg, status="cancelled", execution_lane="pinned")
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=40, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    stuck = await db._acquire_checkpoint_prune_authority(
        str(job_id),
        source=_checkpoint_retention_source(str(job_id), 3),
        intent={"mode": "keep_last", "keep_n": 3},
    )
    assert stuck.allowed and stuck.admission_id is not None

    result = await _retention_pass(db, 3, pass_budget_s=30)

    assert result.threads[str(job_id)].drained is True
    assert result.threads[f"{job_id}:delete"].drained is True
    assert await checkpoint_row_counts(app_pg, job_id) == (0, 0, 0)
    admissions = await _admissions_by_completion(app_pg, job_id)
    assert admissions[0]["id"] == stuck.admission_id
    assert all(row["outcome"] == "completed" for row in admissions)
    assert await _open_checkpoint_admissions(app_pg) == 0


@pytest.mark.asyncio
async def test_terminal_drain_stops_when_the_job_is_no_longer_ended(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id = await _insert_job(app_pg, status="failed", execution_lane="pinned")
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=40, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)
    resumed: list[int] = []

    async def _resume_after_the_first_delete_step(step_number: int) -> None:
        if resumed:
            return
        async with app_pg.acquire() as conn:
            delete_steps = await conn.fetchval(
                "SELECT count(*) FROM vm_workspace_cleanup_admissions "
                "WHERE owner_kind='job' AND owner_id=$1 "
                "AND source='terminal_checkpoint_prune' AND outcome='completed'",
                job_id,
            )
            if delete_steps:
                await conn.execute(
                    "UPDATE jobs SET status='processing' WHERE id=$1", job_id
                )
                resumed.append(step_number)

    _install_hook_pacer(monkeypatch, _resume_after_the_first_delete_step)

    result = await _retention_pass(db, 3, pass_budget_s=30)

    assert len(resumed) == 1
    assert result.threads[str(job_id)].drained is True
    deleted = result.threads[f"{job_id}:delete"]
    assert deleted.stopped_on == "status"
    assert deleted.steps == 1
    assert (await checkpoint_row_counts(app_pg, job_id))[1] > 0
    assert await _open_checkpoint_admissions(app_pg) == 0


@pytest.mark.asyncio
async def test_strict_delete_of_a_two_step_thread_answers_not_ready_then_succeeds(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    # 64 KiB blobs and a 64 KiB batch: one blob per step, so two steps.
    monkeypatch.setattr(steps, "DEFAULT_BATCH_BYTES", 65536)
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=2, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)

    monkeypatch.setattr(postgres_module, "_STRICT_CHECKPOINT_PRUNE_BUDGET_S", 0)
    with pytest.raises(JobCheckpointPruneNotReady):
        await db.delete_checkpoint_thread(str(job_id), strict=True)
    assert await checkpoint_row_counts(app_pg, job_id) == (0, 1, 0)

    monkeypatch.setattr(postgres_module, "_STRICT_CHECKPOINT_PRUNE_BUDGET_S", 20.0)
    assert await db.delete_checkpoint_thread(str(job_id), strict=True) == 1
    assert await checkpoint_row_counts(app_pg, job_id) == (0, 0, 0)
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    assert len(admissions) == 2
    assert all(row["outcome"] == "completed" for row in admissions)
    assert await _open_checkpoint_admissions(app_pg) == 0


@pytest.mark.asyncio
async def test_status_changed_inside_the_step_completes_the_admission_without_deleting(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    # Ended when the pass scans, so the pass visits delete mode for it.
    job_id = await _insert_job(app_pg, status="failed", execution_lane="pinned")
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=10, blob_bytes=_PASS_BLOB_BYTES
    )
    db = postgres_db(app_pg)

    async def _ended_then_resumed(thread_id: str) -> bool:
        # The loop's check answers "ended"; the job resumes right after it,
        # so it is processing when the step's transaction reads it.
        async with app_pg.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET status='processing' WHERE id=$1", job_id
            )
        return True

    monkeypatch.setattr(db, "_thread_job_status_prunes", _ended_then_resumed)

    # Keep 10 of 10, so keep mode deletes nothing either.
    result = await _retention_pass(db, 10, pass_budget_s=30)

    deleted = result.threads[f"{job_id}:delete"]
    assert deleted.stopped_on == "status"
    assert deleted.deleted == 0
    assert await checkpoint_row_counts(app_pg, job_id) == (10, 10, 10)
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    delete_mode = [
        row for row in admissions if row["source"] == "terminal_checkpoint_prune"
    ]
    assert len(delete_mode) == 1
    assert delete_mode[0]["outcome"] == "completed"
    assert await _open_checkpoint_admissions(app_pg) == 0


async def _delete_job_with_history(app_pg, job_id: UUID, history: str) -> None:
    """Delete a job the way its Delete leaves the audit rows."""

    async with app_pg.acquire() as conn, conn.transaction():
        if history == "retired VM owner":
            await conn.execute(
                "INSERT INTO vm_job_creation_owners(job_id,live_job_id) VALUES($1,$1)",
                job_id,
            )
            receipt = {
                "job_id": str(job_id),
                "generations": [],
                "worker_attempts": [],
                "worker_delivery_bindings": [],
                "workspace_recoveries": [],
            }
            await conn.execute(
                "UPDATE vm_job_creation_owners SET deleted_at=clock_timestamp(),"
                "deletion_receipt=$2::jsonb WHERE job_id=$1",
                job_id,
                json.dumps(receipt),
            )
        elif history == "another cleanup":
            await conn.execute(
                "INSERT INTO vm_workspace_cleanup_admissions "
                "(id,owner_kind,owner_id,source,request_id,intent_digest,"
                "completed_at,outcome) VALUES($1,'job',$2,'public_vm_delete',$3,"
                "'sha256:former-cleanup',clock_timestamp(),'completed')",
                uuid4(),
                job_id,
                uuid4(),
            )
        await conn.execute("DELETE FROM jobs WHERE id=$1", job_id)


@pytest.mark.asyncio
@pytest.mark.parametrize("history", ["retired VM owner", "another cleanup"])
async def test_a_thread_that_can_never_be_pruned_is_tried_and_logged_once(
    app_pg, monkeypatch, caplog, history
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    await _fresh_checkpoint_tables(app_pg)
    gone = await _insert_job(app_pg, status="completed", execution_lane="stateless")
    orphan = await _insert_job(app_pg, status="completed", execution_lane="stateless")
    for job_id in (gone, orphan):
        await prepare_checkpoint_rows(
            app_pg,
            job_id,
            checkpoint_count=5,
            blob_bytes=_PASS_BLOB_BYTES,
            truncate=False,
        )
    await _delete_job_with_history(app_pg, gone, history)
    await _delete_job_with_history(app_pg, orphan, "nothing else")
    db = postgres_db(app_pg)

    with caplog.at_level(logging.INFO, logger=postgres_module.__name__):
        first = await _retention_pass(db, 3)
        second = await _retention_pass(db, 3)

    assert first.threads[str(gone)].refused is True
    assert str(gone) not in second.threads
    assert await checkpoint_row_counts(app_pg, gone) == (5, 5, 5)
    # An orphan thread without that history is pruned as before.
    assert await checkpoint_row_counts(app_pg, orphan) == (3, 3, 3)
    lines = [r for r in caplog.records if str(gone) in r.getMessage()]
    assert [r.levelno for r in lines] == [logging.INFO]


@pytest.mark.asyncio
async def test_every_other_refusal_warns_in_every_pass(app_pg, monkeypatch, caplog):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    await _fresh_checkpoint_tables(app_pg)
    job_id, _ = await insert_leased_job(app_pg)
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=5, blob_bytes=_PASS_BLOB_BYTES
    )

    async def _refuse(self, **_kwargs):
        raise asyncpg.CheckViolationError("some other check")

    monkeypatch.setattr(VMWorkspaceRecoveryStore, "acquire_cleanup_permit", _refuse)
    db = postgres_db(app_pg)

    for _ in range(2):
        assert (await _retention_pass(db, 3)).threads[str(job_id)].refused is True

    warnings = [
        r
        for r in caplog.records
        if "checkpoint prune authority unavailable" in r.getMessage()
    ]
    assert [r.levelno for r in warnings] == [logging.WARNING] * 2


@pytest.mark.asyncio
async def test_thread_held_by_another_cleanup_is_skipped_and_counted(
    app_pg, monkeypatch
):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    job_id = await _insert_job(app_pg, status="failed", execution_lane="pinned")
    await prepare_checkpoint_rows(
        app_pg, job_id, checkpoint_count=10, blob_bytes=_PASS_BLOB_BYTES
    )
    store = VMWorkspaceRecoveryStore(app_pg, worker_id="other-cleanup")
    held = await store.acquire_cleanup_permit(
        owner_kind="job",
        owner_id=job_id,
        pvc_uid=None,
        request_id=uuid4(),
        source="completion_workspace_teardown",
        intent_digest="sha256:completion-teardown",
    )
    assert held.allowed and held.admission_id is not None
    step_calls = _record_steps(monkeypatch)

    result = await _retention_pass(postgres_db(app_pg), 3)

    assert result.held_by_other_cleanup == 1
    assert step_calls == []
    assert result.threads == {}
    assert await checkpoint_row_counts(app_pg, job_id) == (10, 10, 10)
    admissions = await checkpoint_cleanup_admissions(app_pg, job_id)
    assert [row["id"] for row in admissions] == [held.admission_id]


@pytest.mark.asyncio
@pytest.mark.parametrize(
    "path", ["end_of_job_prune", "sweeper_delete_mode", "job_resumed_inside_the_step"]
)
async def test_step_timeouts_do_not_leak_into_the_callers_transaction(
    app_pg, monkeypatch, path
):
    """A prune inside the caller's transaction leaves its timeouts as they were.

    ``update_job_status`` runs its end-of-job prune inside a completion
    effect's ``transaction_scope``, so each step runs in a savepoint of that
    transaction, and a ``set_config(..., true)`` survives the savepoint's
    release.
    """

    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    if path == "end_of_job_prune":
        job_id, _ = await insert_leased_job(app_pg)
    else:
        job_id = await _insert_job(app_pg, status="failed", execution_lane="pinned")
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=3)
    db = PostgresDB.__new__(PostgresDB)
    db._pool = app_pg

    async def _ended_then_resumed(thread_id: str) -> bool:
        # Inside the caller's transaction, as its own status write would be.
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET status='processing' WHERE id=$1", job_id
            )
        return True

    if path == "job_resumed_inside_the_step":
        monkeypatch.setattr(db, "_thread_job_status_prunes", _ended_then_resumed)

    async with db.transaction_scope() as conn:
        await conn.execute("SET LOCAL statement_timeout = '37s'")
        await conn.execute("SET LOCAL lock_timeout = '11s'")
        if path == "end_of_job_prune":
            assert await db.delete_checkpoint_thread(str(job_id)) == 9
        else:
            outcome = await db._prune_checkpoint_thread_steps(
                str(job_id),
                keep_n=0,
                source="terminal_checkpoint_prune",
                intent={"mode": "delete_thread"},
                strict=False,
                resume_retention_generation=False,
                deadline=None,
                max_steps=None,
                batch_bytes=_LARGE_CAP,
                pacer=None,
                require_terminal_status=True,
            )
            if path == "sweeper_delete_mode":
                assert outcome.drained is True
            else:
                assert outcome.stopped_on == "status"
        timeouts = await conn.fetchrow(
            "SELECT current_setting('statement_timeout') AS statement_timeout, "
            "current_setting('lock_timeout') AS lock_timeout"
        )
        assert dict(timeouts) == {"statement_timeout": "37s", "lock_timeout": "11s"}

    expected = (3, 3, 3) if path == "job_resumed_inside_the_step" else (0, 0, 0)
    assert await checkpoint_row_counts(app_pg, job_id) == expected
    assert await _open_checkpoint_admissions(app_pg) == 0
