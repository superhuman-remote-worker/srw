"""One bounded checkpoint prune step against PostgreSQL and LangGraph's own tables.

Runs on ``postgres:15`` by default and on 16 with
``VM_RECOVERY_TEST_PG_IMAGE=postgres:16`` (the fixtures' image switch).
"""

from __future__ import annotations

import os
from uuid import uuid4

import pytest

from orchestrator.database import checkpoint_prune_steps as steps
from orchestrator.database.checkpoint_prune_steps import (
    ArchiveState,
    checkpoint_wal_rate_ceiling,
    is_prune_timeout,
    read_archive_state,
    read_wal_insert_lsn,
    run_checkpoint_prune_step,
    wal_bytes_since,
)
from tests import test_vm_workspace_recovery_real_postgres as recovery
from tests.test_vm_workspace_recovery_real_postgres import (
    checkpoint_row_counts,
    prepare_checkpoint_rows,
)

pg_dsn = recovery.pg_dsn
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
    monkeypatch.setattr(steps, "STEP_STATEMENT_TIMEOUT", "200ms")
    job_id = uuid4()
    await prepare_checkpoint_rows(app_pg, job_id, checkpoint_count=4)
    async with app_pg.acquire() as conn:
        await conn.execute(
            "CREATE OR REPLACE FUNCTION slow_checkpoint_blob_delete() "
            "RETURNS trigger LANGUAGE plpgsql AS "
            "$$ BEGIN PERFORM pg_sleep(0.15); RETURN OLD; END $$"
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


@pytest.mark.asyncio
async def test_archive_state_statement_runs_on_the_server(app_pg):
    async with app_pg.acquire() as conn:
        state = await read_archive_state(_ArchiveModeOn(conn))

    # Nothing has been archived, so the backlog reads 0 (the documented blind
    # spot) and no upload has failed.
    assert state == ArchiveState(backlog_bytes=0, failing=False)
    assert type(state.backlog_bytes) is int
