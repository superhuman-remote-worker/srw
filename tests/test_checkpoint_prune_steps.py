"""Unit tests for one bounded checkpoint prune step and its WAL readers.

Mocked connection (no real database), in the style of
``tests/test_checkpoint_retention.py::_make_db``. The real-PostgreSQL contract
is in ``tests/test_checkpoint_prune_steps_real_postgres.py``.
"""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.database import checkpoint_prune_steps as steps
from orchestrator.database.checkpoint_prune_steps import (
    ArchiveState,
    CheckpointPrunePacer,
    checkpoint_wal_rate_ceiling,
    is_prune_timeout,
    job_status_prunes_checkpoints,
    read_archive_state,
    read_wal_insert_lsn,
    run_checkpoint_prune_step,
    wal_bytes_since,
    wal_segment_number,
)

_THREAD_ID = "11111111-1111-1111-1111-111111111111"
_SEGMENT_BYTES = 16777216


class UndefinedTableError(Exception):
    """Stub matched by name, as asyncpg's ``UndefinedTableError`` is."""


def _normalized(sql: str) -> str:
    return " ".join(sql.split())


def _with_savepoints(conn):
    """Give a mocked connection the ``transaction()`` the readers enter."""

    def _transaction():
        transaction = MagicMock()
        transaction.__aenter__ = AsyncMock(return_value=None)
        transaction.__aexit__ = AsyncMock(return_value=False)
        return transaction

    conn.transaction = MagicMock(side_effect=_transaction)
    return conn


def _conn(
    *,
    deleted_checkpoints: tuple[tuple[str, str], ...] = (("", "0001"),),
    writes_by_id: str = "DELETE 1",
    orphan_writes: str = "DELETE 0",
    blob_row: dict | None = None,
    blob_error: BaseException | None = None,
):
    """A mocked connection that records every awaited call in order."""

    calls: list[tuple[str, str, tuple]] = []
    conn = AsyncMock()

    def _transaction():
        transaction = MagicMock()
        transaction.__aenter__ = AsyncMock(return_value=None)
        transaction.__aexit__ = AsyncMock(return_value=False)
        return transaction

    conn.transaction = MagicMock(side_effect=_transaction)

    async def _execute(sql, *args):
        calls.append(("execute", _normalized(sql), args))
        if "USING unnest" in sql:
            return writes_by_id
        if sql.lstrip().startswith("DELETE FROM checkpoint_writes"):
            return orphan_writes
        return "SELECT 1"

    async def _fetch(sql, *args):
        calls.append(("fetch", _normalized(sql), args))
        return [
            {"checkpoint_ns": ns, "checkpoint_id": checkpoint_id}
            for ns, checkpoint_id in deleted_checkpoints
        ]

    async def _fetchrow(sql, *args):
        calls.append(("fetchrow", _normalized(sql), args))
        if blob_error is not None:
            raise blob_error
        if blob_row is not None:
            return blob_row
        return {"rows": 1, "bytes": 16, "candidates": 1, "candidate_bytes": 16}

    async def _fetchval(sql, *args):
        calls.append(("fetchval", _normalized(sql), args))
        return None

    conn.execute = AsyncMock(side_effect=_execute)
    conn.fetch = AsyncMock(side_effect=_fetch)
    conn.fetchrow = AsyncMock(side_effect=_fetchrow)
    conn.fetchval = AsyncMock(side_effect=_fetchval)
    conn.calls = calls
    return conn


@pytest.mark.asyncio
async def test_first_statement_sets_both_timeouts(monkeypatch):
    conn = _conn()
    await run_checkpoint_prune_step(conn, _THREAD_ID, keep_n=3, byte_cap=1024)

    _method, sql, args = conn.calls[0]
    assert "set_config('statement_timeout'" in sql
    assert args == ("20s", "5s")

    monkeypatch.setattr(steps, "STEP_STATEMENT_TIMEOUT", "200ms")
    conn = _conn()
    await run_checkpoint_prune_step(conn, _THREAD_ID, keep_n=3, byte_cap=1024)

    _method, sql, args = conn.calls[0]
    assert "set_config('statement_timeout'" in sql
    assert args == ("200ms", "5s")


@pytest.mark.asyncio
async def test_statement_order_is_checkpoints_writes_blobs():
    conn = _conn(deleted_checkpoints=(("", "0001"), ("", "0002")))
    await run_checkpoint_prune_step(conn, _THREAD_ID, keep_n=3, byte_cap=4096)

    statements = [sql for _method, sql, _args in conn.calls[1:]]
    prefixes = (
        "DELETE FROM checkpoints c",
        "DELETE FROM checkpoint_writes cw USING unnest",
        "DELETE FROM checkpoint_writes cw WHERE",
        "WITH ranked",
    )
    assert len(statements) == len(prefixes)
    for sql, prefix in zip(statements, prefixes):
        assert sql.startswith(prefix), (prefix, sql)
    assert conn.calls[1][2] == (_THREAD_ID, 3)
    assert conn.calls[2][2] == (_THREAD_ID, ["", ""], ["0001", "0002"])
    assert conn.calls[3][2] == (_THREAD_ID, 3)
    assert conn.calls[4][2] == (_THREAD_ID, 3, 4096)
    # Each of the four statements runs in its own savepoint.
    assert conn.transaction.call_count == 4


@pytest.mark.asyncio
async def test_writes_by_id_is_skipped_when_no_checkpoint_was_deleted():
    conn = _conn(deleted_checkpoints=())
    step = await run_checkpoint_prune_step(conn, _THREAD_ID, keep_n=3, byte_cap=1024)

    assert not any("USING unnest" in sql for _method, sql, _args in conn.calls)
    assert any(
        sql.startswith("DELETE FROM checkpoint_writes cw WHERE")
        for _method, sql, _args in conn.calls
    )
    assert step.checkpoints == 0


@pytest.mark.asyncio
async def test_missing_blob_table_counts_as_drained():
    conn = _conn(blob_error=UndefinedTableError('relation "checkpoint_blobs"'))
    step = await run_checkpoint_prune_step(conn, _THREAD_ID, keep_n=3, byte_cap=1024)

    assert step.drained is True
    assert step.blob_rows == 0
    assert step.blob_bytes == 0


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("rows", "candidates", "drained"),
    [(2, 5, False), (5, 5, True), (0, 0, True)],
)
async def test_drained_is_rows_equal_candidates(rows, candidates, drained):
    conn = _conn(
        blob_row={
            "rows": rows,
            "bytes": rows * 100,
            "candidates": candidates,
            "candidate_bytes": candidates * 100,
        }
    )
    step = await run_checkpoint_prune_step(conn, _THREAD_ID, keep_n=3, byte_cap=1024)

    assert step.drained is drained
    assert step.blob_rows == rows
    assert step.blob_bytes == rows * 100
    assert step.prunable_bytes == candidates * 100


def test_is_prune_timeout_names():
    for name in ("QueryCanceledError", "LockNotAvailableError", "TimeoutError"):
        stub = type(name, (Exception,), {})
        assert is_prune_timeout(stub("timed out")), name
    assert is_prune_timeout(TimeoutError())
    assert not is_prune_timeout(RuntimeError("boom"))
    assert not is_prune_timeout(type("RaiseError", (Exception,), {})("boom"))


def test_job_status_prunes_checkpoints():
    assert job_status_prunes_checkpoints("completed", "stateless") is True
    assert job_status_prunes_checkpoints("failed", "pinned") is True
    assert job_status_prunes_checkpoints("cancelled", None) is True
    assert job_status_prunes_checkpoints("failed", "stateless") is False
    assert job_status_prunes_checkpoints("pending_review", "pinned") is False
    assert job_status_prunes_checkpoints("processing", "pinned") is False


class _RecordingSleep:
    def __init__(self) -> None:
        self.calls: list[float] = []

    async def __call__(self, seconds: float) -> None:
        self.calls.append(seconds)


@pytest.mark.asyncio
async def test_pacer_sleeps_the_missing_time():
    sleep = _RecordingSleep()
    pacer = CheckpointPrunePacer(1048576, sleep=sleep)

    assert await pacer.after_step(3145728, 1.0) == pytest.approx(2.0)
    assert sum(sleep.calls) == pytest.approx(2.0)

    sleep.calls.clear()
    assert await pacer.after_step(1048576, 5.0) == 0
    assert sum(sleep.calls) == 0

    sleep.calls.clear()
    assert await pacer.after_step(3145728, 1.0, max_sleep_s=0.5) == pytest.approx(0.5)
    assert sum(sleep.calls) == pytest.approx(0.5)

    sleep.calls.clear()
    assert await pacer.after_step(3145728, 1.0, max_sleep_s=-1.0) == 0
    assert sum(sleep.calls) == 0


@pytest.mark.asyncio
async def test_pacer_without_rate_never_sleeps():
    sleep = _RecordingSleep()
    pacer = CheckpointPrunePacer(None, sleep=sleep)

    assert await pacer.after_step(1 << 30, 0.0) == 0
    assert await pacer.after_step(1 << 30, 0.0, max_sleep_s=10.0) == 0
    assert sleep.calls == []


@pytest.mark.asyncio
async def test_pacer_falls_back_without_a_wal_position():
    conn = _with_savepoints(AsyncMock())
    conn.fetchval = AsyncMock(side_effect=RuntimeError("recovery is in progress"))

    assert await read_wal_insert_lsn(conn) is None
    assert await wal_bytes_since(conn, "0/16B3740") is None


def test_wal_segment_number_parses_names():
    expected = 0x1388 * 256 + 0x13
    assert wal_segment_number("000000030000138800000013", _SEGMENT_BYTES) == expected
    assert (
        wal_segment_number("000000030000138800000013.00000028.backup", _SEGMENT_BYTES)
        == expected
    )
    assert wal_segment_number("00000004.history", _SEGMENT_BYTES) is None
    assert wal_segment_number(None, _SEGMENT_BYTES) is None
    assert wal_segment_number("xyz", _SEGMENT_BYTES) is None


def _archiver_conn(row: dict | None, *, archive_mode: str = "on", error=None):
    conn = _with_savepoints(AsyncMock())
    conn.fetchval = AsyncMock(return_value=archive_mode)
    if error is not None:
        conn.fetchrow = AsyncMock(side_effect=error)
    else:
        conn.fetchrow = AsyncMock(return_value=row)
    return conn


@pytest.mark.asyncio
async def test_archive_backlog_counts_segments_between_last_archived_and_current():
    archived_at = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    conn = _archiver_conn(
        {
            "last_archived_wal": "00000003000013880000000F",
            "last_archived_time": archived_at,
            "last_failed_time": None,
            "current_wal": "000000030000138800000013",
            "segment_bytes": _SEGMENT_BYTES,
        }
    )

    state = await read_archive_state(conn)

    assert state == ArchiveState(backlog_bytes=4 * _SEGMENT_BYTES, failing=False)
    assert state.blocks_prune is False


@pytest.mark.asyncio
async def test_failing_archive_blocks_the_prune():
    archived_at = datetime(2026, 12, 17, 12, 0, tzinfo=timezone.utc)
    conn = _archiver_conn(
        {
            "last_archived_wal": "000000030000138800000013",
            "last_archived_time": archived_at,
            "last_failed_time": archived_at + timedelta(minutes=1),
            "current_wal": "000000030000138800000013",
            "segment_bytes": _SEGMENT_BYTES,
        }
    )

    state = await read_archive_state(conn)

    assert state is not None
    assert state.backlog_bytes == 0
    assert state.failing is True
    assert state.blocks_prune is True


@pytest.mark.asyncio
async def test_archive_state_is_none_when_off_or_unreadable():
    off = _archiver_conn(None, archive_mode="off")
    assert await read_archive_state(off) is None
    off.fetchrow.assert_not_awaited()

    unreadable = _archiver_conn(None, error=RuntimeError("permission denied"))
    assert await read_archive_state(unreadable) is None


@pytest.mark.asyncio
async def test_a_reader_error_inside_its_savepoint_returns_none():
    """A failing reader rolls back its own savepoint, not the caller's transaction."""

    readers = (
        lambda conn: read_wal_insert_lsn(conn),
        lambda conn: wal_bytes_since(conn, "0/16B3740"),
        lambda conn: checkpoint_wal_rate_ceiling(conn),
        lambda conn: read_archive_state(conn),
    )
    for reader in readers:
        savepoints: list[MagicMock] = []

        def _transaction():
            savepoint = MagicMock()
            savepoint.__aenter__ = AsyncMock(return_value=None)
            savepoint.__aexit__ = AsyncMock(return_value=False)
            savepoints.append(savepoint)
            return savepoint

        conn = AsyncMock()
        conn.transaction = MagicMock(side_effect=_transaction)
        conn.fetchval = AsyncMock(side_effect=RuntimeError("canceling statement"))
        conn.fetchrow = AsyncMock(side_effect=RuntimeError("canceling statement"))

        assert await reader(conn) is None
        assert len(savepoints) == 1
        savepoints[0].__aenter__.assert_awaited_once()
        # The error left through the savepoint, which rolls it back.
        assert savepoints[0].__aexit__.await_args.args[0] is RuntimeError
