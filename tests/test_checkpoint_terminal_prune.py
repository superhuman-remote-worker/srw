"""The terminal checkpoint prune must survive bloat and must not fail silently.

Regression guard for Defect 6 of
knowledge-base/knowledge/issues/transient_db_error_hard_fails_job_and_destroys_vm.md.

On 2026-07-27 the prune fired as one unbounded statement and was cancelled::

    ERROR: canceling statement due to user request
    STATEMENT: DELETE FROM checkpoint_blobs WHERE thread_id = $1

The failure was swallowed at DEBUG, so the one mechanism that reclaims
checkpoint space stopped working invisibly — while the volume it protects was
filling. Two properties matter: the delete is insensitive to row count, and a
real failure is loud.
"""

import asyncio
import logging
from types import SimpleNamespace
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.database import checkpoint_prune_steps
from orchestrator.database import postgres as postgres_module
from orchestrator.database.checkpoint_prune_steps import (
    ArchiveState,
    CheckpointPrunePacer,
    CheckpointPruneStep,
)
from orchestrator.database.postgres import JobCheckpointPruneNotReady, PostgresDB

_TABLES = ("checkpoint_writes", "checkpoint_blobs", "checkpoints")
_CALLER_TIMEOUTS = {"statement_timeout": "0", "lock_timeout": "0"}
_BLOCKED_ARCHIVE = ArchiveState(backlog_bytes=2 * 1073741824, failing=True)


class UndefinedTableError(Exception):
    """Stands in for asyncpg's UndefinedTableError.

    The production code matches on ``type(e).__name__`` so it does not have to
    import asyncpg's exception tree, so this stub must carry the real name.
    """


class QueryCanceledError(Exception):
    """Stands in for asyncpg's statement-timeout error (matched by name)."""


def _db(monkeypatch, conn):
    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    db = PostgresDB.__new__(PostgresDB)
    ctx = MagicMock()
    ctx.__aenter__ = AsyncMock(return_value=conn)
    ctx.__aexit__ = AsyncMock(return_value=False)
    db.acquire = MagicMock(return_value=ctx)
    return db


def _conn_with_rows(per_table: int):
    """Connection whose thread holds ``per_table`` rows in each table.

    The step itself is monkeypatched (:func:`_install_steps`); the connection
    answers the loop's read of the caller's timeouts and the strict path's
    ``SELECT EXISTS`` checks.
    """
    conn = MagicMock()
    conn.execute = AsyncMock(return_value="SELECT 1")
    conn.fetchrow = AsyncMock(return_value=_CALLER_TIMEOUTS)
    conn.fetchval = AsyncMock(return_value=per_table > 0)
    return conn


def _step(*, deleted=3, drained=True, blob_bytes=16):
    return CheckpointPruneStep(
        checkpoints=0,
        writes=0,
        blob_rows=deleted,
        blob_bytes=blob_bytes,
        prunable_bytes=blob_bytes * 4,
        drained=drained,
    )


def _install_steps(monkeypatch, *results):
    """Replace the step with scripted results; an exception item is raised."""
    calls = []
    script = iter(results)

    async def _run_step(conn, thread_id, *, keep_n, byte_cap):
        calls.append(
            SimpleNamespace(thread_id=thread_id, keep_n=keep_n, byte_cap=byte_cap)
        )
        item = next(script)
        if isinstance(item, BaseException):
            raise item
        return item

    monkeypatch.setattr(checkpoint_prune_steps, "run_checkpoint_prune_step", _run_step)
    return calls


def _strict_env(monkeypatch, *, archive=None, ceiling=2e6, sleep=None):
    """Stub what a strict prune reads besides the step.

    The WAL ceiling, the archive state and the WAL position are stubbed; the
    pacer is a real one whose sleep only records (``sleep`` replaces it), and
    its ``wait`` is a spy. An ``AsyncMock`` connection would otherwise read a
    ceiling of 1.0 and sleep for real.
    """
    archive_reader = archive if callable(archive) else AsyncMock(return_value=archive)
    monkeypatch.setattr(
        checkpoint_prune_steps,
        "checkpoint_wal_rate_ceiling",
        AsyncMock(return_value=ceiling),
    )
    monkeypatch.setattr(checkpoint_prune_steps, "read_archive_state", archive_reader)
    monkeypatch.setattr(
        checkpoint_prune_steps, "read_wal_insert_lsn", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(
        checkpoint_prune_steps, "wal_bytes_since", AsyncMock(return_value=None)
    )
    env = SimpleNamespace(sleeps=[], pacers=[], archive=archive_reader)

    async def _recording_sleep(seconds):
        env.sleeps.append(seconds)

    def _pacer(rate, **kwargs):
        pacer = CheckpointPrunePacer(rate, sleep=sleep or _recording_sleep)
        pacer.wait = AsyncMock(side_effect=pacer.wait)
        env.pacers.append(pacer)
        return pacer

    monkeypatch.setattr(postgres_module, "CheckpointPrunePacer", _pacer)
    return env


class TestSteps:
    @pytest.mark.asyncio
    async def test_non_strict_runs_exactly_one_step(self, monkeypatch):
        """Inline in a status update: one attempt, the sweeper finishes the rest."""
        calls = _install_steps(
            monkeypatch,
            _step(deleted=5, drained=False),
            _step(deleted=4, drained=True),
        )
        db = _db(monkeypatch, _conn_with_rows(5))

        assert await db.delete_checkpoint_thread("thread-1") == 5
        assert len(calls) == 1

    @pytest.mark.asyncio
    async def test_strict_steps_until_drained(self, monkeypatch):
        calls = _install_steps(
            monkeypatch,
            _step(deleted=5, drained=False),
            _step(deleted=4, drained=False),
            _step(deleted=3, drained=True),
        )
        env = _strict_env(monkeypatch)
        db = _db(monkeypatch, _conn_with_rows(0))

        assert await db.delete_checkpoint_thread("thread-1", strict=True) == 12
        assert len(calls) == 3
        # The archive is read before every step but the first.
        assert env.archive.await_count == 2

    @pytest.mark.asyncio
    async def test_strict_out_of_budget_raises_not_ready(self, monkeypatch):
        monkeypatch.setattr(postgres_module, "_STRICT_CHECKPOINT_PRUNE_BUDGET_S", 0)
        calls = _install_steps(monkeypatch, _step(drained=False), _step(drained=True))
        _strict_env(monkeypatch)
        db = _db(monkeypatch, _conn_with_rows(3))

        with pytest.raises(
            JobCheckpointPruneNotReady, match="checkpoint prune is still running; retry"
        ):
            await db.delete_checkpoint_thread("thread-1", strict=True)
        assert len(calls) == 1

    @pytest.mark.asyncio
    async def test_order_inside_a_step_is_owned_by_the_step_module(self, monkeypatch):
        calls = _install_steps(monkeypatch, _step(drained=True))
        conn = _conn_with_rows(3)
        db = _db(monkeypatch, conn)

        await db.delete_checkpoint_thread("thread-1")

        assert [call.keep_n for call in calls] == [0]
        assert calls[0].byte_cap == checkpoint_prune_steps.DEFAULT_BATCH_BYTES
        # The loop's only statement of its own puts the caller's timeouts back.
        executed = [call.args for call in conn.execute.await_args_list]
        assert len(executed) == 1
        assert executed[0][0].startswith("SELECT set_config('statement_timeout'")
        assert executed[0][1:] == ("0", "0")

    @pytest.mark.asyncio
    async def test_strict_small_thread_ignores_a_blocked_archive(self, monkeypatch):
        calls = _install_steps(monkeypatch, _step(deleted=3, drained=True))
        env = _strict_env(monkeypatch, archive=AsyncMock(return_value=_BLOCKED_ARCHIVE))
        db = _db(monkeypatch, _conn_with_rows(0))

        assert await db.delete_checkpoint_thread("thread-1", strict=True) == 3
        assert len(calls) == 1
        assert len(env.pacers) == 1
        env.pacers[0].wait.assert_not_awaited()
        env.archive.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_strict_archive_stop_after_the_first_step_answers_not_ready(
        self, monkeypatch, caplog
    ):
        monkeypatch.setattr(postgres_module, "_STRICT_CHECKPOINT_PRUNE_BUDGET_S", 0.5)
        calls = _install_steps(monkeypatch, _step(drained=False), _step(drained=True))
        env = _strict_env(
            monkeypatch,
            archive=AsyncMock(return_value=_BLOCKED_ARCHIVE),
            sleep=asyncio.sleep,
        )
        db = _db(monkeypatch, _conn_with_rows(3))

        with caplog.at_level(logging.WARNING):
            with pytest.raises(
                JobCheckpointPruneNotReady,
                match="checkpoint prune is still running; retry",
            ):
                await db.delete_checkpoint_thread("thread-1", strict=True)

        # The first step never waits; before the second, the blocked archive
        # holds the prune until its budget is spent.
        assert len(calls) == 1
        assert env.archive.await_count >= 2
        env.pacers[0].wait.assert_awaited()
        messages = [r.getMessage() for r in caplog.records]
        assert sum("waits, the WAL archive is" in m for m in messages) == 1

    @pytest.mark.asyncio
    async def test_strict_never_sleeps_after_the_drained_step(self, monkeypatch):
        _install_steps(monkeypatch, _step(drained=False), _step(drained=True))
        env = _strict_env(monkeypatch)
        db = _db(monkeypatch, _conn_with_rows(0))

        assert await db.delete_checkpoint_thread("thread-1", strict=True) == 6
        assert len(env.sleeps) == 1

    @pytest.mark.asyncio
    async def test_strict_pacing_never_sleeps_past_the_deadline(self, monkeypatch):
        monkeypatch.setattr(postgres_module, "_STRICT_CHECKPOINT_PRUNE_BUDGET_S", 1.0)
        rate = 1e6
        # Each step's bytes ask for a 30 s sleep at the paced rate.
        _install_steps(
            monkeypatch,
            *[_step(drained=False, blob_bytes=int(30 * rate)) for _ in range(10)],
        )
        slept: list[float] = []

        async def _real_sleep(seconds):
            slept.append(seconds)
            await asyncio.sleep(seconds)

        _strict_env(monkeypatch, ceiling=2 * rate, sleep=_real_sleep)
        db = _db(monkeypatch, _conn_with_rows(3))

        with pytest.raises(JobCheckpointPruneNotReady):
            await db.delete_checkpoint_thread("thread-1", strict=True)
        assert slept
        assert sum(slept) <= 1.0

    @pytest.mark.asyncio
    async def test_strict_timeout_out_of_retries_answers_not_ready(
        self, monkeypatch, caplog
    ):
        calls = _install_steps(
            monkeypatch,
            *[QueryCanceledError("canceling statement due to statement timeout")] * 10,
        )
        _strict_env(monkeypatch)
        db = _db(monkeypatch, _conn_with_rows(3))

        with caplog.at_level(logging.WARNING):
            with pytest.raises(
                JobCheckpointPruneNotReady,
                match="checkpoint prune is still running; retry",
            ):
                await db.delete_checkpoint_thread("thread-1", strict=True)

        # The first attempt and its three retries, each with half the cap.
        assert len(calls) == 4
        assert [call.byte_cap for call in calls] == [
            checkpoint_prune_steps.DEFAULT_BATCH_BYTES >> shift for shift in range(4)
        ]
        messages = [r.getMessage() for r in caplog.records]
        assert sum("a step timed out for thread" in m for m in messages) == 3
        assert not any("authority lost" in m for m in messages)

    @pytest.mark.asyncio
    async def test_non_strict_timeout_is_not_retried(self, monkeypatch, caplog):
        calls = _install_steps(
            monkeypatch,
            QueryCanceledError("canceling statement due to statement timeout"),
            _step(drained=True),
        )
        db = _db(monkeypatch, _conn_with_rows(3))

        with caplog.at_level(logging.WARNING):
            assert await db.delete_checkpoint_thread("thread-1") == 0

        assert len(calls) == 1
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert warnings
        assert "thread-1" in warnings[0].getMessage()


class TestFailureIsLoud:
    @pytest.mark.asyncio
    async def test_real_failure_logs_at_warning(self, monkeypatch, caplog):
        """A cancelled/timed-out prune is an incident signal, not DEBUG noise."""
        _install_steps(
            monkeypatch, Exception("canceling statement due to user request")
        )
        db = _db(monkeypatch, _conn_with_rows(3))

        with caplog.at_level(logging.WARNING):
            total = await db.delete_checkpoint_thread("thread-1")

        assert total == 0
        warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
        assert warnings, "a silently-skipped prune is how this hid for four days"
        assert "thread-1" in warnings[0].getMessage()

    @pytest.mark.asyncio
    async def test_missing_table_stays_quiet(self, monkeypatch, caplog):
        """sqlite-backed / pre-migration deploys must not spam warnings."""

        async def _execute(sql, *args):
            if "set_config" in sql:
                return "SELECT 1"
            raise UndefinedTableError("no such table")

        async def _fetchrow(sql, *args):
            if "current_setting" in sql:
                return _CALLER_TIMEOUTS
            raise UndefinedTableError("no such table")

        conn = MagicMock()
        conn.execute = AsyncMock(side_effect=_execute)
        conn.fetch = AsyncMock(side_effect=UndefinedTableError("no such table"))
        conn.fetchrow = AsyncMock(side_effect=_fetchrow)
        db = _db(monkeypatch, conn)

        with caplog.at_level(logging.WARNING):
            assert await db.delete_checkpoint_thread("thread-1") == 0

        assert not [r for r in caplog.records if r.levelno == logging.WARNING]

    @pytest.mark.asyncio
    async def test_strict_prune_propagates_real_failure(self, monkeypatch):
        _install_steps(monkeypatch, RuntimeError("delete timed out"))
        _strict_env(monkeypatch)
        db = _db(monkeypatch, _conn_with_rows(3))

        with pytest.raises(RuntimeError, match="delete timed out"):
            await db.delete_checkpoint_thread("thread-1", strict=True)

    @pytest.mark.asyncio
    async def test_strict_prune_rejects_surviving_rows(self, monkeypatch):
        _install_steps(monkeypatch, _step(deleted=0, drained=True))
        _strict_env(monkeypatch)
        conn = _conn_with_rows(0)
        conn.fetchval = AsyncMock(return_value=True)
        db = _db(monkeypatch, conn)

        with pytest.raises(RuntimeError, match="left rows behind"):
            await db.delete_checkpoint_thread("thread-1", strict=True)

    @pytest.mark.asyncio
    async def test_no_op_when_backend_is_not_postgres(self, monkeypatch):
        calls = _install_steps(monkeypatch)
        conn = MagicMock()
        conn.execute = AsyncMock()
        db = _db(monkeypatch, conn)
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "sqlite")

        assert await db.delete_checkpoint_thread("thread-1") == 0
        conn.execute.assert_not_awaited()
        assert calls == []

    @pytest.mark.asyncio
    async def test_strict_prune_checks_tables_despite_backend_rollback(
        self, monkeypatch
    ):
        calls = _install_steps(monkeypatch, _step(deleted=0, drained=True))
        _strict_env(monkeypatch)
        conn = _conn_with_rows(0)
        conn.fetchval = AsyncMock(return_value=False)
        db = _db(monkeypatch, conn)
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "sqlite")

        assert await db.delete_checkpoint_thread("thread-1", strict=True) == 0
        assert [call.keep_n for call in calls] == [0]
        # Strict delete checks each table within the drained step's
        # transaction, then again after the step loop to catch a late
        # checkpoint write.
        checked = [call.args for call in conn.fetchval.await_args_list]
        assert checked == [
            (f"SELECT EXISTS (SELECT 1 FROM {table} WHERE thread_id = $1)", "thread-1")
            for _phase in range(2)
            for table in _TABLES
        ]
