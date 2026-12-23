"""Unit tests for checkpoint retention (D3).

``delete_checkpoint_thread`` prunes the 3 LangGraph tables for a terminal job,
gated on ``CHECKPOINTER_BACKEND=postgres``; ``update_job_status`` triggers it on
terminal status only. Mocked connection (no real DB), mirroring
tests/test_admin_providers_db.py. See
knowledge-history/done/cross_pod_resume_cold_starts_checkpoint_not_replicated.md.
"""

from __future__ import annotations

import asyncio
import dataclasses
import logging
import time
from contextlib import asynccontextmanager
from datetime import datetime, timezone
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
from orchestrator.database.postgres import (
    CheckpointRetentionPass,
    CheckpointThreadPrune,
    PostgresDB,
    _CheckpointPruneAuthority,
)
from orchestrator.services import checkpoint_retention

_JOB_ID = "11111111-1111-1111-1111-111111111111"
_CALLER_TIMEOUTS = {"statement_timeout": "0", "lock_timeout": "0"}


def _make_db(mock_conn):
    db = PostgresDB.__new__(PostgresDB)
    db._pool = MagicMock()
    db._connection_string = "test"
    db._queries = {}

    def _transaction():
        transaction = MagicMock()
        transaction.__aenter__ = AsyncMock(return_value=None)
        transaction.__aexit__ = AsyncMock(return_value=False)
        return transaction

    mock_conn.transaction = MagicMock(side_effect=_transaction)

    @asynccontextmanager
    async def _acquire():
        yield mock_conn

    db.acquire = _acquire
    # These unit tests isolate checkpoint SQL and backend gating. The durable
    # recovery/cleanup interlock is exercised against PostgreSQL in
    # test_vm_workspace_recovery_real_postgres.py.
    db._acquire_checkpoint_prune_authority = AsyncMock(
        return_value=_CheckpointPruneAuthority(allowed=True, coordinated=False)
    )
    return db


class TestDeleteCheckpointThread:
    @pytest.mark.asyncio
    async def test_strict_prune_refuses_unavailable_authority(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        db = _make_db(conn)
        db._acquire_checkpoint_prune_authority = AsyncMock(
            return_value=_CheckpointPruneAuthority(allowed=False, coordinated=True)
        )

        with pytest.raises(RuntimeError, match="strict checkpoint prune authority"):
            await db.delete_checkpoint_thread(_JOB_ID, strict=True)
        conn.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_strict_completed_admission_rechecks_surviving_rows(
        self, monkeypatch
    ):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.fetchval = AsyncMock(return_value=True)
        db = _make_db(conn)
        db._acquire_checkpoint_prune_authority = AsyncMock(
            return_value=_CheckpointPruneAuthority(
                allowed=True, coordinated=True, completed=True
            )
        )

        with pytest.raises(RuntimeError, match="strict checkpoint prune left rows"):
            await db.delete_checkpoint_thread(_JOB_ID, strict=True)
        conn.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_noop_when_backend_not_postgres(self, monkeypatch):
        monkeypatch.delenv("CHECKPOINTER_BACKEND", raising=False)  # default sqlite
        conn = AsyncMock()
        db = _make_db(conn)

        assert await db.delete_checkpoint_thread("job-1") == 0
        conn.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_one_step_deletes_the_thread(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.fetchrow = AsyncMock(return_value=_CALLER_TIMEOUTS)
        db = _make_db(conn)
        calls = []

        async def _run_step(conn, thread_id, *, keep_n, byte_cap):
            calls.append((thread_id, keep_n, byte_cap))
            return CheckpointPruneStep(
                checkpoints=2,
                writes=2,
                blob_rows=2,
                blob_bytes=32,
                prunable_bytes=32,
                drained=True,
            )

        monkeypatch.setattr(
            checkpoint_prune_steps, "run_checkpoint_prune_step", _run_step
        )

        deleted = await db.delete_checkpoint_thread("job-1")

        assert deleted == 6  # 3 tables × 2 rows, in one step
        assert calls == [("job-1", 0, checkpoint_prune_steps.DEFAULT_BATCH_BYTES)]
        # The loop's only statement of its own puts the caller's timeouts back.
        executed = [call.args for call in conn.execute.await_args_list]
        assert len(executed) == 1
        assert executed[0][0].startswith("SELECT set_config('statement_timeout'")
        assert executed[0][1:] == ("0", "0")

    @pytest.mark.asyncio
    async def test_missing_table_is_nonfatal(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.execute = AsyncMock(side_effect=Exception("relation does not exist"))
        conn.fetchval = AsyncMock(return_value=False)
        db = _make_db(conn)

        assert await db.delete_checkpoint_thread("job-1") == 0  # swallowed

    @pytest.mark.asyncio
    async def test_unresolved_workspace_recovery_preserves_checkpoint_thread(
        self, monkeypatch
    ):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.fetchval = AsyncMock(return_value=True)
        db = _make_db(conn)
        db._acquire_checkpoint_prune_authority = AsyncMock(
            return_value=_CheckpointPruneAuthority(allowed=False, coordinated=True)
        )

        assert await db.delete_checkpoint_thread(_JOB_ID) == 0

        conn.execute.assert_not_awaited()


class TestUpdateJobStatusPrunes:
    @pytest.mark.asyncio
    async def test_terminal_status_triggers_prune(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.execute = AsyncMock(return_value="UPDATE 1")
        conn.fetchrow = AsyncMock(return_value=_CALLER_TIMEOUTS)
        db = _make_db(conn)
        calls = []

        async def _run_step(conn, thread_id, *, keep_n, byte_cap):
            calls.append((thread_id, keep_n))
            return _step(deleted=0, drained=True)

        monkeypatch.setattr(
            checkpoint_prune_steps, "run_checkpoint_prune_step", _run_step
        )

        ok = await db.update_job_status(_JOB_ID, status="completed")

        assert ok is True
        # The UPDATE, then the caller's timeouts put back; the step is stubbed.
        executed = [call.args[0] for call in conn.execute.await_args_list]
        assert len(executed) == 2
        assert executed[0].startswith("UPDATE jobs")
        assert executed[1].startswith("SELECT set_config('statement_timeout'")
        assert calls == [(_JOB_ID, 0)]

    @pytest.mark.asyncio
    async def test_non_terminal_status_does_not_prune(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.execute = AsyncMock(return_value="UPDATE 1")
        db = _make_db(conn)

        ok = await db.update_job_status(_JOB_ID, status="paused")

        assert ok is True
        assert conn.execute.await_count == 1  # only the UPDATE — no prune

    @pytest.mark.asyncio
    async def test_resumable_stateless_failure_keeps_checkpoint(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        conn.execute = AsyncMock(return_value="UPDATE 1")
        conn.fetchval = AsyncMock(return_value="stateless")
        db = _make_db(conn)
        db.delete_checkpoint_thread = AsyncMock()

        assert await db.update_job_status(_JOB_ID, status="failed")

        db.delete_checkpoint_thread.assert_not_awaited()


_THREAD_A = "22222222-2222-2222-2222-222222222222"
_THREAD_B = "33333333-3333-3333-3333-333333333333"
_THREAD_C = "44444444-4444-4444-4444-444444444444"
_BLOCKED_ARCHIVE = ArchiveState(backlog_bytes=2 * 1073741824, failing=False)


class QueryCanceledError(Exception):
    """Stands in for asyncpg's statement-timeout error (matched by name)."""


def _step(*, deleted=2, drained=False, blob_bytes=1024):
    return CheckpointPruneStep(
        checkpoints=0,
        writes=0,
        blob_rows=deleted,
        blob_bytes=blob_bytes,
        prunable_bytes=blob_bytes * 4,
        drained=drained,
    )


def _stub_pacer(env_events):
    pacer = MagicMock()

    async def _wait(seconds):
        env_events.append("wait")

    pacer.wait = AsyncMock(side_effect=_wait)
    pacer.after_step = AsyncMock(return_value=0.0)
    return pacer


def _retention_env(
    monkeypatch,
    threads,
    steps,
    *,
    archive=None,
    ceiling=None,
    pacer=None,
):
    """A mocked database whose candidate scan finds ``threads``.

    ``steps`` is a list of scripted step results (an exception is raised) or a
    callable ``(thread_id, call_index) -> result``. The WAL readers read
    nothing, and the pacer is a real one whose sleep only records
    (``pacer="stub"`` gives a mock whose ``wait`` is recorded in ``events``).
    """

    monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
    conn = AsyncMock()
    scans = {"count": 0}

    async def _fetch(sql, *args):
        scans["count"] += 1
        if scans["count"] == 1:
            return [{"thread_id": thread_id} for thread_id in threads]
        return []

    async def _fetchrow(sql, *args):
        if "current_setting" in sql:
            return _CALLER_TIMEOUTS
        return None

    conn.fetch = AsyncMock(side_effect=_fetch)
    conn.fetchrow = AsyncMock(side_effect=_fetchrow)
    db = _make_db(conn)

    env = SimpleNamespace(
        db=db, conn=conn, step_calls=[], sleeps=[], built=[], events=[]
    )
    script = iter(steps) if not callable(steps) else None

    async def _run_step(conn, thread_id, *, keep_n, byte_cap):
        env.step_calls.append(
            SimpleNamespace(
                thread_id=thread_id,
                keep_n=keep_n,
                byte_cap=byte_cap,
                at=time.monotonic(),
            )
        )
        env.events.append("step")
        if script is None:
            item = steps(thread_id, len(env.step_calls) - 1)
        else:
            item = next(script)
        if isinstance(item, BaseException):
            raise item
        return item

    monkeypatch.setattr(checkpoint_prune_steps, "run_checkpoint_prune_step", _run_step)
    if callable(archive):
        monkeypatch.setattr(checkpoint_prune_steps, "read_archive_state", archive)
    else:
        monkeypatch.setattr(
            checkpoint_prune_steps,
            "read_archive_state",
            AsyncMock(return_value=archive),
        )
    monkeypatch.setattr(
        checkpoint_prune_steps,
        "checkpoint_wal_rate_ceiling",
        AsyncMock(return_value=ceiling),
    )
    monkeypatch.setattr(
        checkpoint_prune_steps, "read_wal_insert_lsn", AsyncMock(return_value=None)
    )
    monkeypatch.setattr(
        checkpoint_prune_steps, "wal_bytes_since", AsyncMock(return_value=None)
    )

    async def _recording_sleep(seconds):
        env.sleeps.append((seconds, time.monotonic()))

    env.stub = _stub_pacer(env.events)

    def _pacer(rate, **kwargs):
        if pacer == "stub":
            built = env.stub
        elif pacer is not None:
            built = pacer(rate)
        else:
            built = CheckpointPrunePacer(rate, sleep=_recording_sleep)
        env.built.append((rate, built))
        return built

    monkeypatch.setattr(postgres_module, "CheckpointPrunePacer", _pacer)
    return env


class TestPruneCheckpointsKeepLast:
    """In-flight keep-last-N retention across ALL threads (bounds long-running
    jobs that never terminate, so the checkpointer can't fill the PVC)."""

    @pytest.mark.asyncio
    async def test_noop_when_backend_not_postgres(self, monkeypatch):
        monkeypatch.delenv("CHECKPOINTER_BACKEND", raising=False)  # default sqlite
        conn = AsyncMock()
        db = _make_db(conn)

        assert await db.prune_checkpoints_keep_last(3) == 0
        conn.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_keep_zero_is_rejected(self, monkeypatch):
        """keep_n < 1 would wipe live resume state — refuse, don't delete."""
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        conn = AsyncMock()
        db = _make_db(conn)

        assert await db.prune_checkpoints_keep_last(0) == 0
        conn.execute.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_steps_until_drained(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [_step(deleted=5), _step(deleted=4), _step(deleted=3, drained=True)],
        )

        assert await env.db.prune_checkpoints_keep_last(3) == 12
        assert len(env.step_calls) == 3
        assert [call.keep_n for call in env.step_calls] == [3, 3, 3]
        assert {call.thread_id for call in env.step_calls} == {_THREAD_A}

    @pytest.mark.asyncio
    async def test_timeout_halves_the_cap_and_retries(self, monkeypatch, caplog):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [
                QueryCanceledError("canceling statement due to statement timeout"),
                _step(drained=True),
            ],
        )

        with caplog.at_level(logging.WARNING, logger=postgres_module.logger.name):
            result = await env.db.run_checkpoint_retention_pass(3)

        caps = [call.byte_cap for call in env.step_calls]
        assert caps == [
            checkpoint_prune_steps.DEFAULT_BATCH_BYTES,
            checkpoint_prune_steps.DEFAULT_BATCH_BYTES // 2,
        ]
        assert result.threads[_THREAD_A].drained is True
        assert result.threads[_THREAD_A].stopped_on is None
        assert any(
            "a step timed out for thread" in record.getMessage()
            for record in caplog.records
        )

    @pytest.mark.asyncio
    async def test_three_timeouts_in_a_row_stop_the_thread(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [QueryCanceledError("statement timeout") for _ in range(4)],
        )

        result = await env.db.run_checkpoint_retention_pass(3, batch_bytes=8000)

        assert [call.byte_cap for call in env.step_calls] == [8000, 4000, 2000, 1000]
        assert result.threads[_THREAD_A].stopped_on == "timeouts"
        assert result.threads[_THREAD_A].drained is False
        assert result.deleted == 0

    @pytest.mark.asyncio
    async def test_timeout_after_the_deadline_is_not_retried(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [QueryCanceledError("statement timeout"), _step(drained=True)],
        )

        result = await env.db.run_checkpoint_retention_pass(3, pass_budget_s=0)

        assert len(env.step_calls) == 1
        assert result.threads[_THREAD_A].stopped_on == "timeouts"

    @pytest.mark.asyncio
    async def test_cancelled_error_propagates(self, monkeypatch):
        env = _retention_env(monkeypatch, [_THREAD_A], [asyncio.CancelledError()])

        with pytest.raises(asyncio.CancelledError):
            await env.db.run_checkpoint_retention_pass(3)

    @pytest.mark.asyncio
    async def test_other_error_stops_the_thread_without_raising(self, monkeypatch):
        env = _retention_env(monkeypatch, [_THREAD_A], [RuntimeError("boom")])

        result = await env.db.run_checkpoint_retention_pass(3)

        assert result.deleted == 0
        assert result.threads[_THREAD_A].stopped_on == "error"
        assert len(env.step_calls) == 1

    @pytest.mark.asyncio
    async def test_zero_progress_stops(self, monkeypatch):
        env = _retention_env(
            monkeypatch, [_THREAD_A], [_step(deleted=0, drained=False)]
        )

        result = await env.db.run_checkpoint_retention_pass(3)

        assert len(env.step_calls) == 1
        assert result.threads[_THREAD_A].stopped_on == "no_progress"
        assert result.threads[_THREAD_A].drained is False

    @pytest.mark.asyncio
    async def test_deadline_stops_after_at_least_one_step(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_B, _THREAD_A],
            lambda thread_id, index: _step(deleted=2, drained=False),
        )

        result = await env.db.run_checkpoint_retention_pass(3, pass_budget_s=0)

        assert [call.thread_id for call in env.step_calls] == [_THREAD_A, _THREAD_B]
        assert result.threads[_THREAD_A].stopped_on == "budget"
        assert result.threads[_THREAD_B].stopped_on == "budget"
        assert result.threads[_THREAD_A].steps == 1
        assert result.deleted == 4

    @pytest.mark.asyncio
    async def test_pass_stops_when_keep_going_turns_false(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_C, _THREAD_B, _THREAD_A],
            lambda thread_id, index: _step(drained=True),
        )
        answers = iter([True, False])

        result = await env.db.run_checkpoint_retention_pass(
            3, keep_going=lambda: next(answers)
        )

        assert set(result.threads) == {_THREAD_A}
        assert [call.thread_id for call in env.step_calls] == [_THREAD_A]

    @pytest.mark.asyncio
    async def test_replayed_generation_does_not_count_as_drained(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [_step(deleted=6, drained=True), _step(deleted=6, drained=True)],
        )
        env.db._acquire_checkpoint_prune_authority = AsyncMock(
            side_effect=[
                _CheckpointPruneAuthority(
                    allowed=True, coordinated=False, retention_keep_n=3
                ),
                _CheckpointPruneAuthority(allowed=True, coordinated=False),
            ]
        )

        result = await env.db.run_checkpoint_retention_pass(1)

        assert [call.keep_n for call in env.step_calls] == [3, 1]
        assert result.threads[_THREAD_A].drained is True
        assert result.threads[_THREAD_A].steps == 2
        assert result.deleted == 12

    @pytest.mark.asyncio
    async def test_pass_uses_the_fallback_rate_when_the_ceiling_cannot_be_read(
        self, monkeypatch
    ):
        env = _retention_env(
            monkeypatch, [_THREAD_A], [_step(drained=True)], ceiling=None
        )

        result = await env.db.run_checkpoint_retention_pass(3)

        assert result.wal_rate_bytes_s == 1048576.0
        assert [rate for rate, _ in env.built] == [1048576.0]

    @pytest.mark.asyncio
    async def test_rate_is_half_the_ceiling_without_an_explicit_rate(self, monkeypatch):
        env = _retention_env(
            monkeypatch, [_THREAD_A], [_step(drained=True)], ceiling=4e6
        )

        assert await env.db._resolve_checkpoint_prune_rate(None) == 2e6
        assert await env.db._resolve_checkpoint_prune_rate(0) == 2e6
        assert await env.db._resolve_checkpoint_prune_rate(5e5) == 5e5
        result = await env.db.run_checkpoint_retention_pass(3)
        assert result.wal_rate_bytes_s == 2e6
        assert [rate for rate, _ in env.built] == [2e6]

    @pytest.mark.asyncio
    async def test_fallback_pacing_on_deleted_bytes_without_a_wal_position(
        self, monkeypatch
    ):
        big = _step(deleted=2, drained=False, blob_bytes=2097152)
        assert type(big.blob_bytes) is int
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [big, _step(deleted=1, drained=True, blob_bytes=0)],
        )

        result = await env.db.run_checkpoint_retention_pass(3)

        assert [rate for rate, _ in env.built] == [1048576.0]
        assert isinstance(env.built[0][1], CheckpointPrunePacer)
        assert env.sleeps[0][0] == pytest.approx(2.0, abs=0.1)
        assert result.threads[_THREAD_A].drained is True

    @pytest.mark.asyncio
    async def test_one_pacer_per_pass_and_sleeps_end_at_the_pass_deadline(
        self, monkeypatch
    ):
        huge = 100 * 1048576
        scripts = {
            _THREAD_A: [
                _step(drained=False, blob_bytes=huge),
                _step(drained=True, blob_bytes=huge),
            ],
            _THREAD_B: [_step(drained=True, blob_bytes=huge)],
        }
        env = _retention_env(
            monkeypatch,
            [_THREAD_A, _THREAD_B],
            lambda thread_id, index: scripts[thread_id].pop(0),
        )
        budget = 5.0

        result = await env.db.run_checkpoint_retention_pass(3, pass_budget_s=budget)

        assert len(env.built) == 1
        assert result.threads[_THREAD_A].drained is True
        assert result.threads[_THREAD_B].drained is True
        # The pass deadline is at most the first step's time plus the budget.
        latest_deadline = env.step_calls[0].at + budget
        assert len(env.sleeps) == 3
        for seconds, at in env.sleeps:
            assert at + seconds <= latest_deadline + 0.05
        # Unpaced, each sleep would be 100 s; the deadline cut it.
        assert env.sleeps[0][0] > 1.0

    @pytest.mark.asyncio
    async def test_archive_backlog_waits_then_continues(self, monkeypatch, caplog):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [_step(drained=True)],
            archive=AsyncMock(side_effect=[_BLOCKED_ARCHIVE, None]),
            pacer="stub",
        )

        with caplog.at_level(logging.WARNING, logger=postgres_module.logger.name):
            result = await env.db.run_checkpoint_retention_pass(3)

        env.stub.wait.assert_awaited_once_with(10.0)
        assert env.events == ["wait", "step"]
        assert result.threads[_THREAD_A].drained is True
        warnings = [
            record
            for record in caplog.records
            if "waits, the WAL archive is" in record.getMessage()
        ]
        assert len(warnings) == 1
        assert warnings[0].levelno == logging.WARNING

    @pytest.mark.asyncio
    async def test_archive_backlog_until_deadline_stops_with_archive(
        self, monkeypatch, caplog
    ):
        visited: list[str] = []
        reads: list[str | None] = []
        waits: list[float] = []

        async def _always_blocked(conn):
            reads.append(visited[-1] if visited else None)
            return ArchiveState(backlog_bytes=2 * 1073741824, failing=True)

        async def _real_sleep(seconds):
            waits.append(seconds)
            await asyncio.sleep(seconds)

        env = _retention_env(
            monkeypatch,
            [_THREAD_A, _THREAD_B],
            lambda thread_id, index: _step(drained=True),
            archive=_always_blocked,
            pacer=lambda rate: CheckpointPrunePacer(rate, sleep=_real_sleep),
        )
        original = env.db._prune_checkpoint_thread_steps

        async def _spy(thread_id, **kwargs):
            visited.append(thread_id)
            return await original(thread_id, **kwargs)

        env.db._prune_checkpoint_thread_steps = _spy
        budget = 0.4

        started = time.monotonic()
        with caplog.at_level(logging.WARNING, logger=postgres_module.logger.name):
            result = await env.db.run_checkpoint_retention_pass(3, pass_budget_s=budget)
        elapsed = time.monotonic() - started

        assert env.step_calls == []
        assert visited == [_THREAD_A]
        assert reads and set(reads) == {_THREAD_A}
        assert waits and all(seconds <= budget for seconds in waits)
        assert result.threads[_THREAD_A].stopped_on == "archive"
        assert result.threads[_THREAD_B].stopped_on == "archive"
        assert result.threads[_THREAD_B].steps == 0
        assert elapsed <= budget + checkpoint_prune_steps.ARCHIVE_WAIT_SLICE_S
        warnings = [
            record.getMessage()
            for record in caplog.records
            if "waits, the WAL archive is" in record.getMessage()
        ]
        assert len(warnings) == 1
        assert warnings[0].endswith(" and its last upload failed")

    @pytest.mark.asyncio
    async def test_no_archive_state_never_waits(self, monkeypatch):
        env = _retention_env(
            monkeypatch,
            [_THREAD_A],
            [_step(drained=True)],
            archive=None,
            pacer="stub",
        )

        result = await env.db.run_checkpoint_retention_pass(3)

        env.stub.wait.assert_not_awaited()
        assert len(env.step_calls) == 1
        assert result.threads[_THREAD_A].drained is True

    @pytest.mark.asyncio
    async def test_job_row_lock_waits_a_step_lock_timeout_then_timeouts_come_back(
        self, monkeypatch
    ):
        """Delete mode's ``FOR SHARE`` on the job waits 5 s, not the pool's 60 s."""
        monkeypatch.setenv("CHECKPOINTER_BACKEND", "postgres")
        statements: list[tuple[str, tuple]] = []

        async def _fetchrow(sql, *args):
            statements.append((sql, args))
            if "current_setting" in sql:
                return {"statement_timeout": "37s", "lock_timeout": "11s"}
            return {"status": "failed", "execution_lane": "pinned"}

        async def _execute(sql, *args):
            statements.append((sql, args))
            return "SELECT 1"

        async def _run_step(conn, thread_id, *, keep_n, byte_cap):
            statements.append(("step", ()))
            return _step(deleted=2, drained=True)

        conn = AsyncMock()
        conn.fetchrow = AsyncMock(side_effect=_fetchrow)
        conn.execute = AsyncMock(side_effect=_execute)
        db = _make_db(conn)
        db._thread_job_status_prunes = AsyncMock(return_value=True)
        monkeypatch.setattr(
            checkpoint_prune_steps, "run_checkpoint_prune_step", _run_step
        )

        outcome = await db._prune_checkpoint_thread_steps(
            _JOB_ID,
            keep_n=0,
            source="terminal_checkpoint_prune",
            intent={"mode": "delete_thread"},
            strict=False,
            resume_retention_generation=False,
            deadline=None,
            max_steps=None,
            batch_bytes=1024,
            pacer=None,
            require_terminal_status=True,
        )

        assert outcome.drained is True
        assert len(statements) == 5
        read, lock_timeout, job_lock, step, restore = statements
        assert "current_setting('statement_timeout')" in read[0]
        assert lock_timeout == (
            "SELECT set_config('lock_timeout', $1, true)",
            (checkpoint_prune_steps.STEP_LOCK_TIMEOUT,),
        )
        assert job_lock[0].endswith("FOR SHARE")
        assert step[0] == "step"
        assert restore[0].startswith("SELECT set_config('statement_timeout'")
        assert restore[1] == ("37s", "11s")


def _thread_prune(
    *,
    deleted=0,
    blob_bytes=0,
    steps=1,
    seconds=0.5,
    drained=True,
    refused=False,
    stopped_on=None,
    prunable_bytes=None,
):
    return CheckpointThreadPrune(
        deleted=deleted,
        blob_bytes=blob_bytes,
        steps=steps,
        seconds=seconds,
        drained=drained,
        refused=refused,
        stopped_on=stopped_on,
        prunable_bytes=prunable_bytes,
    )


def _retention_pass(threads=None, *, deleted=None, stale=0, oldest=None, held=0):
    threads = threads or {}
    return CheckpointRetentionPass(
        deleted=(
            deleted
            if deleted is not None
            else sum(outcome.deleted for outcome in threads.values())
        ),
        threads=threads,
        stale_open_admissions=stale,
        oldest_open_admission=oldest,
        wal_rate_bytes_s=1048576.0,
        held_by_other_cleanup=held,
    )


def _sweep_db(*passes):
    db = MagicMock()
    if not passes:
        passes = (_retention_pass(),)
    if len(passes) == 1:
        db.run_checkpoint_retention_pass = AsyncMock(return_value=passes[0])
    else:
        db.run_checkpoint_retention_pass = AsyncMock(side_effect=list(passes))
    return db


_SWEEP_ENV = (
    "CHECKPOINT_RETENTION_KEEP",
    "CHECKPOINT_RETENTION_INTERVAL_S",
    "CHECKPOINT_RETENTION_PASS_BUDGET_S",
    "CHECKPOINT_PRUNE_BATCH_BYTES",
    "CHECKPOINT_PRUNE_WAL_RATE_BYTES_S",
)


def _records(caplog, level, text):
    return [
        record
        for record in caplog.records
        if record.levelno == level and text in record.getMessage()
    ]


class TestRetentionTick:
    """The periodic sweeper's per-tick logic: prune only on the leader (so two
    HA replicas don't run the global prune concurrently), with its settings
    from env, a line per thread it touched, and warnings."""

    @pytest.fixture(autouse=True)
    def _clean_env(self, monkeypatch):
        for name in _SWEEP_ENV:
            monkeypatch.delenv(name, raising=False)

    @pytest.mark.asyncio
    async def test_prunes_when_leader(self):
        db = _sweep_db(_retention_pass(deleted=7))

        deleted = await checkpoint_retention.retention_tick(db, leader=True)

        assert deleted == 7
        db.run_checkpoint_retention_pass.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_skips_when_not_leader(self):
        db = _sweep_db(_retention_pass(deleted=7))

        deleted = await checkpoint_retention.retention_tick(db, leader=False)

        assert deleted == 0
        db.run_checkpoint_retention_pass.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_keep_n_from_env_default_3(self):
        db = _sweep_db()

        await checkpoint_retention.retention_tick(db, leader=True)

        assert db.run_checkpoint_retention_pass.await_args.args == (3,)

    @pytest.mark.asyncio
    async def test_keep_n_from_env_override(self, monkeypatch):
        monkeypatch.setenv("CHECKPOINT_RETENTION_KEEP", "5")
        db = _sweep_db()

        await checkpoint_retention.retention_tick(db, leader=True)

        assert db.run_checkpoint_retention_pass.await_args.args == (5,)

    @pytest.mark.asyncio
    async def test_reads_the_new_env_with_defaults(self, monkeypatch):
        db = _sweep_db()

        await checkpoint_retention.retention_tick(db, leader=True)

        kwargs = db.run_checkpoint_retention_pass.await_args.kwargs
        assert kwargs["batch_bytes"] == 33554432
        assert kwargs["pass_budget_s"] == 300
        assert kwargs["wal_rate_bytes_s"] is None
        assert kwargs["stale_admission_after_s"] == 600
        assert kwargs["keep_going"] is None

        monkeypatch.setenv("CHECKPOINT_PRUNE_BATCH_BYTES", "2097152")
        monkeypatch.setenv("CHECKPOINT_RETENTION_PASS_BUDGET_S", "120")
        monkeypatch.setenv("CHECKPOINT_PRUNE_WAL_RATE_BYTES_S", "4000000")
        monkeypatch.setenv("CHECKPOINT_RETENTION_INTERVAL_S", "900")

        def keep_going():
            return True

        await checkpoint_retention.retention_tick(
            db, leader=True, keep_going=keep_going
        )

        kwargs = db.run_checkpoint_retention_pass.await_args.kwargs
        assert kwargs["batch_bytes"] == 2097152
        assert kwargs["pass_budget_s"] == 120
        assert kwargs["wal_rate_bytes_s"] == 4000000
        assert kwargs["stale_admission_after_s"] == 900
        assert kwargs["keep_going"] is keep_going

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("batch", "budget", "rate"),
        [("abc", "soon", "fast"), ("0", "0", "-1"), ("", "", "")],
    )
    async def test_invalid_env_falls_back(self, monkeypatch, batch, budget, rate):
        monkeypatch.setenv("CHECKPOINT_PRUNE_BATCH_BYTES", batch)
        monkeypatch.setenv("CHECKPOINT_RETENTION_PASS_BUDGET_S", budget)
        monkeypatch.setenv("CHECKPOINT_PRUNE_WAL_RATE_BYTES_S", rate)
        db = _sweep_db()

        await checkpoint_retention.retention_tick(db, leader=True)

        kwargs = db.run_checkpoint_retention_pass.await_args.kwargs
        assert kwargs["batch_bytes"] == 33554432
        assert kwargs["pass_budget_s"] == 300
        assert kwargs["wal_rate_bytes_s"] is None

    @pytest.mark.asyncio
    async def test_stale_admissions_warn(self, caplog):
        oldest = datetime(2026, 12, 16, 8, 30, tzinfo=timezone.utc)
        db = _sweep_db(_retention_pass(stale=2, oldest=oldest))

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True)

        (warning,) = _records(
            caplog, logging.WARNING, "open longer than one sweep interval"
        )
        assert warning.getMessage() == (
            "checkpoint retention: 2 checkpoint cleanup admissions have been "
            f"open longer than one sweep interval (oldest since {oldest}); a "
            "prune step keeps failing, or another cleanup holds the thread"
        )

    @pytest.mark.asyncio
    async def test_no_stale_warning_without_stale_admissions(self, caplog):
        db = _sweep_db(_retention_pass())

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True)

        assert not [r for r in caplog.records if r.levelno >= logging.WARNING]

    @pytest.mark.asyncio
    async def test_growth_warns_on_the_second_pass(self, caplog):
        history = {_THREAD_A: 100}
        db = _sweep_db(
            _retention_pass(
                {
                    _THREAD_A: _thread_prune(
                        deleted=2,
                        drained=False,
                        stopped_on="budget",
                        prunable_bytes=200,
                    )
                }
            )
        )

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True, history=history)

        (warning,) = _records(caplog, logging.WARNING, "grows faster")
        assert warning.getMessage() == (
            f"checkpoint retention: thread {_THREAD_A} grows faster than the "
            "paced prune removes it (200 prunable bytes, 100 at the previous pass)"
        )
        assert history == {_THREAD_A: 200}

    @pytest.mark.asyncio
    async def test_no_growth_warning_after_a_drained_pass(self, caplog):
        history = {_THREAD_A: 100, _THREAD_B: 70}
        db = _sweep_db(
            _retention_pass(
                {_THREAD_A: _thread_prune(deleted=4, drained=True, prunable_bytes=50)}
            ),
            _retention_pass(
                {
                    _THREAD_A: _thread_prune(
                        deleted=2,
                        drained=False,
                        stopped_on="budget",
                        prunable_bytes=200,
                    )
                }
            ),
        )

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True, history=history)
            # The drained thread and the vanished one are forgotten.
            assert history == {}
            await checkpoint_retention.retention_tick(db, leader=True, history=history)

        assert not _records(caplog, logging.WARNING, "grows faster")
        assert history == {_THREAD_A: 200}

    @pytest.mark.asyncio
    async def test_held_by_other_cleanup_info_line(self, caplog):
        db = _sweep_db(_retention_pass(held=2))

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True)

        lines = _records(caplog, logging.INFO, "another cleanup holds them")
        assert [record.getMessage() for record in lines] == [
            "checkpoint retention: 2 threads skipped because another cleanup holds them"
        ]

    @pytest.mark.asyncio
    async def test_keep_going_reaches_the_pass(self, monkeypatch, caplog):
        # Interval 0: the sweeper starts its next pass at once.
        monkeypatch.setenv("CHECKPOINT_RETENTION_INTERVAL_S", "0")
        shutdown = asyncio.Event()

        def is_leader():
            return True

        passes = iter(
            [
                _retention_pass(
                    {
                        _THREAD_A: _thread_prune(
                            deleted=1,
                            drained=False,
                            stopped_on="budget",
                            prunable_bytes=100,
                        )
                    }
                ),
                _retention_pass(
                    {
                        _THREAD_A: _thread_prune(
                            deleted=1,
                            drained=False,
                            stopped_on="budget",
                            prunable_bytes=200,
                        )
                    }
                ),
            ]
        )
        db = MagicMock()

        async def _pass(keep_n, **kwargs):
            result = next(passes)
            if db.run_checkpoint_retention_pass.await_count == 2:
                shutdown.set()
            return result

        db.run_checkpoint_retention_pass = AsyncMock(side_effect=_pass)

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await asyncio.wait_for(
                checkpoint_retention.run_retention_sweeper(db, shutdown, is_leader),
                timeout=5,
            )

        calls = db.run_checkpoint_retention_pass.await_args_list
        assert len(calls) == 2
        assert all(call.kwargs["keep_going"] is is_leader for call in calls)
        # One history across passes: the second pass sees the first's bytes.
        assert len(_records(caplog, logging.WARNING, "grows faster")) == 1

    @pytest.mark.asyncio
    async def test_the_sweeper_logs_its_pace_once_and_again_when_it_changes(
        self, monkeypatch, caplog
    ):
        monkeypatch.setenv("CHECKPOINT_RETENTION_INTERVAL_S", "0")
        shutdown = asyncio.Event()
        # 0.0: a pass that never got to pace (not a postgres checkpointer).
        rates = [0.0, 1048576.0, 1048576.0, 2097152.0]
        db = MagicMock()

        async def _pass(keep_n, **kwargs):
            done = db.run_checkpoint_retention_pass.await_count
            if done == len(rates):
                shutdown.set()
            if done == 3:
                # From the next pass on, an operator's own rate.
                monkeypatch.setenv("CHECKPOINT_PRUNE_WAL_RATE_BYTES_S", "2097152")
            return dataclasses.replace(
                _retention_pass(), wal_rate_bytes_s=rates[done - 1]
            )

        db.run_checkpoint_retention_pass = AsyncMock(side_effect=_pass)

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await asyncio.wait_for(
                checkpoint_retention.run_retention_sweeper(db, shutdown, lambda: True),
                timeout=5,
            )

        assert [
            record.getMessage()
            for record in _records(caplog, logging.INFO, "WAL bytes per second")
        ] == [
            "checkpoint retention: the prune aims to stay under 1048576 WAL bytes "
            "per second (automatic)",
            "checkpoint retention: the prune aims to stay under 2097152 WAL bytes "
            "per second (CHECKPOINT_PRUNE_WAL_RATE_BYTES_S)",
        ]

    @pytest.mark.asyncio
    async def test_per_thread_info_line(self, caplog):
        db = _sweep_db(
            _retention_pass(
                {
                    _THREAD_A: _thread_prune(
                        deleted=5, blob_bytes=4096, steps=2, seconds=1.5
                    ),
                    f"{_THREAD_B}:delete": _thread_prune(
                        deleted=3,
                        blob_bytes=512,
                        steps=1,
                        seconds=0.5,
                        drained=False,
                        stopped_on="budget",
                    ),
                    _THREAD_C: _thread_prune(
                        steps=0, seconds=0.0, drained=False, refused=True
                    ),
                    # Drained with nothing deleted: no line.
                    _JOB_ID: _thread_prune(steps=1, seconds=0.1),
                }
            )
        )

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True)

        lines = [
            record.getMessage()
            for record in _records(caplog, logging.INFO, "checkpoint prune: thread")
        ]
        assert sorted(lines) == sorted(
            [
                f"checkpoint prune: thread {_THREAD_A} (keep): 5 rows, 4096 blob "
                "bytes in 2 steps and 1.5 s, drained",
                f"checkpoint prune: thread {_THREAD_B} (delete): 3 rows, 512 blob "
                "bytes in 1 steps and 0.5 s, stopped: budget",
                f"checkpoint prune: thread {_THREAD_C} (keep): 0 rows, 0 blob "
                "bytes in 0 steps and 0.0 s, refused",
            ]
        )

    @pytest.mark.asyncio
    async def test_no_per_thread_line_for_threads_skipped_on_the_archive(self, caplog):
        """The pass's one archive warning already says why they were skipped."""
        skipped = _thread_prune(
            steps=0, seconds=0.0, drained=False, stopped_on="archive"
        )
        db = _sweep_db(
            _retention_pass(
                {
                    _THREAD_A: _thread_prune(
                        deleted=5, blob_bytes=4096, steps=2, seconds=1.5
                    ),
                    _THREAD_B: skipped,
                    f"{_THREAD_B}:delete": skipped,
                }
            )
        )

        with caplog.at_level(logging.INFO, logger=checkpoint_retention.logger.name):
            await checkpoint_retention.retention_tick(db, leader=True)

        lines = [
            record.getMessage()
            for record in _records(caplog, logging.INFO, "checkpoint prune: thread")
        ]
        assert lines == [
            f"checkpoint prune: thread {_THREAD_A} (keep): 5 rows, 4096 blob "
            "bytes in 2 steps and 1.5 s, drained"
        ]


class TestPreservingCheckpointThreadLogLevel:
    """Another cleanup holding the thread is a warning; anything else that
    preserves it stays an info line. The text is unchanged."""

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("reason", "level"),
        [
            ("workspace_cleanup_already_admitted", logging.WARNING),
            ("workspace_recovery_unresolved", logging.INFO),
        ],
    )
    async def test_level_follows_the_permit_reason(
        self, monkeypatch, caplog, reason, level
    ):
        from orchestrator.services import vm_workspace_recovery_store

        class _Store:
            def __init__(self, db):
                pass

            async def acquire_cleanup_permit(self, **kwargs):
                return SimpleNamespace(allowed=False, reason=reason, admission_id=None)

        monkeypatch.setattr(
            vm_workspace_recovery_store, "VMWorkspaceRecoveryStore", _Store
        )
        db = PostgresDB.__new__(PostgresDB)

        with caplog.at_level(logging.INFO, logger=postgres_module.logger.name):
            authority = await db._acquire_checkpoint_prune_authority(
                _JOB_ID,
                source="checkpoint_retention_prune",
                intent={"mode": "keep_last", "keep_n": 3},
            )

        assert authority.allowed is False
        (record,) = [
            r
            for r in caplog.records
            if "preserving checkpoint thread" in r.getMessage()
        ]
        assert record.getMessage() == (
            f"checkpoint_retention_prune: preserving checkpoint thread {_JOB_ID} "
            f"({reason})"
        )
        assert record.levelno == level
