"""Unit tests for checkpoint retention (D3).

``delete_checkpoint_thread`` prunes the 3 LangGraph tables for a terminal job,
gated on ``CHECKPOINTER_BACKEND=postgres``; ``update_job_status`` triggers it on
terminal status only. Mocked connection (no real DB), mirroring
tests/test_admin_providers_db.py. See
knowledge-history/done/cross_pod_resume_cold_starts_checkpoint_not_replicated.md.
"""

from __future__ import annotations

import asyncio
import logging
import time
from contextlib import asynccontextmanager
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
from orchestrator.database.postgres import PostgresDB, _CheckpointPruneAuthority

_JOB_ID = "11111111-1111-1111-1111-111111111111"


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
        conn.execute.assert_not_awaited()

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
        assert conn.execute.await_count == 1  # the UPDATE; the step is stubbed
        assert conn.execute.await_args_list[0].args[0].startswith("UPDATE jobs")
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

    conn.fetch = AsyncMock(side_effect=_fetch)
    conn.fetchrow = AsyncMock(return_value=None)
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


class TestRetentionTick:
    """The periodic sweeper's per-tick logic: prune only on the leader (so two
    HA replicas don't run the global prune concurrently), with keep_n from env."""

    @pytest.mark.asyncio
    async def test_prunes_when_leader(self):
        from orchestrator.services.checkpoint_retention import retention_tick

        db = MagicMock()
        db.prune_checkpoints_keep_last = AsyncMock(return_value=7)

        deleted = await retention_tick(db, leader=True)

        assert deleted == 7
        db.prune_checkpoints_keep_last.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_skips_when_not_leader(self):
        from orchestrator.services.checkpoint_retention import retention_tick

        db = MagicMock()
        db.prune_checkpoints_keep_last = AsyncMock(return_value=7)

        deleted = await retention_tick(db, leader=False)

        assert deleted == 0
        db.prune_checkpoints_keep_last.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_keep_n_from_env_default_3(self, monkeypatch):
        from orchestrator.services.checkpoint_retention import retention_tick

        monkeypatch.delenv("CHECKPOINT_RETENTION_KEEP", raising=False)
        db = MagicMock()
        db.prune_checkpoints_keep_last = AsyncMock(return_value=0)

        await retention_tick(db, leader=True)

        db.prune_checkpoints_keep_last.assert_awaited_once_with(3)

    @pytest.mark.asyncio
    async def test_keep_n_from_env_override(self, monkeypatch):
        from orchestrator.services.checkpoint_retention import retention_tick

        monkeypatch.setenv("CHECKPOINT_RETENTION_KEEP", "5")
        db = MagicMock()
        db.prune_checkpoints_keep_last = AsyncMock(return_value=0)

        await retention_tick(db, leader=True)

        db.prune_checkpoints_keep_last.assert_awaited_once_with(5)
