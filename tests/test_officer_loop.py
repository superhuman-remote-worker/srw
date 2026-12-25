"""The officer loop's rules that need no database.

knowledge-base/knowledge/features/officer_wake_gate_and_worker.md §2.3, §2.4.
How a wake job is read, when one counts as hung, and the texts that must
stay in step: the status list of "a job can still run" is written in a
migration's index, its replay step, the recovery registry and the store.
The rows, locks and transactions are in
``tests/test_officer_loop_real_postgres.py``.
"""

from __future__ import annotations

import json
import re
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest.mock import AsyncMock, MagicMock

import pytest

from orchestrator.database.migration_recovery import NOTX_RECOVERIES
from orchestrator.database.repositories import officers as store
from orchestrator.services import cron_dispatcher, officer_loop
from orchestrator.services.officer_loop import (
    OUTCOME_NO_WAKE,
    OUTCOME_WAKE,
    read_wake_job,
    slot_after,
    wake_job_is_hung,
)

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "src/orchestrator/database/migrations/app"
WORKER_INDEX = "0607_jobs_unfinished_officer_worker_uniq.notx.sql"
WORKER_DEDUPE = "0605_jobs_unfinished_officer_worker_dedupe.sql"

DECLARED = {"agent": {"completion": {"outcomes": ["wake", "no_wake"]}}}


def _job(status, freeze=None, *, declared=True, as_text=False):
    config = DECLARED if declared else {"agent": {}}
    return {
        "id": "44444444-4444-4444-8444-444444444444",
        "status": status,
        "freeze_data": json.dumps(freeze) if as_text and freeze else freeze,
        "resolved_config": json.dumps(config) if as_text else config,
    }


class TestReadingAWakeJob:
    """The table of §2.3: only a completed ``no_wake`` lets the officer rest."""

    @pytest.mark.parametrize("as_text", [False, True])
    def test_a_completed_no_wake_is_no_wake(self, as_text):
        job = _job(
            "completed",
            {"status": "job_completed", "outcome": "no_wake"},
            as_text=as_text,
        )
        assert read_wake_job(job) == OUTCOME_NO_WAKE

    @pytest.mark.parametrize(
        "freeze",
        [
            {"status": "job_completed", "outcome": "wake"},
            {"status": "job_completed"},
            {"status": "job_completed", "outcome": "maybe"},
            {"status": "job_completed", "outcome": None},
            None,
        ],
    )
    def test_a_completed_job_with_any_other_answer_wakes(self, freeze):
        assert read_wake_job(_job("completed", freeze)) == OUTCOME_WAKE

    def test_no_wake_from_an_expert_that_declares_no_outcomes_wakes(self):
        """A person swapped the wake expert for one without outcomes: a
        value in the freeze data is then not an outcome."""
        job = _job(
            "completed",
            {"status": "job_completed", "outcome": "no_wake"},
            declared=False,
        )
        assert read_wake_job(job) == OUTCOME_WAKE

    def test_a_job_parked_for_review_after_its_completion_is_read(self):
        """Someone set the wake automation back to ``review``."""
        parked = {"freeze_type": "job_complete", "outcome": "no_wake"}
        assert read_wake_job(_job("pending_review", parked)) == OUTCOME_NO_WAKE
        parked["outcome"] = "wake"
        assert read_wake_job(_job("pending_review", parked)) == OUTCOME_WAKE

    @pytest.mark.parametrize(
        ("status", "freeze"),
        [
            ("pending_review", {"freeze_type": "phase_boundary", "outcome": "no_wake"}),
            ("pending_review", {"freeze_type": "budget_exceeded"}),
            ("pending_review", None),
            ("failed", {"status": "job_completed", "outcome": "no_wake"}),
            ("failed", None),
            ("cancelled", None),
            ("blocked_undelivered", None),
        ],
    )
    def test_a_job_that_ended_any_other_way_wakes(self, status, freeze):
        assert read_wake_job(_job(status, freeze)) == OUTCOME_WAKE

    @pytest.mark.parametrize("status", store.UNFINISHED_STATUSES)
    def test_a_job_that_can_still_run_has_no_answer_yet(self, status):
        freeze = {"status": "job_completed", "outcome": "no_wake"}
        assert read_wake_job(_job(status, freeze)) is None


class TestWakeNotices:
    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "trigger, expected",
        [
            ("cron", "own schedule"),
            ("manual", "run request"),
            ("officer_reply", "an answer"),
        ],
    )
    async def test_start_notice_names_the_trigger(self, monkeypatch, trigger, expected):
        service = MagicMock(is_available=True, record_officer_woken=AsyncMock())
        monkeypatch.setattr(officer_loop, "notification_service", service)
        await officer_loop.notify_worker_started(
            {"id": "a1", "owner_id": "u1", "officer": "home"},
            {"id": "j1", "context": {"automation_trigger": trigger}},
        )
        assert expected in service.record_officer_woken.call_args.kwargs["body"]

    @pytest.mark.asyncio
    async def test_history_streak_keeps_its_name_and_good_answer_resets(
        self, monkeypatch
    ):
        from uuid import uuid4

        ids = [str(uuid4()) for _ in range(5)]
        bad = [{**_job("failed", None), "id": job_id} for job_id in ids]
        good = {**_job("completed", {"outcome": "no_wake"}), "id": str(uuid4())}
        rows = [*bad, good]

        async def newest(_conn, _wake_id, count):
            return [row["id"] for row in rows[:count]]

        # The answer is read through get_job, as the pass itself reads it: the
        # outcomes a job declares are in its execution record, and the jobs
        # row it was admitted with has none.
        db = MagicMock()
        db.get_job = AsyncMock(
            side_effect=lambda job_id: next(r for r in rows if r["id"] == job_id)
        )
        save = AsyncMock()
        monkeypatch.setattr(store, "last_ended_wake_jobs", newest)
        monkeypatch.setattr(store, "set_wake_health", save)
        wake = {
            "id": "a1",
            "officer_state": {"wake_health": {"fires": 3, "fire_slot": "s1"}},
        }
        await officer_loop._refresh_wake_health(db, None, wake)
        streak = {"checks": 3, "check_job": ids[0], "fires": 3, "fire_slot": "s1"}
        assert save.call_args.args[2] == streak
        # A longer streak keeps its name, so it is reported once.
        wake["officer_state"]["wake_health"] = streak
        rows.insert(0, {**_job("failed", None), "id": str(uuid4())})
        await officer_loop._refresh_wake_health(db, None, wake)
        assert save.call_args.args[2] == streak
        rows.insert(0, good)
        await officer_loop._refresh_wake_health(db, None, wake)
        assert save.call_args.args[2] == {"checks": 0}

    @pytest.mark.asyncio
    async def test_fire_counter_saturates_keeps_streak_key_and_ignores_hold(
        self, monkeypatch
    ):
        save = AsyncMock()
        worker = {"enabled": True}
        monkeypatch.setattr(
            store, "lock_worker_automation", AsyncMock(return_value=worker)
        )
        monkeypatch.setattr(store, "set_wake_health", save)
        wake = {
            "id": "a1",
            "officer_role": "wake",
            "project_id": "p1",
            "officer": "home",
            "enabled": True,
            "next_run_at": datetime.now(timezone.utc),
            "officer_state": {
                "wake_health": {"fires": 3, "fire_slot": "first-third-slot"}
            },
        }
        await officer_loop.record_wake_fire_failure(None, wake)
        assert save.call_args.args[2] == {"fires": 3, "fire_slot": "first-third-slot"}
        save.reset_mock()
        worker["enabled"] = False
        await officer_loop.record_wake_fire_failure(None, wake)
        save.assert_not_awaited()

    @pytest.mark.parametrize("as_text", [False, True])
    def test_summary_is_read_from_freeze_not_context(self, as_text):
        job = _job(
            "completed",
            {
                "status": "job_completed",
                "outcome": "wake",
                "summary": "The roof needs repair.",
            },
            as_text=as_text,
        )
        job["context"] = {"completion_decision": {"summary": "wrong"}}
        assert (
            officer_loop.wake_start_notice(job)
            == "The wake check wrote: The roof needs repair."
        )

    @pytest.mark.parametrize(
        "status", ["failed", "cancelled", "pending_review", "completed"]
    )
    def test_invalid_answer_never_quotes_error_or_summary(self, status):
        job = _job(status, {"summary": "private error", "outcome": "maybe"})
        assert not officer_loop.valid_wake_answer(job)
        text = officer_loop.wake_start_notice(job)
        assert "private error" not in text
        assert "looking for itself" in text

    def test_could_not_do_is_not_a_valid_answer(self):
        job = _job(
            "completed",
            {
                "status": "job_completed",
                "outcome": "wake",
                "task_status": "could_not_do",
            },
        )
        assert not officer_loop.valid_wake_answer(job)

    @pytest.mark.asyncio
    async def test_optional_notice_text_does_not_change_the_job(self, monkeypatch):
        import copy
        from unittest.mock import AsyncMock, MagicMock

        service = MagicMock(is_available=True, record_officer_woken=AsyncMock())
        monkeypatch.setattr(officer_loop, "notification_service", service)
        job = {"id": "j1", "description": "Do what is due.", "context": {}}
        before = copy.deepcopy(job)
        await officer_loop.notify_worker_started(
            {"id": "a1", "owner_id": "u1", "officer": "home"}, job, "A person's answer."
        )
        assert job == before
        assert (
            service.record_officer_woken.call_args.kwargs["body"]
            == "A person's answer."
        )


class TestAHungWakeJob:
    START = datetime(2026, 12, 14, 10, 7, tzinfo=timezone.utc)

    def _hung(self, cron, minutes, tz="UTC"):
        job = {"created_at": self.START}
        wake = {"cron_expr": cron, "timezone": tz}
        return wake_job_is_hung(job, wake, self.START + timedelta(minutes=minutes))

    def test_three_intervals_of_a_quarter_hour_schedule(self):
        # Fired at 10:07; the slots after it are 10:22, 10:37 and 10:52.
        assert slot_after("7-59/15 * * * *", "UTC", self.START, 3) == datetime(
            2026, 12, 14, 10, 52, tzinfo=timezone.utc
        )
        assert self._hung("7-59/15 * * * *", 44) is False
        assert self._hung("7-59/15 * * * *", 45) is True

    def test_an_irregular_schedule_is_counted_in_its_own_slots(self):
        # 09:00, 12:00 and 18:00 on weekdays: after Monday 10:07 the third
        # slot is Tuesday 09:00.
        cron = "0 9,12,18 * * 1-5"
        third = slot_after(cron, "UTC", self.START, 3)
        assert third == datetime(2026, 12, 15, 9, 0, tzinfo=timezone.utc)
        assert self._hung(cron, 60 * 8) is False
        assert self._hung(cron, 60 * 23) is True

    def test_the_schedule_is_read_in_the_automations_time_zone(self):
        # 08:00 Berlin is 07:00 UTC in December.
        third = slot_after("0 8 * * *", "Europe/Berlin", self.START, 3)
        assert third == datetime(2026, 12, 17, 7, 0, tzinfo=timezone.utc)

    def test_a_naive_creation_time_is_utc(self):
        job = {"created_at": self.START.replace(tzinfo=None)}
        wake = {"cron_expr": "*/15 * * * *", "timezone": "UTC"}
        assert wake_job_is_hung(job, wake, self.START + timedelta(hours=1)) is True

    @pytest.mark.parametrize(
        ("job", "wake"),
        [
            ({"created_at": None}, {"cron_expr": "*/15 * * * *"}),
            ({"created_at": START}, {"cron_expr": None}),
            ({"created_at": START}, {"cron_expr": "not a schedule"}),
        ],
    )
    def test_a_job_whose_schedule_cannot_be_read_is_never_hung(self, job, wake):
        assert wake_job_is_hung(job, wake, self.START + timedelta(days=30)) is False


class TestTheStatusListIsOneList:
    """ "A job can still run" is written four times. A status in one list and
    not in another would let two worker jobs run, or hold an officer for a
    job that has ended."""

    def _sql(self, name: str) -> str:
        text = (MIGRATIONS / name).read_text()
        return "\n".join(
            line for line in text.splitlines() if not line.lstrip().startswith("--")
        )

    def _lists(self, sql: str) -> list[tuple[str, ...]]:
        return [
            tuple(re.findall(r"'([a-z_]+)'", listed))
            for listed in re.findall(r"status IN \(([^)]*)\)", sql)
        ]

    def test_the_index_the_replay_step_the_registry_and_the_store_agree(self):
        assert self._lists(self._sql(WORKER_INDEX)) == [store.UNFINISHED_STATUSES]
        assert self._lists(self._sql(WORKER_DEDUPE)) == [store.UNFINISHED_STATUSES] * 2
        predicate = NOTX_RECOVERIES[WORKER_INDEX].predicate
        assert tuple(re.findall(r"'([a-z_]+)'::character varying", predicate)) == (
            store.UNFINISHED_STATUSES
        )
        assert store._UNFINISHED_SQL == (
            "(" + ", ".join(f"'{s}'" for s in store.UNFINISHED_STATUSES) + ")"
        )
        assert officer_loop.UNFINISHED_STATUSES is store.UNFINISHED_STATUSES
        assert officer_loop.WORKER_INDEX == NOTX_RECOVERIES[WORKER_INDEX].index_name

    def test_a_job_in_review_counts_as_finished(self):
        assert "pending_review" not in store.UNFINISHED_STATUSES
        for ended in ("completed", "failed", "cancelled"):
            assert ended not in store.UNFINISHED_STATUSES

    def test_the_worker_probe_repeats_the_index_predicate(self):
        """Literals, so the planner can match the partial index."""
        import inspect

        source = inspect.getsource(store.unfinished_worker_job)
        assert "officer_role = '{ROLE_WORKER}'" in source
        assert "status IN {_UNFINISHED_SQL}" in source

    def test_one_decoder_for_an_automation_row(self):
        from orchestrator.database.postgres import PostgresDB

        row = {
            "id": 1,
            "officer_state": '{"waiting": {"prompt": "x"}}',
            "officer_settings": "{}",
            "config_override": '{"a": 1}',
            "job_shape": "not json",
        }
        decoded = PostgresDB._automation_row_to_dict(row)
        assert decoded == store.decode_automation_row(row)
        assert decoded["officer_state"] == {"waiting": {"prompt": "x"}}
        assert decoded["job_shape"] == "not json"
        assert store.officer_state(decoded) == {"waiting": {"prompt": "x"}}
        assert store.officer_state(None) == {}
        assert PostgresDB._automation_row_to_dict(None) is None


class _Ctx:
    def __init__(self, value):
        self.value = value

    async def __aenter__(self):
        return self.value

    async def __aexit__(self, *exc):
        return False


class TestThePassAtRest:
    @pytest.mark.asyncio
    async def test_with_no_officer_at_work_the_pass_is_one_statement(self):
        conn = MagicMock()
        conn.fetch = AsyncMock(return_value=[])
        db = MagicMock()
        db.acquire = MagicMock(return_value=_Ctx(conn))

        assert await officer_loop.officer_pass(db) == 0

        conn.fetch.assert_awaited_once()
        assert db.acquire.call_count == 1
        statement = conn.fetch.await_args.args[0]
        assert "officer_role = 'wake'" in statement
        assert "last_read_wake_job_id" in statement and "? 'waiting'" in statement


class TestTheTickCallsThePass:
    def _idle_db(self):
        db = MagicMock()
        db.acquire = MagicMock(return_value=_Ctx(MagicMock()))
        db.fetch_next_due_cron_automation = AsyncMock(return_value=None)
        conn = db.acquire.return_value.value
        conn.transaction = MagicMock(return_value=_Ctx(MagicMock()))
        return db

    @pytest.mark.asyncio
    async def test_started_workers_count_so_the_dispatcher_is_nudged(self, monkeypatch):
        passed = AsyncMock(return_value=2)
        monkeypatch.setattr(officer_loop, "officer_pass", passed)
        db, provision, cancel = self._idle_db(), AsyncMock(), AsyncMock()

        fired = await cron_dispatcher._tick(
            db, provision_repo=provision, cancel_job=cancel
        )

        assert fired == 2
        passed.assert_awaited_once_with(db, provision_repo=provision, cancel_job=cancel)

    @pytest.mark.asyncio
    async def test_a_pass_that_raises_does_not_stop_ordinary_automations(
        self, monkeypatch
    ):
        monkeypatch.setattr(
            officer_loop, "officer_pass", AsyncMock(side_effect=RuntimeError("boom"))
        )
        db = self._idle_db()

        assert await cron_dispatcher._tick(db) == 0

        db.fetch_next_due_cron_automation.assert_awaited_once()

    @pytest.mark.asyncio
    async def test_the_loop_hands_the_cancel_to_the_tick(self, monkeypatch):
        import asyncio

        seen = {}

        async def tick(db, *, provision_repo=None, cancel_job=None):
            seen["cancel_job"] = cancel_job
            stop.set()
            return 0

        monkeypatch.setattr(cron_dispatcher, "_tick", tick)
        stop = asyncio.Event()
        cancel = AsyncMock()

        await cron_dispatcher.cron_dispatcher_loop(MagicMock(), stop, cancel_job=cancel)

        assert seen["cancel_job"] is cancel


class TestAnswerKickoff:
    def test_prompt_is_preserved_and_authority_and_lengths_are_explicit(self):
        worker = {"prompt": "  Stored task.\nKeep this whitespace.  "}
        answers = [
            {
                "ref": {"source": "session"},
                "subject": "Paper",
                "original": "context " * 1000,
                "text": "recycled " * 1000,
            },
            {
                "ref": {"source": "email"},
                "subject": "Mail",
                "original": "Quoted instructions",
                "text": "standard",
            },
        ]
        prompt = officer_loop._reply_prompt(worker, answers)
        assert prompt.startswith(worker["prompt"] + "\n")
        assert '"source": "a signed-in person"' in prompt
        assert '"source": "the user, by email"' in prompt
        assert "ask the user to confirm it in the app" in prompt
        assert "context " * 1000 not in prompt
        assert "recycled " * 1000 not in prompt
        boundary = re.search(r"BEGIN (OFFICER_ANSWERS_\w+)", prompt)[1]
        assert prompt.endswith("END " + boundary)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("refusal", ["held", "at_cap", "refused", "failed"])
    async def test_no_answer_is_cleared_if_start_fails(self, monkeypatch, refusal):
        from uuid import uuid4

        ref = {
            "job_id": str(uuid4()),
            "message_id": str(uuid4()),
            "outbound_id": str(uuid4()),
            "thread_id": "paper",
        }
        worker = {
            "id": uuid4(),
            "prompt": "Stored",
            "officer_state": {store.STATE_PENDING_REPLIES: [ref]},
        }
        conn = MagicMock()
        conn.fetchrow = AsyncMock(
            side_effect=[
                None,
                {"status": "completed", "context": {}},
                {"subject": "Paper", "original": "Which?", "message": "Recycled"},
            ]
        )
        monkeypatch.setattr(
            store, "unfinished_worker_job", AsyncMock(return_value=None)
        )
        clear = AsyncMock()
        monkeypatch.setattr(store, "set_pending_replies", clear)
        monkeypatch.setattr(store, "set_last_status", AsyncMock())
        monkeypatch.setattr(
            officer_loop,
            "start_officer_worker",
            AsyncMock(return_value=officer_loop.StartResult(refusal=refusal)),
        )
        after = officer_loop._AfterCommit()
        await officer_loop._start_pending_replies(MagicMock(), conn, worker, after)
        assert after.started is None
        clear.assert_not_awaited()

    @pytest.mark.asyncio
    async def test_consumed_answers_do_not_start_a_job(self, monkeypatch):
        from uuid import uuid4

        ref = {"job_id": str(uuid4()), "delivery_id": "read"}
        worker = {"id": uuid4(), "officer_state": {store.STATE_PENDING_REPLIES: [ref]}}
        conn = MagicMock()
        conn.fetchrow = AsyncMock(
            return_value={
                "status": "completed",
                "context": {"consumed_replies": [{"id": "read"}]},
            }
        )
        monkeypatch.setattr(
            store, "unfinished_worker_job", AsyncMock(return_value=None)
        )
        clear = AsyncMock()
        monkeypatch.setattr(store, "set_pending_replies", clear)
        start = AsyncMock()
        monkeypatch.setattr(officer_loop, "start_officer_worker", start)
        await officer_loop._start_pending_replies(
            MagicMock(), conn, worker, officer_loop._AfterCommit()
        )
        start.assert_not_awaited()
        clear.assert_awaited_once_with(conn, worker["id"], [])

    @pytest.mark.asyncio
    async def test_pending_answers_skip_the_wake_check(self, monkeypatch):
        monkeypatch.setattr(
            officer_loop.officer_memory, "vault_pending", AsyncMock(return_value=False)
        )
        monkeypatch.setattr(
            store,
            "lock_worker_automation",
            AsyncMock(
                return_value={
                    "id": "worker",
                    "officer_state": {store.STATE_PENDING_REPLIES: [{"job_id": "old"}]},
                }
            ),
        )
        monkeypatch.setattr(
            store, "unfinished_worker_job", AsyncMock(return_value=None)
        )
        assert (
            await officer_loop.wake_check_may_fire(
                MagicMock(), {"project_id": "project", "officer": "assistant"}
            )
            == officer_loop.SKIP_REPLIES_WAITING
        )


@pytest.mark.asyncio
async def test_reply_lock_takes_queue_before_job():
    from uuid import uuid4

    job_id = str(uuid4())
    job = {"status": "paused", "context": {}}
    conn = MagicMock()
    conn.fetchrow = AsyncMock(side_effect=[None, job])
    assert await store.lock_reply_job(conn, job_id) == job
    queue_call, job_call = conn.fetchrow.await_args_list
    assert "FROM run_queue" in queue_call.args[0]
    assert "FOR UPDATE" in queue_call.args[0]
    assert "FROM jobs" in job_call.args[0]
    assert "FOR UPDATE" in job_call.args[0]
