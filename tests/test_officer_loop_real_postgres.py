"""An officer's loop on a migrated PostgreSQL.

knowledge-base/knowledge/features/officer_wake_gate_and_worker.md §2.3-§2.5.
An officer is two automations of one project: a scheduled wake check and a
worker. These tests run the real pass (``officer_loop.officer_pass``), the
real scheduler tick (``cron_dispatcher._tick``), Run now's officer branch and
the real job creation (``create_job_from_automation``) against real rows: the
two server-written job columns, the unique index that allows one unfinished
worker job per officer, the ``last_job_id`` foreign key, and the row locks
the three paths take.
"""

from __future__ import annotations

import asyncio
import json
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import asyncpg
import pytest
import pytest_asyncio
from fastapi import HTTPException

from orchestrator.database.repositories.agent_memories import insert_memory
from orchestrator.database.migrate import run_migrations
from orchestrator.database.postgres import PostgresDB
from orchestrator.database.repositories import officers as store
from orchestrator.routers import automations as routes
from orchestrator.services import cron_dispatcher, officer_line, officer_loop
from orchestrator.services.default_experts import ExpertSelectionError
from orchestrator.services.manifest_execution_retirement import (
    lock_manifest_execution_catalog,
)
from orchestrator.services.manifest_officers import officer_edit

ROOT = Path(__file__).resolve().parents[1]
MIGRATIONS = ROOT / "src/orchestrator/database/migrations/app"
_IN_LINE = (
    "SELECT count(*) FROM scheduled_jobs WHERE automation_id = $1 AND state = 'planned'"
)
OUTCOMES = {"completion": {"outcomes": ["wake", "no_wake"]}}


@pytest.fixture(scope="module")
def pg():
    from testcontainers.postgres import PostgresContainer

    container = None
    try:
        container = PostgresContainer("pgvector/pgvector:pg15")
        container.start()
    except Exception as exc:
        pytest.skip(f"No disposable PostgreSQL runtime: {type(exc).__name__}")
    try:
        yield {
            "dsn": container.get_connection_url().replace(
                "postgresql+psycopg2://", "postgresql://"
            ),
            "initialized": False,
        }
    finally:
        container.stop()


@pytest_asyncio.fixture
async def db(pg):
    db = PostgresDB(pg["dsn"], min_connections=1, max_connections=12)
    await db.connect()
    try:
        if not pg["initialized"]:
            await run_migrations(db.pool, MIGRATIONS)
            pg["initialized"] = True
        async with db.acquire() as conn:
            await conn.execute("DELETE FROM automations")
        officer_loop._start_retries.clear()
        cron_dispatcher._fire_retries.clear()
        yield db
    finally:
        await db.close()


# --------------------------------------------------------------------------
# Rows
# --------------------------------------------------------------------------


async def _owner(db) -> str:
    user = await db.create_user(f"Officer owner {uuid4().hex[:6]}")
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE users SET is_approved = true WHERE id = $1", user["id"]
        )
    return str(user["id"])


async def _project(db, owner: str) -> str:
    project = await db.create_project(f"Officer project {uuid4().hex[:6]}")
    await db.add_project_member(str(project["id"]), owner, "owner")
    return str(project["id"])


@pytest_asyncio.fixture
async def home(db):
    owner = await _owner(db)
    return SimpleNamespace(owner=owner, project=await _project(db, owner))


async def _officer(
    db,
    home,
    *,
    name: str = "assistant",
    wake_cron: str = "*/15 * * * *",
    worker_cron: str | None = None,
    worker_owner: str | None = None,
    with_worker: bool = True,
    **worker_fields: Any,
) -> SimpleNamespace:
    """The two automations of an officer, as a set-up will write them."""
    wake = await db.create_automation(
        owner_id=home.owner,
        project_id=home.project,
        name=f"{name}: wake check",
        trigger_type="cron",
        cron_expr=wake_cron,
        expert="developer",
        prompt="Look at what is there. Wake the officer if it must act.",
        autonomy="full",
        config_override=OUTCOMES,
        next_run_at=datetime.now(timezone.utc) + timedelta(hours=1),
    )
    rows = [(wake["id"], "wake")]
    worker = None
    if with_worker:
        worker = await db.create_automation(
            owner_id=worker_owner or home.owner,
            project_id=home.project,
            name=f"{name}: worker",
            trigger_type="cron" if worker_cron else "manual",
            cron_expr=worker_cron,
            expert="developer",
            prompt="Do what is due.",
            autonomy="full",
            next_run_at=(
                datetime.now(timezone.utc) + timedelta(hours=1) if worker_cron else None
            ),
            **worker_fields,
        )
        rows.append((worker["id"], "worker"))
    async with db.acquire() as conn:
        for automation_id, role in rows:
            await conn.execute(
                "UPDATE automations SET officer = $2, officer_role = $3 WHERE id = $1",
                automation_id,
                name,
                role,
            )
        # As a set-up does: a memory of its own, with its name.
        memory = await insert_memory(
            conn,
            str(uuid4()),
            project_id=home.project,
            name=name,
            path=f"memory/{uuid4()}/MEMORY.md",
            created_by=home.owner,
        )
        if memory is not None:
            await conn.execute(
                "UPDATE automations SET memory_id = $1 WHERE id = ANY($2::uuid[])",
                UUID(memory["id"]),
                [UUID(str(automation_id)) for automation_id, _role in rows],
            )
    return SimpleNamespace(
        wake=str(wake["id"]), worker=str(worker["id"]) if worker else None
    )


async def _row(db, automation_id: str) -> dict[str, Any]:
    return await db.get_automation(automation_id)


async def _due(db, automation_id: str) -> None:
    async with db.acquire() as conn:
        await conn.execute(
            # Not before the quarter hour that has begun: with "*/15" the next
            # slot would then be due as well, and two schedulers would fire twice.
            "UPDATE automations SET next_run_at = GREATEST("
            "now() - interval '1 second', date_bin('15 minutes', now(), '2000-01-01')) "
            "WHERE id = $1",
            UUID(automation_id),
        )


async def _jobs(db, automation_id: str) -> list[dict[str, Any]]:
    async with db.acquire() as conn:
        rows = await conn.fetch(
            "SELECT id, status, origin, officer_role, automation_id, description, "
            "context FROM jobs WHERE automation_id = $1 ORDER BY created_at, id",
            UUID(automation_id),
        )
    return [{**dict(row), "context": json.loads(row["context"])} for row in rows]


async def _end(db, job_id: Any, status: str, freeze: dict | None = None) -> None:
    async with db.acquire() as conn:
        await conn.execute(
            "UPDATE jobs SET status = $2, freeze_data = $3::jsonb WHERE id = $1",
            UUID(str(job_id)),
            status,
            json.dumps(freeze) if freeze is not None else None,
        )


async def _answer(db, job_id: Any, outcome: str | None) -> None:
    """The wake job called ``job_complete`` (autonomy full)."""
    freeze: dict[str, Any] = {"status": "job_completed"}
    if outcome is not None:
        freeze["outcome"] = outcome
    await _end(db, job_id, "completed", freeze)


async def _wake_check(db, officer) -> str:
    """The scheduler fires the officer's wake check; returns the job's id."""
    before = {job["id"] for job in await _jobs(db, officer.wake)}
    await _due(db, officer.wake)
    assert await cron_dispatcher._process_one_due_automation(db) is True
    new = [job for job in await _jobs(db, officer.wake) if job["id"] not in before]
    assert len(new) == 1, "the wake check did not fire"
    return str(new[0]["id"])


async def _state(db, automation_id: str) -> dict[str, Any]:
    return store.officer_state(await _row(db, automation_id))


async def _with_work(db) -> list[str]:
    async with db.acquire() as conn:
        return await store.officers_with_work(conn)


# --------------------------------------------------------------------------
# The pass: reading a wake check
# --------------------------------------------------------------------------


class TestReadingAWakeCheck:
    @pytest.mark.asyncio
    async def test_the_wake_check_is_an_ordinary_job_with_two_server_facts(
        self, db, home
    ):
        officer = await _officer(db, home)

        job_id = await _wake_check(db, officer)

        (job,) = await _jobs(db, officer.wake)
        assert job["officer_role"] == "wake"
        assert job["origin"] == "wake_check"
        assert str(job["automation_id"]) == officer.wake
        wake = await _row(db, officer.wake)
        assert str(wake["last_job_id"]) == job_id
        assert await _with_work(db) == [officer.wake]

    @pytest.mark.asyncio
    async def test_no_wake_starts_nothing_and_is_read_once(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "no_wake")

        assert await officer_loop.officer_pass(db) == 0

        assert await _jobs(db, officer.worker) == []
        assert (await _state(db, officer.wake))[
            store.STATE_LAST_READ_WAKE_JOB
        ] == job_id
        # At rest: the officer is no longer among those with work.
        assert await _with_work(db) == []

    @pytest.mark.asyncio
    async def test_wake_starts_the_worker_exactly_once(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "wake")
        provisioned: list[str] = []

        async def provision(job, _db):
            provisioned.append(str(job["id"]))

        assert await officer_loop.officer_pass(db, provision_repo=provision) == 1
        assert await officer_loop.officer_pass(db, provision_repo=provision) == 0

        (job,) = await _jobs(db, officer.worker)
        assert job["officer_role"] == "worker"
        assert job["origin"] == "automation"
        assert job["status"] == "created"
        assert job["description"] == "Do what is due."
        assert job["context"]["automation_trigger"] == "officer"
        assert job["context"]["officer_wake_job_id"] == job_id
        assert provisioned == [str(job["id"])]
        worker = await _row(db, officer.worker)
        assert str(worker["last_job_id"]) == str(job["id"])
        assert worker["run_count"] == 1 and worker["fires_today_count"] == 1
        assert worker["last_status"] is None
        assert (await _state(db, officer.wake))[
            store.STATE_LAST_READ_WAKE_JOB
        ] == job_id

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("status", "freeze", "wakes"),
        [
            ("completed", {"status": "job_completed"}, True),
            ("completed", {"status": "job_completed", "outcome": "later"}, True),
            ("failed", None, True),
            ("cancelled", None, True),
            (
                "pending_review",
                {"freeze_type": "job_complete", "outcome": "no_wake"},
                False,
            ),
            (
                "pending_review",
                {"freeze_type": "job_complete", "outcome": "wake"},
                True,
            ),
            (
                "pending_review",
                {"freeze_type": "phase_boundary", "outcome": "no_wake"},
                True,
            ),
        ],
    )
    async def test_everything_but_a_completed_no_wake_wakes(
        self, db, home, status, freeze, wakes
    ):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _end(db, job_id, status, freeze)

        assert await officer_loop.officer_pass(db) == (1 if wakes else 0)

        assert len(await _jobs(db, officer.worker)) == (1 if wakes else 0)
        assert (await _state(db, officer.wake))[
            store.STATE_LAST_READ_WAKE_JOB
        ] == job_id

    @pytest.mark.asyncio
    async def test_a_running_wake_check_is_left_alone(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _end(db, job_id, "processing")
        cancel = AsyncMock()

        assert await officer_loop.officer_pass(db, cancel_job=cancel) == 0

        cancel.assert_not_awaited()
        assert await _jobs(db, officer.worker) == []
        assert store.STATE_LAST_READ_WAKE_JOB not in await _state(db, officer.wake)

    @pytest.mark.asyncio
    async def test_a_hung_wake_check_is_cancelled_and_then_wakes(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _end(db, job_id, "processing")
        cancelled: list[tuple[str, str]] = []

        async def cancel(cancel_id, *, job):
            cancelled.append((cancel_id, str(job["id"])))
            await _end(db, cancel_id, "cancelled")

        # Two intervals on: not yet. Past the third slot: cancelled.
        soon = datetime.now(timezone.utc) + timedelta(minutes=29)
        assert await officer_loop.officer_pass(db, now=soon, cancel_job=cancel) == 0
        assert cancelled == []
        late = datetime.now(timezone.utc) + timedelta(minutes=46)
        assert await officer_loop.officer_pass(db, now=late, cancel_job=cancel) == 0
        assert cancelled == [(job_id, job_id)]
        assert await _jobs(db, officer.worker) == []

        # The next pass reads the cancelled job as wake.
        assert await officer_loop.officer_pass(db, now=late, cancel_job=cancel) == 1
        assert len(await _jobs(db, officer.worker)) == 1

    @pytest.mark.asyncio
    async def test_a_cancel_that_fails_is_tried_again(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _end(db, job_id, "processing")
        cancel = AsyncMock(side_effect=HTTPException(409, "completion claimed"))
        late = datetime.now(timezone.utc) + timedelta(hours=2)

        assert await officer_loop.officer_pass(db, now=late, cancel_job=cancel) == 0
        assert await officer_loop.officer_pass(db, now=late, cancel_job=cancel) == 0

        assert cancel.await_count == 2
        assert store.STATE_LAST_READ_WAKE_JOB not in await _state(db, officer.wake)


# --------------------------------------------------------------------------
# The pass: a start that is refused
# --------------------------------------------------------------------------


class TestAStartThatIsRefused:
    async def _woken(self, db, home, **officer_fields):
        officer = await _officer(db, home, **officer_fields)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "wake")
        return officer, job_id

    async def _read(self, db, officer, job_id) -> None:
        assert (await _state(db, officer.wake))[
            store.STATE_LAST_READ_WAKE_JOB
        ] == job_id

    @pytest.mark.asyncio
    async def test_a_worker_job_that_still_runs_is_not_joined_by_a_second(
        self, db, home
    ):
        officer, first = await self._woken(db, home)
        assert await officer_loop.officer_pass(db) == 1
        (running,) = await _jobs(db, officer.worker)
        await _end(db, running["id"], "processing")
        # The worker is at work; a later wake check that says wake is read
        # and starts nothing. (The scheduler would not have fired it: see
        # TestTheRuleForADueWakeCheck. Here it is fired by force.)
        async with db.acquire() as conn:
            second = await db.create_job(
                "forced wake check",
                user_id=home.owner,
                project_id=home.project,
                origin="wake_check",
                config_override={"autonomy": "full", **OUTCOMES},
            )
            await conn.execute(
                "UPDATE automations SET last_job_id = $2 WHERE id = $1",
                UUID(officer.wake),
                second["id"],
            )
        await _answer(db, second["id"], "wake")

        assert await officer_loop.officer_pass(db) == 0

        assert len(await _jobs(db, officer.worker)) == 1
        await self._read(db, officer, str(second["id"]))
        assert (await _row(db, officer.worker))["last_status"] is None

    @pytest.mark.asyncio
    async def test_a_worker_that_is_switched_off_is_not_started(self, db, home):
        officer, job_id = await self._woken(db, home, enabled=False)

        assert await officer_loop.officer_pass(db) == 0

        assert await _jobs(db, officer.worker) == []
        await self._read(db, officer, job_id)
        worker = await _row(db, officer.worker)
        assert worker["last_status"] == officer_loop.NOT_RUN_HELD
        assert worker["fires_today_count"] == 0

    @pytest.mark.asyncio
    async def test_at_the_daily_limit_the_worker_is_switched_off_and_the_owner_told(
        self, db, home, monkeypatch
    ):
        officer, job_id = await self._woken(db, home, max_fires_per_day=1)
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET fires_today_count = 1, "
                "fires_today_date = CURRENT_DATE WHERE id = $1",
                UUID(officer.worker),
            )
        notices = SimpleNamespace(
            is_available=True, record_automation_disabled=AsyncMock()
        )
        monkeypatch.setattr(officer_loop, "notification_service", notices)

        assert await officer_loop.officer_pass(db) == 0

        assert await _jobs(db, officer.worker) == []
        await self._read(db, officer, job_id)
        worker = await _row(db, officer.worker)
        assert worker["enabled"] is False
        assert worker["last_status"] == officer_loop.NOT_RUN_AT_CAP.format(limit=1)
        assert worker["fires_today_count"] == 1
        notices.record_automation_disabled.assert_awaited_once()
        told = notices.record_automation_disabled.await_args.kwargs
        assert told["user_id"] == home.owner
        assert told["automation_id"] == officer.worker
        assert "max_fires_per_day=1" in told["reason"]

    @pytest.mark.asyncio
    async def test_an_officer_without_a_worker_says_so(self, db, home):
        officer, job_id = await self._woken(db, home, with_worker=False)

        assert await officer_loop.officer_pass(db) == 0

        await self._read(db, officer, job_id)
        wake = await _row(db, officer.wake)
        assert wake["last_status"] == officer_loop.NOT_RUN_NO_WORKER

    @pytest.mark.asyncio
    async def test_two_automations_of_different_owners_do_not_run(self, db, home):
        other = await _owner(db)
        await db.add_project_member(home.project, other, "editor")
        officer, job_id = await self._woken(db, home, worker_owner=other)

        assert await officer_loop.officer_pass(db) == 0

        assert await _jobs(db, officer.worker) == []
        await self._read(db, officer, job_id)
        wake = await _row(db, officer.wake)
        assert wake["last_status"] == officer_loop.NOT_RUN_OTHER_OWNER

    @pytest.mark.asyncio
    async def test_a_refused_start_keeps_the_mark_and_counts_nothing(
        self, db, home, monkeypatch
    ):
        """Without the savepoint the mark would roll back with the job, and
        the unread wake job would hold every later wake check back."""
        officer, job_id = await self._woken(db, home)
        monkeypatch.setattr(
            officer_loop,
            "create_job_from_automation",
            AsyncMock(side_effect=ExpertSelectionError("the expert is gone")),
        )

        assert await officer_loop.officer_pass(db) == 0

        await self._read(db, officer, job_id)
        worker = await _row(db, officer.worker)
        assert worker["last_status"] == "Not run: the expert is gone"
        assert worker["fires_today_count"] == 0 and worker["run_count"] == 0
        assert worker["enabled"] is True

    @pytest.mark.asyncio
    async def test_a_transient_error_is_retried_a_few_times_then_recorded(
        self, db, home, monkeypatch
    ):
        officer, job_id = await self._woken(db, home)
        monkeypatch.setattr(
            officer_loop,
            "create_job_from_automation",
            AsyncMock(side_effect=asyncpg.DeadlockDetectedError("deadlock")),
        )

        for _ in range(officer_loop.MAX_START_RETRIES):
            assert await officer_loop.officer_pass(db) == 0
            # Rolled back: unread, nothing recorded.
            assert store.STATE_LAST_READ_WAKE_JOB not in await _state(db, officer.wake)
            assert (await _row(db, officer.worker))["last_status"] is None

        assert await officer_loop.officer_pass(db) == 0
        await self._read(db, officer, job_id)
        worker = await _row(db, officer.worker)
        assert "DeadlockDetectedError" in worker["last_status"]
        assert worker["fires_today_count"] == 0

    @pytest.mark.asyncio
    async def test_a_transient_error_that_passes_starts_the_worker(
        self, db, home, monkeypatch
    ):
        officer, _job_id = await self._woken(db, home)
        real = officer_loop.create_job_from_automation
        calls = {"n": 0}

        async def flaky(*args, **kwargs):
            calls["n"] += 1
            if calls["n"] == 1:
                raise TimeoutError("pool acquire")
            return await real(*args, **kwargs)

        monkeypatch.setattr(officer_loop, "create_job_from_automation", flaky)

        assert await officer_loop.officer_pass(db) == 0
        assert await officer_loop.officer_pass(db) == 1

        assert len(await _jobs(db, officer.worker)) == 1
        assert (await _row(db, officer.worker))["fires_today_count"] == 1

    @pytest.mark.asyncio
    async def test_one_officers_error_does_not_stop_the_next(
        self, db, home, monkeypatch
    ):
        first, _ = await self._woken(db, home, name="first")
        second, _ = await self._woken(db, home, name="second")
        real = store.lock_wake_automation
        broken = min(first.wake, second.wake)

        async def lock(conn, automation_id):
            if str(automation_id) == broken:
                raise RuntimeError("boom")
            return await real(conn, automation_id)

        monkeypatch.setattr(store, "lock_wake_automation", lock)

        assert await officer_loop.officer_pass(db) == 1

        healthy = second if broken == first.wake else first
        assert len(await _jobs(db, healthy.worker)) == 1


# --------------------------------------------------------------------------
# Exactly once
# --------------------------------------------------------------------------


class TestExactlyOnce:
    @pytest.mark.asyncio
    async def test_wake_insert_rolls_back_with_the_schedule(
        self, db, home, monkeypatch
    ):
        officer = await _officer(db, home)
        await _due(db, officer.wake)
        with monkeypatch.context() as patch:
            patch.setattr(
                db,
                "advance_automation_after_fire",
                AsyncMock(side_effect=RuntimeError("interrupted before advance")),
            )
            with pytest.raises(RuntimeError, match="interrupted before advance"):
                await cron_dispatcher._process_one_due_automation(db)

        assert not await _jobs(db, officer.wake)
        assert (await _row(db, officer.wake))["last_job_id"] is None
        assert await cron_dispatcher._process_one_due_automation(db)
        (job,) = await _jobs(db, officer.wake)
        wake = await _row(db, officer.wake)
        assert wake["last_job_id"] == job["id"]
        assert wake["fires_today_count"] == 1
        await _answer(db, job["id"], "wake")
        assert await officer_loop.officer_pass(db) == 1
        assert len(await _jobs(db, officer.worker)) == 1

    @pytest.mark.asyncio
    async def test_two_passes_at_once_start_one_worker(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "wake")

        started = await asyncio.gather(
            *(officer_loop.officer_pass(db) for _ in range(4))
        )

        assert sum(started) == 1
        assert len(await _jobs(db, officer.worker)) == 1
        assert (await _row(db, officer.worker))["fires_today_count"] == 1

    @pytest.mark.asyncio
    async def test_the_index_refuses_what_the_probe_missed(self, db, home, monkeypatch):
        """Another path starts the worker between the pass's probe and its
        insert. The unique index is the second fence; the pass takes the
        refusal, keeps its mark and counts nothing."""
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "wake")
        worker = await _row(db, officer.worker)
        await db.create_job(
            "started by another path",
            user_id=home.owner,
            project_id=home.project,
            origin="automation",
            automation_id=officer.worker,
            officer_role="worker",
        )
        real = store.unfinished_worker_job
        blind = {"once": True}

        async def probe(conn, automation_id):
            if blind.pop("once", False):
                return None
            return await real(conn, automation_id)

        monkeypatch.setattr(store, "unfinished_worker_job", probe)

        assert await officer_loop.officer_pass(db) == 0

        assert len(await _jobs(db, officer.worker)) == 1
        assert (await _state(db, officer.wake))[
            store.STATE_LAST_READ_WAKE_JOB
        ] == job_id
        after = await _row(db, officer.worker)
        assert after["fires_today_count"] == worker["fires_today_count"] == 0
        assert after["last_status"] is None

    @pytest.mark.asyncio
    async def test_a_worker_job_in_review_does_not_hold_the_officer(self, db, home):
        officer = await _officer(db, home)
        first = await _wake_check(db, officer)
        await _answer(db, first, "wake")
        assert await officer_loop.officer_pass(db) == 1
        (job,) = await _jobs(db, officer.worker)
        await _end(db, job["id"], "pending_review", {"freeze_type": "job_complete"})

        second = await _wake_check(db, officer)
        await _answer(db, second, "wake")
        assert await officer_loop.officer_pass(db) == 1

        assert len(await _jobs(db, officer.worker)) == 2


# --------------------------------------------------------------------------
# The rule for a due wake check
# --------------------------------------------------------------------------


class TestTheRuleForADueWakeCheck:
    async def _rule(self, db, officer) -> str | None:
        async with db.acquire() as conn:
            return await officer_loop.wake_check_may_fire(
                conn, await _row(db, officer.wake)
            )

    @pytest.mark.asyncio
    async def test_an_idle_officers_wake_check_fires(self, db, home):
        officer = await _officer(db, home)
        assert await self._rule(db, officer) is None

    @pytest.mark.asyncio
    async def test_an_idle_decision_holds_the_worker_until_commit(self, db, home):
        officer = await _officer(db, home)
        async with db.acquire() as wake_conn, db.acquire() as other:
            async with wake_conn.transaction():
                wake = await store.lock_wake_automation(wake_conn, officer.wake)
                assert await officer_loop.wake_check_may_fire(wake_conn, wake) is None
                # Both Run now and a scheduled worker must claim this row.
                # Probe from a second connection without depending on timing.
                with pytest.raises(asyncpg.LockNotAvailableError):
                    await other.fetchval(
                        "SELECT id FROM automations WHERE id=$1 FOR UPDATE NOWAIT",
                        UUID(officer.worker),
                    )
            assert await store.lock_automation(other, officer.worker)

    @pytest.mark.asyncio
    async def test_it_does_not_fire_while_the_previous_one_runs_or_is_unread(
        self, db, home
    ):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)

        assert await self._rule(db, officer) == (
            officer_loop.SKIP_WAKE_UNFINISHED.format(job=job_id[:8])
        )
        await _answer(db, job_id, "no_wake")
        assert await self._rule(db, officer) == (
            officer_loop.SKIP_WAKE_UNREAD.format(job=job_id[:8])
        )
        await officer_loop.officer_pass(db)
        assert await self._rule(db, officer) is None

    @pytest.mark.asyncio
    async def test_it_does_not_fire_while_the_worker_is_at_work(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "wake")
        await officer_loop.officer_pass(db)
        (job,) = await _jobs(db, officer.worker)

        for status in store.UNFINISHED_STATUSES:
            await _end(db, job["id"], status)
            assert await self._rule(db, officer) == (
                officer_loop.SKIP_WORKER_UNFINISHED.format(job=str(job["id"])[:8])
            ), status
        for status in ("completed", "failed", "cancelled", "pending_review"):
            await _end(db, job["id"], status)
            assert await self._rule(db, officer) is None, status

    @pytest.mark.asyncio
    async def test_it_does_not_fire_while_a_run_from_outside_waits(self, db, home):
        officer = await _officer(db, home)
        async with db.acquire() as conn:
            await officer_line.queue_run(
                conn,
                await store.lock_automation(conn, officer.worker),
                prompt="now",
                asked_by=home.owner,
            )

        assert await self._rule(db, officer) == officer_loop.SKIP_RUN_WAITING
        # One that is planned for later holds nothing.
        await db.execute(
            "UPDATE scheduled_jobs SET start_at = now() + interval '1 hour'"
        )
        assert await self._rule(db, officer) is None

    @pytest.mark.asyncio
    async def test_a_wake_job_deleted_before_it_was_read_holds_nothing(self, db, home):
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        async with db.acquire() as conn:
            await conn.execute("DELETE FROM jobs WHERE id = $1", UUID(job_id))

        assert (await _row(db, officer.wake))["last_job_id"] is None
        assert await _with_work(db) == []
        assert await self._rule(db, officer) is None


# --------------------------------------------------------------------------
# The scheduler's tick
# --------------------------------------------------------------------------


class TestTheTick:
    @pytest.mark.asyncio
    async def test_a_whole_round(self, db, home):
        """Wake check, wake, worker, skipped wake check, worker ends, next
        wake check: the officer's life in four ticks."""
        officer = await _officer(db, home)

        await _due(db, officer.wake)
        assert await cron_dispatcher._tick(db) == 1
        (check,) = await _jobs(db, officer.wake)
        await _answer(db, check["id"], "wake")

        # The pass reads it and starts the worker; nothing else is due.
        assert await cron_dispatcher._tick(db) == 1
        (work,) = await _jobs(db, officer.worker)

        # The next wake check comes due while the worker is at work.
        await _due(db, officer.wake)
        before = datetime.now(timezone.utc)
        assert await cron_dispatcher._tick(db) == 1
        assert len(await _jobs(db, officer.wake)) == 1
        wake = await _row(db, officer.wake)
        assert wake["last_status"] == officer_loop.SKIP_WORKER_UNFINISHED.format(
            job=str(work["id"])[:8]
        )
        assert wake["next_run_at"] > before
        assert wake["fires_today_count"] == 1 and wake["run_count"] == 1
        assert wake["enabled"] is True

        # The worker ends; the next due wake check fires again.
        await _end(db, work["id"], "completed", {"status": "job_completed"})
        await _due(db, officer.wake)
        assert await cron_dispatcher._tick(db) == 1
        assert len(await _jobs(db, officer.wake)) == 2
        wake = await _row(db, officer.wake)
        assert wake["last_status"] is None and wake["run_count"] == 2

    @pytest.mark.asyncio
    async def test_the_pass_runs_before_due_automations_fire(self, db, home):
        """A wake check that ended since the last tick is read first, so the
        officer's next wake check, due in the same tick, finds the worker."""
        officer = await _officer(db, home)
        job_id = await _wake_check(db, officer)
        await _answer(db, job_id, "wake")
        await _due(db, officer.wake)

        assert await cron_dispatcher._tick(db) == 2

        assert len(await _jobs(db, officer.worker)) == 1
        assert len(await _jobs(db, officer.wake)) == 1
        assert (await _row(db, officer.wake))["last_status"].startswith(
            "Skipped: the officer's worker job"
        )

    @pytest.mark.asyncio
    async def test_a_worker_with_a_schedule_of_its_own_fires_once(self, db, home):
        officer = await _officer(db, home, worker_cron="0 7 * * *")
        await _due(db, officer.worker)

        assert await cron_dispatcher._tick(db) == 1

        (job,) = await _jobs(db, officer.worker)
        assert job["officer_role"] == "worker"
        assert job["context"]["automation_trigger"] == "cron"
        worker = await _row(db, officer.worker)
        assert str(worker["last_job_id"]) == str(job["id"])
        # Counted once: by the tick, not by the start as well.
        assert worker["fires_today_count"] == 1 and worker["run_count"] == 1
        assert worker["next_run_at"] > datetime.now(timezone.utc)

    @pytest.mark.asyncio
    async def test_its_schedule_does_not_start_a_second_worker_job(self, db, home):
        officer = await _officer(db, home, worker_cron="0 7 * * *")
        await _due(db, officer.worker)
        await cron_dispatcher._tick(db)
        (job,) = await _jobs(db, officer.worker)
        await _due(db, officer.worker)

        assert await cron_dispatcher._tick(db) == 1

        assert len(await _jobs(db, officer.worker)) == 1
        worker = await _row(db, officer.worker)
        assert worker["last_status"] == officer_loop.NOT_RUN_UNFINISHED.format(
            job=str(job["id"])[:8]
        )
        assert worker["fires_today_count"] == 1
        assert worker["next_run_at"] > datetime.now(timezone.utc)

    @pytest.mark.asyncio
    async def test_an_ordinary_automation_fires_as_before(self, db, home):
        await _officer(db, home)
        plain = await db.create_automation(
            owner_id=home.owner,
            project_id=home.project,
            name="nightly",
            trigger_type="cron",
            cron_expr="0 3 * * *",
            expert="developer",
            prompt="Audit.",
        )
        await _due(db, str(plain["id"]))

        assert await cron_dispatcher._tick(db) == 1

        (job,) = await _jobs(db, str(plain["id"]))
        assert job["officer_role"] is None and job["origin"] == "automation"
        assert str(job["automation_id"]) == str(plain["id"])


# --------------------------------------------------------------------------
# Run now on an officer's automations
# --------------------------------------------------------------------------


class TestRunNow:
    async def _run(self, db, automation_id: str, prompt: str | None = None):
        owner = (await _row(db, automation_id))["owner_id"]
        context = {"automation_fired_by": str(owner)}
        if prompt is not None:
            context["automation_prompt_source"] = "request"
        return await routes._fire_officer_automation_now(
            db, automation_id, prompt=prompt, fire_context=context
        )

    @pytest.mark.asyncio
    async def test_an_idle_worker_starts_with_the_callers_prompt(self, db, home):
        officer = await _officer(db, home)

        job = await self._run(db, officer.worker, "The boiler is leaking.")

        (stored,) = await _jobs(db, officer.worker)
        assert str(stored["id"]) == str(job["id"])
        assert stored["description"] == "The boiler is leaking."
        assert stored["officer_role"] == "worker"
        assert stored["context"]["automation_trigger"] == "manual"
        assert stored["context"]["automation_fired_by"] == home.owner
        assert stored["context"]["automation_prompt_source"] == "request"
        worker = await _row(db, officer.worker)
        assert worker["prompt"] == "Do what is due."
        assert worker["fires_today_count"] == 1
        assert str(worker["last_job_id"]) == str(job["id"])

    @pytest.mark.asyncio
    async def test_runs_asked_for_while_the_worker_runs_wait_in_line(self, db, home):
        officer = await _officer(db, home)
        first = await self._run(db, officer.worker)

        assert await self._run(db, officer.worker, "And the cellar.") is None
        assert await self._run(db, officer.worker, "And the attic.") is None

        assert len(await _jobs(db, officer.worker)) == 1
        # Nothing starts while the first job runs.
        assert await officer_loop.officer_pass(db) == 0
        await _end(db, first["id"], "completed", {"status": "job_completed"})
        # A later one cannot overtake those that wait, also when the worker is
        # free and the scheduler has not come round yet.
        assert await self._run(db, officer.worker, "And the roof.") is None
        assert len(await _jobs(db, officer.worker)) == 1

        for number, text in enumerate(
            ("And the cellar.", "And the attic.", "And the roof."), 2
        ):
            assert await officer_loop.officer_pass(db) == 1
            # One at a time.
            assert await officer_loop.officer_pass(db) == 0
            jobs = await _jobs(db, officer.worker)
            assert len(jobs) == number
            job = jobs[-1]
            assert job["description"] == text
            assert job["context"]["automation_fired_by"] == home.owner
            assert job["context"]["automation_prompt_source"] == "request"
            assert job["context"]["automation_trigger"] == "manual"
            row = await db.fetchrow(
                "SELECT state, request::text FROM scheduled_jobs WHERE job_id = $1",
                job["id"],
            )
            assert tuple(row) == ("started", "{}")
            await _end(db, job["id"], "completed", {"status": "job_completed"})
        assert await _with_work(db) == []
        assert (await _row(db, officer.worker))["fires_today_count"] == 4

    @pytest.mark.asyncio
    async def test_a_second_run_without_a_text_is_the_first_one(self, db, home):
        officer = await _officer(db, home)
        await self._run(db, officer.worker)
        for _ in range(3):
            assert await self._run(db, officer.worker) is None
        assert await db.fetchval(_IN_LINE, UUID(officer.worker)) == 1
        assert await self._run(db, officer.worker, "The gate is open.") is None
        assert await db.fetchval(_IN_LINE, UUID(officer.worker)) == 2

    @pytest.mark.asyncio
    async def test_the_line_has_an_end(self, db, home, monkeypatch):
        monkeypatch.setattr(officer_line, "LONGEST_LINE", 2)
        officer = await _officer(db, home)
        await self._run(db, officer.worker)
        for text in ("one", "two"):
            assert await self._run(db, officer.worker, text) is None
        with pytest.raises(HTTPException) as refused:
            await self._run(db, officer.worker, "three")
        assert refused.value.status_code == 409
        assert refused.value.detail == officer_line.LINE_FULL

    @pytest.mark.asyncio
    async def test_a_waiting_run_without_a_prompt_uses_the_stored_one(self, db, home):
        officer = await _officer(db, home)
        first = await self._run(db, officer.worker)
        assert await self._run(db, officer.worker) is None
        await _end(db, first["id"], "failed")

        assert await officer_loop.officer_pass(db) == 1

        jobs = await _jobs(db, officer.worker)
        assert jobs[1]["description"] == "Do what is due."
        assert "automation_prompt_source" not in jobs[1]["context"]

    @pytest.mark.asyncio
    async def test_an_officer_on_hold_does_not_run_by_hand(self, db, home):
        officer = await _officer(db, home)
        await db.update_automation(officer.worker, enabled=False)
        await db.update_automation(officer.wake, enabled=False, next_run_at=None)

        for automation_id in (officer.worker, officer.wake):
            with pytest.raises(HTTPException) as held:
                await self._run(db, automation_id)
            assert held.value.status_code == 409
            assert held.value.detail == routes.OFFICER_ON_HOLD
        assert await _jobs(db, officer.worker) == []
        assert await _jobs(db, officer.wake) == []

    @pytest.mark.asyncio
    async def test_a_waiting_run_of_a_held_officer_keeps_waiting(self, db, home):
        officer = await _officer(db, home)
        first = await self._run(db, officer.worker)
        assert await self._run(db, officer.worker, "later") is None
        await _end(db, first["id"], "completed", {"status": "job_completed"})
        await db.update_automation(officer.worker, enabled=False)

        assert await _with_work(db) == []
        assert await officer_loop.officer_pass(db) == 0
        assert len(await _jobs(db, officer.worker)) == 1

        await db.update_automation(officer.worker, enabled=True)
        assert await officer_loop.officer_pass(db) == 1
        assert (await _jobs(db, officer.worker))[1]["description"] == "later"

    @pytest.mark.asyncio
    async def test_at_the_daily_limit_a_run_by_hand_is_refused_not_switched_off(
        self, db, home
    ):
        officer = await _officer(db, home, max_fires_per_day=1)
        first = await self._run(db, officer.worker)
        await _end(db, first["id"], "completed", {"status": "job_completed"})

        with pytest.raises(HTTPException) as refused:
            await self._run(db, officer.worker)

        assert refused.value.status_code == 409
        assert "daily limit of 1 runs" in refused.value.detail
        assert (await _row(db, officer.worker))["enabled"] is True
        assert len(await _jobs(db, officer.worker)) == 1

    @pytest.mark.asyncio
    async def test_a_wake_check_by_hand_is_read_like_a_scheduled_one(self, db, home):
        officer = await _officer(db, home)

        job = await self._run(db, officer.wake)

        (stored,) = await _jobs(db, officer.wake)
        assert stored["officer_role"] == "wake" and stored["origin"] == "wake_check"
        wake = await _row(db, officer.wake)
        assert str(wake["last_job_id"]) == str(job["id"])
        assert wake["fires_today_count"] == 1
        await _answer(db, job["id"], "wake")
        assert await officer_loop.officer_pass(db) == 1

    @pytest.mark.asyncio
    async def test_a_wake_check_by_hand_does_not_run_beside_the_worker(self, db, home):
        officer = await _officer(db, home)
        work = await self._run(db, officer.worker)

        with pytest.raises(HTTPException) as refused:
            await self._run(db, officer.wake)

        assert refused.value.status_code == 409
        assert refused.value.detail == officer_loop.SKIP_WORKER_UNFINISHED.format(
            job=str(work["id"])[:8]
        )
        assert await _jobs(db, officer.wake) == []
        assert (await _row(db, officer.wake))["fires_today_count"] == 0


# --------------------------------------------------------------------------
# The three paths together
# --------------------------------------------------------------------------


class TestThePathsTogether:
    @pytest.mark.asyncio
    async def test_no_deadlock_and_never_two_worker_jobs(self, db, home):
        """The pass, Run now on both rows and the scheduler's fires of both
        rows, all at once, round after round. Lock order: the pass takes
        wake then worker, every other path one row only."""
        officer = await _officer(db, home, worker_cron="0 7 * * *")
        run = TestRunNow()

        async def by_hand(automation_id):
            try:
                await run._run(db, automation_id, "from outside")
            except HTTPException as refused:
                assert refused.status_code == 409

        for round_number in range(6):
            last = (await _row(db, officer.wake))["last_job_id"]
            if last is not None:
                async with db.acquire() as conn:
                    status = await store.job_status(conn, last)
                if status in store.UNFINISHED_STATUSES:
                    await _answer(db, last, "wake")
            await _due(db, officer.wake)
            await _due(db, officer.worker)

            results = await asyncio.gather(
                officer_loop.officer_pass(db),
                cron_dispatcher._tick(db),
                by_hand(officer.worker),
                by_hand(officer.wake),
                officer_loop.officer_pass(db),
                cron_dispatcher._tick(db),
                return_exceptions=True,
            )

            errors = [result for result in results if isinstance(result, Exception)]
            assert errors == [], (round_number, errors)
            unfinished = [
                job
                for job in await _jobs(db, officer.worker)
                if job["status"] in store.UNFINISHED_STATUSES
            ]
            assert len(unfinished) <= 1, round_number
            for job in unfinished:
                await _end(db, job["id"], "completed", {"status": "job_completed"})

        assert len(await _jobs(db, officer.worker)) >= 2


# --------------------------------------------------------------------------
# The schema's own rules (migrations 0599-0608)
# --------------------------------------------------------------------------


class TestTheOfficerColumns:
    """What the database refuses whatever the application does: an officer
    is exactly one pair, in a project, a wake check on a schedule and a
    worker that is not live."""

    async def _set(self, db, automation_id, **columns) -> None:
        sets = ", ".join(f"{name} = ${n}" for n, name in enumerate(columns, 2))
        async with db.acquire() as conn:
            await conn.execute(
                f"UPDATE automations SET {sets} WHERE id = $1",
                UUID(automation_id),
                *columns.values(),
            )

    async def _plain(self, db, home, **fields):
        row = await db.create_automation(
            owner_id=home.owner,
            name=f"plain {uuid4().hex[:6]}",
            expert="developer",
            prompt="p",
            **{"trigger_type": "manual", "project_id": home.project, **fields},
        )
        return str(row["id"])

    @pytest.mark.asyncio
    async def test_an_ordinary_automation_has_no_officer_and_two_empty_objects(
        self, db, home
    ):
        row = await _row(db, await self._plain(db, home))
        assert row["officer"] is None and row["officer_role"] is None
        assert row["officer_settings"] == {} and row["officer_state"] == {}

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        ("columns", "constraint"),
        [
            ({"officer": "assistant"}, "automations_officer_pair_check"),
            ({"officer_role": "wake"}, "automations_officer_pair_check"),
            (
                {"officer": "assistant", "officer_role": "boss"},
                "automations_officer_role_check",
            ),
            (
                {"officer": "Assistant", "officer_role": "worker"},
                "automations_officer_name_check",
            ),
            (
                {"officer": "-assistant", "officer_role": "worker"},
                "automations_officer_name_check",
            ),
            (
                {"officer": "a" * 64, "officer_role": "worker"},
                "automations_officer_name_check",
            ),
            # A wake check runs on a schedule: an on-demand row cannot be one.
            (
                {"officer": "assistant", "officer_role": "wake"},
                "automations_officer_wake_is_cron",
            ),
        ],
    )
    async def test_what_a_row_cannot_be(self, db, home, columns, constraint):
        automation_id = await self._plain(db, home)

        with pytest.raises(asyncpg.CheckViolationError) as refused:
            await self._set(db, automation_id, **columns)

        assert refused.value.constraint_name == constraint

    @pytest.mark.asyncio
    async def test_an_officer_belongs_to_a_project(self, db, home):
        automation_id = await self._plain(db, home, project_id=None)

        with pytest.raises(asyncpg.CheckViolationError) as refused:
            await self._set(
                db, automation_id, officer="assistant", officer_role="worker"
            )

        assert refused.value.constraint_name == "automations_officer_has_project"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("state", ["[]", '"text"', "3"])
    async def test_settings_and_state_are_objects(self, db, home, state):
        automation_id = await self._plain(db, home)
        for column in ("officer_settings", "officer_state"):
            async with db.acquire() as conn:
                with pytest.raises(asyncpg.CheckViolationError):
                    await conn.execute(
                        f"UPDATE automations SET {column} = $2::jsonb WHERE id = $1",
                        UUID(automation_id),
                        state,
                    )

    @pytest.mark.asyncio
    async def test_an_officer_is_one_pair_and_a_project_may_have_several(
        self, db, home
    ):
        await _officer(db, home, name="assistant")
        await _officer(db, home, name="bookkeeper")
        extra = await self._plain(db, home)

        with pytest.raises(asyncpg.UniqueViolationError) as refused:
            await self._set(db, extra, officer="assistant", officer_role="worker")
        assert refused.value.constraint_name == "uq_automations_officer_role"

        # The same name in another project is another officer.
        elsewhere = SimpleNamespace(
            owner=home.owner, project=await _project(db, home.owner)
        )
        await _officer(db, elsewhere, name="assistant")

    @pytest.mark.asyncio
    async def test_a_worker_may_have_a_schedule_but_cannot_be_live(self, db, home):
        scheduled = await self._plain(
            db,
            home,
            trigger_type="cron",
            cron_expr="0 7 * * *",
            next_run_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        await self._set(db, scheduled, officer="early", officer_role="worker")

        # A live automation needs its connector, and an officer's worker may
        # not be live: whichever check answers first, the row is refused.
        with pytest.raises(asyncpg.CheckViolationError) as refused:
            await self._set(db, scheduled, trigger_type="live")
        assert refused.value.constraint_name.startswith("automations_")

    @pytest.mark.asyncio
    async def test_a_wake_row_cannot_lose_its_schedule(self, db, home):
        officer = await _officer(db, home)

        with pytest.raises(asyncpg.CheckViolationError) as refused:
            await self._set(db, officer.wake, trigger_type="manual")

        assert refused.value.constraint_name == "automations_officer_wake_is_cron"


# --------------------------------------------------------------------------
# After an outage
# --------------------------------------------------------------------------


class TestAfterAnOutage:
    """The scheduler fires every missed slot inside an automation's catch-up
    window. A wake check's window is one interval, so after an outage the
    older slots are skipped and one check fires: not a burst of them."""

    async def _missed(self, db, officer, *, hours: float, window_seconds: int):
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET next_run_at = date_trunc('hour', now()) "
                "- make_interval(hours => $2), catchup_window_seconds = $3 "
                "WHERE id = $1",
                UUID(officer.wake),
                hours,
                window_seconds,
            )

    @pytest.mark.asyncio
    async def test_a_window_of_one_interval_fires_one_check(self, db, home):
        officer = await _officer(db, home, wake_cron="*/15 * * * *")
        await self._missed(db, officer, hours=3, window_seconds=900)

        processed = await cron_dispatcher._tick(db)

        # Every missed slot was looked at, one fired.
        assert processed >= 12
        assert len(await _jobs(db, officer.wake)) == 1
        wake = await _row(db, officer.wake)
        assert wake["run_count"] == 1 and wake["fires_today_count"] == 1
        assert wake["next_run_at"] > datetime.now(timezone.utc)
        assert wake["enabled"] is True

    @pytest.mark.asyncio
    async def test_a_day_long_window_fires_once_and_skips_the_rest(self, db, home):
        """With the automation default (24 hours) the first missed slot
        fires. Every later one finds the officer busy with that check and is
        skipped by the officer's rule, without a count: still no burst."""
        officer = await _officer(db, home, wake_cron="*/15 * * * *")
        await self._missed(db, officer, hours=3, window_seconds=86400)

        await cron_dispatcher._tick(db)

        assert len(await _jobs(db, officer.wake)) == 1
        wake = await _row(db, officer.wake)
        assert wake["run_count"] == 1 and wake["fires_today_count"] == 1
        assert wake["last_status"].startswith("Skipped: the previous wake check")
        # The skip planned the next run from now, so one skip ended the burst.
        assert wake["next_run_at"] > datetime.now(timezone.utc)

    @pytest.mark.asyncio
    async def test_an_ordinary_automation_keeps_its_catch_up(self, db, home):
        """The officer's rule changes nothing for other automations: a day
        long window still fires each missed slot of an hourly automation."""
        plain = await db.create_automation(
            owner_id=home.owner,
            project_id=home.project,
            name="hourly",
            trigger_type="cron",
            cron_expr="0 * * * *",
            expert="developer",
            prompt="Audit.",
        )
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET next_run_at = date_trunc('hour', now()) "
                "- interval '3 hours' WHERE id = $1",
                plain["id"],
            )

        await cron_dispatcher._tick(db)

        assert len(await _jobs(db, str(plain["id"]))) == 4


# --------------------------------------------------------------------------
# An automation's own connectors (job_shape on a scheduled or on-demand one)
# --------------------------------------------------------------------------


class TestAnAutomationsOwnConnectors:
    """What an automation names is its jobs' whole connector selection,
    resolved and authorized as its owner at every fire. The officer's two
    halves are such automations: its wake check reads the mailbox its
    worker works on."""

    async def _mailbox(self, db, home, *, owner: str | None = None) -> str:
        row = await db.create_datasource(
            f"mailbox-{uuid4().hex[:8]}",
            "mcp",
            connection_url="http://mailbox.invalid:8000/mcp",
            credentials={"transport": "http"},
            created_by=owner or home.owner,
            scope_mode="projects",
            project_ids=[home.project],
            tool_name="mailbox",
        )
        return str(row["id"])

    async def _fire(self, db, home, shape, **fields):
        row = await db.create_automation(
            owner_id=home.owner,
            project_id=home.project,
            name=f"shaped {uuid4().hex[:6]}",
            trigger_type="manual",
            expert="developer",
            prompt="p",
            autonomy="full",
            job_shape=shape,
            **fields,
        )
        from orchestrator.services.automations import create_job_from_automation

        return await create_job_from_automation(
            db, await db.get_automation(str(row["id"])), trigger_kind="manual"
        )

    async def _attached(self, db, job) -> set[str]:
        async with db.acquire() as conn:
            rows = await conn.fetch(
                "SELECT datasource_id FROM job_datasources WHERE job_id = $1", job["id"]
            )
        return {str(row["datasource_id"]) for row in rows}

    @pytest.mark.asyncio
    async def test_a_named_connector_is_the_jobs_whole_selection(self, db, home):
        mailbox = await self._mailbox(db, home)
        other = await self._mailbox(db, home)
        shape = {"execution": {"connectors": {"mail": {"ref": {"uid": mailbox}}}}}

        job = await self._fire(db, home, shape)

        assert await self._attached(db, job) == {mailbox}
        assert other not in await self._attached(db, job)
        stored = await db.get_job(str(job["id"]))
        selection = json.loads(stored["context"])["datasource_selection"]
        assert selection["origin"] == "explicit"
        assert selection["creation_path"] == "automation"
        assert selection["datasource_ids"] == [mailbox]

    @pytest.mark.asyncio
    async def test_an_empty_selection_attaches_nothing(self, db, home):
        await self._mailbox(db, home)

        job = await self._fire(db, home, {"execution": {"connectors": {}}})

        assert await self._attached(db, job) == set()

    @pytest.mark.asyncio
    async def test_a_connector_of_another_project_refuses_the_fire(self, db, home):
        from orchestrator.services.automations import classify_fire_error

        elsewhere = SimpleNamespace(owner=await _owner(db), project=None)
        elsewhere.project = await _project(db, elsewhere.owner)
        foreign = await self._mailbox(db, elsewhere, owner=elsewhere.owner)
        shape = {"execution": {"connectors": {"mail": {"ref": {"uid": foreign}}}}}

        with pytest.raises(Exception) as refused:
            await self._fire(db, home, shape)

        kind, reason = classify_fire_error(refused.value)
        assert kind == "refused", (kind, reason, refused.value)
        assert await _jobs_of_project(db, home.project) == 0

    @pytest.mark.asyncio
    async def test_an_officers_two_halves_carry_their_connector_into_their_jobs(
        self, db, home
    ):
        mailbox = await self._mailbox(db, home)
        officer = await _officer(db, home)
        shape = json.dumps(
            {"execution": {"connectors": {"mail": {"ref": {"uid": mailbox}}}}}
        )
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET job_shape = $2::jsonb WHERE id = ANY($1)",
                [UUID(officer.wake), UUID(officer.worker)],
                shape,
            )

        check = await _wake_check(db, officer)
        await _answer(db, check, "wake")
        assert await officer_loop.officer_pass(db) == 1

        (work,) = await _jobs(db, officer.worker)
        # The officer has a memory, which brings the project's connector for it.
        memory = await db.get_datasource_by_managed_key(
            f"project-memory:{home.project}"
        )
        assert await self._attached(db, {"id": UUID(check)}) == {
            mailbox,
            str(memory["id"]),
        }
        assert await self._attached(db, work) == {mailbox, str(memory["id"])}


async def _jobs_of_project(db, project_id: str) -> int:
    async with db.acquire() as conn:
        return await conn.fetchval(
            "SELECT count(*) FROM jobs WHERE project_id = $1", UUID(project_id)
        )


class TestOneConnectionIsEnough:
    """A start holds the officer's row on one connection. When it borrowed a
    second one from the pool, three starts at the same moment held all the
    leader's free connections and waited for each other for good: no job of
    the whole installation was dispatched until the process was restarted
    (main dev, 25 December 2026)."""

    @pytest_asyncio.fixture
    async def narrow(self, db, pg):
        narrow = PostgresDB(pg["dsn"], min_connections=1, max_connections=1)
        await narrow.connect()
        yield narrow
        await narrow.close()

    @staticmethod
    async def _soon(awaitable):
        """A start that waits for a second connection waits for ever."""
        return await asyncio.wait_for(awaitable, 10)

    @pytest.mark.asyncio
    async def test_a_run_by_hand(self, db, narrow, home):
        officer = await _officer(db, home)
        run = TestRunNow()._run
        assert await self._soon(run(narrow, officer.wake)) is not None
        (check,) = await _jobs(db, officer.wake)
        await _answer(db, check["id"], "no_wake")
        await officer_loop.officer_pass(db)
        assert await self._soon(run(narrow, officer.worker)) is not None

    @pytest.mark.asyncio
    async def test_the_scheduler_and_the_pass(self, db, narrow, home):
        officer = await _officer(db, home)
        await _due(db, officer.wake)
        assert await self._soon(cron_dispatcher._process_one_due_automation(narrow))
        (check,) = await _jobs(db, officer.wake)
        await _answer(db, check["id"], "wake")
        assert await self._soon(officer_loop.officer_pass(narrow)) == 1
        assert len(await _jobs(db, officer.worker)) == 1

    @pytest.mark.asyncio
    async def test_an_ordinary_schedule(self, db, narrow, home):
        automation = await db.create_automation(
            owner_id=home.owner,
            project_id=home.project,
            name="digest",
            trigger_type="cron",
            cron_expr="0 * * * *",
            expert="developer",
            prompt="Write the digest.",
            next_run_at=datetime.now(timezone.utc) + timedelta(hours=1),
        )
        await _due(db, str(automation["id"]))
        assert await self._soon(cron_dispatcher._process_one_due_automation(narrow))
        (job,) = await _jobs(db, str(automation["id"]))
        assert job["description"] == "Write the digest."

    @pytest.mark.asyncio
    async def test_as_many_starts_at_once_as_there_are_connections(self, db, pg, home):
        officers = [await _officer(db, home, name=f"officer-{n}") for n in range(3)]
        pool = PostgresDB(pg["dsn"], min_connections=3, max_connections=3)
        await pool.connect()
        try:
            run = TestRunNow()._run
            jobs = await self._soon(
                asyncio.gather(*(run(pool, officer.worker) for officer in officers))
            )
        finally:
            await pool.close()
        assert all(jobs)


class TestAStartAndAnEditAtTheSameMoment:
    """An edit locks the resource catalog, then the officer's rows. A start
    that took them the other way round ended in a deadlock: PostgreSQL aborted
    one of the two, the person's edit or the officer's run."""

    @staticmethod
    async def _edit_while(db, home, start):
        """Hold the officer while ``start`` runs into the edit's locks."""
        async with officer_edit(db, home.project, "mail") as conn:
            running = asyncio.create_task(start())
            await asyncio.sleep(0.3)
            await conn.fetch(
                "SELECT id FROM automations WHERE project_id = $1 FOR UPDATE",
                UUID(home.project),
            )
            assert not running.done()
        return await asyncio.wait_for(running, 10)

    @pytest.mark.asyncio
    async def test_the_pass(self, db, home):
        officer = await _officer(db, home, name="mail")
        await _answer(db, await _wake_check(db, officer), "wake")
        assert await self._edit_while(db, home, lambda: officer_loop.officer_pass(db))
        assert len(await _jobs(db, officer.worker)) == 1

    @pytest.mark.asyncio
    async def test_the_scheduler(self, db, home):
        officer = await _officer(db, home, name="mail")
        await _due(db, officer.wake)
        assert await self._edit_while(
            db, home, lambda: cron_dispatcher._process_one_due_automation(db)
        )
        assert len(await _jobs(db, officer.wake)) == 1

    @pytest.mark.asyncio
    async def test_a_run_by_hand(self, db, home):
        officer = await _officer(db, home, name="mail")
        assert await self._edit_while(
            db, home, lambda: TestRunNow()._run(db, officer.worker)
        )
        assert len(await _jobs(db, officer.worker)) == 1


@pytest.fixture
def feed(db, monkeypatch):
    from orchestrator.services.notification_service import NotificationService

    service = NotificationService()
    service.connect(db, email_service=None)
    monkeypatch.setattr(officer_loop, "notification_service", service)
    return service


async def _notices(db, home, category):
    async with db.acquire() as conn:
        return await conn.fetch(
            """SELECT n.*, (SELECT count(*) FROM notification_steps s
                            WHERE s.notification_id = n.id) AS steps
                 FROM notifications n WHERE recipient_id = $1 AND category = $2
                ORDER BY created_at""",
            UUID(home.owner),
            category,
        )


class TestOfficerNotices:
    @pytest.mark.asyncio
    async def test_preexisting_bad_check_history_is_reported(self, db, home, feed):
        officer = await _officer(db, home)
        for _ in range(3):
            check = await _wake_check(db, officer)
            await _end(db, check, "failed")
            async with db.acquire() as conn:
                await store.mark_wake_job_read(conn, officer.wake, check)
        assert "wake_health" not in await _state(db, officer.wake)
        assert officer.wake in await _with_work(db)
        await officer_loop.officer_pass(db)
        assert len(await _notices(db, home, "officer_wake_failing")) == 1

    @pytest.mark.asyncio
    async def test_summary_is_only_in_notice_and_kickoff_is_byte_identical(
        self, db, home, feed
    ):
        officer = await _officer(db, home)
        prompt = "Do what is due.\n\nKeep this exact: ä 🏠"
        await db.update_automation(officer.worker, prompt=prompt)
        check = await _wake_check(db, officer)
        await _end(
            db,
            check,
            "completed",
            {
                "status": "job_completed",
                "outcome": "wake",
                "summary": "The roof needs repair.",
            },
        )
        assert await officer_loop.officer_pass(db) == 1
        (notice,) = await _notices(db, home, "officer_woken")
        assert notice["body"] == "The wake check wrote: The roof needs repair."
        (job,) = await _jobs(db, officer.worker)
        assert job["description"].encode() == prompt.encode()
        assert "roof" not in json.dumps(job["context"])

    @pytest.mark.asyncio
    async def test_bad_check_streak_resets_and_racing_passes_notify_once(
        self, db, home, feed
    ):
        officer = await _officer(db, home)
        for outcome, expected in (
            ("failed", 0),
            ("cancelled", 0),
            (None, 1),
            ("failed", 1),
            ("no_wake", 1),
            ("failed", 1),
            ("cancelled", 1),
            (None, 2),
        ):
            check = await _wake_check(db, officer)
            if outcome in ("failed", "cancelled"):
                await _end(db, check, outcome, {"summary": "private error"})
            else:
                await _answer(db, check, outcome)
            await asyncio.gather(
                officer_loop.officer_pass(db), officer_loop.officer_pass(db)
            )
            for job in await _jobs(db, officer.worker):
                await _end(db, job["id"], "completed")
            notices = await _notices(db, home, "officer_wake_failing")
            assert len(notices) == expected
            if notices:
                assert "private error" not in notices[-1]["body"]
                assert notices[-1]["source_id"] == officer.wake
                assert notices[-1]["steps"] == 0  # high priority sends immediately

    @pytest.mark.asyncio
    async def test_refused_due_fires_retry_notice_and_reset_on_good_check(
        self, db, home, feed, monkeypatch
    ):
        officer = await _officer(db, home)
        creator = cron_dispatcher.create_job_from_automation
        record = feed.record_officer_wake_failing
        failing_record = AsyncMock(side_effect=RuntimeError("feed down"))
        monkeypatch.setattr(feed, "record_officer_wake_failing", failing_record)
        for round_number in range(2):
            monkeypatch.setattr(feed, "record_officer_wake_failing", failing_record)
            refused = AsyncMock(
                side_effect=HTTPException(409, "expert is gone: private error")
            )
            monkeypatch.setattr(cron_dispatcher, "create_job_from_automation", refused)
            for count in range(4):
                await _due(db, officer.wake)
                # Competing schedulers may claim a due slot only once.
                await asyncio.gather(
                    cron_dispatcher._process_one_due_automation(db),
                    cron_dispatcher._process_one_due_automation(db),
                )
                await officer_loop.officer_pass(db)
                assert (
                    len(await _notices(db, home, "officer_wake_failing"))
                    == round_number
                )
                assert (await _state(db, officer.wake))["wake_health"]["fires"] == min(
                    count + 1, 3
                )
            assert failing_record.await_count >= 1
            monkeypatch.setattr(feed, "record_officer_wake_failing", record)
            await asyncio.gather(
                officer_loop.officer_pass(db), officer_loop.officer_pass(db)
            )
            notices = await _notices(db, home, "officer_wake_failing")
            assert len(notices) == round_number + 1
            assert "private error" not in notices[-1]["body"]
            monkeypatch.setattr(cron_dispatcher, "create_job_from_automation", creator)
            await _answer(db, await _wake_check(db, officer), "no_wake")
            await officer_loop.officer_pass(db)
            assert not (await _state(db, officer.wake))["wake_health"].get("fire_slot")

    @pytest.mark.asyncio
    async def test_busy_skips_and_held_officer_do_not_alert(
        self, db, home, feed, monkeypatch
    ):
        officer = await _officer(db, home)
        job = await TestRunNow()._run(db, officer.worker)
        for _ in range(4):
            await _due(db, officer.wake)
            await cron_dispatcher._process_one_due_automation(db)
        assert not (await _state(db, officer.wake)).get("wake_health", {}).get("fires")
        await _end(db, job["id"], "completed")
        for _ in range(3):
            check = await _wake_check(db, officer)
            await _end(db, check, "failed")
            # Keep notification recording unavailable until the officer is held.
            monkeypatch.setattr(feed, "_available", False)
            await officer_loop.officer_pass(db)
            for work in await _jobs(db, officer.worker):
                await _end(db, work["id"], "completed")
        await db.execute(
            "UPDATE automations SET enabled = false WHERE project_id = $1",
            UUID(home.project),
        )
        monkeypatch.setattr(feed, "_available", True)
        await officer_loop.officer_pass(db)
        assert not await _notices(db, home, "officer_wake_failing")

    @pytest.mark.asyncio
    @pytest.mark.parametrize("enabled", [True, False])
    async def test_woken_inbox_only_and_optional(self, db, home, feed, enabled):
        officer = await _officer(db, home)
        if not enabled:
            await db.execute(
                "UPDATE automations SET officer_settings = '{\"woken\": false}' WHERE id=$1",
                UUID(officer.worker),
            )
        await _answer(db, await _wake_check(db, officer), "wake")
        assert await officer_loop.officer_pass(db) == 1
        assert await officer_loop.officer_pass(db) == 0
        notices = await _notices(db, home, "officer_woken")
        assert len(notices) == int(enabled)
        if enabled:
            job = (await _jobs(db, officer.worker))[0]
            assert notices[0]["steps"] == 0
            assert notices[0]["source_kind"] == "job"
            assert notices[0]["source_id"] == str(job["id"])
            assert json.loads(notices[0]["actions"])[0]["params"]["job_id"] == str(
                job["id"]
            )

    @pytest.mark.asyncio
    async def test_scheduled_manual_and_queued_starts_each_record_once(
        self, db, home, feed
    ):
        officer = await _officer(db, home, worker_cron="0 * * * *")
        await _due(db, officer.worker)
        await cron_dispatcher._tick(db)
        (first,) = await _jobs(db, officer.worker)
        await _end(db, first["id"], "completed")
        second = await TestRunNow()._run(db, officer.worker)
        assert await TestRunNow()._run(db, officer.worker) is None
        assert len(await _notices(db, home, "officer_woken")) == 2
        await _end(db, second["id"], "completed")
        assert await officer_loop.officer_pass(db) == 1
        notices = await _notices(db, home, "officer_woken")
        assert len(notices) == 3
        started = [str(j["id"]) for j in await _jobs(db, officer.worker)]
        assert {n["source_id"]: n["body"] for n in notices} == {
            started[0]: officer_loop.STARTED_BY_SCHEDULE,
            started[1]: officer_loop.STARTED_BY_REQUEST,
            started[2]: officer_loop.STARTED_BY_REQUEST,
        }

    @pytest.mark.asyncio
    async def test_a_start_by_an_answer_says_so(self, db, home, feed):
        officer, job = await _reply_home(db, home)
        await _person_reply(db, job)
        assert await officer_loop.officer_pass(db) == 1
        (notice,) = await _notices(db, home, "officer_woken")
        assert notice["body"] == officer_loop.STARTED_BY_ANSWER

    @pytest.mark.asyncio
    @pytest.mark.parametrize("vault_pending", [False, True])
    async def test_an_archived_project_is_no_broken_check(
        self, db, home, feed, monkeypatch, vault_pending
    ):
        monkeypatch.setattr(
            officer_loop.officer_memory,
            "vault_pending",
            AsyncMock(return_value=vault_pending),
        )
        officer = await _officer(db, home)
        await db.execute(
            "UPDATE projects SET status = 'archived' WHERE id = $1", UUID(home.project)
        )
        for _ in range(4):
            await _due(db, officer.wake)
            assert await cron_dispatcher._process_one_due_automation(db)
            await officer_loop.officer_pass(db)
        assert not await _jobs(db, officer.wake)
        assert not await _notices(db, home, "officer_wake_failing")

    @pytest.mark.asyncio
    async def test_overdue_even_when_held_without_new_work(self, db, home, feed):
        officer = await _officer(db, home)
        job = await TestRunNow()._run(db, officer.worker)
        await db.execute(
            """UPDATE automations SET enabled = false,
                         officer_settings = '{"still_running_hours": 2}' WHERE project_id = $1""",
            UUID(home.project),
        )
        now = datetime.now(timezone.utc)
        await officer_loop.officer_pass(db, now=now + timedelta(minutes=119))
        assert not await _notices(db, home, "officer_still_running")
        for _ in range(2):
            await officer_loop.officer_pass(db, now=now + timedelta(hours=2))
        (notice,) = await _notices(db, home, "officer_still_running")
        assert notice["source_kind"] == "automation"
        assert notice["source_id"] == officer.worker
        assert notice["steps"] > 0
        assert json.loads(notice["actions"])[0]["params"]["job_id"] == str(job["id"])

    @pytest.mark.asyncio
    async def test_failed_streak_resets_and_is_reported_once(self, db, home, feed):
        officer = await _officer(db, home)
        for status, expected in (
            ("failed", 0),
            ("failed", 0),
            ("failed", 1),
            ("failed", 1),
            ("cancelled", 1),
            ("failed", 1),
            ("failed", 1),
            ("failed", 2),
        ):
            job = await TestRunNow()._run(db, officer.worker)
            await _end(db, job["id"], status)
            for _ in range(2):
                await officer_loop.officer_pass(db)
            notices = await _notices(db, home, "officer_failing")
            assert len(notices) == expected
            if notices:
                assert notices[-1]["source_kind"] == "automation"
                assert notices[-1]["steps"] > 0

    @pytest.mark.asyncio
    async def test_notice_failure_cannot_undo_a_start(
        self, db, home, feed, monkeypatch
    ):
        officer = await _officer(db, home)
        await _answer(db, await _wake_check(db, officer), "wake")

        async def broken(**kwargs):
            assert (await _jobs(db, officer.worker))[0]["id"] == UUID(kwargs["job_id"])
            raise RuntimeError("feed down")

        record = AsyncMock(side_effect=broken)
        monkeypatch.setattr(feed, "record_officer_woken", record)
        assert await officer_loop.officer_pass(db) == 1
        assert await officer_loop.officer_pass(db) == 0
        record.assert_awaited_once()


# Replies use the same transaction and worker lock as other starts.
async def _reply_home(db, home, *, status="completed", **fields):
    officer = await _officer(db, home, **fields)
    job = await db.create_job(
        "Choose paper",
        user_id=home.owner,
        project_id=home.project,
        automation_id=officer.worker,
        officer_role="worker",
        origin="officer",
    )
    await _end(db, job["id"], status)
    await db.log_message(
        str(job["id"]),
        "paper",
        "outbound",
        "Paper choice",
        "Recycled or standard paper?",
        "sent",
        user_id=home.owner,
    )
    return officer, str(job["id"])


async def _person_reply(db, job_id, text="recycled", *, notifier=None, **kwargs):
    from orchestrator.services.inbound_reply import (
        InboundReplyDependencies,
        route_inbound_reply,
    )

    from tests.test_job_control_operations import _operations

    operations = _operations(Path("/tmp"), store=db)
    deps = InboundReplyDependencies(
        store=db,
        notifier=notifier or SimpleNamespace(resolve_source=AsyncMock()),
        guard_completion_control=AsyncMock(),
        completion_dispatch_guard_kwargs=lambda: {},
        internal_resume_job=operations.internal_resume_job,
        kick_officer_event_drain=lambda _: None,
    )
    return await route_inbound_reply(job_id, "paper", text, dependencies=deps, **kwargs)


class TestPersonAnswers:
    @pytest.mark.asyncio
    async def test_the_triage_model_is_asked_before_the_officer_is_locked(
        self, db, home, monkeypatch
    ):
        from orchestrator.services import message_triage

        officer, job = await _reply_home(db, home, status="processing")
        await db.update_user_settings(
            home.owner, {"communication": {"delivery": {"async_reply": "llm_triage"}}}
        )
        asked = []

        async def triage(**kwargs):
            # A model takes seconds; nobody else may wait for the rows meanwhile.
            async with db.acquire() as conn:
                await conn.execute(
                    "SELECT 1 FROM automations a, jobs j WHERE a.id = $1 "
                    "AND j.id = $2 FOR UPDATE NOWAIT",
                    UUID(officer.worker),
                    UUID(job),
                )
            asked.append(kwargs["message"])
            return {"action": "queue", "reason": "can wait"}

        monkeypatch.setattr(message_triage, "triage_message", triage)
        await _person_reply(db, job)
        assert asked == ["recycled"]
        assert len((await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]) == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "status",
        ["completed", "failed", "cancelled", "pending_review"],
    )
    async def test_an_answer_to_any_ended_job_starts_once(self, db, home, status):
        officer, job = await _reply_home(db, home, status=status)
        assert (await _person_reply(db, job))[0] == "starts_officer_run"
        assert await _with_work(db) == [officer.wake]
        state = await _state(db, officer.worker)
        assert "recycled" not in json.dumps(state)
        assert len(state[store.STATE_PENDING_REPLIES]) == 1
        async with db.acquire() as conn:
            assert (
                await officer_loop.wake_check_may_fire(
                    conn, await _row(db, officer.wake)
                )
                == officer_loop.SKIP_REPLIES_WAITING
            )
        assert (
            sum(
                await asyncio.gather(
                    officer_loop.officer_pass(db), officer_loop.officer_pass(db)
                )
            )
            == 1
        )
        jobs = await _jobs(db, officer.worker)
        assert len(jobs) == 2
        assert jobs[-1]["description"].startswith("Do what is due.\n")
        assert all(
            text in jobs[-1]["description"]
            for text in ["Paper choice", "Recycled or standard paper?", "recycled"]
        )
        assert jobs[-1]["context"]["automation_trigger"] == "officer_reply"
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)
        await _end(db, jobs[-1]["id"], "completed")
        assert (await _person_reply(db, job))[0] == "reply_already_recorded"
        assert await officer_loop.officer_pass(db) == 0

    @pytest.mark.asyncio
    async def test_parallel_replies_batch_and_double_click_is_one_answer(
        self, db, home
    ):
        officer, job = await _reply_home(db, home)
        results = await asyncio.gather(
            _person_reply(db, job),
            _person_reply(db, job),
            _person_reply(db, job, "blue ink"),
        )
        assert sum(r[0] == "reply_already_recorded" for r in results) == 1
        assert len((await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]) == 2
        assert await officer_loop.officer_pass(db) == 1
        jobs = await _jobs(db, officer.worker)
        assert (
            "blue ink" in jobs[-1]["description"]
            and "recycled" in jobs[-1]["description"]
        )
        assert (await _row(db, officer.worker))["fires_today_count"] == 1

    @pytest.mark.asyncio
    async def test_reply_and_pass_race_keeps_the_second_answer(self, db, home):
        officer, job = await _reply_home(db, home)
        await _person_reply(db, job)
        await asyncio.gather(
            officer_loop.officer_pass(db), _person_reply(db, job, "use green ink")
        )
        if len(await _jobs(db, officer.worker)) == 1:
            assert await officer_loop.officer_pass(db) == 1
        jobs = await _jobs(db, officer.worker)
        if (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES):
            await _end(db, jobs[-1]["id"], "completed")
            assert await officer_loop.officer_pass(db) == 1
            jobs = await _jobs(db, officer.worker)
        assert sum("use green ink" in row["description"] for row in jobs) == 1

    @pytest.mark.asyncio
    async def test_live_reply_is_carried_only_if_unread(self, db, home):
        officer, job = await _reply_home(db, home, status="processing")
        assert (await _person_reply(db, job))[0] == "queued_until_next_break"
        assert await officer_loop.officer_pass(db) == 0
        assert await db.consume_job_guidance(job, reply_threads=["paper"]) == 1
        await _end(db, job, "completed")
        assert await officer_loop.officer_pass(db) == 0
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)

        await _end(db, job, "processing")
        await _person_reply(db, job, "standard instead")
        await _end(db, job, "failed")
        assert await officer_loop.officer_pass(db) == 1
        assert (
            "standard instead" in (await _jobs(db, officer.worker))[-1]["description"]
        )
        context = (await db.get_job(job))["context"]
        if isinstance(context, str):
            context = json.loads(context)
        assert context["queued_replies"] == []

    @pytest.mark.asyncio
    async def test_ack_and_pass_race_delivers_in_one_job(self, db, home):
        officer, job = await _reply_home(db, home, status="processing")
        await _person_reply(db, job)
        await _end(db, job, "completed")
        moved, started = await asyncio.gather(
            db.consume_job_guidance(job, reply_threads=["paper"]),
            officer_loop.officer_pass(db),
        )
        assert moved + started == 1
        assert await officer_loop.officer_pass(db) == 0

    @pytest.mark.asyncio
    async def test_stale_status_snapshot_cannot_lose_a_reply(
        self, db, home, monkeypatch
    ):
        officer, job = await _reply_home(db, home, status="processing")
        real = db.get_job
        first = True

        async def stale(job_id):
            nonlocal first
            row = await real(job_id)
            if first and job_id == job:
                first = False
                await _end(db, job, "completed")
            return row

        monkeypatch.setattr(db, "get_job", stale)
        assert (await _person_reply(db, job))[0] == "starts_officer_run"
        assert await officer_loop.officer_pass(db) == 1

    @pytest.mark.asyncio
    async def test_hold_and_cap_keep_answers_until_a_run_is_possible(self, db, home):
        officer, job = await _reply_home(db, home, max_fires_per_day=1)
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET enabled = false WHERE id = $1",
                UUID(officer.worker),
            )
        assert (await _person_reply(db, job))[0] == "officer_on_hold"
        assert await officer_loop.officer_pass(db) == 0
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET enabled = true, fires_today_count = 1, fires_today_date = CURRENT_DATE WHERE id = $1",
                UUID(officer.worker),
            )
        assert await officer_loop.officer_pass(db) == 0
        assert len((await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]) == 1
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE automations SET fires_today_count = 0 WHERE id = $1",
                UUID(officer.worker),
            )
        assert await officer_loop.officer_pass(db) == 1

    @pytest.mark.asyncio
    async def test_outside_trigger_and_answers_get_separate_runs(self, db, home):
        officer, job = await _reply_home(db, home)
        async with db.acquire() as conn:
            await officer_line.queue_run(
                conn,
                await store.lock_automation(conn, officer.worker),
                prompt="Outside task",
                asked_by=home.owner,
            )
        await _person_reply(db, job)
        assert await officer_loop.officer_pass(db) == 1
        jobs = await _jobs(db, officer.worker)
        assert jobs[-1]["description"] == "Outside task"
        assert (await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]
        await _end(db, jobs[-1]["id"], "completed")
        assert await officer_loop.officer_pass(db) == 1
        assert (await _jobs(db, officer.worker))[-1]["description"].startswith(
            "Do what is due."
        )

    @pytest.mark.asyncio
    async def test_an_answer_that_came_first_goes_first(self, db, home):
        officer, job = await _reply_home(db, home)
        await _person_reply(db, job)
        async with db.acquire() as conn:
            await officer_line.queue_run(
                conn,
                await store.lock_automation(conn, officer.worker),
                prompt="Outside task",
                asked_by=home.owner,
            )
        assert await officer_loop.officer_pass(db) == 1
        jobs = await _jobs(db, officer.worker)
        assert jobs[-1]["description"].startswith("Do what is due.")
        await _end(db, jobs[-1]["id"], "completed")
        assert await officer_loop.officer_pass(db) == 1
        assert (await _jobs(db, officer.worker))[-1]["description"] == "Outside task"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("delete", ["job", "message"])
    async def test_deleted_sources_are_skipped(self, db, home, delete):
        officer, job = await _reply_home(db, home)
        await _person_reply(db, job)
        async with db.acquire() as conn:
            if delete == "job":
                await conn.execute("DELETE FROM jobs WHERE id = $1", UUID(job))
            else:
                await conn.execute(
                    "DELETE FROM message_log WHERE job_id = $1", UUID(job)
                )
        assert await officer_loop.officer_pass(db) == 0
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)

    @pytest.mark.asyncio
    @pytest.mark.parametrize("status", ["completed", "processing"])
    async def test_crash_rolls_back_reply_log_email_claim_and_reference(
        self, db, home, monkeypatch, status
    ):
        officer, job = await _reply_home(db, home, status=status)
        mail = f"<rollback-{status}@example.test>"
        real = store.set_pending_replies
        monkeypatch.setattr(
            store, "set_pending_replies", AsyncMock(side_effect=RuntimeError("crash"))
        )
        with pytest.raises(RuntimeError, match="crash"):
            await _person_reply(db, job, email_message_id=mail)
        assert not await db.message_exists_by_email_id(mail)
        async with db.acquire() as conn:
            assert not await conn.fetchval(
                "SELECT EXISTS (SELECT 1 FROM processed_inbound_emails WHERE email_message_id = $1)",
                mail,
            )
        monkeypatch.setattr(store, "set_pending_replies", real)
        assert (await _person_reply(db, job, email_message_id=mail))[0] == (
            "starts_officer_run" if status == "completed" else "queued_until_next_break"
        )
        await _end(db, job, "completed")
        assert await officer_loop.officer_pass(db) == 1

    @pytest.mark.asyncio
    async def test_crash_after_insert_keeps_queue_and_does_not_count_a_fire(
        self, db, home, monkeypatch
    ):
        officer, job = await _reply_home(db, home)
        await _person_reply(db, job)
        real = store.set_pending_replies
        monkeypatch.setattr(
            store, "set_pending_replies", AsyncMock(side_effect=RuntimeError("crash"))
        )
        assert await officer_loop.officer_pass(db) == 0
        assert len(await _jobs(db, officer.worker)) == 1
        assert (await _row(db, officer.worker))["fires_today_count"] == 0
        assert (await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]
        monkeypatch.setattr(store, "set_pending_replies", real)
        assert await officer_loop.officer_pass(db) == 1

    @pytest.mark.asyncio
    async def test_email_duplicates_and_sender_authority(self, db, home):
        officer, job = await _reply_home(db, home)
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE users SET email = $2 WHERE id = $1",
                UUID(home.owner),
                f"{home.owner}@example.test",
            )
        kwargs = {
            "sender_email": f"{home.owner}@example.test",
            "email_message_id": f"<{uuid4()}@example.test>",
        }
        result = await asyncio.gather(
            _person_reply(db, job, **kwargs), _person_reply(db, job, **kwargs)
        )
        assert sum(r[0] == "starts_officer_run" for r in result) == 1
        assert await officer_loop.officer_pass(db) == 1
        assert (
            '"source": "the user, by email"'
            in (await _jobs(db, officer.worker))[-1]["description"]
        )
        assert (await _person_reply(db, job, **kwargs))[0] == "reply_already_recorded"
        assert (
            await _person_reply(
                db, job, "do something else", sender_email="stranger@example.test"
            )
        )[0] == "recorded_unverified_sender"
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)

    @pytest.mark.asyncio
    async def test_batch_bound_keeps_remaining_answers(self, db, home):
        officer, job = await _reply_home(db, home)
        for i in range(officer_loop.REPLIES_PER_RUN + 1):
            await _person_reply(db, job, f"answer {i}")
        assert await officer_loop.officer_pass(db) == 1
        assert len((await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]) == 1
        jobs = await _jobs(db, officer.worker)
        await _end(db, jobs[-1]["id"], "completed")
        assert await officer_loop.officer_pass(db) == 1
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)

    @pytest.mark.asyncio
    async def test_unread_urgent_guidance_carries_into_the_follow_up(self, db, home):
        officer, job = await _reply_home(db, home, status="processing")
        assert (await _person_reply(db, job, urgent=True))[0] == "guidance_next_turn"
        await _end(db, job, "completed")
        assert await officer_loop.officer_pass(db) == 1
        assert "recycled" in (await _jobs(db, officer.worker))[-1]["description"]

    @pytest.mark.asyncio
    async def test_routing_context_cannot_claim_an_officer(self, db, home):
        officer, job = await _reply_home(db, home)
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET officer_role = NULL, automation_id = NULL, context = $2::jsonb WHERE id = $1",
                UUID(job),
                json.dumps({"automation_id": officer.worker, "officer_role": "worker"}),
            )
        assert (await _person_reply(db, job))[0] == "recorded_after_disposition"
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)
        assert await officer_loop.officer_pass(db) == 0

    @pytest.mark.asyncio
    async def test_removed_officer_keeps_the_old_reply_behavior(self, db, home):
        officer, job = await _reply_home(db, home)
        async with db.acquire() as conn:
            await store.delete_officer_rows(conn, home.project, "assistant")
        assert (await _person_reply(db, job))[0] == "recorded_after_disposition"
        assert await officer_loop.officer_pass(db) == 0

    @pytest.mark.asyncio
    async def test_reply_waits_for_the_pass_lock_without_getting_lost(self, db, home):
        officer, job = await _reply_home(db, home)
        queued = asyncio.Event()
        async with db.acquire() as conn:
            async with conn.transaction():
                await store.lock_automation(conn, officer.worker)

                async def reply():
                    queued.set()
                    return await _person_reply(db, job)

                task = asyncio.create_task(reply())
                await queued.wait()
                # Probe the held row from another connection; the reply
                # cannot append its reference until the pass releases it.
                async with db.acquire() as other:
                    with pytest.raises(asyncpg.LockNotAvailableError):
                        await other.fetchval(
                            "SELECT id FROM automations WHERE id=$1 FOR UPDATE NOWAIT",
                            UUID(officer.worker),
                        )
        assert (await task)[0] == "starts_officer_run"
        assert await officer_loop.officer_pass(db) == 1

    @pytest.mark.asyncio
    async def test_post_commit_failure_cannot_start_the_answer_twice(self, db, home):
        officer, job = await _reply_home(db, home)
        await _person_reply(db, job)
        provision = AsyncMock(side_effect=RuntimeError("crash after commit"))
        assert await officer_loop.officer_pass(db, provision_repo=provision) == 1
        jobs = await _jobs(db, officer.worker)
        await _end(db, jobs[-1]["id"], "completed")
        assert await officer_loop.officer_pass(db) == 0
        assert len(await _jobs(db, officer.worker)) == 2
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)


class TestReplyReviewRegressions:
    @pytest.mark.asyncio
    @pytest.mark.parametrize("path", ["reply", "pass", "removed officer"])
    async def test_reply_and_pass_wait_for_queue_before_locking_job(
        self, db, home, path
    ):
        from shared.worker_queue import enqueue_worker_batch

        officer, job = await _reply_home(db, home)
        if path == "pass":
            await _person_reply(db, job)
        if path == "removed officer":
            await db.execute(
                "DELETE FROM automations WHERE id = $1", UUID(officer.wake)
            )
        async with db.acquire() as blocker:
            await enqueue_worker_batch(blocker, job_id=job)
            async with blocker.transaction():
                await blocker.fetchrow(
                    "SELECT unit_id FROM run_queue WHERE unit_id=$1 FOR UPDATE",
                    UUID(job),
                )
                pid = blocker.get_server_pid()
                task = asyncio.create_task(
                    officer_loop.officer_pass(db)
                    if path == "pass"
                    else _person_reply(db, job)
                )
                try:
                    async with db.acquire() as observer:

                        async def waiting():
                            while not await observer.fetchval(
                                "SELECT EXISTS (SELECT 1 FROM pg_stat_activity "
                                "WHERE $1 = ANY(pg_blocking_pids(pid)))",
                                pid,
                            ):
                                assert not task.done(), "did not take the queue lock"
                                await asyncio.sleep(0.01)

                        await asyncio.wait_for(waiting(), 5)
                        # A completion can hold queue and then take job without
                        # finding the inverse order already held by this task.
                        async with observer.transaction():
                            assert await observer.fetchval(
                                "SELECT id FROM jobs WHERE id=$1 FOR UPDATE NOWAIT",
                                UUID(job),
                            ) == UUID(job)
                except BaseException:
                    task.cancel()
                    await asyncio.gather(task, return_exceptions=True)
                    raise
        result = await asyncio.wait_for(task, 5)
        if path == "reply":
            assert result[0] == "starts_officer_run"
        if path == "pass":
            assert result == 1

    @pytest.mark.asyncio
    async def test_a_reply_waits_for_the_catalog_before_the_officer(self, db, home):
        """Deleting a project holds the catalog, then its jobs and automations."""
        officer, job = await _reply_home(db, home)
        async with db.acquire() as deletion, deletion.transaction():
            await lock_manifest_execution_catalog(deletion)
            task = asyncio.create_task(_person_reply(db, job))
            await asyncio.sleep(0.3)
            await deletion.execute(
                "SELECT 1 FROM jobs j, automations a WHERE j.id = $1 AND a.id = $2 "
                "FOR UPDATE NOWAIT",
                UUID(job),
                UUID(officer.worker),
            )
            assert not task.done()
        assert (await asyncio.wait_for(task, 5))[0] == "starts_officer_run"

    @pytest.mark.asyncio
    @pytest.mark.parametrize("read_first", [False, True])
    async def test_a_second_urgent_answer_does_not_lose_the_first(
        self, db, home, read_first
    ):
        from orchestrator.services.run_record_starts import StartRecord, record_start

        async def start():
            assert await record_start(
                db,
                StartRecord(
                    job_id=job,
                    lane="pinned",
                    start_kind="resume",
                    start_key=uuid4().hex + uuid4().hex,
                    agent={"ownership_confirmed": True},
                ),
            )

        officer, job = await _reply_home(db, home, status="paused")
        await _person_reply(db, job, "recycled", urgent=True)
        if read_first:
            await start()
        await _end(db, job, "paused")
        # The words of the first answer inside the second are not the first.
        await _person_reply(db, job, "ten recycled boxes", urgent=True)
        await start()
        await _end(db, job, "failed")
        assert await officer_loop.officer_pass(db) == (0 if read_first else 1)
        if not read_first:
            kickoff = (await _jobs(db, officer.worker))[-1]["description"]
            assert '"answer": "recycled"' in kickoff
            assert "ten recycled boxes" not in kickoff

    @pytest.mark.asyncio
    async def test_an_email_without_a_sender_is_no_signed_in_answer(self, db, home):
        officer, job = await _reply_home(db, home)
        answer = await _person_reply(db, job, sender_email="", email_message_id="<x@y>")
        assert answer[0] == "recorded_unverified_sender"
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)

    @pytest.mark.asyncio
    async def test_an_answer_carries_the_messages_it_can_refer_to(self, db, home):
        """Two emails may both say "yes", each to another message of the thread."""
        officer, job = await _reply_home(db, home)
        await db.log_message(
            job,
            "paper",
            "outbound",
            "Boxes",
            "Order ten boxes?",
            "sent",
            user_id=home.owner,
        )
        owner = (await db.get_user(home.owner))["email"]
        for mail in ("<one@example.test>", "<two@example.test>"):
            answer = await _person_reply(
                db, job, "yes", sender_email=owner, email_message_id=mail
            )
            assert answer[0] == "starts_officer_run"
        assert await officer_loop.officer_pass(db) == 1
        kickoff = (await _jobs(db, officer.worker))[-1]["description"]
        assert kickoff.count('"answer": "yes"') == 2
        assert (
            '"your_messages_newest_first": ["Order ten boxes?", '
            '"Recycled or standard paper?"]' in kickoff
        )

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lane", ["pinned", "stateless"])
    @pytest.mark.parametrize("delivery", ["urgent", "preference", "blocking"])
    @pytest.mark.parametrize("held", [False, True])
    @pytest.mark.parametrize("terminal", ["failed", "cancelled"])
    async def test_resume_feedback_survives_failure_before_start(
        self, db, home, lane, delivery, held, terminal
    ):
        officer, job = await _reply_home(
            db, home, status="waiting_for_reply" if delivery == "blocking" else "paused"
        )
        context = {"_operator_pause_hold": {"hold_id": str(uuid4())}} if held else {}
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET execution_lane=$2, context=$3::jsonb, "
                "freeze_data=$4::jsonb WHERE id=$1",
                UUID(job),
                lane,
                json.dumps(context),
                json.dumps({"thread_id": "paper"}) if delivery == "blocking" else None,
            )
        if delivery == "preference":
            await db.update_user_settings(
                home.owner,
                {"communication": {"delivery": {"async_reply": "immediate_interrupt"}}},
            )
        strategy, _ = await _person_reply(db, job, urgent=delivery == "urgent")
        assert strategy == (
            "queued_until_resume"
            if held
            else "immediate_resume"
            if delivery == "blocking"
            else "immediate_interrupt"
        )
        saved = await db.get_job(job)
        saved_context = saved["context"]
        if isinstance(saved_context, str):
            saved_context = json.loads(saved_context)
        assert saved_context["queued_feedback"] == "recycled"
        (ref,) = (await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]
        assert ref["resume_feedback"] is True
        assert ref["delivery_id"] == saved_context.get("queued_feedback_delivery_id")
        assert await officer_loop.officer_pass(db) == 0
        await _end(db, job, terminal)
        assert await officer_loop.officer_pass(db) == 1
        assert "recycled" in (await _jobs(db, officer.worker))[-1]["description"]
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)
        # A later resume of this source job cannot repeat a single feedback delivery.
        source = await db.get_job(job)
        source_context = source["context"]
        if isinstance(source_context, str):
            source_context = json.loads(source_context)
        assert "queued_feedback" not in source_context

    @pytest.mark.asyncio
    @pytest.mark.parametrize("lane", ["pinned", "stateless"])
    @pytest.mark.parametrize("start", ["before", "confirmed", "unconfirmed"])
    async def test_feedback_acknowledgement_uses_a_later_confirmed_start(
        self, db, home, lane, start
    ):
        from orchestrator.services.run_record_starts import StartRecord, record_start

        officer, job = await _reply_home(db, home, status="paused")
        async with db.acquire() as conn:
            await conn.execute(
                "UPDATE jobs SET execution_lane=$2 WHERE id=$1", UUID(job), lane
            )
        record = StartRecord(
            job_id=job,
            lane=lane,
            start_kind="resume" if lane == "pinned" else "batch",
            start_key=uuid4().hex + uuid4().hex,
            agent={"ownership_confirmed": start != "unconfirmed"},
        )
        if start == "before":
            assert await record_start(db, record)
        await _person_reply(db, job, urgent=True)
        if start != "before":
            if start == "unconfirmed" and lane == "stateless":
                # A session delivery is not a worker-batch start.
                record = StartRecord(
                    job_id=job,
                    lane=lane,
                    start_kind="delivery",
                    start_key=record.start_key,
                )
            assert await record_start(db, record)
        await _end(db, job, "failed")
        assert await officer_loop.officer_pass(db) == (0 if start == "confirmed" else 1)
        assert not (await _state(db, officer.worker)).get(store.STATE_PENDING_REPLIES)

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "operation", ["notification", "route_lookup", "preference", "route_resolution"]
    )
    async def test_recoverable_database_errors_do_not_lose_the_answer(
        self, db, home, monkeypatch, operation
    ):
        from orchestrator.services.notification_service import NotificationService

        officer, job = await _reply_home(
            db,
            home,
            status="waiting_for_reply"
            if operation == "route_resolution"
            else "processing",
        )
        notifier = NotificationService.__new__(NotificationService)
        notifier._available = True
        notifier._db = db
        notifier._notification_feed = None
        calls = []

        async def broken(*args, **kwargs):
            calls.append(operation)
            await db.fetchval("SELECT 1 / 0")

        if operation == "notification":
            monkeypatch.setattr(db, "resolve_notifications_by_source", broken)
        elif operation in ("route_lookup", "route_resolution"):
            monkeypatch.setattr(db, "find_message_route_for_thread", broken)
        else:
            settings = db.get_user_settings
            monkeypatch.setattr(db, "get_user_settings", broken)
        if operation == "route_resolution":
            async with db.acquire() as conn:
                await conn.execute(
                    "UPDATE jobs SET freeze_data=$2::jsonb WHERE id=$1",
                    UUID(job),
                    json.dumps({"thread_id": "paper"}),
                )
        mail = f"<savepoint-{uuid4()}@example.test>"
        await _person_reply(db, job, notifier=notifier, email_message_id=mail)
        assert set(calls) == {operation}
        if operation == "preference":
            monkeypatch.setattr(db, "get_user_settings", settings)
        assert len((await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]) == 1
        assert (
            await db.fetchval(
                "SELECT count(*) FROM message_log WHERE job_id=$1 "
                "AND direction='inbound' AND email_message_id=$2",
                UUID(job),
                mail,
            )
            == 1
        )
        assert not await db.claim_inbound_email(mail)
        await _end(db, job, "failed")
        assert await officer_loop.officer_pass(db) == 1
        assert "recycled" in (await _jobs(db, officer.worker))[-1]["description"]

    @pytest.mark.asyncio
    async def test_legacy_expert_database_failure_falls_back_in_callers_transaction(
        self, db, home, monkeypatch
    ):
        from orchestrator.services import automations

        officer = await _officer(db, home)
        automation = await db.get_automation(officer.worker)
        calls = []

        async def broken(**kwargs):
            calls.append(kwargs)
            await db.fetchval("SELECT 1 / 0")

        monkeypatch.setattr(automations, "_experts_db_enabled", lambda: True)
        monkeypatch.setattr(db, "list_experts_visible", broken)
        async with db.transaction_scope() as conn:
            created = await automations.create_job_from_automation(
                db, automation, conn=conn
            )
            assert created and calls
            assert "context" not in created  # the real create_job return shape
            persisted = await db.get_job(str(created["id"]))
            assert persisted["config_name"] == automation["expert"]
            assert str(persisted["automation_id"]) == officer.worker
            assert await conn.fetchval("SELECT 1") == 1
        assert await db.get_job(str(created["id"]))

    @pytest.mark.asyncio
    @pytest.mark.parametrize(
        "operation",
        [
            "get_default_llm_model",
            "list_models",
            "get_system_llm_endpoint",
            "get_system_api_key",
        ],
    )
    async def test_triage_preference_database_fallbacks_leave_transaction_usable(
        self, db, monkeypatch, operation
    ):
        from orchestrator.services.message_triage import _resolve_triage_config

        monkeypatch.setattr(
            db, "get_default_llm_model", AsyncMock(return_value="test-model")
        )
        monkeypatch.setattr(
            db,
            "list_models",
            AsyncMock(
                return_value=[
                    {
                        "model_id": "test-model",
                        "provider_kind": "endpoint",
                        "provider_ref": str(uuid4()),
                    }
                ]
            ),
        )
        monkeypatch.setattr(db, "get_system_llm_endpoint", AsyncMock(return_value=None))
        monkeypatch.setattr(db, "get_system_api_key", AsyncMock(return_value=None))
        calls = []

        async def broken(*args, **kwargs):
            calls.append(operation)
            await db.fetchval("SELECT 1 / 0")

        monkeypatch.setattr(db, operation, broken)
        async with db.transaction_scope() as conn:
            assert await _resolve_triage_config(db) is None
            assert set(calls) == {operation}
            assert await conn.fetchval("SELECT 1") == 1

    @pytest.mark.asyncio
    @pytest.mark.parametrize("started", [False, True])
    async def test_feedback_without_delivery_identity_is_retained_until_a_start(
        self, db, home, monkeypatch, started
    ):
        from orchestrator.services import job_controls
        from orchestrator.services.run_record_starts import StartRecord, record_start

        # Legacy feedback writes have no delivery id. Keep the real resume
        # write and its return shape, omitting only the identity stamp.
        monkeypatch.setattr(job_controls, "stamp_pinned_resume_input_ids", dict)
        officer, job = await _reply_home(db, home, status="paused")
        assert (await _person_reply(db, job, urgent=True))[0] == "immediate_interrupt"
        (ref,) = (await _state(db, officer.worker))[store.STATE_PENDING_REPLIES]
        assert ref["resume_feedback"] and ref["delivery_id"] is None
        if started:
            assert await record_start(
                db,
                StartRecord(
                    job_id=job,
                    lane="pinned",
                    start_kind="resume",
                    start_key=uuid4().hex + uuid4().hex,
                    agent={"ownership_confirmed": True},
                ),
            )
        await _end(db, job, "cancelled")
        assert await officer_loop.officer_pass(db) == (0 if started else 1)
        if not started:
            assert "recycled" in (await _jobs(db, officer.worker))[-1]["description"]
            context = (await db.get_job(job))["context"]
            if isinstance(context, str):
                context = json.loads(context)
            assert "queued_feedback" not in context
